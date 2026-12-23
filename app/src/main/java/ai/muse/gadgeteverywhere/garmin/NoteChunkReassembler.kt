package ai.muse.gadgeteverywhere.garmin

import android.util.Base64
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import java.io.ByteArrayOutputStream
import java.io.File

interface Base64Codec {
    fun decode(input: String): ByteArray
    fun encode(input: ByteArray): String
}

object AndroidBase64Codec : Base64Codec {
    override fun decode(input: String): ByteArray = Base64.decode(input.trim(), Base64.DEFAULT)
    override fun encode(input: ByteArray): String = Base64.encodeToString(input, Base64.NO_WRAP)
}

data class ActiveTransfer(
    val noteId: String,
    val receivedChunks: Int,
    val expectedChunks: Int?
)

data class CompletedNoteFile(
    val noteId: String,
    val file: File,
    val durationMs: Long,
    val timestampSec: Long,
    val format: String
)

sealed interface ReassemblyResult {
    data class ChunkAccepted(val noteId: String, val seq: Int) : ReassemblyResult
    data class NoteCompleted(
        val note: CompletedNoteFile,
        val ackSeqs: List<Int>
    ) : ReassemblyResult
    data class WaitingForMissingChunks(
        val noteId: String,
        val receivedCount: Int,
        val expectedCount: Int
    ) : ReassemblyResult
    data class Cancelled(val noteId: String) : ReassemblyResult
    data class Ignored(val reason: String) : ReassemblyResult

    /**
     * A finish arrived for a note that already completed (the watch retransmits
     * finish until it sees the finish ack, and that ack can be delayed or lost).
     * The coordinator should simply re-send the finish ack — no new transfer,
     * no re-saving, no re-running the destination pipeline.
     */
    data class AlreadyCompleted(val noteId: String) : ReassemblyResult
}

/**
 * Reassembles chunked Ogg/Opus voice notes streamed from the Garmin watch.
 *
 * Receiver rules:
 * - Store decoded chunks keyed by (noteId, seq) and ack each chunk.
 * - On finish, ONLY when all chunks 0..chunkCount-1 are present, concatenate in order,
 *   save as <noteId>.ogg, and ack with seq = -1.
 * - Handles out-of-order chunks and finish arriving before trailing chunks.
 * - On cancel, discard partial chunks and pending finish metadata.
 */
class NoteChunkReassembler(
    private val notesDir: File,
    private val base64Codec: Base64Codec = AndroidBase64Codec
) {
    private val lock = Any()
    private val chunkBuffers = LinkedHashMap<String, MutableMap<Int, ByteArray>>()
    private val pendingFinishes = HashMap<String, IncomingWatchMessage.Finish>()

    // Recently completed noteIds, so duplicate chunks/finishes the watch
    // retransmits (because an ack was delayed or lost) are re-acked without
    // opening a phantom "receiving" transfer for a note that is already saved.
    private val completedNoteIds = LinkedHashSet<String>()

    private val _activeTransfers = MutableStateFlow<List<ActiveTransfer>>(emptyList())
    val activeTransfers: StateFlow<List<ActiveTransfer>> = _activeTransfers.asStateFlow()

    fun onMessage(message: IncomingWatchMessage): ReassemblyResult = synchronized(lock) {
        when (message) {
            is IncomingWatchMessage.Chunk -> handleChunk(message)
            is IncomingWatchMessage.Finish -> handleFinish(message)
            is IncomingWatchMessage.Cancel -> handleCancel(message)
        }
    }

    private fun handleChunk(chunk: IncomingWatchMessage.Chunk): ReassemblyResult {
        if (chunk.seq < 0 || chunk.noteId.isBlank()) {
            return ReassemblyResult.Ignored("Invalid chunk metadata")
        }

        if (completedNoteIds.contains(chunk.noteId)) {
            // Retransmitted chunk for an already-saved note: re-ack it so the
            // watch stops retrying, but do not store it or open a transfer.
            return ReassemblyResult.ChunkAccepted(noteId = chunk.noteId, seq = chunk.seq)
        }

        val decodedBytes = try {
            base64Codec.decode(chunk.dataBase64)
        } catch (e: IllegalArgumentException) {
            return ReassemblyResult.Ignored("Invalid base64 chunk: ${e.message}")
        }

        val noteChunks = chunkBuffers.getOrPut(chunk.noteId) { HashMap() }
        noteChunks[chunk.seq] = decodedBytes

        val pendingFinish = pendingFinishes[chunk.noteId]
        if (pendingFinish != null && hasAllChunks(noteChunks, pendingFinish.chunkCount)) {
            val completed = finalizeNoteLocked(pendingFinish, noteChunks)
            updateTransfersLocked()
            return ReassemblyResult.NoteCompleted(
                note = completed,
                ackSeqs = listOf(chunk.seq, WatchProtocol.ACK_FINISH_SEQ)
            )
        }

        updateTransfersLocked()
        return ReassemblyResult.ChunkAccepted(noteId = chunk.noteId, seq = chunk.seq)
    }

    private fun handleFinish(finish: IncomingWatchMessage.Finish): ReassemblyResult {
        if (finish.chunkCount <= 0 || finish.noteId.isBlank()) {
            return ReassemblyResult.Ignored("Invalid finish metadata")
        }

        if (completedNoteIds.contains(finish.noteId)) {
            // Duplicate finish for an already-saved note: the watch is still
            // waiting for its finish ack. Re-acking is all that is needed —
            // without this, the finish would open a phantom transfer that
            // sits at 0/N chunks forever (no more chunks will ever arrive).
            return ReassemblyResult.AlreadyCompleted(finish.noteId)
        }

        pendingFinishes[finish.noteId] = finish
        val noteChunks = chunkBuffers[finish.noteId]

        if (noteChunks != null && hasAllChunks(noteChunks, finish.chunkCount)) {
            val completed = finalizeNoteLocked(finish, noteChunks)
            updateTransfersLocked()
            return ReassemblyResult.NoteCompleted(
                note = completed,
                ackSeqs = listOf(WatchProtocol.ACK_FINISH_SEQ)
            )
        }

        updateTransfersLocked()
        return ReassemblyResult.WaitingForMissingChunks(
            noteId = finish.noteId,
            receivedCount = noteChunks?.size ?: 0,
            expectedCount = finish.chunkCount
        )
    }

    private fun handleCancel(cancel: IncomingWatchMessage.Cancel): ReassemblyResult {
        if (completedNoteIds.contains(cancel.noteId)) {
            // Late cancel for a note that already completed (e.g. the watch
            // timed out waiting for the finish ack). The saved note stands.
            return ReassemblyResult.Ignored("Cancel for already-completed note")
        }
        chunkBuffers.remove(cancel.noteId)
        pendingFinishes.remove(cancel.noteId)
        updateTransfersLocked()
        return ReassemblyResult.Cancelled(cancel.noteId)
    }

    private fun hasAllChunks(chunks: Map<Int, ByteArray>, chunkCount: Int): Boolean {
        if (chunkCount <= 0 || chunks.size < chunkCount) return false
        for (seq in 0 until chunkCount) {
            if (!chunks.containsKey(seq)) return false
        }
        return true
    }

    private fun finalizeNoteLocked(
        finish: IncomingWatchMessage.Finish,
        chunks: Map<Int, ByteArray>
    ): CompletedNoteFile {
        if (!notesDir.exists()) {
            notesDir.mkdirs()
        }

        val combined = ByteArrayOutputStream()
        for (seq in 0 until finish.chunkCount) {
            val part = chunks[seq]
                ?: error("Missing chunk $seq while finalizing note ${finish.noteId}")
            combined.write(part)
        }

        val safeFileName = sanitizeNoteId(finish.noteId)
        val finalFile = File(notesDir, "$safeFileName.ogg")
        val tempFile = File(notesDir, "$safeFileName.ogg.tmp")
        tempFile.writeBytes(combined.toByteArray())
        if (finalFile.exists()) {
            finalFile.delete()
        }
        if (!tempFile.renameTo(finalFile)) {
            finalFile.writeBytes(combined.toByteArray())
            tempFile.delete()
        }

        chunkBuffers.remove(finish.noteId)
        pendingFinishes.remove(finish.noteId)
        rememberCompletedLocked(finish.noteId)

        return CompletedNoteFile(
            noteId = finish.noteId,
            file = finalFile,
            durationMs = finish.durationMs,
            timestampSec = finish.timestampSec,
            format = finish.format
        )
    }

    private fun rememberCompletedLocked(noteId: String) {
        completedNoteIds.add(noteId)
        while (completedNoteIds.size > MAX_COMPLETED_NOTE_IDS) {
            val eldest = completedNoteIds.first()
            completedNoteIds.remove(eldest)
        }
    }

    private fun sanitizeNoteId(noteId: String): String {
        val cleaned = noteId.replace(Regex("[^a-zA-Z0-9._-]"), "_")
        return cleaned.ifBlank { "note_${System.currentTimeMillis()}" }
    }

    private companion object {
        const val MAX_COMPLETED_NOTE_IDS = 32
    }

    private fun updateTransfersLocked() {
        val ids = LinkedHashSet<String>().apply {
            addAll(chunkBuffers.keys)
            addAll(pendingFinishes.keys)
        }
        _activeTransfers.value = ids.map { id ->
            ActiveTransfer(
                noteId = id,
                receivedChunks = chunkBuffers[id]?.size ?: 0,
                expectedChunks = pendingFinishes[id]?.chunkCount
            )
        }
    }
}
