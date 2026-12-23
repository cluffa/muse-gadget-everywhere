package ai.muse.gadgeteverywhere.garmin

import android.util.Log
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.launch

/**
 * Coordinates incoming Garmin watch messages -> chunk reassembly -> note sink.
 *
 * Ported from the Muse Watch companion's coordinator with the relay path
 * removed: the companion optionally forwarded notes to a relay service and
 * polled it for a reply (upload, status polling, TTS read-back). None of
 * that exists here — in this app a completed note is handed to
 * [WatchNoteSink] (see the TODO there for the chat-upload milestone), and
 * the watch is told the note was saved locally, mirroring the companion's
 * save-only mode.
 */
class NotePipelineCoordinator(
    private val watchTransport: WatchTransport,
    private val reassembler: NoteChunkReassembler,
    private val noteSink: WatchNoteSink,
    ioDispatcher: CoroutineDispatcher = Dispatchers.IO
) {
    private val scope = CoroutineScope(SupervisorJob() + ioDispatcher)
    private var listenerJob: Job? = null

    val activeTransfers: StateFlow<List<ActiveTransfer>> = reassembler.activeTransfers

    fun start() {
        if (listenerJob != null) return
        watchTransport.initialize()
        listenerJob = scope.launch {
            watchTransport.incomingMessages.collect { message ->
                handleIncomingMessage(message)
            }
        }
    }

    fun stop() {
        listenerJob?.cancel()
        listenerJob = null
        watchTransport.shutdown()
    }

    suspend fun handleIncomingMessage(message: IncomingWatchMessage) {
        when (val result = reassembler.onMessage(message)) {
            is ReassemblyResult.ChunkAccepted -> {
                watchTransport.sendMessage(
                    OutgoingWatchMessage.Ack(noteId = result.noteId, seq = result.seq)
                )
            }

            is ReassemblyResult.NoteCompleted -> {
                for (seq in result.ackSeqs) {
                    watchTransport.sendMessage(
                        OutgoingWatchMessage.Ack(noteId = result.note.noteId, seq = seq)
                    )
                }
                onNoteCompleted(result.note)
            }

            is ReassemblyResult.AlreadyCompleted -> {
                // Duplicate finish for a saved note: re-send the finish ack so
                // the watch stops retransmitting. Nothing else to do.
                watchTransport.sendMessage(
                    OutgoingWatchMessage.Ack(
                        noteId = result.noteId,
                        seq = WatchProtocol.ACK_FINISH_SEQ
                    )
                )
            }

            is ReassemblyResult.WaitingForMissingChunks -> {
                Log.d(
                    TAG,
                    "Note ${result.noteId} awaiting missing chunks: ${result.receivedCount}/${result.expectedCount}"
                )
            }

            is ReassemblyResult.Cancelled -> {
                Log.d(TAG, "Discarded partial note ${result.noteId}")
            }

            is ReassemblyResult.Ignored -> {
                Log.w(TAG, "Ignored message: ${result.reason}")
            }
        }
    }

    private fun onNoteCompleted(completed: CompletedNoteFile) {
        noteSink.onWatchNoteCompleted(completed)
        watchTransport.sendMessage(
            OutgoingWatchMessage.Status(
                state = WatchProtocol.STATE_RECEIVED,
                text = "Saved locally"
            )
        )
    }

    companion object {
        private const val TAG = "WatchNotePipeline"
    }
}
