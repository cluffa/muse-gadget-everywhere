package ai.muse.gadgeteverywhere.garmin

import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.util.Base64

/**
 * Ported from the Muse Watch companion's NotePipelineTest.
 *
 * The three reassembler tests are unchanged. The companion's three relay
 * tests (save-only/save-transcribe modes making no network calls, the
 * send-to-Muse upload/poll/reply flow, and the TTS mute toggle) exercised
 * code that was deliberately cut in this port — there is no relay client,
 * no settings store and no speech engine here — so they are replaced by
 * coordinator tests against the [WatchNoteSink] seam.
 */
class NotePipelineTest {

    @get:Rule
    val tempFolder = TemporaryFolder()

    private val jvmBase64Codec = object : Base64Codec {
        override fun decode(input: String): ByteArray = Base64.getDecoder().decode(input.trim())
        override fun encode(input: ByteArray): String = Base64.getEncoder().encodeToString(input)
    }

    @Test
    fun reassembler_concatenatesOutOfOrderChunks_onlyAfterAllPresent() {
        val dir = tempFolder.newFolder("notes_order")
        val reassembler = NoteChunkReassembler(dir, jvmBase64Codec)
        val noteId = "note-out-of-order"
        val part0 = "OggS-part0-".toByteArray()
        val part1 = "part1-".toByteArray()
        val part2 = "part2-end".toByteArray()

        // Chunk 2 arrives first
        val r2 = reassembler.onMessage(
            IncomingWatchMessage.Chunk(noteId, 2, jvmBase64Codec.encode(part2))
        )
        assertTrue(r2 is ReassemblyResult.ChunkAccepted)
        assertEquals(2, (r2 as ReassemblyResult.ChunkAccepted).seq)

        // Chunk 0 arrives
        val r0 = reassembler.onMessage(
            IncomingWatchMessage.Chunk(noteId, 0, jvmBase64Codec.encode(part0))
        )
        assertTrue(r0 is ReassemblyResult.ChunkAccepted)

        // Finish arrives while chunk 1 is still missing -> MUST NOT finalize yet
        val rFinish = reassembler.onMessage(
            IncomingWatchMessage.Finish(
                noteId = noteId,
                chunkCount = 3,
                durationMs = 4200,
                timestampSec = 1700000000L,
                format = "ogg-opus-16k-mono"
            )
        )
        assertTrue(rFinish is ReassemblyResult.WaitingForMissingChunks)
        assertFalse(dir.resolve("$noteId.ogg").exists())

        // Missing chunk 1 arrives -> MUST finalize and ack both 1 and -1
        val r1 = reassembler.onMessage(
            IncomingWatchMessage.Chunk(noteId, 1, jvmBase64Codec.encode(part1))
        )
        assertTrue(r1 is ReassemblyResult.NoteCompleted)
        val completed = r1 as ReassemblyResult.NoteCompleted
        assertEquals(listOf(1, -1), completed.ackSeqs)
        assertTrue(completed.note.file.exists())
        assertEquals("$noteId.ogg", completed.note.file.name)
        assertArrayEquals(part0 + part1 + part2, completed.note.file.readBytes())
        assertTrue(reassembler.activeTransfers.value.isEmpty())
    }

    @Test
    fun reassembler_duplicateFinishAfterCompletion_reAcksWithoutPhantomTransfer() {
        val dir = tempFolder.newFolder("notes_dup_finish")
        val reassembler = NoteChunkReassembler(dir, jvmBase64Codec)
        val noteId = "note-dup-finish"
        val finish = IncomingWatchMessage.Finish(
            noteId = noteId,
            chunkCount = 1,
            durationMs = 1000,
            timestampSec = 1700000000L,
            format = "ogg-opus-16k-mono"
        )

        reassembler.onMessage(
            IncomingWatchMessage.Chunk(noteId, 0, jvmBase64Codec.encode("abc".toByteArray()))
        )
        val completed = reassembler.onMessage(finish)
        assertTrue(completed is ReassemblyResult.NoteCompleted)
        assertTrue(reassembler.activeTransfers.value.isEmpty())

        // The watch retransmits finish until it sees the finish ack; a delayed
        // ack means a duplicate finish lands AFTER completion. It must be
        // treated as already-completed (coordinator re-acks -1) and must NOT
        // open a phantom transfer stuck at 0/1 chunks.
        val dup = reassembler.onMessage(finish)
        assertTrue(dup is ReassemblyResult.AlreadyCompleted)
        assertTrue(reassembler.activeTransfers.value.isEmpty())

        // A retransmitted chunk for the completed note is re-acked, not stored.
        val dupChunk = reassembler.onMessage(
            IncomingWatchMessage.Chunk(noteId, 0, jvmBase64Codec.encode("abc".toByteArray()))
        )
        assertTrue(dupChunk is ReassemblyResult.ChunkAccepted)
        assertTrue(reassembler.activeTransfers.value.isEmpty())

        // A late cancel for the completed note is ignored, not a cancellation.
        val lateCancel = reassembler.onMessage(IncomingWatchMessage.Cancel(noteId))
        assertTrue(lateCancel is ReassemblyResult.Ignored)
    }

    @Test
    fun reassembler_cancelDiscardsPartialChunks() {
        val dir = tempFolder.newFolder("notes_cancel")
        val reassembler = NoteChunkReassembler(dir, jvmBase64Codec)
        val noteId = "note-cancel"

        reassembler.onMessage(
            IncomingWatchMessage.Chunk(noteId, 0, jvmBase64Codec.encode("abc".toByteArray()))
        )
        assertEquals(1, reassembler.activeTransfers.value.size)

        val cancelled = reassembler.onMessage(IncomingWatchMessage.Cancel(noteId))
        assertTrue(cancelled is ReassemblyResult.Cancelled)
        assertTrue(reassembler.activeTransfers.value.isEmpty())

        // Finish after cancel should not find discarded chunk 0
        val finish = reassembler.onMessage(
            IncomingWatchMessage.Finish(noteId, 1, 1000, 1700000000L, "ogg-opus-16k-mono")
        )
        assertTrue(finish is ReassemblyResult.WaitingForMissingChunks)
        assertEquals(0, (finish as ReassemblyResult.WaitingForMissingChunks).receivedCount)
    }

    @Test
    fun coordinator_completedNote_acksWatchAndHandsFileToSink() = runBlocking {
        val dir = tempFolder.newFolder("notes_coordinator")
        val transport = FakeWatchTransport()
        val sink = RecordingWatchNoteSink(
            resultFactory = { WatchNoteDeliveryResult.Delivered(replyText = "Got it") }
        )
        val coordinator = NotePipelineCoordinator(
            watchTransport = transport,
            reassembler = NoteChunkReassembler(dir, jvmBase64Codec),
            noteSink = sink
        )

        val noteId = "note-coordinator-1"
        val rawBytes = "ogg-opus-bytes".toByteArray()
        coordinator.handleIncomingMessage(
            IncomingWatchMessage.Chunk(noteId, 0, jvmBase64Codec.encode(rawBytes))
        )
        coordinator.handleIncomingMessage(
            IncomingWatchMessage.Finish(noteId, 1, 2400, 1700000100L, "ogg-opus-16k-mono")
        )

        // Watch got the chunk ack, the finish ack (-1), the delivered status, and Muse's reply.
        assertTrue(transport.sentMessages.contains(OutgoingWatchMessage.Ack(noteId, 0)))
        assertTrue(transport.sentMessages.contains(OutgoingWatchMessage.Ack(noteId, -1)))
        assertTrue(
            transport.sentMessages.contains(
                OutgoingWatchMessage.Status(
                    WatchProtocol.STATE_RECEIVED,
                    NotePipelineCoordinator.STATUS_DELIVERED
                )
            )
        )
        assertTrue(transport.sentMessages.contains(OutgoingWatchMessage.Reply("Got it")))

        // The sink received exactly the reassembled file, already on disk.
        assertEquals(1, sink.notes.size)
        val delivered = sink.notes.single()
        assertEquals(noteId, delivered.noteId)
        assertEquals(2400L, delivered.durationMs)
        assertEquals(1700000100L, delivered.timestampSec)
        assertEquals("ogg-opus-16k-mono", delivered.format)
        assertTrue(delivered.file.exists())
        assertArrayEquals(rawBytes, delivered.file.readBytes())
    }

    @Test
    fun coordinator_deliveredWithoutReply_sendsStatusOnly() = runBlocking {
        val dir = tempFolder.newFolder("notes_coordinator_no_reply")
        val transport = FakeWatchTransport()
        val sink = RecordingWatchNoteSink(
            resultFactory = { WatchNoteDeliveryResult.Delivered(replyText = "") }
        )
        val coordinator = NotePipelineCoordinator(
            watchTransport = transport,
            reassembler = NoteChunkReassembler(dir, jvmBase64Codec),
            noteSink = sink
        )

        val noteId = "note-no-reply"
        coordinator.handleIncomingMessage(
            IncomingWatchMessage.Chunk(noteId, 0, jvmBase64Codec.encode("abc".toByteArray()))
        )
        coordinator.handleIncomingMessage(
            IncomingWatchMessage.Finish(noteId, 1, 1000, 1700000000L, "ogg-opus-16k-mono")
        )

        assertTrue(
            transport.sentMessages.contains(
                OutgoingWatchMessage.Status(
                    WatchProtocol.STATE_RECEIVED,
                    NotePipelineCoordinator.STATUS_DELIVERED
                )
            )
        )
        assertTrue(transport.sentMessages.none { it is OutgoingWatchMessage.Reply })
    }

    @Test
    fun coordinator_failedDelivery_reportsFailureStatusAndNotSuccess() = runBlocking {
        val dir = tempFolder.newFolder("notes_coordinator_fail")
        val transport = FakeWatchTransport()
        val sink = RecordingWatchNoteSink(
            resultFactory = { WatchNoteDeliveryResult.Failed("Not connected to Muse") }
        )
        val coordinator = NotePipelineCoordinator(
            watchTransport = transport,
            reassembler = NoteChunkReassembler(dir, jvmBase64Codec),
            noteSink = sink
        )

        val noteId = "note-coordinator-fail"
        coordinator.handleIncomingMessage(
            IncomingWatchMessage.Chunk(noteId, 0, jvmBase64Codec.encode("abc".toByteArray()))
        )
        coordinator.handleIncomingMessage(
            IncomingWatchMessage.Finish(noteId, 1, 1500, 1700000200L, "ogg-opus-16k-mono")
        )

        assertTrue(transport.sentMessages.contains(OutgoingWatchMessage.Ack(noteId, 0)))
        assertTrue(transport.sentMessages.contains(OutgoingWatchMessage.Ack(noteId, -1)))
        assertTrue(
            transport.sentMessages.contains(
                OutgoingWatchMessage.Status(WatchProtocol.STATE_FAILED, "Not connected to Muse")
            )
        )
        assertTrue(
            transport.sentMessages.none {
                it is OutgoingWatchMessage.Status && it.state == WatchProtocol.STATE_RECEIVED
            }
        )
        assertTrue(sink.notes.single().file.exists())
    }

    @Test
    fun coordinator_duplicateFinish_reAcksWithoutSecondSinkDelivery() = runBlocking {
        val dir = tempFolder.newFolder("notes_coordinator_dup")
        val transport = FakeWatchTransport()
        val sink = RecordingWatchNoteSink()
        val coordinator = NotePipelineCoordinator(
            watchTransport = transport,
            reassembler = NoteChunkReassembler(dir, jvmBase64Codec),
            noteSink = sink
        )

        val noteId = "note-coordinator-dup"
        val finish = IncomingWatchMessage.Finish(
            noteId, 1, 1000, 1700000000L, "ogg-opus-16k-mono"
        )
        coordinator.handleIncomingMessage(
            IncomingWatchMessage.Chunk(noteId, 0, jvmBase64Codec.encode("abc".toByteArray()))
        )
        coordinator.handleIncomingMessage(finish)
        assertEquals(1, sink.notes.size)
        val acksAfterCompletion = transport.sentMessages.count {
            it == OutgoingWatchMessage.Ack(noteId, WatchProtocol.ACK_FINISH_SEQ)
        }
        assertEquals(1, acksAfterCompletion)

        // Duplicate finish: the coordinator re-sends the finish ack and the
        // sink is NOT handed the note a second time.
        coordinator.handleIncomingMessage(finish)
        assertEquals(1, sink.notes.size)
        val acksAfterDuplicate = transport.sentMessages.count {
            it == OutgoingWatchMessage.Ack(noteId, WatchProtocol.ACK_FINISH_SEQ)
        }
        assertEquals(2, acksAfterDuplicate)
    }

    private class FakeWatchTransport : WatchTransport {
        override val connectionState: StateFlow<WatchConnectionState> =
            MutableStateFlow(WatchConnectionState.Connected("Fenix", true))
        override val incomingMessages: SharedFlow<IncomingWatchMessage> = MutableSharedFlow()
        val sentMessages = mutableListOf<OutgoingWatchMessage>()

        override fun initialize() = Unit
        override fun reconnect() = Unit
        override fun sendMessage(message: OutgoingWatchMessage) {
            sentMessages.add(message)
        }
        override fun shutdown() = Unit
    }

    private class RecordingWatchNoteSink(
        private val resultFactory: (CompletedNoteFile) -> WatchNoteDeliveryResult = {
            WatchNoteDeliveryResult.Delivered()
        }
    ) : WatchNoteSink {
        val notes = mutableListOf<CompletedNoteFile>()

        override suspend fun onWatchNoteCompleted(note: CompletedNoteFile): WatchNoteDeliveryResult {
            notes.add(note)
            return resultFactory(note)
        }
    }
}
