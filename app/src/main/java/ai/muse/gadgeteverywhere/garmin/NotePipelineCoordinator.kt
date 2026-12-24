package ai.muse.gadgeteverywhere.garmin

import android.util.Log
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.launch
import java.util.concurrent.ConcurrentHashMap

/**
 * Coordinates incoming Garmin watch messages -> chunk reassembly -> note sink
 * -> truthful watch status / reply.
 *
 * Incoming chunks and finishes are acknowledged immediately so Connect IQ
 * transfers are never stalled behind chat delivery; the watch receives a
 * success status only after [WatchNoteSink.onWatchNoteCompleted] reports
 * [WatchNoteDeliveryResult.Delivered], and receives a failure status otherwise.
 */
class NotePipelineCoordinator(
    private val watchTransport: WatchTransport,
    private val reassembler: NoteChunkReassembler,
    private val noteSink: WatchNoteSink,
    ioDispatcher: CoroutineDispatcher = Dispatchers.IO
) {
    private val scope = CoroutineScope(SupervisorJob() + ioDispatcher)
    private val activeDeliveryJobs = ConcurrentHashMap<String, Job>()
    private var listenerJob: Job? = null

    val activeTransfers: StateFlow<List<ActiveTransfer>> = reassembler.activeTransfers

    fun start() {
        if (listenerJob != null) return
        watchTransport.initialize()
        listenerJob = scope.launch {
            watchTransport.incomingMessages.collect { message ->
                val completed = processIncomingMessage(message)
                if (completed != null) {
                    launchDelivery(completed)
                }
            }
        }
    }

    fun stop() {
        listenerJob?.cancel()
        listenerJob = null
        activeDeliveryJobs.values.forEach { it.cancel() }
        activeDeliveryJobs.clear()
        watchTransport.shutdown()
    }

    suspend fun handleIncomingMessage(message: IncomingWatchMessage) {
        val completed = processIncomingMessage(message)
        if (completed != null) {
            deliverCompletedNote(completed)
        }
    }

    private fun processIncomingMessage(message: IncomingWatchMessage): CompletedNoteFile? {
        return when (val result = reassembler.onMessage(message)) {
            is ReassemblyResult.ChunkAccepted -> {
                watchTransport.sendMessage(
                    OutgoingWatchMessage.Ack(noteId = result.noteId, seq = result.seq)
                )
                null
            }

            is ReassemblyResult.NoteCompleted -> {
                for (seq in result.ackSeqs) {
                    watchTransport.sendMessage(
                        OutgoingWatchMessage.Ack(noteId = result.note.noteId, seq = seq)
                    )
                }
                result.note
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
                null
            }

            is ReassemblyResult.WaitingForMissingChunks -> {
                Log.d(
                    TAG,
                    "Note ${result.noteId} awaiting missing chunks: ${result.receivedCount}/${result.expectedCount}"
                )
                null
            }

            is ReassemblyResult.Cancelled -> {
                Log.d(TAG, "Discarded partial note ${result.noteId}")
                null
            }

            is ReassemblyResult.Ignored -> {
                Log.w(TAG, "Ignored message: ${result.reason}")
                null
            }
        }
    }

    private fun launchDelivery(completed: CompletedNoteFile) {
        activeDeliveryJobs.remove(completed.noteId)?.cancel()
        val job = scope.launch {
            try {
                deliverCompletedNote(completed)
            } finally {
                activeDeliveryJobs.remove(completed.noteId)
            }
        }
        activeDeliveryJobs[completed.noteId] = job
    }

    private suspend fun deliverCompletedNote(completed: CompletedNoteFile) {
        val result = try {
            noteSink.onWatchNoteCompleted(completed)
        } catch (e: CancellationException) {
            throw e
        } catch (_: Exception) {
            WatchNoteDeliveryResult.Failed(STATUS_FAILED_DEFAULT)
        }

        when (result) {
            is WatchNoteDeliveryResult.Delivered -> {
                watchTransport.sendMessage(
                    OutgoingWatchMessage.Status(
                        state = WatchProtocol.STATE_RECEIVED,
                        text = STATUS_DELIVERED
                    )
                )
                val reply = result.replyText.trim()
                if (reply.isNotEmpty()) {
                    watchTransport.sendMessage(OutgoingWatchMessage.Reply(text = reply))
                }
            }

            is WatchNoteDeliveryResult.Failed -> {
                val detail = result.reason.trim()
                    .take(MAX_STATUS_TEXT_LENGTH)
                    .ifEmpty { STATUS_FAILED_DEFAULT }
                watchTransport.sendMessage(
                    OutgoingWatchMessage.Status(
                        state = WatchProtocol.STATE_FAILED,
                        text = detail
                    )
                )
            }
        }
    }

    companion object {
        private const val TAG = "WatchNotePipeline"
        const val STATUS_DELIVERED = "Sent to Muse"
        const val STATUS_FAILED_DEFAULT = "Delivery failed"
        private const val MAX_STATUS_TEXT_LENGTH = 120
    }
}
