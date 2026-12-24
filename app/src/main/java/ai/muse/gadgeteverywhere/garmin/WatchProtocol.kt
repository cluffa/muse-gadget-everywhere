package ai.muse.gadgeteverywhere.garmin

import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.StateFlow

/**
 * Garmin Connect IQ protocol models decoupled from Garmin SDK classes.
 * All Garmin SDK types stay strictly inside [GarminWatchBridge].
 */
object WatchProtocol {
    const val WATCH_APP_UUID = "cabb0db9-6e45-4563-b929-36e03dd38112"
    const val DEFAULT_AUDIO_FORMAT = "ogg-opus-16k-mono"
    const val ACK_FINISH_SEQ = -1

    // Dictionary keys
    const val KEY_TYPE = "type"
    const val KEY_NOTE_ID = "noteId"
    const val KEY_SEQ = "seq"
    const val KEY_DATA = "data"
    const val KEY_CHUNK_COUNT = "chunkCount"
    const val KEY_DURATION_MS = "durationMs"
    const val KEY_TIMESTAMP = "timestamp"
    const val KEY_FORMAT = "format"
    const val KEY_STATE = "state"
    const val KEY_TEXT = "text"

    // Incoming message types
    const val TYPE_CHUNK = "chunk"
    const val TYPE_FINISH = "finish"
    const val TYPE_CANCEL = "cancel"

    // Outgoing message types
    const val TYPE_ACK = "ack"
    const val TYPE_STATUS = "status"
    const val TYPE_REPLY = "reply"

    // Outgoing status states
    const val STATE_RECEIVED = "received"
    const val STATE_THINKING = "thinking"
    const val STATE_WORKING = "working"
    const val STATE_FAILED = "failed"

    fun parseIncoming(raw: Map<*, *>): IncomingWatchMessage? {
        val type = raw[KEY_TYPE]?.toString()?.lowercase() ?: return null
        val noteId = raw[KEY_NOTE_ID]?.toString()?.takeIf { it.isNotBlank() } ?: return null

        return when (type) {
            TYPE_CHUNK -> {
                val seq = (raw[KEY_SEQ] as? Number)?.toInt() ?: return null
                val data = raw[KEY_DATA]?.toString() ?: return null
                if (seq < 0) return null
                IncomingWatchMessage.Chunk(
                    noteId = noteId,
                    seq = seq,
                    dataBase64 = data
                )
            }
            TYPE_FINISH -> {
                val chunkCount = (raw[KEY_CHUNK_COUNT] as? Number)?.toInt() ?: return null
                val durationMs = (raw[KEY_DURATION_MS] as? Number)?.toLong() ?: 0L
                val timestampSec = (raw[KEY_TIMESTAMP] as? Number)?.toLong()
                    ?: (System.currentTimeMillis() / 1000L)
                val format = raw[KEY_FORMAT]?.toString()?.takeIf { it.isNotBlank() }
                    ?: DEFAULT_AUDIO_FORMAT
                if (chunkCount <= 0) return null
                IncomingWatchMessage.Finish(
                    noteId = noteId,
                    chunkCount = chunkCount,
                    durationMs = durationMs.coerceAtLeast(0L),
                    timestampSec = timestampSec,
                    format = format
                )
            }
            TYPE_CANCEL -> IncomingWatchMessage.Cancel(noteId = noteId)
            else -> null
        }
    }
}

sealed interface IncomingWatchMessage {
    val noteId: String

    data class Chunk(
        override val noteId: String,
        val seq: Int,
        val dataBase64: String
    ) : IncomingWatchMessage

    data class Finish(
        override val noteId: String,
        val chunkCount: Int,
        val durationMs: Long,
        val timestampSec: Long,
        val format: String
    ) : IncomingWatchMessage

    data class Cancel(
        override val noteId: String
    ) : IncomingWatchMessage
}

sealed interface OutgoingWatchMessage {
    fun toDictionary(): Map<String, Any>

    data class Ack(
        val noteId: String,
        val seq: Int
    ) : OutgoingWatchMessage {
        override fun toDictionary(): Map<String, Any> = hashMapOf(
            WatchProtocol.KEY_TYPE to WatchProtocol.TYPE_ACK,
            WatchProtocol.KEY_NOTE_ID to noteId,
            WatchProtocol.KEY_SEQ to seq
        )
    }

    data class Status(
        val state: String,
        val text: String
    ) : OutgoingWatchMessage {
        override fun toDictionary(): Map<String, Any> = hashMapOf(
            WatchProtocol.KEY_TYPE to WatchProtocol.TYPE_STATUS,
            WatchProtocol.KEY_STATE to state,
            WatchProtocol.KEY_TEXT to text
        )
    }

    data class Reply(
        val text: String
    ) : OutgoingWatchMessage {
        override fun toDictionary(): Map<String, Any> = hashMapOf(
            WatchProtocol.KEY_TYPE to WatchProtocol.TYPE_REPLY,
            WatchProtocol.KEY_TEXT to text
        )
    }
}

sealed interface WatchConnectionState {
    data object Initializing : WatchConnectionState
    data object NoConnectedWatch : WatchConnectionState
    data class Connected(
        val deviceName: String,
        val appInstalled: Boolean
    ) : WatchConnectionState
    data object Disconnected : WatchConnectionState
    data object GcmNotInstalled : WatchConnectionState
    data object GcmUpgradeNeeded : WatchConnectionState
    data class Error(val detail: String) : WatchConnectionState
}

interface WatchTransport {
    val connectionState: StateFlow<WatchConnectionState>
    val incomingMessages: SharedFlow<IncomingWatchMessage>
    fun initialize()
    fun reconnect()
    fun sendMessage(message: OutgoingWatchMessage)
    fun shutdown()
}
