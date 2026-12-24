package ai.muse.gadgeteverywhere.garmin

import ai.muse.gadgeteverywhere.ChatClient
import ai.muse.gadgeteverywhere.ChatSender
import android.util.Log
import kotlinx.coroutines.CancellationException

/**
 * Outcome of delivering a completed Garmin watch voice note to Muse.
 */
sealed interface WatchNoteDeliveryResult {
    data class Delivered(val replyText: String = "") : WatchNoteDeliveryResult
    data class Failed(val reason: String) : WatchNoteDeliveryResult
}

/**
 * Destination for a fully reassembled Garmin watch voice note.
 *
 * By the time a note reaches the sink, [NoteChunkReassembler] has already
 * written the .ogg (Ogg/Opus) file under the app files dir (the notes/ subdir
 * it was constructed with), so [CompletedNoteFile.file] is the stored note on disk.
 */
interface WatchNoteSink {
    suspend fun onWatchNoteCompleted(note: CompletedNoteFile): WatchNoteDeliveryResult
}

/**
 * Seam over [ChatClient.sender] so [ChatWatchNoteSink] can be unit-tested on
 * the JVM with a fake/stub sender without Android or org.json runtime stubs.
 */
fun interface WatchChatVoiceSender {
    fun sendVoice(wav: ByteArray, waitS: Int): WatchNoteDeliveryResult
}

/**
 * Production [WatchChatVoiceSender] backed by [ChatClient.sender.sendVoice],
 * delivering WAV audio into the default (main) Muse chat session.
 */
class GadgetChatVoiceSender(
    private val chatSender: () -> ChatSender = { ChatClient.sender }
) : WatchChatVoiceSender {

    override fun sendVoice(wav: ByteArray, waitS: Int): WatchNoteDeliveryResult {
        val result = try {
            chatSender().sendVoice(wav, waitS)
        } catch (e: Exception) {
            return WatchNoteDeliveryResult.Failed(
                e.javaClass.simpleName.ifEmpty { DEFAULT_SEND_ERROR }
            )
        }
        return if (result.optBoolean("ok")) {
            WatchNoteDeliveryResult.Delivered(replyText = ChatClient.replyText(result))
        } else {
            val error = result.optString("error").trim().ifEmpty { DEFAULT_SEND_ERROR }
            WatchNoteDeliveryResult.Failed(error)
        }
    }

    private companion object {
        const val DEFAULT_SEND_ERROR = "Couldn't send the voice note"
    }
}

/**
 * Delivers each completed watch voice note into the gadget app's default (main)
 * Muse chat session via [ChatClient.sender.sendVoice].
 *
 * On successful delivery the staged file in `filesDir/notes` is deleted (handed
 * off to Muse). On any failure (missing file, audio decode error, or chat send
 * failure) the staged file is retained on disk so no note is ever lost.
 */
class ChatWatchNoteSink(
    private val audioConverter: WatchAudioConverter = AndroidWatchAudioConverter(),
    private val chatVoiceSender: WatchChatVoiceSender = GadgetChatVoiceSender(),
    private val waitSeconds: Int = DEFAULT_WAIT_SECONDS,
    private val logger: (String) -> Unit = ::safeLogInfo
) : WatchNoteSink {

    override suspend fun onWatchNoteCompleted(note: CompletedNoteFile): WatchNoteDeliveryResult {
        if (!note.file.isFile || note.file.length() <= 0L) {
            logger("Watch note ${note.noteId} missing or empty on disk")
            return WatchNoteDeliveryResult.Failed("Voice note file missing")
        }

        val wav = try {
            audioConverter.toWav(note.file)
        } catch (e: CancellationException) {
            throw e
        } catch (_: VoiceNoteTooLargeException) {
            logger(
                "Watch note ${note.noteId} exceeds 2 MiB WAV limit " +
                    "(${note.file.length()} bytes); keeping file"
            )
            return WatchNoteDeliveryResult.Failed("Voice note is too long")
        } catch (e: Exception) {
            logger(
                "Watch note ${note.noteId} decode failed (${e.javaClass.simpleName}); keeping file"
            )
            return WatchNoteDeliveryResult.Failed("Couldn't decode voice note")
        }

        if (wav.isEmpty()) {
            logger("Watch note ${note.noteId} decoded to empty audio; keeping file")
            return WatchNoteDeliveryResult.Failed("Couldn't decode voice note")
        }

        val delivery = try {
            chatVoiceSender.sendVoice(wav, waitSeconds)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            logger(
                "Watch note ${note.noteId} chat send threw ${e.javaClass.simpleName}; keeping file"
            )
            return WatchNoteDeliveryResult.Failed("Couldn't send the voice note")
        }

        return when (delivery) {
            is WatchNoteDeliveryResult.Delivered -> {
                val cleaned = note.file.delete()
                logger(
                    "Watch note ${note.noteId} delivered to Muse chat " +
                        "(${wav.size} WAV bytes, ${note.durationMs} ms, cleaned=$cleaned)"
                )
                delivery
            }

            is WatchNoteDeliveryResult.Failed -> {
                logger(
                    "Watch note ${note.noteId} delivery failed (${delivery.reason}); " +
                        "retained on disk"
                )
                delivery
            }
        }
    }

    companion object {
        private const val TAG = "WatchNoteSink"
        /** Matches [ChatClient.sendVoice]'s wait budget. */
        const val DEFAULT_WAIT_SECONDS = 120

        private fun safeLogInfo(message: String) {
            try {
                Log.i(TAG, message)
            } catch (_: RuntimeException) {
                // android.util.Log is stubbed in JVM unit tests
            }
        }
    }
}
