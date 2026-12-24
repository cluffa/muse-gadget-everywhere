package ai.muse.gadgeteverywhere.garmin

import ai.muse.gadgeteverywhere.Wav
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
import java.io.File
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.util.Base64

class ChatWatchNoteSinkTest {

    @get:Rule
    val tempFolder = TemporaryFolder()

    private val jvmBase64Codec = object : Base64Codec {
        override fun decode(input: String): ByteArray = Base64.getDecoder().decode(input.trim())
        override fun encode(input: ByteArray): String = Base64.getEncoder().encodeToString(input)
    }

    private fun sampleWav(): ByteArray = Wav.encode(ByteArray(320), 16_000)

    private fun makeNote(name: String, content: ByteArray = "OggS-fake-opus".toByteArray()): CompletedNoteFile {
        val file = File(tempFolder.root, "$name.ogg").apply { writeBytes(content) }
        return CompletedNoteFile(
            noteId = name,
            file = file,
            durationMs = 2500L,
            timestampSec = 1_700_000_000L,
            format = WatchProtocol.DEFAULT_AUDIO_FORMAT
        )
    }

    @Test
    fun delivered_handsOffWavAndDeletesStagedFile() = runBlocking {
        val note = makeNote("note-ok")
        val wavBytes = sampleWav()
        val sent = mutableListOf<Pair<ByteArray, Int>>()

        val sink = ChatWatchNoteSink(
            audioConverter = { wavBytes },
            chatVoiceSender = { wav, waitS ->
                sent.add(wav to waitS)
                WatchNoteDeliveryResult.Delivered(replyText = "Added to your list.")
            },
            waitSeconds = 90,
            logger = {}
        )

        val result = sink.onWatchNoteCompleted(note)

        assertEquals(WatchNoteDeliveryResult.Delivered("Added to your list."), result)
        assertEquals(1, sent.size)
        assertArrayEquals(wavBytes, sent.single().first)
        assertEquals(90, sent.single().second)
        assertFalse("Delivered staged file should be removed after hand-off", note.file.exists())
    }

    @Test
    fun deliveredWithoutReply_stillHandsOffAndDeletesFile() = runBlocking {
        val note = makeNote("note-ok-empty-reply")
        val sink = ChatWatchNoteSink(
            audioConverter = { sampleWav() },
            chatVoiceSender = { _, _ -> WatchNoteDeliveryResult.Delivered(replyText = "") },
            logger = {}
        )

        val result = sink.onWatchNoteCompleted(note)

        assertEquals(WatchNoteDeliveryResult.Delivered(""), result)
        assertFalse(note.file.exists())
    }

    @Test
    fun chatSenderFailure_retainsFileOnDiskAndReturnsFailure() = runBlocking {
        val raw = "OggS-precious-note".toByteArray()
        val note = makeNote("note-fail", raw)
        val sink = ChatWatchNoteSink(
            audioConverter = { sampleWav() },
            chatVoiceSender = { _, _ -> WatchNoteDeliveryResult.Failed("Not connected to Muse") },
            logger = {}
        )

        val result = sink.onWatchNoteCompleted(note)

        assertEquals(WatchNoteDeliveryResult.Failed("Not connected to Muse"), result)
        assertTrue("Failed delivery MUST keep the file on disk", note.file.exists())
        assertArrayEquals(raw, note.file.readBytes())
    }

    @Test
    fun chatSenderThrows_retainsFileOnDiskAndReturnsFailure() = runBlocking {
        val raw = "OggS-exception-note".toByteArray()
        val note = makeNote("note-throw", raw)
        val sink = ChatWatchNoteSink(
            audioConverter = { sampleWav() },
            chatVoiceSender = { _, _ -> throw IllegalStateException("transport down") },
            logger = {}
        )

        val result = sink.onWatchNoteCompleted(note)

        assertTrue(result is WatchNoteDeliveryResult.Failed)
        assertTrue("Exception during send MUST keep the file on disk", note.file.exists())
        assertArrayEquals(raw, note.file.readBytes())
    }

    @Test
    fun decodeFailure_retainsFileWithoutCallingChatSender() = runBlocking {
        val raw = "corrupt-ogg".toByteArray()
        val note = makeNote("note-corrupt", raw)
        var senderCalled = false
        val sink = ChatWatchNoteSink(
            audioConverter = { throw IllegalArgumentException("bad stream") },
            chatVoiceSender = { _, _ ->
                senderCalled = true
                WatchNoteDeliveryResult.Delivered()
            },
            logger = {}
        )

        val result = sink.onWatchNoteCompleted(note)

        assertEquals(WatchNoteDeliveryResult.Failed("Couldn't decode voice note"), result)
        assertFalse(senderCalled)
        assertTrue(note.file.exists())
        assertArrayEquals(raw, note.file.readBytes())
    }

    @Test
    fun tooLargeAudio_retainsFileWithClearReason() = runBlocking {
        val raw = "long-ogg".toByteArray()
        val note = makeNote("note-long", raw)
        var senderCalled = false
        val sink = ChatWatchNoteSink(
            audioConverter = { throw VoiceNoteTooLargeException("over 2 MiB") },
            chatVoiceSender = { _, _ ->
                senderCalled = true
                WatchNoteDeliveryResult.Delivered()
            },
            logger = {}
        )

        val result = sink.onWatchNoteCompleted(note)

        assertEquals(WatchNoteDeliveryResult.Failed("Voice note is too long"), result)
        assertFalse(senderCalled)
        assertTrue(note.file.exists())
    }

    @Test
    fun missingFile_failsWithoutCallingConverterOrSender() = runBlocking {
        val missing = File(tempFolder.root, "does-not-exist.ogg")
        val note = CompletedNoteFile(
            noteId = "missing",
            file = missing,
            durationMs = 1000L,
            timestampSec = 1_700_000_000L,
            format = WatchProtocol.DEFAULT_AUDIO_FORMAT
        )
        var converterCalled = false
        var senderCalled = false
        val sink = ChatWatchNoteSink(
            audioConverter = {
                converterCalled = true
                sampleWav()
            },
            chatVoiceSender = { _, _ ->
                senderCalled = true
                WatchNoteDeliveryResult.Delivered()
            },
            logger = {}
        )

        val result = sink.onWatchNoteCompleted(note)

        assertEquals(WatchNoteDeliveryResult.Failed("Voice note file missing"), result)
        assertFalse(converterCalled)
        assertFalse(senderCalled)
    }

    @Test
    fun pipelineWithChatSink_delivered_reportsSuccessOnlyAfterDeliveryAndHandsOffFile() = runBlocking {
        val dir = tempFolder.newFolder("pipeline_delivered")
        val transport = FakeWatchTransport()
        val expectedWav = sampleWav()
        var statusSentBeforeChatDelivery = true

        val sink = ChatWatchNoteSink(
            audioConverter = { expectedWav },
            chatVoiceSender = { wav, _ ->
                assertArrayEquals(expectedWav, wav)
                // Truthful status check: watch must NOT have received any status yet.
                statusSentBeforeChatDelivery =
                    transport.sentMessages.any { it is OutgoingWatchMessage.Status }
                WatchNoteDeliveryResult.Delivered(replyText = "Pong")
            },
            logger = {}
        )
        val coordinator = NotePipelineCoordinator(
            watchTransport = transport,
            reassembler = NoteChunkReassembler(dir, jvmBase64Codec),
            noteSink = sink
        )

        val noteId = "watch-e2e-ok"
        coordinator.handleIncomingMessage(
            IncomingWatchMessage.Chunk(noteId, 0, jvmBase64Codec.encode("OggS-audio".toByteArray()))
        )
        coordinator.handleIncomingMessage(
            IncomingWatchMessage.Finish(noteId, 1, 2000L, 1_700_000_300L, "ogg-opus-16k-mono")
        )

        assertFalse(
            "Watch must not receive a status before chat delivery completes",
            statusSentBeforeChatDelivery
        )
        assertEquals(
            listOf(
                OutgoingWatchMessage.Ack(noteId, 0),
                OutgoingWatchMessage.Ack(noteId, WatchProtocol.ACK_FINISH_SEQ),
                OutgoingWatchMessage.Status(
                    WatchProtocol.STATE_RECEIVED,
                    NotePipelineCoordinator.STATUS_DELIVERED
                ),
                OutgoingWatchMessage.Reply("Pong")
            ),
            transport.sentMessages
        )
        assertFalse(dir.resolve("$noteId.ogg").exists())
    }

    @Test
    fun pipelineWithChatSink_failed_retainsFileAndReportsFailureStatus() = runBlocking {
        val dir = tempFolder.newFolder("pipeline_failed")
        val transport = FakeWatchTransport()
        val rawBytes = "OggS-keep-me".toByteArray()

        val sink = ChatWatchNoteSink(
            audioConverter = { sampleWav() },
            chatVoiceSender = { _, _ -> WatchNoteDeliveryResult.Failed("Not connected to Muse") },
            logger = {}
        )
        val coordinator = NotePipelineCoordinator(
            watchTransport = transport,
            reassembler = NoteChunkReassembler(dir, jvmBase64Codec),
            noteSink = sink
        )

        val noteId = "watch-e2e-fail"
        coordinator.handleIncomingMessage(
            IncomingWatchMessage.Chunk(noteId, 0, jvmBase64Codec.encode(rawBytes))
        )
        coordinator.handleIncomingMessage(
            IncomingWatchMessage.Finish(noteId, 1, 2000L, 1_700_000_400L, "ogg-opus-16k-mono")
        )

        assertEquals(
            listOf(
                OutgoingWatchMessage.Ack(noteId, 0),
                OutgoingWatchMessage.Ack(noteId, WatchProtocol.ACK_FINISH_SEQ),
                OutgoingWatchMessage.Status(WatchProtocol.STATE_FAILED, "Not connected to Muse")
            ),
            transport.sentMessages
        )
        val saved = dir.resolve("$noteId.ogg")
        assertTrue("Undelivered watch note must stay on disk", saved.exists())
        assertArrayEquals(rawBytes, saved.readBytes())
    }

    @Test
    fun wavPassThrough_returnsExistingWavUnchanged() {
        val wav = sampleWav()
        val file = File(tempFolder.root, "already.wav").apply { writeBytes(wav) }

        val out = AndroidWatchAudioConverter().toWav(file)

        assertArrayEquals(wav, out)
    }

    @Test
    fun pcmToWav_downsamples48kMonoTo16kMono() {
        // 48,000 samples (1 second at 48 kHz) -> 16,000 samples at 16 kHz
        val pcm48k = shortsToLe(ShortArray(48_000) { 1000 })

        val wav = AndroidWatchAudioConverter.pcmToWav(
            pcmBytes = pcm48k,
            sampleRate = 48_000,
            channelCount = 1
        )

        val (rate, decoded) = Wav.read(wav)
        assertEquals(16_000, rate)
        assertEquals(16_000, decoded.size)
        assertEquals(1000.toShort(), decoded[100])
    }

    @Test
    fun pcmToWav_downmixesStereoToMono() {
        val pcmStereo = shortsToLe(shortArrayOf(100, 300, -100, -300))

        val wav = AndroidWatchAudioConverter.pcmToWav(
            pcmBytes = pcmStereo,
            sampleRate = 16_000,
            channelCount = 2
        )

        val (rate, decoded) = Wav.read(wav)
        assertEquals(16_000, rate)
        assertArrayEquals(shortArrayOf(200, -200), decoded)
    }

    @Test
    fun pcmToWav_convertsFloatPcm() {
        val buf = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN)
            .putFloat(0.5f)
            .putFloat(-1.0f)
            .array()

        val wav = AndroidWatchAudioConverter.pcmToWav(
            pcmBytes = buf,
            sampleRate = 16_000,
            channelCount = 1,
            isFloat = true
        )

        val (rate, decoded) = Wav.read(wav)
        assertEquals(16_000, rate)
        assertEquals(2, decoded.size)
        assertTrue(decoded[0] in 16380..16390)
        assertEquals((-32767).toShort(), decoded[1])
    }

    @Test
    fun pcmToWav_fallsBackTo8kForLongRecordingUnder2MiB() {
        // 80 seconds at 16 kHz = 1,280,000 samples (> 2 MiB at 16 kHz, fits at 8 kHz)
        val pcm = ByteArray(1_280_000 * 2)

        val wav = AndroidWatchAudioConverter.pcmToWav(
            pcmBytes = pcm,
            sampleRate = 16_000,
            channelCount = 1
        )

        assertTrue(wav.size <= AndroidWatchAudioConverter.MAX_VOICE_BYTES)
        val (rate, decoded) = Wav.read(wav)
        assertEquals(8_000, rate)
        assertEquals(640_000, decoded.size)
    }

    @Test(expected = VoiceNoteTooLargeException::class)
    fun pcmToWav_rejectsRecordingExceeding2MiBEvenAt8k() {
        // 140 seconds at 16 kHz -> 1,120,000 samples even at 8 kHz (> 2 MiB)
        val pcm = ByteArray(140 * 16_000 * 2)
        AndroidWatchAudioConverter.pcmToWav(
            pcmBytes = pcm,
            sampleRate = 16_000,
            channelCount = 1
        )
    }

    private fun shortsToLe(samples: ShortArray): ByteArray {
        val buf = ByteBuffer.allocate(samples.size * 2).order(ByteOrder.LITTLE_ENDIAN)
        for (s in samples) buf.putShort(s)
        return buf.array()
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
}
