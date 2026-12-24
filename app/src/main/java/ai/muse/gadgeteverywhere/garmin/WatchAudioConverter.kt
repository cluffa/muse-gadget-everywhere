package ai.muse.gadgeteverywhere.garmin

import ai.muse.gadgeteverywhere.Resample
import ai.muse.gadgeteverywhere.VoiceNoteRecorder
import ai.muse.gadgeteverywhere.Wav
import android.media.AudioFormat
import android.media.MediaCodec
import android.media.MediaExtractor
import android.media.MediaFormat
import java.io.ByteArrayOutputStream
import java.io.File
import java.io.FileInputStream
import java.nio.ByteBuffer
import java.nio.ByteOrder
import kotlin.math.roundToInt

/**
 * Converts a completed Garmin watch audio file (Ogg/Opus .ogg/.oga) into
 * PCM16LE mono WAV bytes suitable for [ai.muse.gadgeteverywhere.ChatSender.sendVoice].
 */
fun interface WatchAudioConverter {
    fun toWav(file: File): ByteArray
}

/** Thrown when a decoded watch voice note cannot fit within Muse's 2 MiB WAV limit. */
class VoiceNoteTooLargeException(message: String) : IllegalArgumentException(message)

/**
 * Decodes watch Ogg/Opus recordings to 16 kHz mono PCM16 WAV using Android's
 * [MediaExtractor] and [MediaCodec] (falling back to 8 kHz if a long recording
 * would otherwise exceed the 2 MiB voice-note limit).
 */
class AndroidWatchAudioConverter : WatchAudioConverter {

    override fun toWav(file: File): ByteArray {
        require(file.isFile && file.length() > 0L) { "Watch voice note file is missing or empty" }

        if (hasWavHeader(file)) {
            if (file.length() > MAX_VOICE_BYTES) {
                throw VoiceNoteTooLargeException("Voice note exceeds 2 MiB WAV limit")
            }
            return file.readBytes()
        }

        val extractor = MediaExtractor()
        var codec: MediaCodec? = null
        try {
            extractor.setDataSource(file.absolutePath)

            var audioTrackIndex = -1
            var inputFormat: MediaFormat? = null
            var mime: String? = null
            for (i in 0 until extractor.trackCount) {
                val format = extractor.getTrackFormat(i)
                val trackMime = format.getString(MediaFormat.KEY_MIME)
                if (trackMime != null && trackMime.startsWith("audio/")) {
                    audioTrackIndex = i
                    inputFormat = format
                    mime = trackMime
                    break
                }
            }

            if (audioTrackIndex < 0 || inputFormat == null || mime == null) {
                throw IllegalArgumentException("No audio track found in watch note")
            }

            extractor.selectTrack(audioTrackIndex)

            var sampleRate = inputFormat.integerOrDefault(
                MediaFormat.KEY_SAMPLE_RATE,
                TARGET_SAMPLE_RATE
            )
            var channelCount = inputFormat.integerOrDefault(MediaFormat.KEY_CHANNEL_COUNT, 1)
            var isFloat = inputFormat.integerOrDefault(
                MediaFormat.KEY_PCM_ENCODING,
                AudioFormat.ENCODING_PCM_16BIT
            ) == AudioFormat.ENCODING_PCM_FLOAT

            val decoder = MediaCodec.createDecoderByType(mime)
            codec = decoder
            decoder.configure(inputFormat, null, null, 0)
            decoder.start()

            val pcmOut = ByteArrayOutputStream()
            val bufferInfo = MediaCodec.BufferInfo()
            var inputEos = false
            var outputEos = false
            var stalledAfterEos = 0

            while (!outputEos) {
                if (!inputEos) {
                    val inputIndex = decoder.dequeueInputBuffer(DECODE_TIMEOUT_US)
                    if (inputIndex >= 0) {
                        val inputBuffer = decoder.getInputBuffer(inputIndex)
                            ?: throw IllegalStateException("Decoder returned null input buffer")
                        val sampleSize = extractor.readSampleData(inputBuffer, 0)
                        if (sampleSize < 0) {
                            decoder.queueInputBuffer(
                                inputIndex,
                                0,
                                0,
                                0L,
                                MediaCodec.BUFFER_FLAG_END_OF_STREAM
                            )
                            inputEos = true
                        } else {
                            val ptsUs = extractor.sampleTime.coerceAtLeast(0L)
                            decoder.queueInputBuffer(inputIndex, 0, sampleSize, ptsUs, 0)
                            extractor.advance()
                        }
                    }
                }

                when (val outputIndex = decoder.dequeueOutputBuffer(bufferInfo, DECODE_TIMEOUT_US)) {
                    MediaCodec.INFO_OUTPUT_FORMAT_CHANGED -> {
                        stalledAfterEos = 0
                        val outFormat = decoder.outputFormat
                        sampleRate = outFormat.integerOrDefault(
                            MediaFormat.KEY_SAMPLE_RATE,
                            sampleRate
                        )
                        channelCount = outFormat.integerOrDefault(
                            MediaFormat.KEY_CHANNEL_COUNT,
                            channelCount
                        )
                        isFloat = outFormat.integerOrDefault(
                            MediaFormat.KEY_PCM_ENCODING,
                            AudioFormat.ENCODING_PCM_16BIT
                        ) == AudioFormat.ENCODING_PCM_FLOAT
                    }

                    MediaCodec.INFO_TRY_AGAIN_LATER -> {
                        if (inputEos) {
                            stalledAfterEos++
                            if (stalledAfterEos >= MAX_STALLED_EOS_ITERATIONS) {
                                throw IllegalStateException("Timed out waiting for decoder EOS")
                            }
                        }
                    }

                    else -> if (outputIndex >= 0) {
                        stalledAfterEos = 0
                        if (bufferInfo.size > 0) {
                            val outBuffer = decoder.getOutputBuffer(outputIndex)
                                ?: throw IllegalStateException("Decoder returned null output buffer")
                            if (pcmOut.size() + bufferInfo.size > MAX_DECODED_PCM_BYTES) {
                                throw VoiceNoteTooLargeException("Decoded watch note is too large")
                            }
                            outBuffer.position(bufferInfo.offset)
                            outBuffer.limit(bufferInfo.offset + bufferInfo.size)
                            val chunk = ByteArray(bufferInfo.size)
                            outBuffer.get(chunk)
                            pcmOut.write(chunk)
                        }
                        decoder.releaseOutputBuffer(outputIndex, false)
                        if ((bufferInfo.flags and MediaCodec.BUFFER_FLAG_END_OF_STREAM) != 0) {
                            outputEos = true
                        }
                    }
                }
            }

            return pcmToWav(
                pcmBytes = pcmOut.toByteArray(),
                sampleRate = sampleRate,
                channelCount = channelCount,
                isFloat = isFloat
            )
        } finally {
            try {
                codec?.stop()
            } catch (_: Exception) {
            }
            try {
                codec?.release()
            } catch (_: Exception) {
            }
            try {
                extractor.release()
            } catch (_: Exception) {
            }
        }
    }

    private fun MediaFormat.integerOrDefault(key: String, default: Int): Int =
        if (containsKey(key)) getInteger(key) else default

    companion object {
        /** Matches upstream musegadget.link_client.MAX_VOICE_BYTES (2 MiB). */
        const val MAX_VOICE_BYTES = 2 * 1024 * 1024
        const val WAV_HEADER_BYTES = 44
        const val MAX_WAV_SAMPLES = (MAX_VOICE_BYTES - WAV_HEADER_BYTES) / 2
        const val TARGET_SAMPLE_RATE = VoiceNoteRecorder.RATE
        const val FALLBACK_SAMPLE_RATE = 8_000
        private const val MAX_DECODED_PCM_BYTES = 32 * 1024 * 1024
        private const val DECODE_TIMEOUT_US = 10_000L
        private const val MAX_STALLED_EOS_ITERATIONS = 500

        internal fun isWavHeader(bytes: ByteArray): Boolean =
            bytes.size >= 12 &&
                bytes[0] == 'R'.code.toByte() &&
                bytes[1] == 'I'.code.toByte() &&
                bytes[2] == 'F'.code.toByte() &&
                bytes[3] == 'F'.code.toByte() &&
                bytes[8] == 'W'.code.toByte() &&
                bytes[9] == 'A'.code.toByte() &&
                bytes[10] == 'V'.code.toByte() &&
                bytes[11] == 'E'.code.toByte()

        private fun hasWavHeader(file: File): Boolean {
            if (file.length() < 12L) return false
            val header = ByteArray(12)
            FileInputStream(file).use { input ->
                var read = 0
                while (read < header.size) {
                    val n = input.read(header, read, header.size - read)
                    if (n < 0) return false
                    read += n
                }
            }
            return isWavHeader(header)
        }

        /**
         * Pure-Kotlin PCM-to-WAV packaging: downmixes multi-channel PCM to mono,
         * resamples (e.g. Opus's 48 kHz decoder output -> 16 kHz mono, or 8 kHz
         * for recordings longer than ~65 s), enforces the 2 MiB voice-note limit,
         * and wraps in a standard 44-byte WAV header via [Wav.encode].
         */
        internal fun pcmToWav(
            pcmBytes: ByteArray,
            sampleRate: Int,
            channelCount: Int,
            isFloat: Boolean = false
        ): ByteArray {
            require(sampleRate > 0) { "Invalid sample rate: $sampleRate" }
            require(channelCount >= 1) { "Invalid channel count: $channelCount" }
            require(pcmBytes.isNotEmpty()) { "Decoded watch note has no audio" }

            val mono = decodeMonoSamples(pcmBytes, channelCount, isFloat)
            require(mono.isNotEmpty()) { "Decoded watch note has no complete audio frames" }

            val (resampled, finalRate) = fitSampleRate(mono, sampleRate)
            val wav = Wav.encode(shortsToLittleEndianBytes(resampled), finalRate)
            if (wav.size > MAX_VOICE_BYTES) {
                throw VoiceNoteTooLargeException("Voice note exceeds 2 MiB WAV limit")
            }
            return wav
        }

        private fun decodeMonoSamples(
            pcmBytes: ByteArray,
            channelCount: Int,
            isFloat: Boolean
        ): ShortArray {
            val bytesPerSample = if (isFloat) 4 else 2
            val frameBytes = bytesPerSample * channelCount
            val frameCount = pcmBytes.size / frameBytes
            val buf = ByteBuffer.wrap(pcmBytes).order(ByteOrder.LITTLE_ENDIAN)

            return ShortArray(frameCount) { frame ->
                val base = frame * frameBytes
                if (channelCount == 1) {
                    if (isFloat) floatToShort(buf.getFloat(base)) else buf.getShort(base)
                } else {
                    var sum = 0.0
                    for (ch in 0 until channelCount) {
                        val at = base + ch * bytesPerSample
                        sum += if (isFloat) {
                            floatToShort(buf.getFloat(at)).toDouble()
                        } else {
                            buf.getShort(at).toDouble()
                        }
                    }
                    (sum / channelCount).roundToInt().coerceIn(-32768, 32767).toShort()
                }
            }
        }

        private fun floatToShort(value: Float): Short {
            val clamped = if (value.isFinite()) value.coerceIn(-1f, 1f) else 0f
            return (clamped * 32767f).roundToInt().coerceIn(-32768, 32767).toShort()
        }

        private fun fitSampleRate(mono: ShortArray, inputRate: Int): Pair<ShortArray, Int> {
            val preferredRate = if (inputRate in 1..TARGET_SAMPLE_RATE) inputRate else TARGET_SAMPLE_RATE
            val preferredCount = resampledLength(mono.size, inputRate, preferredRate)
            if (preferredCount <= MAX_WAV_SAMPLES) {
                val samples = if (inputRate == preferredRate) {
                    mono
                } else {
                    Resample.linear(mono, inputRate, preferredRate)
                }
                return samples to preferredRate
            }

            val fallbackCount = resampledLength(mono.size, inputRate, FALLBACK_SAMPLE_RATE)
            if (fallbackCount <= MAX_WAV_SAMPLES) {
                val samples = if (inputRate == FALLBACK_SAMPLE_RATE) {
                    mono
                } else {
                    Resample.linear(mono, inputRate, FALLBACK_SAMPLE_RATE)
                }
                return samples to FALLBACK_SAMPLE_RATE
            }

            throw VoiceNoteTooLargeException("Voice note exceeds 2 MiB WAV limit")
        }

        private fun resampledLength(inputLength: Int, fromRate: Int, toRate: Int): Long =
            if (fromRate == toRate) inputLength.toLong() else inputLength.toLong() * toRate / fromRate

        private fun shortsToLittleEndianBytes(samples: ShortArray): ByteArray {
            val out = ByteArray(samples.size * 2)
            for (i in samples.indices) {
                val v = samples[i].toInt()
                out[2 * i] = v.toByte()
                out[2 * i + 1] = (v shr 8).toByte()
            }
            return out
        }
    }
}
