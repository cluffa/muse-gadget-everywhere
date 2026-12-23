package ai.muse.gadgeteverywhere.garmin

import android.util.Log

/**
 * Destination for a fully reassembled Garmin watch voice note.
 *
 * By the time a note reaches the sink, [NoteChunkReassembler] has already
 * written the .oga under the app files dir (the notes/ subdir it was
 * constructed with), so [CompletedNoteFile.file] is the stored note on disk.
 */
interface WatchNoteSink {
    fun onWatchNoteCompleted(note: CompletedNoteFile)
}

/**
 * Milestone-1 sink: the note stays on disk and the hand-off is only logged.
 */
// TODO(next milestone): consume the completed note here — feed
// CompletedNoteFile.file into the gadget app's chat / voice-note upload so
// the note reaches Muse, and report the outcome back through
// NotePipelineCoordinator (watch status + reply) instead of "Saved locally".
class LoggingWatchNoteSink : WatchNoteSink {
    override fun onWatchNoteCompleted(note: CompletedNoteFile) {
        Log.i(
            TAG,
            "Watch note ${note.noteId} saved: ${note.file.absolutePath} " +
                "(${note.file.length()} bytes, ${note.durationMs} ms, ${note.format})"
        )
    }

    private companion object {
        const val TAG = "WatchNoteSink"
    }
}
