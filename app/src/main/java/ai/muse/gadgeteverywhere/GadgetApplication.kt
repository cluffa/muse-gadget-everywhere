package ai.muse.gadgeteverywhere

import ai.muse.gadgeteverywhere.garmin.GarminWatchBridge
import ai.muse.gadgeteverywhere.garmin.LoggingWatchNoteSink
import ai.muse.gadgeteverywhere.garmin.NoteChunkReassembler
import ai.muse.gadgeteverywhere.garmin.NotePipelineCoordinator
import android.app.Activity
import android.app.Application
import android.os.Bundle
import java.io.File
import java.lang.ref.WeakReference

class GadgetApplication : Application(), Application.ActivityLifecycleCallbacks {
    companion object {
        @Volatile var visibleActivity = WeakReference<Activity>(null)
        /** Set in onCreate, which runs before any activity, service or receiver of the process. */
        lateinit var app: Application
            private set
    }

    // Garmin watch note pipeline (ported from the Muse Watch companion);
    // kept referenced so its collector coroutine stays alive with the process.
    private var watchNotePipeline: NotePipelineCoordinator? = null

    override fun onCreate() {
        super.onCreate()
        app = this
        registerActivityLifecycleCallbacks(this)
        VoiceNoteRecorder.sweep(this)
        BluetoothName.giveBack()   // setup may have been open when the app last ended
        startWatchNotePipeline()
    }

    private fun startWatchNotePipeline() {
        val notesDir = File(filesDir, "notes").apply { mkdirs() }
        val pipeline = NotePipelineCoordinator(
            watchTransport = GarminWatchBridge(this),
            reassembler = NoteChunkReassembler(notesDir),
            noteSink = LoggingWatchNoteSink()
        )
        watchNotePipeline = pipeline
        pipeline.start()
    }
    override fun onActivityResumed(activity: Activity) {
        visibleActivity = WeakReference(activity)
        WakeWord.screenResumed(activity)
        BluetoothName.giveBack()   // without the permission it could not go back before
    }
    override fun onActivityPaused(activity: Activity) {
        if (visibleActivity.get() === activity) visibleActivity.clear()
        WakeWord.screenPaused(activity)
    }
    override fun onActivityCreated(activity: Activity, state: Bundle?) {}
    override fun onActivityStarted(activity: Activity) {}
    override fun onActivityStopped(activity: Activity) {}
    override fun onActivitySaveInstanceState(activity: Activity, state: Bundle) {}
    override fun onActivityDestroyed(activity: Activity) {}
}
