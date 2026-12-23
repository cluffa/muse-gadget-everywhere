package ai.muse.gadgeteverywhere.garmin

import android.content.Context
import android.os.Handler
import android.os.Looper
import android.util.Log
import com.garmin.android.connectiq.ConnectIQ
import com.garmin.android.connectiq.IQApp
import com.garmin.android.connectiq.IQDevice
import com.garmin.android.connectiq.exception.InvalidStateException
import com.garmin.android.connectiq.exception.ServiceUnavailableException
import kotlinx.coroutines.channels.BufferOverflow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.flow.asStateFlow
import java.util.ArrayDeque

/**
 * Single bridge class encapsulating ALL Garmin Connect IQ Companion SDK usage.
 * Handles SDK initialization, device discovery, app message registration for
 * [WatchProtocol.WATCH_APP_UUID], and queued outbound message delivery.
 */
class GarminWatchBridge(
    private val context: Context
) : WatchTransport {

    private val appContext = context.applicationContext
    private val mainHandler = Handler(Looper.getMainLooper())
    private var connectIQ: ConnectIQ? = null
    private var isSdkReady = false

    private var activeDevice: IQDevice? = null
    private var activeApp: IQApp = IQApp(WatchProtocol.WATCH_APP_UUID)

    private val outboundQueue = ArrayDeque<OutgoingWatchMessage>()
    private var isSending = false

    private val _connectionState = MutableStateFlow<WatchConnectionState>(
        WatchConnectionState.Initializing
    )
    override val connectionState: StateFlow<WatchConnectionState> = _connectionState.asStateFlow()

    private val _incomingMessages = MutableSharedFlow<IncomingWatchMessage>(
        replay = 0,
        extraBufferCapacity = 256,
        onBufferOverflow = BufferOverflow.SUSPEND
    )
    override val incomingMessages: SharedFlow<IncomingWatchMessage> =
        _incomingMessages.asSharedFlow()

    private val sdkListener = object : ConnectIQ.ConnectIQListener {
        override fun onSdkReady() {
            isSdkReady = true
            discoverAndRegisterDevices()
        }

        override fun onInitializeError(errStatus: ConnectIQ.IQSdkErrorStatus?) {
            isSdkReady = false
            _connectionState.value = when (errStatus) {
                ConnectIQ.IQSdkErrorStatus.GCM_NOT_INSTALLED ->
                    WatchConnectionState.GcmNotInstalled
                ConnectIQ.IQSdkErrorStatus.GCM_UPGRADE_NEEDED ->
                    WatchConnectionState.GcmUpgradeNeeded
                else ->
                    WatchConnectionState.Error(errStatus?.name ?: "Initialization failed")
            }
            Log.w(TAG, "Connect IQ initialization error: $errStatus")
        }

        override fun onSdkShutDown() {
            isSdkReady = false
            activeDevice = null
            _connectionState.value = WatchConnectionState.Disconnected
        }
    }

    private val deviceEventListener = ConnectIQ.IQDeviceEventListener { device, newStatus ->
        if (device == null) return@IQDeviceEventListener
        Log.d(TAG, "Device ${device.friendlyName} status changed: $newStatus")
        when (newStatus) {
            IQDevice.IQDeviceStatus.CONNECTED -> attachToDevice(device)
            IQDevice.IQDeviceStatus.NOT_CONNECTED,
            IQDevice.IQDeviceStatus.NOT_PAIRED -> {
                if (activeDevice?.deviceIdentifier == device.deviceIdentifier) {
                    activeDevice = null
                    _connectionState.value = WatchConnectionState.NoConnectedWatch
                }
            }
            else -> Unit
        }
    }

    private val appEventListener = ConnectIQ.IQApplicationEventListener { device, app, messageData, status ->
        if (device != null && activeDevice == null) {
            activeDevice = device
        }
        if (app != null) {
            activeApp = app
        }
        if (status != ConnectIQ.IQMessageStatus.SUCCESS || messageData.isNullOrEmpty()) {
            Log.w(TAG, "Received message with status=$status")
            return@IQApplicationEventListener
        }
        for (rawItem in messageData) {
            val map = rawItem as? Map<*, *> ?: continue
            val parsed = WatchProtocol.parseIncoming(map)
            if (parsed != null) {
                _incomingMessages.tryEmit(parsed)
            } else {
                Log.w(TAG, "Ignored unrecognized watch payload: $map")
            }
        }
    }

    override fun initialize() {
        mainHandler.post {
            if (isSdkReady) {
                discoverAndRegisterDevices()
                return@post
            }
            _connectionState.value = WatchConnectionState.Initializing
            try {
                val iq = ConnectIQ.getInstance(appContext, ConnectIQ.IQConnectType.WIRELESS)
                connectIQ = iq
                iq.initialize(appContext, true, sdkListener)
            } catch (e: Exception) {
                Log.e(TAG, "Failed to start Connect IQ SDK", e)
                _connectionState.value = WatchConnectionState.Error(
                    e.message ?: "Unable to initialize Garmin Connect IQ"
                )
            }
        }
    }

    override fun reconnect() {
        mainHandler.post {
            if (isSdkReady && connectIQ != null) {
                discoverAndRegisterDevices()
            } else {
                initialize()
            }
        }
    }

    override fun sendMessage(message: OutgoingWatchMessage) {
        mainHandler.post {
            outboundQueue.addLast(message)
            drainOutboundQueue()
        }
    }

    override fun shutdown() {
        mainHandler.post {
            outboundQueue.clear()
            isSending = false
            val iq = connectIQ
            if (iq != null && isSdkReady) {
                try {
                    iq.unregisterAllForEvents()
                    iq.shutdown(appContext)
                } catch (e: Exception) {
                    Log.w(TAG, "Error shutting down Connect IQ SDK", e)
                }
            }
            isSdkReady = false
            activeDevice = null
            _connectionState.value = WatchConnectionState.Disconnected
        }
    }

    private fun discoverAndRegisterDevices() {
        val iq = connectIQ ?: return
        try {
            val knownDevices = iq.knownDevices.orEmpty()
            val connectedDevices = iq.connectedDevices.orEmpty()

            if (knownDevices.isEmpty() && connectedDevices.isEmpty()) {
                activeDevice = null
                _connectionState.value = WatchConnectionState.NoConnectedWatch
                return
            }

            val allDevices = LinkedHashMap<Long, IQDevice>()
            for (d in knownDevices) allDevices[d.deviceIdentifier] = d
            for (d in connectedDevices) allDevices[d.deviceIdentifier] = d

            for (device in allDevices.values) {
                try {
                    iq.registerForDeviceEvents(device, deviceEventListener)
                } catch (e: InvalidStateException) {
                    Log.w(TAG, "Failed to register device events for ${device.friendlyName}", e)
                }
            }

            val primary = connectedDevices.firstOrNull()
                ?: allDevices.values.firstOrNull {
                    it.status == IQDevice.IQDeviceStatus.CONNECTED
                }

            if (primary != null) {
                attachToDevice(primary)
            } else {
                activeDevice = null
                _connectionState.value = WatchConnectionState.NoConnectedWatch
            }
        } catch (e: InvalidStateException) {
            Log.e(TAG, "Connect IQ invalid state during discovery", e)
            _connectionState.value = WatchConnectionState.Error("SDK not ready")
        } catch (e: ServiceUnavailableException) {
            Log.e(TAG, "Garmin Connect service unavailable", e)
            _connectionState.value = WatchConnectionState.GcmNotInstalled
        }
    }

    private fun attachToDevice(device: IQDevice) {
        val iq = connectIQ ?: return
        activeDevice = device
        val fallbackApp = IQApp(WatchProtocol.WATCH_APP_UUID)
        activeApp = fallbackApp

        // Register immediately with UUID so incoming messages are captured without delay
        registerAppEventsSafe(iq, device, fallbackApp)
        _connectionState.value = WatchConnectionState.Connected(
            deviceName = device.friendlyName ?: "Garmin Watch",
            appInstalled = true
        )

        // Verify installation metadata via getApplicationInfo
        try {
            iq.getApplicationInfo(
                WatchProtocol.WATCH_APP_UUID,
                device,
                object : ConnectIQ.IQApplicationInfoListener {
                    override fun onApplicationInfoReceived(app: IQApp?) {
                        if (app != null) {
                            activeApp = app
                            registerAppEventsSafe(iq, device, app)
                        }
                        _connectionState.value = WatchConnectionState.Connected(
                            deviceName = device.friendlyName ?: "Garmin Watch",
                            appInstalled = true
                        )
                        drainOutboundQueue()
                    }

                    override fun onApplicationNotInstalled(applicationId: String?) {
                        Log.w(TAG, "Watch app $applicationId not installed on ${device.friendlyName}")
                        _connectionState.value = WatchConnectionState.Connected(
                            deviceName = device.friendlyName ?: "Garmin Watch",
                            appInstalled = false
                        )
                    }
                }
            )
        } catch (e: Exception) {
            Log.w(TAG, "getApplicationInfo failed for ${device.friendlyName}", e)
        }
    }

    private fun registerAppEventsSafe(iq: ConnectIQ, device: IQDevice, app: IQApp) {
        try {
            iq.registerForAppEvents(device, app, appEventListener)
        } catch (e: InvalidStateException) {
            Log.e(TAG, "Failed to register for app events", e)
        }
    }

    private fun drainOutboundQueue() {
        if (isSending || outboundQueue.isEmpty()) return
        val iq = connectIQ
        val device = activeDevice
        if (!isSdkReady || iq == null || device == null) {
            // Keep queued messages until watch reconnects, capping queue depth
            while (outboundQueue.size > MAX_QUEUED_MESSAGES) {
                outboundQueue.removeFirst()
            }
            return
        }

        val next = outboundQueue.removeFirst()
        isSending = true
        try {
            iq.sendMessage(
                device,
                activeApp,
                next.toDictionary(),
                ConnectIQ.IQSendMessageListener { _, _, status ->
                    if (status != ConnectIQ.IQMessageStatus.SUCCESS) {
                        Log.w(TAG, "Watch sendMessage status=$status for payload=$next")
                    }
                    mainHandler.post {
                        isSending = false
                        drainOutboundQueue()
                    }
                }
            )
        } catch (e: Exception) {
            Log.e(TAG, "Exception sending watch message", e)
            isSending = false
            drainOutboundQueue()
        }
    }

    companion object {
        private const val TAG = "GarminWatchBridge"
        private const val MAX_QUEUED_MESSAGES = 64
    }
}
