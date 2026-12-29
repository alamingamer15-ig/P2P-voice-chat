package io.github.alamingamer15_ig.rtc

import android.content.Context
import android.os.Handler
import android.os.HandlerThread
import org.webrtc.AudioSource
import org.webrtc.AudioTrack
import org.webrtc.DataChannel
import org.webrtc.IceCandidate
import org.webrtc.MediaConstraints
import org.webrtc.MediaStream
import org.webrtc.PeerConnection
import org.webrtc.PeerConnectionFactory
import org.webrtc.RtpReceiver
import org.webrtc.SdpObserver
import org.webrtc.SessionDescription
import org.webrtc.audio.JavaAudioDeviceModule

/**
 * Audio-only WebRTC manager. All app-originated libwebrtc API calls and
 * resource lifecycle operations are serialized on a dedicated HandlerThread.
 * libwebrtc continues to manage its own internal signaling/network threads.
 */
class WebRtcManager(
    context: Context,
    private val onIceCandidateGenerated: (IceCandidate) -> Unit,
    private val onConnectionStateChanged: (PeerConnection.PeerConnectionState) -> Unit,
    initialRemoteVolume: Double = DEFAULT_REMOTE_VOLUME
) {
    private val rtcThread = HandlerThread("SimpleMessaging-WebRTC").apply { start() }
    private val rtcHandler = Handler(rtcThread.looper)
    private val appContext = context.applicationContext

    // Accessed only on rtcThread.
    private var peerConnectionFactory: PeerConnectionFactory? = null
    private var audioDeviceModule: JavaAudioDeviceModule? = null
    private var peerConnection: PeerConnection? = null
    private var audioSource: AudioSource? = null
    private var localAudioTrack: AudioTrack? = null
    private var remoteAudioTrack: AudioTrack? = null
    private var remoteVolume: Double = initialRemoteVolume.coerceIn(0.0, 10.0)
    private var released = false

    init {
        rtcHandler.post {
            if (!released) initializeFactory()
        }
    }

    private fun initializeFactory() {
        val initOptions = PeerConnectionFactory.InitializationOptions.builder(appContext)
            .createInitializationOptions()
        PeerConnectionFactory.initialize(initOptions)

        val adm = JavaAudioDeviceModule.builder(appContext)
            .setUseHardwareAcousticEchoCanceler(true)
            .setUseHardwareNoiseSuppressor(true)
            .createAudioDeviceModule()
        audioDeviceModule = adm
        peerConnectionFactory = PeerConnectionFactory.builder()
            .setAudioDeviceModule(adm)
            .createPeerConnectionFactory()
    }

    fun startPeerConnection() = postRtc {
        closePeerConnectionOnRtcThread()
        val factory = peerConnectionFactory ?: return@postRtc
        val rtcConfig = PeerConnection.RTCConfiguration(emptyList()).apply {
            sdpSemantics = PeerConnection.SdpSemantics.UNIFIED_PLAN
            continualGatheringPolicy = PeerConnection.ContinualGatheringPolicy.GATHER_CONTINUALLY
            iceCandidatePoolSize = 0
            audioJitterBufferMaxPackets = 50
            audioJitterBufferFastAccelerate = true
            bundlePolicy = PeerConnection.BundlePolicy.MAXBUNDLE
        }

        var createdPc: PeerConnection? = null
        val pc = factory.createPeerConnection(
            rtcConfig,
            object : PeerConnection.Observer {
                override fun onIceCandidate(candidate: IceCandidate) {
                    rtcHandler.post {
                        if (!released && peerConnection === createdPc) {
                            onIceCandidateGenerated(candidate)
                        }
                    }
                }
                override fun onConnectionChange(newState: PeerConnection.PeerConnectionState) {
                    rtcHandler.post {
                        if (!released && peerConnection === createdPc) {
                            onConnectionStateChanged(newState)
                        }
                    }
                }
                override fun onSignalingChange(state: PeerConnection.SignalingState) {}
                override fun onIceConnectionChange(state: PeerConnection.IceConnectionState) {}
                override fun onIceConnectionReceivingChange(receiving: Boolean) {}
                override fun onIceGatheringChange(state: PeerConnection.IceGatheringState) {}
                override fun onIceCandidatesRemoved(candidates: Array<out IceCandidate>) {}
                override fun onAddStream(stream: MediaStream) {}
                override fun onRemoveStream(stream: MediaStream) {}
                override fun onDataChannel(channel: DataChannel) {}
                override fun onRenegotiationNeeded() {}
                override fun onAddTrack(receiver: RtpReceiver, streams: Array<out MediaStream>) {
                    val track = receiver.track() as? AudioTrack ?: return
                    rtcHandler.post {
                        if (released || peerConnection !== createdPc) return@post
                        remoteAudioTrack = track
                        runCatching { track.setVolume(remoteVolume) }
                    }
                }
            }
        ) ?: return@postRtc

        createdPc = pc
        peerConnection = pc

        val audioConstraints = MediaConstraints().apply {
            mandatory.add(MediaConstraints.KeyValuePair("googEchoCancellation", "true"))
            mandatory.add(MediaConstraints.KeyValuePair("googNoiseSuppression", "true"))
            mandatory.add(MediaConstraints.KeyValuePair("googAutoGainControl", "true"))
            mandatory.add(MediaConstraints.KeyValuePair("googHighpassFilter", "true"))
        }
        val source = factory.createAudioSource(audioConstraints)
        audioSource = source
        val track = factory.createAudioTrack("audio_local", source).apply { setEnabled(true) }
        localAudioTrack = track
        pc.addTrack(track, listOf("voice_stream"))
    }

    fun createOffer(onOfferReady: (String) -> Unit) = postRtc {
        val pc = peerConnection ?: return@postRtc
        val constraints = audioSdpConstraints()
        pc.createOffer(object : SimpleSdpObserver() {
            override fun onCreateSuccess(desc: SessionDescription) {
                rtcHandler.post {
                    if (released || peerConnection !== pc) return@post
                    val tuned = tuneOpusSdp(desc.description)
                    pc.setLocalDescription(SimpleSdpObserver(), SessionDescription(desc.type, tuned))
                    onOfferReady(tuned)
                }
            }
        }, constraints)
    }

    fun handleOfferAndCreateAnswer(sdp: String, onAnswerReady: (String) -> Unit) = postRtc {
        val pc = peerConnection ?: return@postRtc
        pc.setRemoteDescription(object : SimpleSdpObserver() {
            override fun onSetSuccess() {
                rtcHandler.post {
                    if (released || peerConnection !== pc) return@post
                    pc.createAnswer(object : SimpleSdpObserver() {
                        override fun onCreateSuccess(answerDesc: SessionDescription) {
                            rtcHandler.post {
                                if (released || peerConnection !== pc) return@post
                                val tuned = tuneOpusSdp(answerDesc.description)
                                pc.setLocalDescription(SimpleSdpObserver(), SessionDescription(answerDesc.type, tuned))
                                onAnswerReady(tuned)
                            }
                        }
                    }, audioSdpConstraints())
                }
            }
        }, SessionDescription(SessionDescription.Type.OFFER, sdp))
    }

    fun handleAnswer(sdp: String) = postRtc {
        peerConnection?.setRemoteDescription(
            SimpleSdpObserver(),
            SessionDescription(SessionDescription.Type.ANSWER, sdp)
        )
    }

    fun addIceCandidate(sdpMid: String, sdpMLineIndex: Int, candidate: String) = postRtc {
        peerConnection?.addIceCandidate(IceCandidate(sdpMid, sdpMLineIndex, candidate))
    }

    fun setMuted(muted: Boolean) = postRtc {
        localAudioTrack?.setEnabled(!muted)
    }

    /**
     * Adjusts received voice gain (0.0 = silent, 1.0 = default, up to 10.0).
     * Applied immediately if a remote track is active and remembered for future tracks.
     */
    fun setRemoteVolume(volume: Double) = postRtc {
        remoteVolume = volume.coerceIn(0.0, 10.0)
        runCatching { remoteAudioTrack?.setVolume(remoteVolume) }
    }

    fun closePeerConnection() = postRtc { closePeerConnectionOnRtcThread() }

    fun release() {
        rtcHandler.post {
            if (released) return@post
            released = true
            closePeerConnectionOnRtcThread()
            runCatching { peerConnectionFactory?.dispose() }
            peerConnectionFactory = null
            runCatching { audioDeviceModule?.release() }
            audioDeviceModule = null
            rtcThread.quitSafely()
        }
    }

    private fun postRtc(action: () -> Unit) {
        if (!rtcThread.isAlive) return
        rtcHandler.post { if (!released) action() }
    }

    private fun closePeerConnectionOnRtcThread() {
        // Do not call dispose() on remoteAudioTrack; libwebrtc owns it and disposes it with peerConnection.
        remoteAudioTrack = null
        runCatching { peerConnection?.close() }
        runCatching { peerConnection?.dispose() }
        peerConnection = null
        runCatching { localAudioTrack?.dispose() }
        localAudioTrack = null
        runCatching { audioSource?.dispose() }
        audioSource = null
    }

    private fun audioSdpConstraints() = MediaConstraints().apply {
        mandatory.add(MediaConstraints.KeyValuePair("OfferToReceiveAudio", "true"))
        mandatory.add(MediaConstraints.KeyValuePair("OfferToReceiveVideo", "false"))
    }

    private fun tuneOpusSdp(sdp: String): String {
        val opusMatch = Regex("""a=rtpmap:(\d+)\s+opus/48000/2""", RegexOption.IGNORE_CASE).find(sdp)
            ?: return sdp
        val pt = opusMatch.groupValues[1]
        val fmtpParams = "minptime=10;useinbandfec=1;usedtx=1;maxaveragebitrate=32000;stereo=0"
        val fmtpRegex = Regex("""(a=fmtp:$pt\s+[^\r\n]*)""")
        return if (fmtpRegex.containsMatchIn(sdp)) {
            fmtpRegex.replace(sdp) { match ->
                val line = match.groupValues[1]
                val extras = listOf(
                    "minptime=10", "useinbandfec=1", "usedtx=1",
                    "maxaveragebitrate=32000", "stereo=0"
                ).filterNot { kv ->
                    val key = Regex.escape(kv.substringBefore("="))
                    Regex("""\b$key=""", RegexOption.IGNORE_CASE).containsMatchIn(line)
                }
                if (extras.isEmpty()) line else "$line;${extras.joinToString(";")}"
            }
        } else {
            sdp.replace(opusMatch.value, "${opusMatch.value}\r\na=fmtp:$pt $fmtpParams")
        }
    }

    private open class SimpleSdpObserver : SdpObserver {
        override fun onCreateSuccess(desc: SessionDescription) {}
        override fun onSetSuccess() {}
        override fun onCreateFailure(error: String?) {}
        override fun onSetFailure(error: String?) {}
    }

    companion object {
        const val DEFAULT_REMOTE_VOLUME = 2.0
    }
}
