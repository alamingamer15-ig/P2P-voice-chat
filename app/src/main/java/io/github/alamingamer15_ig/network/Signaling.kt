package io.github.alamingamer15_ig.network

import org.json.JSONObject
import java.io.BufferedReader
import java.io.BufferedWriter
import java.io.InputStreamReader
import java.io.OutputStreamWriter
import java.net.ServerSocket
import java.net.Socket
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ExecutorService

interface SignalingListener {
    fun onJoinRequest(requestId: String, peerName: String, peerAddress: String) {}
    fun onJoinAccepted(hostName: String) {}
    fun onJoinDenied(reason: String) {}
    fun onOffer(sdp: String) {}
    fun onAnswer(sdp: String) {}
    fun onIceCandidate(sdpMid: String, sdpMLineIndex: Int, candidate: String) {}
    fun onPeerDisconnected() {}
    fun onError(message: String) {}
}

class SignalingServer(
    private val port: Int,
    private val hostName: String,
    private val executor: ExecutorService,
    private val listener: SignalingListener
) {
    @Volatile
    private var serverSocket: ServerSocket? = null
    private val pendingSockets = ConcurrentHashMap<String, ClientConnection>()
    @Volatile
    private var activeConnection: ClientConnection? = null

    @Volatile
    private var acceptThread: Thread? = null

    fun start() {
        if (acceptThread?.isAlive == true) return

        acceptThread = Thread({
            try {
                val ss = ServerSocket(port).apply { reuseAddress = true }
                serverSocket = ss
                while (!ss.isClosed) {
                    val socket = ss.accept()
                    if (pendingSockets.size >= 4) {
                        runCatching { socket.close() }
                        continue
                    }
                    val conn = ClientConnection(socket)
                    val requestId = UUID.randomUUID().toString()
                    pendingSockets[requestId] = conn
                    Thread(
                        { readLoop(requestId, conn) },
                        "signaling-reader-$requestId"
                    ).apply {
                        isDaemon = true
                        start()
                    }
                }
            } catch (e: Exception) {
                if (serverSocket?.isClosed == false) {
                    listener.onError("Signaling server error: ${e.localizedMessage}")
                }
            }
        }, "signaling-accept").apply {
            isDaemon = true
            start()
        }
    }

    private fun readLoop(requestId: String, conn: ClientConnection) {
        try {
            var line: String?
            while (conn.reader.readLine().also { line = it } != null) {
                val json = JSONObject(line ?: continue)
                when (json.optString("type")) {
                    "JOIN_REQUEST" -> listener.onJoinRequest(
                        requestId,
                        json.optString("name", "Guest"),
                        conn.socket.inetAddress?.hostAddress ?: "unknown"
                    )
                    "OFFER" -> listener.onOffer(json.getString("sdp"))
                    "ANSWER" -> listener.onAnswer(json.getString("sdp"))
                    "ICE" -> listener.onIceCandidate(
                        json.getString("sdpMid"),
                        json.getInt("sdpMLineIndex"),
                        json.getString("candidate")
                    )
                    "LEAVE" -> {
                        listener.onPeerDisconnected()
                        break
                    }
                }
            }
        } catch (_: Exception) {
            if (activeConnection === conn) listener.onPeerDisconnected()
        } finally {
            pendingSockets.remove(requestId)
            if (activeConnection === conn) activeConnection = null
            conn.close()
        }
    }

    fun approveJoin(requestId: String) {
        val conn = pendingSockets.remove(requestId) ?: return
        activeConnection?.close()
        activeConnection = conn
        sendJson(conn, JSONObject().put("type", "JOIN_ACCEPTED").put("hostName", hostName))
    }

    fun denyJoin(requestId: String, reason: String = "Host declined your request") {
        val conn = pendingSockets.remove(requestId) ?: return
        sendJson(conn, JSONObject().put("type", "JOIN_DENIED").put("reason", reason)) {
            conn.close()
        }
    }

    fun sendOffer(sdp: String) = activeConnection?.let {
        sendJson(it, JSONObject().put("type", "OFFER").put("sdp", sdp))
    }

    fun sendAnswer(sdp: String) = activeConnection?.let {
        sendJson(it, JSONObject().put("type", "ANSWER").put("sdp", sdp))
    }

    fun sendIceCandidate(sdpMid: String, sdpMLineIndex: Int, candidate: String) = activeConnection?.let {
        sendJson(
            it,
            JSONObject()
                .put("type", "ICE")
                .put("sdpMid", sdpMid)
                .put("sdpMLineIndex", sdpMLineIndex)
                .put("candidate", candidate)
        )
    }

    fun sendLeave() = activeConnection?.let {
        sendJson(it, JSONObject().put("type", "LEAVE"))
    }

    fun stop() {
        pendingSockets.values.forEach { it.close() }
        pendingSockets.clear()
        activeConnection?.close()
        activeConnection = null
        runCatching { serverSocket?.close() }
        serverSocket = null
    }

    private fun sendJson(
        conn: ClientConnection,
        json: JSONObject,
        afterWrite: (() -> Unit)? = null
    ) {
        try {
            conn.writeExecutor.execute {
                try {
                    conn.writer.write(json.toString())
                    conn.writer.newLine()
                    conn.writer.flush()
                    afterWrite?.invoke()
                } catch (_: Exception) {
                    conn.close()
                }
            }
        } catch (_: java.util.concurrent.RejectedExecutionException) {
            conn.close()
        }
    }

    private class ClientConnection(val socket: Socket) {
        val reader = BufferedReader(InputStreamReader(socket.getInputStream(), Charsets.UTF_8), 1024)
        val writer = BufferedWriter(OutputStreamWriter(socket.getOutputStream(), Charsets.UTF_8), 1024)

        // A per-socket queue preserves protocol order even when callers enqueue from
        // different threads (notably JOIN_ACCEPTED followed by the SDP OFFER).
        val writeExecutor = java.util.concurrent.Executors.newSingleThreadExecutor { task ->
            Thread(task, "signaling-writer").apply { isDaemon = true }
        }

        fun close() {
            runCatching { socket.close() }
            writeExecutor.shutdownNow()
        }
    }
}

class SignalingClient(
    private val hostIp: String,
    private val port: Int,
    private val myName: String,
    private val executor: ExecutorService,
    private val listener: SignalingListener
) {
    @Volatile
    private var socket: Socket? = null
    @Volatile
    private var writer: BufferedWriter? = null

    fun connect() {
        executor.execute {
            try {
                val s = Socket(hostIp, port)
                socket = s
                writer = BufferedWriter(OutputStreamWriter(s.getOutputStream(), Charsets.UTF_8), 1024)
                val reader = BufferedReader(InputStreamReader(s.getInputStream(), Charsets.UTF_8), 1024)

                sendJson(JSONObject().put("type", "JOIN_REQUEST").put("name", myName))

                var line: String?
                while (reader.readLine().also { line = it } != null) {
                    val json = JSONObject(line ?: continue)
                    when (json.optString("type")) {
                        "JOIN_ACCEPTED" -> listener.onJoinAccepted(json.optString("hostName", "Host"))
                        "JOIN_DENIED" -> {
                            listener.onJoinDenied(json.optString("reason", "Denied"))
                            break
                        }
                        "OFFER" -> listener.onOffer(json.getString("sdp"))
                        "ANSWER" -> listener.onAnswer(json.getString("sdp"))
                        "ICE" -> listener.onIceCandidate(
                            json.getString("sdpMid"),
                            json.getInt("sdpMLineIndex"),
                            json.getString("candidate")
                        )
                        "LEAVE" -> {
                            listener.onPeerDisconnected()
                            break
                        }
                    }
                }
            } catch (e: Exception) {
                if (socket?.isClosed == false || socket == null) {
                    listener.onError("Could not reach host $hostIp:$port (${e.localizedMessage})")
                }
            } finally {
                close()
            }
        }
    }

    fun sendAnswer(sdp: String) = sendJson(JSONObject().put("type", "ANSWER").put("sdp", sdp))

    fun sendIceCandidate(sdpMid: String, sdpMLineIndex: Int, candidate: String) = sendJson(
        JSONObject()
            .put("type", "ICE")
            .put("sdpMid", sdpMid)
            .put("sdpMLineIndex", sdpMLineIndex)
            .put("candidate", candidate)
    )

    fun sendLeave() = sendJson(JSONObject().put("type", "LEAVE"))

    fun close() {
        runCatching { socket?.close() }
        socket = null
        writer = null
    }

    private fun sendJson(json: JSONObject) {
        executor.execute {
            runCatching {
                val w = writer ?: return@execute
                synchronized(w) {
                    w.write(json.toString())
                    w.newLine()
                    w.flush()
                }
            }
        }
    }
}
