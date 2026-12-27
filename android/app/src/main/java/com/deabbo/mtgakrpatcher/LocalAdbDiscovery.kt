package com.deabbo.mtgakrpatcher

import android.content.Context
import android.net.nsd.NsdManager
import android.net.nsd.NsdServiceInfo
import android.os.Handler
import android.os.Looper
import java.net.NetworkInterface

/** Resolve serially for Android 11–13. Never dial a discovered network address. */
@Suppress("DEPRECATION")
internal class LocalAdbDiscovery(context: Context, private val changed: (Boolean, Int?) -> Unit) {
    private val nsd = context.getSystemService(NsdManager::class.java)
    private val main = Handler(Looper.getMainLooper())
    private val queue = ArrayDeque<Candidate>()
    private val live = mutableMapOf<Pair<Boolean, String>, Candidate>()
    private val listeners = mutableListOf<NsdManager.DiscoveryListener>()
    private var closed = false
    private var busy = false
    private class Candidate(val pair: Boolean, val info: NsdServiceInfo) {
        val key = pair to info.serviceName
        var attempts = 0
        var port: Int? = null
    }

    fun start(connectOnly: Boolean = false) {
        if (!connectOnly) discover(true, "_adb-tls-pairing._tcp")
        discover(false, "_adb-tls-connect._tcp")
    }

    private fun discover(pair: Boolean, type: String) {
        val listener = object : NsdManager.DiscoveryListener {
            override fun onDiscoveryStarted(t: String) {}
            override fun onDiscoveryStopped(t: String) {}
            override fun onStopDiscoveryFailed(t: String, error: Int) {}
            override fun onStartDiscoveryFailed(t: String, error: Int) {
                main.post { if (!closed) changed(pair, null) }
            }
            override fun onServiceFound(info: NsdServiceInfo) {
                main.post {
                    val item = Candidate(pair, info)
                    if (closed || item.key in live || live.size >= 64) return@post
                    live[item.key] = item
                    queue.addLast(item)
                    resolveNext()
                }
            }
            override fun onServiceLost(info: NsdServiceInfo) {
                main.post {
                    if (live.remove(pair to info.serviceName)?.port != null) publish(pair)
                }
            }
        }
        nsd.discoverServices(type, NsdManager.PROTOCOL_DNS_SD, listener)
        listeners.add(listener)
    }

    private fun publish(pair: Boolean) {
        val ports = live.values.filter { it.pair == pair }.mapNotNull { it.port }.distinct()
        changed(pair, ports.singleOrNull())
    }

    private fun resolveNext() {
        if (busy || closed) return
        val item = queue.removeFirstOrNull() ?: return
        if (live[item.key] !== item) return resolveNext()
        busy = true
        val listener = object : NsdManager.ResolveListener {
            override fun onResolveFailed(info: NsdServiceInfo, error: Int) {
                main.post {
                    busy = false
                    if (++item.attempts < 3) main.postDelayed({
                        if (!closed && live[item.key] === item) {
                            queue.addLast(item)
                            resolveNext()
                        }
                    }, 750)
                    resolveNext()
                }
            }
            override fun onServiceResolved(info: NsdServiceInfo) {
                val local = runCatching {
                    val address = info.host ?: return@runCatching false
                    !address.isLoopbackAddress && !address.isAnyLocalAddress &&
                        NetworkInterface.getByInetAddress(address) != null
                }.getOrDefault(false)
                main.post {
                    busy = false
                    if (local && live[item.key] === item && info.port in 1024..65535) {
                        item.port = info.port
                        publish(item.pair)
                    }
                    resolveNext()
                }
            }
        }
        try { nsd.resolveService(item.info, listener) }
        catch (_: RuntimeException) { listener.onResolveFailed(item.info, -1) }
    }

    fun close() {
        closed = true
        main.removeCallbacksAndMessages(null)
        live.clear()
        queue.clear()
        listeners.forEach { runCatching { nsd.stopServiceDiscovery(it) } }
    }
}
