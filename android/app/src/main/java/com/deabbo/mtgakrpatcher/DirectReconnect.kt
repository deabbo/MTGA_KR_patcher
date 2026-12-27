package com.deabbo.mtgakrpatcher

import android.content.Context
import android.os.Handler
import android.os.Looper
import java.util.concurrent.Executors

/** A saved port is a hint. Require a live local shell before enabling patching. */
internal class DirectReconnect(context: Context, private val session: AdbSessionManager) {
    private val app = context.applicationContext
    private val main = Handler(Looper.getMainLooper())
    private var discovery: LocalAdbDiscovery? = null
    private var generation = 0
    var checking = false
        private set

    companion object {
        private val worker = Executors.newSingleThreadExecutor()
    }

    fun cancel() {
        generation++
        checking = false
        main.removeCallbacksAndMessages(null)
        discovery?.close()
        discovery = null
    }

    fun start(result: (Boolean) -> Unit) {
        if (checking) return
        checking = true
        val token = ++generation
        val saved = ConnectionPrefs.getConnectPort(app)
        fun finish(ok: Boolean) {
            if (token != generation) return
            cancel()
            result(ok)
        }
        fun attempt(port: Int, done: (Boolean) -> Unit) {
            worker.execute {
                val ok = runCatching {
                    session.hasShell() || session.connect(port)
                }.getOrDefault(false)
                main.post {
                    if (token == generation) {
                        if (ok) ConnectionPrefs.saveConnectAddress(app, "127.0.0.1", port)
                        done(ok)
                    }
                }
            }
        }
        if (saved !in 1..65535) return finish(false)
        attempt(saved) { ok ->
            if (ok) finish(true)
            else {
                main.postDelayed({ finish(false) }, 7500)
                val search = LocalAdbDiscovery(app) { pair, port ->
                    if (!pair && port != null && token == generation && discovery != null) {
                        discovery?.close()
                        discovery = null
                        main.removeCallbacksAndMessages(null)
                        attempt(port, ::finish)
                    }
                }
                discovery = search
                runCatching { search.start(connectOnly = true) }.onFailure { finish(false) }
            }
        }
    }
}
