package com.deabbo.mtgakrpatcher

import android.app.*
import android.content.Intent
import android.os.Handler
import android.os.Looper
import java.util.UUID
import java.util.concurrent.Executors

class PairingService : Service() {
    companion object {
        const val CHANNEL = "wireless-pair"
        const val ID = 40
        const val START = "pair.start"
        const val RECONNECT = "pair.connect"
        private const val INPUT = "code"
        @Volatile var active = false
            private set
    }

    private val main = Handler(Looper.getMainLooper())
    private val worker = Executors.newSingleThreadExecutor()
    private val session by lazy { AdbSessionManager(applicationContext) }
    private val notices by lazy { getSystemService(NotificationManager::class.java) }
    private val discovery by lazy { LocalAdbDiscovery(this, ::found) }
    private var pairPort: Int? = null
    private var connectPort: Int? = null
    private var waitingForConnection = false
    private var busy = false
    private var stopped = false
    private var reply = ""
    private val cancel = UUID.randomUUID().toString()

    override fun onBind(intent: Intent?) = null

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        val action = intent?.action
        when {
            stopped -> stopSelf()
            action == START || action == RECONNECT -> if (!active) {
                active = true
                waitingForConnection = action == RECONNECT
                notices.createNotificationChannel(NotificationChannel(CHANNEL, "무선 디버깅 연결", NotificationManager.IMPORTANCE_HIGH))
                startForeground(ID, notification("이 기기의 무선 디버깅을 찾는 중…"))
                main.postDelayed({ finish("연결 시간 만료 · 패처에서 다시 시작하세요.") }, 145_000)
                runCatching { discovery.start() }.onFailure { finish("자동 검색 실패 · 패처에서 수동 연결을 이용하세요.") }
            }
            !active -> stopSelf()
            action == cancel -> finish(null)
            reply.isNotEmpty() && action == reply && !busy -> {
                reply = ""
                val digits = RemoteInput.getResultsFromIntent(intent)?.getCharSequence(INPUT)?.toString()?.trim().orEmpty()
                val port = pairPort
                if (port != null && WirelessInput.validCode(digits)) {
                    execute("페어링 중…", { session.pair(port, digits) }) { ok ->
                        waitingForConnection = ok
                        if (ok) connect() else prompt("실패 · 코드 창을 다시 열고 새 코드를 입력하세요.")
                    }
                } else prompt("숫자 6자리를 입력하세요.")
            }
        }
        return START_NOT_STICKY
    }

    private fun found(pair: Boolean, port: Int?) {
        if (stopped) return
        if (pair) pairPort = port else connectPort = port
        if (busy) return
        if (waitingForConnection) connect()
        else if (pair) prompt("설정 창의 6자리 페어링 코드를 입력하세요.")
    }

    private fun prompt(message: String) {
        val ready = pairPort != null
        notices.notify(ID, notification(if (ready) message else "설정에서 ‘페어링 코드로 기기 페어링’을 누르세요.", ready))
    }

    private fun connect() {
        val port = connectPort ?: return notices.notify(ID, notification("연결 포트 검색 중 · 지연되면 패처에서 수동 연결하세요."))
        execute("이 기기에 연결하는 중…", { session.connect(port) }) { ok ->
            if (ok) {
                ConnectionPrefs.saveConnectAddress(this, "127.0.0.1", port)
                finish("연결 완료 · 눌러서 패처로 돌아가세요.")
            } else if (connectPort != port) connect()
            else finish("연결 실패 · 무선 디버깅을 확인하거나 다시 페어링하세요.")
        }
    }

    private fun execute(message: String, work: () -> Boolean, done: (Boolean) -> Unit) {
        busy = true
        notices.notify(ID, notification(message))
        worker.execute {
            val ok = runCatching(work).getOrDefault(false)
            main.post {
                busy = false
                if (stopped) {
                    if (ok && waitingForConnection) workerDisconnect()
                } else done(ok)
            }
        }
    }

    private fun workerDisconnect() { Thread { session.disconnect() }.start() }

    private fun notification(text: String, input: Boolean = false, terminal: Boolean = false): Notification {
        reply = ""
        val open = PendingIntent.getActivity(this, 0, Intent(this, PairingActivity::class.java)
            .addFlags(Intent.FLAG_ACTIVITY_CLEAR_TOP or Intent.FLAG_ACTIVITY_SINGLE_TOP), PendingIntent.FLAG_IMMUTABLE)
        val builder = Notification.Builder(this, CHANNEL)
            .setContentTitle("MTGA 한국어 패처 · 무선 디버깅")
            .setContentText(text).setStyle(Notification.BigTextStyle().bigText(text))
            .setSmallIcon(android.R.drawable.stat_notify_sync)
            .setVisibility(Notification.VISIBILITY_SECRET).setLocalOnly(true)
            .setOngoing(!terminal).setAutoCancel(terminal).setContentIntent(open)
        if (!terminal) {
            if (input) {
                reply = UUID.randomUUID().toString()
                val mutable = if (android.os.Build.VERSION.SDK_INT >= 31) PendingIntent.FLAG_MUTABLE else 0
                val send = PendingIntent.getService(this, 1, Intent(this, javaClass).setAction(reply),
                    mutable or PendingIntent.FLAG_ONE_SHOT)
                val code = RemoteInput.Builder(INPUT).setLabel("페어링 코드 6자리").build()
                val action = Notification.Action.Builder(null, "코드 입력", send).addRemoteInput(code)
                    .setAllowGeneratedReplies(false)
                if (android.os.Build.VERSION.SDK_INT >= 31) action.setAuthenticationRequired(true)
                builder.addAction(action.build())
            }
            val stop = PendingIntent.getService(this, 2, Intent(this, javaClass).setAction(cancel), PendingIntent.FLAG_IMMUTABLE)
            builder.addAction(Notification.Action.Builder(null, "취소", stop).build())
        }
        return builder.build()
    }

    private fun finish(text: String?) {
        stopped = true
        stopForeground(STOP_FOREGROUND_REMOVE)
        if (text != null) notices.notify(ID + 1, notification(text, terminal = true))
        stopSelf()
    }

    override fun onDestroy() {
        stopped = true
        active = false
        discovery.close()
        worker.shutdownNow()
        main.removeCallbacksAndMessages(null)
        super.onDestroy()
    }
}
