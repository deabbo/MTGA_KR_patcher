package com.deabbo.mtgakrpatcher

import android.app.Activity
import android.content.Intent
import android.os.Bundle
import android.provider.Settings
import android.view.WindowManager
import android.widget.Button
import android.widget.EditText
import android.widget.TextView
import androidx.appcompat.app.AppCompatActivity
import java.util.concurrent.Executors

class PairingActivity : AppCompatActivity() {
    private val worker = Executors.newSingleThreadExecutor()
    private val session by lazy { AdbSessionManager(applicationContext) }
    private lateinit var status: TextView
    private lateinit var pair: Button
    private lateinit var connect: Button
    private var pairedPort: Int? = null

    override fun onCreate(state: Bundle?) {
        super.onCreate(state)
        window.addFlags(WindowManager.LayoutParams.FLAG_SECURE)
        setContentView(R.layout.activity_pairing)
        status = findViewById(R.id.pairingStatusText)
        pair = findViewById(R.id.pairButton)
        connect = findViewById(R.id.connectButton)
        val pairingPort = findViewById<EditText>(R.id.pairHostPortInput)
        val code = findViewById<EditText>(R.id.manualPairCodeInput)
        val port = findViewById<EditText>(R.id.connectHostPortInput)
        ConnectionPrefs.getConnectPort(this).takeIf { it in 1..65535 }?.let { port.setText(it.toString()) }
        findViewById<Button>(R.id.aboutDevice).setOnClickListener { openPage(Settings.ACTION_DEVICE_INFO_SETTINGS) }
        findViewById<Button>(R.id.openSettings).setOnClickListener { requestSearch(false) }
        findViewById<Button>(R.id.reconnect).setOnClickListener {
            requestSearch(true)
            status.removeCallbacks(poll)
            status.postDelayed(poll, 500)
        }
        findViewById<Button>(R.id.manualToggle).setOnClickListener {
            stopService(Intent(this, PairingService::class.java))
            findViewById<android.view.View>(R.id.manualFields).visibility = android.view.View.VISIBLE
            status.text = "수동 연결 모드 · 자동 검색을 종료했습니다."
        }
        pair.setOnClickListener {
            val number = readPort(pairingPort) ?: return@setOnClickListener
            val digits = code.text.toString()
            if (!WirelessInput.validCode(digits)) {
                code.error = "6자리 숫자를 입력하세요."
                return@setOnClickListener
            }
            code.text.clear()
            perform("페어링 중…", "페어링 실패. 설정의 코드 창을 열어 둔 채 새 코드와 포트를 입력하세요.",
                { session.pair(number, digits) }) {
                pairedPort = number
                status.text = "페어링 완료. 무선 디버깅 첫 화면의 연결 포트를 입력하세요."
                port.requestFocus()
            }
        }
        connect.setOnClickListener {
            val number = readPort(port) ?: return@setOnClickListener
            if (number == pairedPort) {
                port.error = "코드 창의 포트와 다른 연결 포트를 입력하세요."
                return@setOnClickListener
            }
            perform("이 기기에 연결하는 중…", "연결 실패. 무선 디버깅 상태와 현재 연결 포트를 확인하세요. 등록이 해제됐다면 다시 페어링하세요.",
                { session.connect(number) }) {
                ConnectionPrefs.saveConnectAddress(this, "127.0.0.1", number)
                setResult(Activity.RESULT_OK)
                finish()
            }
        }
    }

    private var reconnect = false
    private val permission = registerForActivityResult(
        androidx.activity.result.contract.ActivityResultContracts.RequestMultiplePermissions()
    ) { grants ->
        if (grants.isNotEmpty() && grants.values.all { it }) startSearch()
        else status.text = "알림과 검색 권한이 필요합니다. 아래 수동 연결도 사용할 수 있어요."
    }

    private fun developerEnabled() = Settings.Global.getInt(contentResolver,
        Settings.Global.DEVELOPMENT_SETTINGS_ENABLED, 0) == 1

    private fun openPage(action: String) {
        runCatching { startActivity(Intent(action)) }
            .onFailure { status.text = "기기 설정에서 해당 화면을 직접 열어 주세요." }
    }

    private fun requestSearch(known: Boolean) {
        if (!developerEnabled()) {
            status.text = "먼저 아래 안내에 따라 개발자 옵션을 켜 주세요."
            return
        }
        if (PairingService.active) {
            openPage(Settings.ACTION_APPLICATION_DEVELOPMENT_SETTINGS)
            return
        }
        reconnect = known
        val needed = mutableListOf<String>()
        if (android.os.Build.VERSION.SDK_INT >= 33) needed.add(android.Manifest.permission.POST_NOTIFICATIONS)
        if (android.os.Build.VERSION.SDK_INT >= 37) needed.add("android.permission.ACCESS_LOCAL_NETWORK")
        val missing = needed.filter { checkSelfPermission(it) != android.content.pm.PackageManager.PERMISSION_GRANTED }
        if (missing.isEmpty()) startSearch() else permission.launch(missing.toTypedArray())
    }

    private fun startSearch() {
        val manager = getSystemService(android.app.NotificationManager::class.java)
        if (!manager.areNotificationsEnabled() ||
            manager.getNotificationChannel(PairingService.CHANNEL)?.importance == android.app.NotificationManager.IMPORTANCE_NONE) {
            status.text = "패처 알림을 켜거나 수동 연결을 이용하세요."
            return
        }
        manager.cancel(PairingService.ID + 1)
        findViewById<android.view.View>(R.id.manualFields).visibility = android.view.View.GONE
        runCatching {
            startForegroundService(Intent(this, PairingService::class.java)
                .setAction(if (reconnect) PairingService.RECONNECT else PairingService.START))
            status.text = "약 2분간 검색합니다. 알림에서 진행 상황을 확인하세요."
            if (!reconnect) openPage(Settings.ACTION_APPLICATION_DEVELOPMENT_SETTINGS)
        }.onFailure { status.text = "자동 검색을 시작할 수 없습니다. 수동 연결을 이용하세요." }
    }

    private val poll = object : Runnable {
        override fun run() {
            if (PairingService.active) status.postDelayed(this, 500)
            else if (session.isConnected() && !isFinishing && pair.isEnabled) {
                setResult(Activity.RESULT_OK)
                finish()
            }
        }
    }

    override fun onResume() {
        super.onResume()
        findViewById<android.view.View>(R.id.developerGuide).visibility =
            if (developerEnabled()) android.view.View.GONE else android.view.View.VISIBLE
        status.postDelayed(poll, 500)
    }

    override fun onPause() {
        status.removeCallbacks(poll)
        super.onPause()
    }

    private fun readPort(field: EditText): Int? {
        val value = WirelessInput.port(field.text.toString())
        if (value == null) field.error = "주소에서 콜론 다음의 포트 번호만 입력하세요."
        return value
    }

    private fun perform(message: String, error: String, work: () -> Boolean, done: () -> Unit) {
        pair.isEnabled = false
        connect.isEnabled = false
        status.text = message
        worker.execute {
            val success = runCatching(work).getOrDefault(false)
            runOnUiThread {
                if (isDestroyed || isFinishing) return@runOnUiThread
                pair.isEnabled = true
                connect.isEnabled = true
                if (success) done() else status.text = error
            }
        }
    }

    override fun onDestroy() {
        worker.shutdownNow()
        super.onDestroy()
    }
}
