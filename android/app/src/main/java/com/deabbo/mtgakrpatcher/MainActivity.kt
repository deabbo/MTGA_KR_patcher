package com.deabbo.mtgakrpatcher

import android.content.ComponentName
import android.content.Intent
import android.content.ServiceConnection
import android.content.pm.PackageManager
import android.net.Uri
import android.os.Bundle
import android.os.IBinder
import android.util.Log
import android.view.View
import android.widget.Button
import android.widget.CheckBox
import android.widget.TextView
import androidx.activity.result.contract.ActivityResultContracts
import androidx.appcompat.app.AlertDialog
import androidx.appcompat.app.AppCompatActivity
import rikka.shizuku.Shizuku
import java.io.File
import java.net.HttpURLConnection
import java.net.URL

class MainActivity : AppCompatActivity() {

    companion object {
        private const val TAG = "MainActivity"
        private const val SHIZUKU_PERMISSION_REQUEST_CODE = 1001
        private const val PREF_GUIDE_SHOWN = "guide_shown"

        private const val CLIENT_JSON_URL =
            "https://raw.githubusercontent.com/deabbo/MTGAPI_Ko/main/corrections/client.json"
        private const val CARD_JSON_URL =
            "https://raw.githubusercontent.com/deabbo/MTGAPI_Ko/main/corrections/cards.json"
    }

    private lateinit var statusText: TextView
    private lateinit var logText: TextView
    private lateinit var mistranslationCheck: CheckBox
    private lateinit var englishNamesOnlyCheck: CheckBox
    private lateinit var fontControls: FontControls
    private lateinit var openAfter: CheckBox
    private lateinit var launchButton: Button
    private lateinit var restoreButton: Button
    private lateinit var updatesButton: Button
    private lateinit var progressText: TextView
    private var checkingUpdate = false
    private lateinit var runButton: Button
    private lateinit var connectionButton: Button
    private lateinit var shizukuDownloadButton: Button

    /** 연결 방식과 무관하게, 패치 로직은 이 인터페이스로만 파일에 접근합니다. */
    private var patching = false
    private var fileAccess: PrivilegedFileAccess? = null
        set(value) {
            field = value
            if (::runButton.isInitialized) updateUiState()
        }

    private fun shizukuMode() = ConnectionPrefs.getMode(this) == ConnectionPrefs.Mode.SHIZUKU

    private var adbSession: AdbSessionManager? = null

    private var restore: DirectReconnect? = null
    private var pairingOpen = false

    override fun onResume() {
        super.onResume()
        if (!isGuideShowing && !pairingOpen && !patching && !PairingService.active &&
            ConnectionPrefs.getMode(this) == ConnectionPrefs.Mode.ADB_DIRECT &&
            ConnectionPrefs.hasSavedAddress(this)) {
            val session = adbSession ?: AdbSessionManager(applicationContext).also { adbSession = it }
            val reconnect = restore ?: DirectReconnect(this, session).also { restore = it }
            if (reconnect.checking) return
            fileAccess = null
            statusText.text = "이 기기의 페어링 상태를 확인하고 있어요."
            reconnect.start { ok ->
                if (!isFinishing && !isDestroyed && !pairingOpen && !shizukuMode()) {
                    fileAccess = if (ok) AdbDirectFileAccess(session) else null
                    statusText.text = if (ok) "직접 페어링 연결 완료. 게임을 종료하고 패치를 시작하세요."
                        else "무선 디버깅을 켜고 돌아오세요. 등록을 해제했다면 직접 페어링을 다시 선택하세요."
                }
            }
        }
    }

    private var isGuideShowing = false

    // --- Shizuku 전용 상태 ---
    private val userServiceConnection = object : ServiceConnection {
        override fun onServiceConnected(name: ComponentName?, binder: IBinder?) {
            if (shizukuMode() && binder != null && binder.pingBinder()) {
                val service = IUserService.Stub.asInterface(binder)
                fileAccess = ShizukuFileAccess(service)
                statusText.text = "준비 완료 (Shizuku). 옵션을 선택하고 버튼을 누르세요."
            }
        }

        override fun onServiceDisconnected(name: ComponentName?) {
            if (!shizukuMode()) return
            fileAccess = null
            statusText.text = "특권 프로세스 연결이 끊어졌습니다."
        }
    }

    private val permissionResultListener =
        Shizuku.OnRequestPermissionResultListener { requestCode, grantResult ->
            if (shizukuMode() && requestCode == SHIZUKU_PERMISSION_REQUEST_CODE) {
                if (grantResult == PackageManager.PERMISSION_GRANTED) {
                    onShizukuReady()
                } else {
                    statusText.text = "Shizuku 권한이 거부되었습니다. 앱을 다시 실행해 다시 시도하세요."
                }
            }
        }

    private val binderReceivedListener = Shizuku.OnBinderReceivedListener {
        checkShizukuPermission()
    }

    private val binderDeadListener = Shizuku.OnBinderDeadListener {
        if (shizukuMode()) {
            fileAccess = null
            statusText.text = "Shizuku 연결이 끊어졌습니다. 연결 방식을 다시 선택하세요."
        }
    }

    private val pairingLauncher = registerForActivityResult(ActivityResultContracts.StartActivityForResult()) { result ->
        pairingOpen = false
        if (ConnectionPrefs.getMode(this) == ConnectionPrefs.Mode.ADB_DIRECT) {
            val session = adbSession ?: AdbSessionManager(applicationContext).also { adbSession = it }
            if (result.resultCode == RESULT_OK && session.isConnected()) {
                fileAccess = AdbDirectFileAccess(session)
                statusText.text = "무선 디버깅 연결 완료. 게임을 종료하고 패치를 시작하세요."
            } else {
                fileAccess = null
                statusText.text = "무선 디버깅 연결을 취소했습니다. 연결 방식에서 다시 시도하세요."
            }
        }
    }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        setContentView(R.layout.activity_main)

        statusText = findViewById(R.id.statusText)
        logText = findViewById(R.id.logText)
        mistranslationCheck = findViewById(R.id.mistranslationCheck)
        englishNamesOnlyCheck = findViewById(R.id.englishNamesOnlyCheck)
        runButton = findViewById(R.id.runButton)
        connectionButton = findViewById(R.id.connectionButton)
        shizukuDownloadButton = findViewById(R.id.shizukuDownloadButton)
        shizukuDownloadButton.setOnClickListener { openShizukuPlayStorePage() }
        val helpButton = findViewById<Button>(R.id.helpButton)

        helpButton.setOnClickListener { showGuideDialog() }
        connectionButton.setOnClickListener { onConnectionButtonClicked() }

        openAfter = findViewById(R.id.openAfter)
        launchButton = findViewById(R.id.launchGame)
        restoreButton = findViewById(R.id.restoreButton)
        updatesButton = findViewById(R.id.checkUpdates)
        progressText = findViewById(R.id.progressText)
        findViewById<TextView>(R.id.appVersion).text = "v" + BuildConfig.VERSION_NAME
        if (packageManager.getLaunchIntentForPackage("com.deabbo.mtgakrpatcher") != null)
            findViewById<View>(R.id.legacyWarning).visibility = View.VISIBLE
        fontControls = FontControls(this) { if (::fontControls.isInitialized) updateUiState() }
        findViewById<Button>(R.id.importFont).setOnClickListener { fontPicker.launch(arrayOf("*/*")) }
        launchButton.setOnClickListener { launchArena() }
        restoreButton.setOnClickListener { confirmRestore() }
        updatesButton.setOnClickListener { checkAppUpdate(true) }
        val prefs = getPreferences(MODE_PRIVATE)
        for ((box, key) in listOf(mistranslationCheck to "korean", englishNamesOnlyCheck to "english",
                openAfter to "openAfter")) {
            box.isChecked = prefs.getBoolean(key, key != "english")
            box.setOnCheckedChangeListener { _, checked ->
                prefs.edit().putBoolean(key, checked).apply()
                updateUiState()
            }
        }
        runButton.setOnClickListener { runPatch() }
        updateUiState()

        Shizuku.addBinderReceivedListenerSticky(binderReceivedListener)
        Shizuku.addBinderDeadListener(binderDeadListener)
        Shizuku.addRequestPermissionResultListener(permissionResultListener)

        checkAppUpdate()

        // 첫 실행이면 가이드를 먼저 보여주고, 확인을 눌러야만 연결 설정(UNSET일 때 자동으로
        // 뜨는 선택 창)으로 넘어갑니다. 가이드를 보고 있는 동안에는 자동 권한 요청으로 인한 화면 깜빡임을 방지합니다.
        if (!getPreferences(MODE_PRIVATE).getBoolean(PREF_GUIDE_SHOWN, false)) {
            isGuideShowing = true
            showGuideDialog(onConfirm = {
                getPreferences(MODE_PRIVATE).edit().putBoolean(PREF_GUIDE_SHOWN, true).apply()
                isGuideShowing = false
                setupConnectionForCurrentMode()
            })
        } else {
            setupConnectionForCurrentMode()
        }
    }

    override fun onDestroy() {
        restore?.cancel()
        super.onDestroy()
        Shizuku.removeBinderReceivedListener(binderReceivedListener)
        Shizuku.removeBinderDeadListener(binderDeadListener)
        Shizuku.removeRequestPermissionResultListener(permissionResultListener)
        if (ConnectionPrefs.getMode(this) == ConnectionPrefs.Mode.SHIZUKU && fileAccess != null) {
            Shizuku.unbindUserService(buildUserServiceArgs(), userServiceConnection, true)
        }
        if (isFinishing) adbSession?.let { session -> Thread { session.disconnect() }.start() }
    }

    // ============ 연결 방식 선택/설정 ============

    private fun setupConnectionForCurrentMode() {
        val mode = ConnectionPrefs.getMode(this)
        shizukuDownloadButton.visibility = if (shizukuMode()) View.VISIBLE else View.GONE
        when (mode) {
            ConnectionPrefs.Mode.SHIZUKU -> {
                connectionButton.text = "연결 방식 변경 · 다른 앱 사용 (Shizuku)"
                checkShizukuPermission()
            }
            ConnectionPrefs.Mode.ADB_DIRECT -> {
                connectionButton.text = "연결 방식 변경 · 직접 페어링"
                statusText.text = "처음 연결할 때만 직접 페어링을 진행하세요."
                if (adbSession == null) adbSession = AdbSessionManager(applicationContext)
            }
            ConnectionPrefs.Mode.UNSET -> {
                statusText.text = "연결 방식을 선택하세요."
                showConnectionModeChooser()
            }
        }
    }

    /** Play 스토어의 Shizuku 페이지를 엽니다. Play 스토어 앱이 없으면 웹 브라우저로 대체합니다. */
    private fun openShizukuPlayStorePage() {
        val packageId = "moe.shizuku.privileged.api"
        try {
            startActivity(Intent(Intent.ACTION_VIEW, Uri.parse("market://details?id=$packageId")))
        } catch (e: Exception) {
            try {
                startActivity(Intent(Intent.ACTION_VIEW, Uri.parse("https://play.google.com/store/apps/details?id=$packageId")))
            } catch (e2: Exception) {
                appendLog("Play 스토어를 열지 못했습니다: ${e2.message}")
            }
        }
    }

    private fun onConnectionButtonClicked() = showConnectionModeChooser()

    private fun showConnectionModeChooser() {
        val supported = android.os.Build.VERSION.SDK_INT >= 30
        val modes = if (supported) arrayOf("직접 페어링", "다른 앱 사용 (Shizuku 설치 필요)") else arrayOf("다른 앱 사용 (Shizuku 설치 필요)")
        AlertDialog.Builder(this)
            .setTitle(if (supported) "연결 방식 선택" else "직접 연결은 Android 11 이상에서 지원합니다")
            .setItems(modes) { _, index ->
                restore?.cancel()
                restore = null
                val direct = supported && index == 0
                if (direct && fileAccess is ShizukuFileAccess) {
                    runCatching { Shizuku.unbindUserService(buildUserServiceArgs(), userServiceConnection, true) }
                }
                if (!direct) {
                    adbSession?.let { session -> Thread { session.disconnect() }.start() }
                    adbSession = null
                }
                fileAccess = null
                ConnectionPrefs.setMode(this, if (direct) ConnectionPrefs.Mode.ADB_DIRECT else ConnectionPrefs.Mode.SHIZUKU)
                setupConnectionForCurrentMode()
                if (direct) {
                    fileAccess = null
                    pairingOpen = true
                    pairingLauncher.launch(Intent(this, PairingActivity::class.java))
                }
            }
            .setNegativeButton("취소", null)
            .show()
    }

    // --- Shizuku 경로 ---
    private fun checkShizukuPermission() {
        if (ConnectionPrefs.getMode(this) != ConnectionPrefs.Mode.SHIZUKU) return
        if (isGuideShowing) return
        if (!Shizuku.pingBinder()) {
            statusText.text = "Shizuku가 아직 실행되지 않았습니다. Shizuku 앱을 열어 '무선 디버깅으로 시작'을 눌러주세요."
            return
        }
        if (Shizuku.isPreV11()) {
            statusText.text = "Shizuku 버전이 너무 낮습니다. Shizuku 앱을 최신 버전으로 업데이트하세요."
            return
        }
        if (Shizuku.checkSelfPermission() == PackageManager.PERMISSION_GRANTED) {
            onShizukuReady()
        } else {
            statusText.text = "Shizuku 권한을 요청합니다..."
            Shizuku.requestPermission(SHIZUKU_PERMISSION_REQUEST_CODE)
        }
    }

    private fun onShizukuReady() {
        statusText.text = "Shizuku 준비 완료. 특권 프로세스에 연결하는 중..."
        Shizuku.bindUserService(buildUserServiceArgs(), userServiceConnection)
    }

    private fun buildUserServiceArgs(): Shizuku.UserServiceArgs {
        return Shizuku.UserServiceArgs(ComponentName(packageName, UserServiceImpl::class.java.name))
            .daemon(false)
            .processNameSuffix("patcher")
            .debuggable(false)
            .version(BuildConfig.VERSION_CODE)
    }

    // ============ 패치 옵션 UI ============

    private val fontPicker = registerForActivityResult(ActivityResultContracts.OpenDocument()) { uri ->
        if (uri == null || patching) return@registerForActivityResult
        patching = true
        updateUiState()
        Thread {
            val result = runCatching { fontControls.importFile(uri) }
            runOnUiThread {
                if (isDestroyed || isFinishing) return@runOnUiThread
                patching = false
                if (result.isSuccess) fontControls.selectImported()
                else appendLog("32MB 이내의 한글 지원 TTF 또는 OTF 파일을 선택하세요.")
                updateUiState()
            }
        }.start()
    }

    private fun updateUiState() {
        val ready = !patching && fileAccess != null
        connectionButton.isEnabled = !patching
        mistranslationCheck.isEnabled = !patching
        englishNamesOnlyCheck.isEnabled = !patching
        openAfter.isEnabled = !patching
        restoreButton.isEnabled = ready
        launchButton.isEnabled = !patching
        updatesButton.isEnabled = !patching && !checkingUpdate
        fontControls.setEnabled(!patching)
        val selected = mistranslationCheck.isChecked || englishNamesOnlyCheck.isChecked || fontControls.name != null
        runButton.isEnabled = ready && selected
        runButton.text = when {
            patching -> "처리 중…"
            !selected -> "옵션 선택"
            else -> "패치 적용"
        }
    }

    private fun launchArena() {
        val intent = packageManager.getLaunchIntentForPackage("com.wizards.mtga")
        if (intent == null || runCatching { startActivity(intent) }.isFailure)
            appendLog("Arena를 열 수 없습니다. 게임의 설치 상태를 확인하세요.")
    }

    private fun confirmRestore() {
        AlertDialog.Builder(this).setTitle("백업 복원")
            .setMessage("이 버전의 패처가 처음 백업한 번역과 카드 글꼴을 복원할까요? 이전 앱의 변경이 이미 포함돼 있을 수 있습니다.")
            .setPositiveButton("복원") { _, _ -> runPatch(true) }
            .setNegativeButton("취소", null).show()
    }

    private fun runPatch(restoreFiles: Boolean = false) {
        val access = fileAccess ?: return
        if (patching) return
        val options = PatchOptions(!restoreFiles && mistranslationCheck.isChecked,
            !restoreFiles && englishNamesOnlyCheck.isChecked, restoreFiles,
            if (restoreFiles) null else fontControls.name, fontControls.percent, fontControls.strength)
        val launchWhenDone = openAfter.isChecked && !restoreFiles
        logText.text = ""
        patching = true
        updateUiState()
        appendLog(if (restoreFiles) "백업을 확인합니다." else "교정 데이터와 설치 파일을 비교합니다.")
        Thread {
            val result = runCatching {
                check(!access.arenaRunning()) { "Arena를 완전히 종료하고 다시 시도하세요." }
                val client = if (options.korean) fetchText(CLIENT_JSON_URL) else null
                val cards = if (options.korean) fetchText(CARD_JSON_URL) else null
                ArenaPatch(access, File(noBackupFilesDir, "arena-originals"), cacheDir, ::appendLog)
                    .run(options, client, cards, fontControls.read(options))
            }
            runOnUiThread {
                if (isFinishing || isDestroyed) return@runOnUiThread
                patching = false
                updateUiState()
                val error = result.exceptionOrNull()
                when {
                    error != null -> {
                        if (error is android.os.RemoteException || error is java.io.IOException) {
                            if (access is AdbDirectFileAccess) adbSession?.disconnect()
                            fileAccess = null
                            statusText.text = "기기 연결과 저장 공간을 확인하세요."
                        }
                        appendLog("작업 중단 · " + (error.message ?: "파일을 확인할 수 없습니다."))
                    }
                    restoreFiles -> appendLog("백업 복원을 완료했습니다.")
                    !result.getOrThrow() -> {
                        appendLog("변경 사항이 없습니다.")
                        AlertDialog.Builder(this).setTitle("패치 확인")
                            .setMessage("선택한 패치가 이미 적용돼 있습니다. 확인을 누르면 Arena를 실행합니다.")
                            .setPositiveButton("확인") { _, _ -> launchArena() }
                            .setNegativeButton("닫기", null).show()
                    }
                    else -> {
                        appendLog("변경된 파일을 적용했습니다.")
                        if (launchWhenDone) launchArena()
                    }
                }
            }
        }.start()
    }

    // ============ 앱 업데이트 체크 ============

    private var pendingUpdate: VersionChecker.Release? = null
    private val installAccess = registerForActivityResult(ActivityResultContracts.StartActivityForResult()) {
        val update = pendingUpdate
        pendingUpdate = null
        if (update != null && packageManager.canRequestPackageInstalls()) installUpdate(update)
        else appendLog("설치 권한이 없어 업데이트를 취소했습니다.")
    }

    private fun checkAppUpdate(manual: Boolean = false) {
        if (checkingUpdate) return
        if (BuildConfig.DEBUG) {
            if (manual) appendLog("테스트 버전에서는 업데이트를 확인하지 않습니다.")
            return
        }
        checkingUpdate = true
        updatesButton.text = "확인 중…"
        updateUiState()
        Thread {
            val result = runCatching { VersionChecker.check() }
            runOnUiThread {
                if (isFinishing || isDestroyed) return@runOnUiThread
                checkingUpdate = false
                updatesButton.text = "업데이트 확인"
                updateUiState()
                val update = result.getOrNull()
                if (update == null || update.code <= BuildConfig.VERSION_CODE) {
                    if (manual) {
                        val message = when {
                            result.isFailure -> "GitHub에 연결하지 못했습니다. 잠시 후 다시 확인하세요."
                            update == null -> "호환되는 v2 공개 APK가 없습니다. 현재 앱을 유지합니다."
                            update.code == BuildConfig.VERSION_CODE -> "최신 버전을 사용 중입니다."
                            else -> "설치된 빌드가 공개 버전보다 높습니다."
                        }
                        AlertDialog.Builder(this).setTitle("업데이트 확인")
                            .setMessage(message + "\n설치된 버전  " + BuildConfig.VERSION_NAME)
                            .setPositiveButton("확인", null).show()
                    }
                    return@runOnUiThread
                }
                if (patching) return@runOnUiThread
                AlertDialog.Builder(this)
                    .setTitle("패처 업데이트 · 빌드 ${update.code}")
                    .setMessage("GitHub에서 새 APK를 받아 서명과 무결성을 확인합니다. Android가 이 출처의 설치 권한과 설치 승인을 요청할 수 있습니다. 업데이트 후 설치 권한을 다시 끌 수 있습니다.")
                    .setPositiveButton("다운로드 및 설치") { _, _ ->
                        if (packageManager.canRequestPackageInstalls()) installUpdate(update)
                        else {
                            pendingUpdate = update
                            runCatching { installAccess.launch(Intent(android.provider.Settings.ACTION_MANAGE_UNKNOWN_APP_SOURCES,
                                Uri.parse("package:$packageName"))) }.onFailure {
                                pendingUpdate = null
                                appendLog("설치 권한 설정을 열 수 없습니다.")
                            }
                        }
                    }
                    .setNegativeButton("나중에", null).show()
            }
        }.start()
    }

    private fun installUpdate(update: VersionChecker.Release) {
        appendLog("업데이트 다운로드 및 서명 확인 중…")
        Thread {
            val file = runCatching { VersionChecker.prepare(applicationContext, update) }.getOrNull()
            runOnUiThread {
                if (isDestroyed || isFinishing) return@runOnUiThread
                if (file == null) {
                    appendLog("다운로드 또는 서명 검증에 실패하여 설치하지 않았습니다.")
                    return@runOnUiThread
                }
                runCatching {
                    val uri = androidx.core.content.FileProvider.getUriForFile(this, "$packageName.updates", file)
                    startActivity(Intent(Intent.ACTION_VIEW).setDataAndType(uri, "application/vnd.android.package-archive")
                        .addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION))
                }.onFailure { appendLog("시스템 설치 프로그램을 열 수 없습니다.") }
            }
        }.start()
    }

    // ============ 도움말 ============

    private fun showGuideDialog(onConfirm: (() -> Unit)? = null) {
        val message = """
            이 앱은 MTG 아레나(안드로이드)의 한글 오역을 고쳐주는 도구입니다.
            게임을 완전히 종료하고 연결 방식을 선택하세요.

            [직접 페어링 · Android 11 이상]
            1. 신뢰하는 Wi-Fi에 연결한 뒤 직접 페어링을 선택하세요.
            2. 페어링 설정에서 알림을 허용하고 무선 디버깅을 켜세요.
            3. ‘페어링 코드로 기기 페어링’을 눌러 패처 알림에 6자리를 입력하세요.
            4. 이후에는 무선 디버깅이 켜져 있으면 앱에서 자동 연결합니다.
            5. 작업이 끝나면 무선 디버깅을 끄세요.

            [다른 앱 사용 (Shizuku 설치 필요)]
            1. 아래 'Shizuku 앱 설치/열기' 버튼을 누르거나 Play 스토어에서 'Shizuku'를 설치하세요.
            2. 설정 > 개발자 옵션 > 무선 디버깅을 켜세요.
               (개발자 옵션이 안 보이면: 설정 > 휴대전화 정보 > 빌드번호를 7번 연속 탭)
            3. Shizuku 앱을 열고 '무선 디버깅으로 시작' 버튼을 누르세요.
            4. 이 앱으로 돌아와 권한 요청 팝업이 뜨면 '항상 허용'을 누르세요.

            [패치 실행]
            - MTG 아레나를 한 번 이상 실행해서 게임 데이터가 받아져 있어야 합니다.
            - 번역과 카드 글꼴을 선택한 뒤 패치 적용을 누르세요. 변경이 없으면 확인 후 게임이 열립니다.
            - 백업 복원은 첫 적용 직전 상태로 돌아갑니다. 패처를 삭제하면 백업도 사라집니다.

            [주의사항]
            - 기기를 재부팅하면 Shizuku 연결이 끊어집니다. Shizuku 앱에서 다시 시작해주세요.
            - '패치 제거'를 누르면 수정된 파일이 삭제되고, 다음에 게임을 켜면
              정식 원본 파일로 새로 다운로드됩니다.
        """.trimIndent()

        val builder = AlertDialog.Builder(this)
            .setTitle("사용 가이드")
            .setMessage(message)
            .setPositiveButton("확인") { _, _ ->
                onConfirm?.invoke()
            }

        if (onConfirm != null) {
            builder.setCancelable(false)
        }

        builder.show()
    }

    // ============ 유틸 ============

    private fun fetchText(urlString: String): String? {
        return try {
            val conn = (URL(urlString).openConnection() as HttpURLConnection).apply {
                instanceFollowRedirects = false
                connectTimeout = 15_000
                readTimeout = 15_000
                requestMethod = "GET"
            }
            try {
                val code = conn.responseCode
                if (code != HttpURLConnection.HTTP_OK) {
                    appendLog("  - 서버 응답 오류 (HTTP $code): $urlString")
                    return null
                }
                val data = java.io.ByteArrayOutputStream()
                conn.inputStream.use { UpdatePolicy.copy(it, data, 4L * 1024 * 1024) }
                data.toString("UTF-8").also { require(org.json.JSONArray(it).length() > 0) }
            } finally { conn.disconnect() }
        } catch (e: java.net.SocketTimeoutException) {
            Log.e(TAG, "fetchText 시간 초과: $urlString", e)
            appendLog("  - 서버 응답 시간 초과: $urlString")
            null
        } catch (e: java.io.IOException) {
            Log.e(TAG, "fetchText IO 오류: $urlString", e)
            appendLog("  - 네트워크 오류: ${e.message}")
            null
        } catch (e: Exception) {
            Log.e(TAG, "fetchText 알 수 없는 오류: $urlString", e)
            appendLog("  - 알 수 없는 오류로 데이터를 받지 못했습니다: ${e.message}")
            null
        }
    }

    private fun appendLog(message: String) {
        runOnUiThread { progressText.text = message.take(100); logText.append("$message\n") }
    }
}
