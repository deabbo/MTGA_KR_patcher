package com.deabbo.mtgakrpatcher

import java.io.File
import java.nio.file.Files
import java.nio.file.StandardCopyOption
import java.util.Properties

/** Per-installation backups. The live digest and the requested revision must both match. */
internal class PatchSession(private val access: PrivilegedFileAccess, private val store: File,
                            private val work: File, private val log: (String) -> Unit) {
    private val index = File(store, "installed.properties")
    private val records = Properties()
    private val changes = mutableListOf<Change>()
    private data class Change(val path: String, val before: File, val after: File,
                              val oldHash: String, val newHash: String)
    class Input(val path: String, val source: File, val result: File, val current: File,
                val digest: String, val revision: String)

    init {
        check(store.isDirectory || store.mkdirs())
        if (index.isFile) index.inputStream().use(records::load)
    }

    private fun persist() {
        val temp = File(store, "pending")
        temp.outputStream().use { records.store(it, null); it.fd.sync() }
        Files.move(temp.toPath(), index.toPath(), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
    }

    private fun hash(path: String): String {
        require(WirelessInput.validPath(path))
        return access.remoteHash(path).also { require(it.matches(Regex("[a-f0-9]{64}"))) }
    }

    private fun original(key: String): File {
        require(key.matches(Regex("[a-f0-9]{64}")))
        return File(store, "$key.bak").also {
            check(it.isFile && DbTransfer.sha256(it) == key) { "백업 검증에 실패했습니다. 게임 파일을 유지합니다." }
        }
    }

    fun matches(path: String, revision: String): Boolean {
        val actual = hash(path)
        return records.getProperty("$path.revision") == revision && records.getProperty("$path.after") == actual
    }

    fun prepare(path: String, revision: String): Input {
        val actual = hash(path)
        val existing = records.getProperty("$path.before")
        check(existing == null || actual == existing || actual == records.getProperty("$path.after") ||
            actual == records.getProperty("$path.previous")) {
            "게임 파일이 외부에서 변경되어 교체를 중단했습니다. Arena의 파일 검사를 먼저 완료하세요."
        }
        val current = File(work, File(path).name + ".input")
        access.pullToLocal(path, current)
        check(DbTransfer.sha256(current) == actual) { "파일이 변경되어 작업을 중단했습니다." }
        val source = if (existing == null) {
            val saved = File(store, "$actual.bak")
            if (!saved.exists()) {
                val temp = File(store, "backup.tmp")
                current.copyTo(temp, overwrite = true)
                check(DbTransfer.sha256(temp) == actual)
                Files.move(temp.toPath(), saved.toPath(), StandardCopyOption.ATOMIC_MOVE)
            }
            original(actual)
        } else original(existing)
        return Input(path, source, File(work, File(path).name), current, actual, revision)
    }

    fun stage(input: Input) {
        val after = DbTransfer.sha256(input.result)
        val path = input.path
        records["$path.before"] = input.source.nameWithoutExtension
        records["$path.previous"] = input.digest
        records["$path.after"] = after
        records["$path.revision"] = input.revision
        if (input.digest != after) changes += Change(path, input.current, input.result, input.digest, after)
    }

    fun hasFontBackup() = records.stringPropertyNames().any {
        it.startsWith(WirelessInput.ASSETS + "/") && it.endsWith(".revision")
    }

    fun restore(paths: List<String>) {
        var found = false
        for (path in paths) {
            val key = records.getProperty("$path.before") ?: continue
            found = true
            val input = prepare(path, "")
            if (input.digest != key) changes += Change(path, input.current, input.source, input.digest, key)
            records["$path.previous"] = input.digest
            records["$path.after"] = key
            records.remove("$path.revision")
        }
        check(found) { "현재 게임 버전에서 이 앱이 만든 백업이 없습니다. 파일을 삭제하지 않았습니다." }
    }

    fun commit(): Boolean {
        check(!access.arenaRunning()) { "Arena를 완전히 종료하고 다시 시도하세요." }
        val saved = Properties().also { props -> if (index.exists()) index.inputStream().use(props::load) }
        val applied = mutableListOf<Change>()
        try {
            for (change in changes) {
                check(hash(change.path) == change.oldHash) { "작업 중 게임 파일이 변경되었습니다." }
            }
            if (saved != records) persist()
            for (change in changes) {
                check(!access.arenaRunning()) { "게임이 실행되어 교체를 중단했습니다." }
                applied += change
                access.pushFromLocal(change.after, change.path)
                check(hash(change.path) == change.newHash) { "전송 결과가 다릅니다." }
            }
            return changes.isNotEmpty()
        } catch (failure: Exception) {
            var restored = true
            for (change in applied.asReversed()) {
                try {
                    val current = hash(change.path)
                    if (current == change.oldHash) continue
                    check(current == change.newHash)
                    val copy = File(work, "verify.tmp")
                    access.pullToLocal(change.path, copy)
                    check(DbTransfer.sha256(copy) == current)
                    access.pushFromLocal(change.before, change.path)
                    check(hash(change.path) == change.oldHash)
                } catch (_: Exception) { restored = false }
            }
            if (restored) {
                records.clear()
                records.putAll(saved)
                persist()
            } else log("일부 파일을 되돌리지 못했습니다. 게임을 열지 말고 연결 후 백업 복원을 실행하세요.")
            throw failure
        }
    }
}
