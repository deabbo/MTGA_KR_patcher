package com.deabbo.mtgakrpatcher

import java.io.File
import java.util.UUID

internal interface AdbFileChannel {
    fun shell(command: String): String
    fun sync(block: (AdbSync) -> Unit)
}

internal class AdbDirectFileAccess(private val session: AdbFileChannel) : PrivilegedFileAccess {
    private val originals = mutableMapOf<String, String>()

    override fun locateDbPaths(): Pair<String?, String?> {
        val dir = WirelessInput.RAW
        val lines = session.shell("find '$dir' -maxdepth 1 -type f -name 'Raw_*.mtga'").lines()
            .filter(WirelessInput::validPath)
        fun find(prefix: String): String? {
            val matches = lines.filter { it.startsWith("$dir/Raw_${prefix}_") }
            check(matches.size <= 1) { "DB 파일이 여러 개입니다. 게임 업데이트를 먼저 완료하세요." }
            return matches.singleOrNull()
        }
        return find("CardDatabase") to find("ClientLocalization")
    }

    override fun locateFontPaths(): Pair<String, String> {
        val dir = WirelessInput.ASSETS
        return WirelessInput.fontPaths(session.shell("find '$dir' -maxdepth 1 -type f -name '*Font*.mtga'").lines())
    }

    override fun remoteHash(path: String): String {
        require(WirelessInput.validPath(path)) { "허용된 Arena 파일 경로가 아닙니다." }
        return checksum(path)
    }

    // Only a validated game path or the private staging path generated in pushFromLocal.
    private fun checksum(path: String): String {
        val hash = session.shell("sha256sum '$path'").substringBefore(' ')
        check(hash.matches(Regex("[0-9a-f]{64}"))) { "원격 파일 검증 실패" }
        return hash
    }

    override fun pullToLocal(remotePath: String, localFile: File) {
        require(WirelessInput.validPath(remotePath)) { "허용된 Arena 파일 경로가 아닙니다." }
        val original = remoteHash(remotePath)
        try {
            localFile.outputStream().use { output -> session.sync { it.pull(remotePath, output) } }
            check(DbTransfer.sha256(localFile) == original) { "게임 파일 수신 검증 실패" }
            originals[remotePath] = original
        } catch (e: Exception) {
            localFile.delete()
            throw e
        }
    }

    override fun pushFromLocal(localFile: File, remotePath: String) {
        require(WirelessInput.validPath(remotePath)) { "허용된 Arena 파일 경로가 아닙니다." }
        val original = checkNotNull(originals.remove(remotePath))
        val updated = DbTransfer.sha256(localFile)
        if (updated == original) return
        val temp = "$remotePath.${UUID.randomUUID()}.tmp"
        try {
            localFile.inputStream().use { input -> session.sync { it.push(input, temp) } }
            check(checksum(temp) == updated) { "임시 파일 전송 검증에 실패했습니다. 원본을 유지합니다." }
            check(remoteHash(remotePath) == original) { "원본이 변경됐습니다. 게임을 종료한 뒤 다시 시도하세요." }
            session.shell("test ! -e '$remotePath-wal' && test ! -e '$remotePath-journal' && mv -f '$temp' '$remotePath'")
        } catch (e: Exception) {
            runCatching { session.shell("rm -f '$temp'") }
            throw e
        }
    }

    override fun arenaRunning(): Boolean =
        session.shell("if /system/bin/pidof com.wizards.mtga >/dev/null; then echo busy; else echo idle; fi").trim() != "idle"
}
