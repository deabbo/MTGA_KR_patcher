package com.deabbo.mtgakrpatcher

import java.io.File
import java.nio.file.Files
import java.nio.file.StandardCopyOption
import java.security.MessageDigest

internal object DbTransfer {
    fun sha256(file: File): String {
        val digest = MessageDigest.getInstance("SHA-256")
        file.inputStream().use { input ->
            val buffer = ByteArray(65536)
            while (true) {
                val n = input.read(buffer)
                if (n < 0) break
                digest.update(buffer, 0, n)
            }
        }
        return digest.digest().joinToString("") { "%02x".format(it) }
    }

    fun replace(original: File, staged: File, before: String, after: String) {
        require(original.parentFile == staged.parentFile && original != staged)
        check(staged.isFile && staged.length() > 0 && sha256(staged) == after) { "전송 검증 실패" }
        check(sha256(original) == before) { "원본이 변경됐습니다. 게임을 종료하세요." }
        check(!File(original.path + "-wal").exists() && !File(original.path + "-journal").exists()) {
            "게임에서 DB를 사용 중입니다."
        }
        Files.move(staged.toPath(), original.toPath(),
            StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
    }
}
