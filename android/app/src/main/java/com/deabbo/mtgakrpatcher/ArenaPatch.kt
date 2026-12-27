package com.deabbo.mtgakrpatcher

import android.database.sqlite.SQLiteDatabase
import java.io.File
import java.nio.file.Files
import java.security.MessageDigest

internal data class FontChoice(val bytes: ByteArray, val size: Int, val weight: Int)
internal data class PatchOptions(val korean: Boolean, val english: Boolean, val restore: Boolean,
                                 val name: String?, val size: Int, val weight: Int)

internal class ArenaPatch(private val access: PrivilegedFileAccess, private val backup: File,
                          private val cache: File, private val log: (String) -> Unit) {
    private fun digest(bytes: ByteArray) = MessageDigest.getInstance("SHA-256").digest(bytes)
        .joinToString("") { "%02x".format(it) }

    private fun database(session: PatchSession, remote: String, revision: String, edit: (File) -> Unit) {
        if (session.matches(remote, revision)) return
        val item = session.prepare(remote, revision)
        item.source.copyTo(item.result)
        edit(item.result)
        SQLiteDatabase.openDatabase(item.result.path, null, SQLiteDatabase.OPEN_READONLY).use { db ->
            db.rawQuery("PRAGMA quick_check", null).use { row ->
                check(row.moveToFirst() && row.getString(0) == "ok") { "DB 무결성 검사에 실패했습니다." }
            }
        }
        session.stage(item)
    }

    private fun fonts(session: PatchSession, choice: FontChoice, work: File) {
        val (first, second) = access.locateFontPaths()
        val revision = "font-2:" + digest(choice.bytes) + ":" + choice.size + ":" + choice.weight
        if (session.matches(first, revision) && session.matches(second, revision)) return
        log("카드 제목과 본문 글꼴을 준비합니다.")
        val a = session.prepare(first, revision)
        val b = session.prepare(second, revision)
        val coverage = try {
            FontCoverage(choice.bytes)
        } catch (e: IllegalArgumentException) {
            throw IllegalArgumentException("글꼴을 읽을 수 없습니다. 한글을 지원하는 TTF 또는 OTF를 선택하세요.", e)
        }
        try {
            CardFonts(choice.bytes, choice.size, choice.weight, coverage::has).build(
                a.source, b.source, File(first).name, File(second).name, a.result, b.result, work)
        } catch (e: IllegalArgumentException) {
            throw IllegalArgumentException("현재 Arena 카드 글꼴의 파일 구조나 설정을 지원하지 않습니다. 원본을 유지합니다.", e)
        }
        session.stage(a)
        session.stage(b)
    }

    fun run(options: PatchOptions, client: String?, cards: String?, choice: FontChoice?): Boolean {
        val work = Files.createTempDirectory(cache.toPath(), "patch-").toFile()
        try {
            val session = PatchSession(access, backup, work, log)
            if (options.restore) {
                val db = access.locateDbPaths()
                val paths = listOfNotNull(db.first, db.second).toMutableList()
                if (session.hasFontBackup()) paths.addAll(access.locateFontPaths().toList())
                session.restore(paths)
            } else {
                if (options.korean || options.english) {
                    val (cardPath, clientPath) = access.locateDbPaths()
                    checkNotNull(cardPath) { "카드 파일을 찾지 못했습니다. Arena의 다운로드를 완료하세요." }
                    if (options.korean) {
                        checkNotNull(clientPath) { "메뉴 번역 파일을 찾지 못했습니다." }
                        check(client != null && cards != null) { "교정본을 확인할 수 없어 원본을 유지합니다." }
                        database(session, clientPath, "client-1:" + digest(client.toByteArray())) {
                            LocalizationPatcher.patchClientLocalization(it, client, log)
                        }
                    }
                    val revision = "cards-1:" + options.english + ":" +
                        if (options.korean) digest(requireNotNull(cards).toByteArray()) else "original"
                    database(session, cardPath, revision) {
                        if (options.korean) {
                            LocalizationPatcher.patchCardText(it, cards, log)
                            LocalizationPatcher.patchSneakKeyword(it, log)
                            LocalizationPatcher.patchVanishingKeyword(it, log)
                            LocalizationPatcher.patchNoTranslationNeeded(it, log)
                        }
                        if (options.english) LocalizationPatcher.patchEnglishNamesOnly(it, log)
                    }
                }
                if (choice != null) fonts(session, choice, work)
            }
            return session.commit()
        } finally { work.deleteRecursively() }
    }
}
