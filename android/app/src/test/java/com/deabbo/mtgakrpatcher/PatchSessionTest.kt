package com.deabbo.mtgakrpatcher

import org.junit.Assert.*
import org.junit.Test
import java.io.File
import java.nio.file.Files
import java.security.MessageDigest

class PatchSessionTest {
    private val card = WirelessInput.RAW + "/Raw_CardDatabase_current.mtga"
    private val client = WirelessInput.RAW + "/Raw_ClientLocalization_current.mtga"
    private val data = mutableMapOf(card to "initial card", client to "initial client")
    private var writes = 0
    private var reads = 0
    private var failAt = -1
    private val files = object : PrivilegedFileAccess {
        override fun locateDbPaths() = card to client
        override fun locateFontPaths(): Pair<String, String> = error("not requested")
        override fun remoteHash(path: String) = MessageDigest.getInstance("SHA-256")
            .digest(data.getValue(path).toByteArray()).joinToString("") { "%02x".format(it) }
        override fun pullToLocal(remotePath: String, localFile: File) {
            reads++
            localFile.writeText(data.getValue(remotePath))
        }
        override fun pushFromLocal(localFile: File, remotePath: String) {
            writes++
            if (writes == failAt) error("transfer interrupted")
            data[remotePath] = localFile.readText()
        }
        override fun arenaRunning() = false
    }

    private fun testRun(block: (File) -> Unit) {
        val dir = Files.createTempDirectory("patch-session").toFile()
        try { block(dir) } finally { dir.deleteRecursively() }
    }

    private fun apply(dir: File, revision: String, restore: Boolean = false): Boolean {
        val work = Files.createTempDirectory(dir.toPath(), "work-").toFile()
        val session = PatchSession(files, dir, work) {}
        val paths = listOf(card, client)
        if (restore) session.restore(paths)
        else for (path in paths) {
            if (session.matches(path, revision)) continue
            val item = session.prepare(path, revision)
            item.result.writeText(item.source.readText() + revision)
            session.stage(item)
        }
        return session.commit()
    }

    @Test fun skipUntilDataOrVersionChanges() = testRun { dir ->
        assertTrue(apply(dir, "A"))
        assertFalse(apply(dir, "A"))
        assertEquals(2, writes)
        assertEquals(2, reads)
        assertTrue(apply(dir, "B"))
        assertEquals("initial cardB", data[card])
        assertTrue(apply(dir, "", restore = true))
        assertEquals("initial card", data[card])
        assertTrue(apply(dir, "B"))
        data[client] = "external"
        assertTrue(runCatching { apply(dir, "B") }.isFailure)
        assertEquals("external", data[client])
    }

    @Test fun rollbackBothAndRetry() = testRun { dir ->
        failAt = 2
        assertTrue(runCatching { apply(dir, "A") }.isFailure)
        assertEquals("initial card", data[card])
        assertEquals("initial client", data[client])
        assertTrue(apply(dir, "A"))
    }

    @Test fun rejectMissingBackupsAndUnexpectedBundlePaths() = testRun { dir ->
        assertTrue(runCatching { apply(dir, "", true) }.isFailure)
        assertEquals(0, writes)
        val valid = WirelessInput.ASSETS + "/Fonts_12345678-" + "f".repeat(32) + ".mtga"
        assertTrue(WirelessInput.validPath(valid))
        assertFalse(WirelessInput.validPath(valid.replace("Fonts_", "../Fonts_")))
        assertFalse(WirelessInput.validPath(valid.replace("Fonts_", "Bucket_Card.FieldFont_1_")))
        assertFalse(WirelessInput.validPath(valid + ".tmp"))
    }
}
