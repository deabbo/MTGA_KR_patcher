package com.deabbo.mtgakrpatcher

import java.io.ByteArrayOutputStream
import java.io.DataInputStream
import java.nio.file.Files
import org.junit.Assert.*
import org.junit.Test

class AdbDirectFileAccessTest {
    private val fonts = WirelessInput.ASSETS + "/Fonts_12345678-" + "a".repeat(32) + ".mtga"
    private val fields = fonts.replace("Fonts_", "Bucket_Card.FieldFont_0_")
    private val db = WirelessInput.RAW + "/Raw_CardDatabase_1234.mtga"

    private fun transfer(path: String, corrupt: Boolean = false, external: Boolean = false) {
        val local = Files.createTempFile("direct", ".test").toFile()
        try {
            val commands = mutableListOf<String>()
            var staged = ""
            var before = ""
            val channel = object : AdbFileChannel {
                override fun shell(command: String): String {
                    commands += command
                    return when {
                        command == "sha256sum '$path'" ->
                            if (external && staged.isNotEmpty()) "e".repeat(64) else before
                        staged.isNotEmpty() && command == "sha256sum '$staged'" ->
                            if (corrupt) "0".repeat(64) else DbTransfer.sha256(local)
                        else -> ""
                    }
                }

                override fun sync(block: (AdbSync) -> Unit) {
                    val read = before == DbTransfer.sha256(local)
                    val reply = if (read) "DONE" else "OKAY"
                    val wire = ByteArrayOutputStream()
                    block(AdbSync((reply.toByteArray() + ByteArray(4)).inputStream(), wire))
                    val req = DataInputStream(wire.toByteArray().inputStream())
                    assertEquals(if (read) "RECV" else "SEND", String(ByteArray(4).also(req::readFully)))
                    val name = String(ByteArray(Integer.reverseBytes(req.readInt())).also(req::readFully))
                    if (read) assertEquals(path, name)
                    else {
                        staged = name.removeSuffix(",33188")
                        assertTrue(staged.startsWith("$path."))
                        assertTrue(staged.endsWith(".tmp"))
                    }
                }
            }
            val access = AdbDirectFileAccess(channel)
            before = DbTransfer.sha256(local)
            access.pullToLocal(path, local)
            local.writeText("updated")
            if (corrupt || external) {
                assertThrows(IllegalStateException::class.java) { access.pushFromLocal(local, path) }
                assertTrue(commands.none { "mv -f" in it })
                assertEquals("rm -f '$staged'", commands.last())
            } else {
                access.pushFromLocal(local, path)
                assertTrue(commands.last().contains("mv -f '$staged' '$path'"))
            }
            assertTrue(commands.contains("sha256sum '$staged'"))
            assertFalse(WirelessInput.validPath(staged))
            val calls = commands.size
            for (bad in listOf(staged, "$path.tmp", "$path/../other", "$path'")) {
                assertThrows(IllegalArgumentException::class.java) { access.remoteHash(bad) }
            }
            assertEquals(calls, commands.size)
        } finally { local.delete() }
    }

    @Test fun validateStagedFileWithoutOpeningPublicAccess() {
        for (file in listOf(fonts, fields, db)) transfer(file)
    }
    @Test fun interruptedUploadDoesNotReplaceOriginal() = transfer(fonts, corrupt = true)
    @Test fun changedOriginalIsNotOverwritten() = transfer(fields, external = true)
}
