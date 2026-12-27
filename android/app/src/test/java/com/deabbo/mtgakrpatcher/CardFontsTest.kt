package com.deabbo.mtgakrpatcher

import java.io.File
import java.nio.file.Files
import org.junit.Assert.*
import org.junit.Assume.assumeTrue
import org.junit.Test

class CardFontsTest {
    @Test fun unsupportedBundleIsRejectedBeforeWriting() {
        val dir = Files.createTempDirectory("font-test").toFile()
        try {
            val file = File(dir, "input").apply { writeBytes(ByteArray(100)) }
            assertTrue(runCatching { CardBundle.unpack(file, "other.mtga") }.isFailure)
            assertTrue(runCatching { CardBundle.unpack(file, "Fonts_12345678-" + "1".repeat(32) + ".mtga") }.isFailure)
            assertTrue(runCatching { CardFonts(ByteArray(4096), 125, 0) { true } }.isFailure)
        } finally { dir.deleteRecursively() }
    }

    @Test fun unityDirectoryIsCompressedAndBlocksRoundTrip() {
        val work = Files.createTempDirectory("font-bundle").toFile()
        try {
            val name = "Fonts_12345678-" + "a".repeat(32) + ".mtga"
            val asset = File(work, "asset")
            val source = File(work, "source")
            val out = File(work, name)
            val restored = File(work, "decoded")
            val block = 131072
            val random = java.util.Random(27L)
            val raw = ByteArray(block + 211) { (it % 17).toByte() }
            asset.writeBytes(raw)
            for (delta in -4..1) {
                val stream = ByteArray(3 * block + delta - raw.size).also(random::nextBytes)
                source.writeBytes(ByteArray(97) + stream)
                val entry = CardBundle.Entry("CAB-" + "f".repeat(32), 97, 97 + stream.size, 0x12345678)
                CardBundle.pack(entry, asset, source, out)
                java.io.RandomAccessFile(out, "r").use {
                    it.seek(32)
                    val compressed = it.readInt()
                    val plain = it.readInt()
                    assertTrue(compressed in 1 until plain)
                    assertEquals(0x242, it.readInt())
                }
                val result = CardBundle.unpack(out, name, restored)
                assertEquals(raw.size, result.size)
                assertArrayEquals(raw + stream, restored.readBytes().copyOf(result.total - 4))
            }
        } finally { work.deleteRecursively() }
    }

    // Optional local comparison. Never commit or fetch game files during CI.
    @Test fun androidBundleMatchesDesktopEditor() {
        val base = File("../../build/phone-review")
        val cases = File(base, "reference.txt")
        assumeTrue(cases.isFile)
        val sources = base.listFiles()!!.single { it.name.startsWith("Fonts_") }
        val fields = base.listFiles()!!.single { it.name.startsWith("Bucket_Card.FieldFont_0_") }
        val work = Files.createTempDirectory("font-test").toFile()
        try {
            for (row in cases.readLines()) {
                val (font, first, second) = row.split(" ")
                val bytes = File("../../app/fonts/$font/$font-Regular.ttf").readBytes()
                val coverage = FontCoverage(bytes)
                val a = File(work, "first")
                val b = File(work, "second")
                CardFonts(bytes, 110, 0, coverage::has)
                    .build(sources, fields, sources.name, fields.name, a, b, work)
                for ((out, original, hash) in listOf(Triple(a, sources, first), Triple(b, fields, second))) {
                    val raw = File(work, "checked")
                    java.io.RandomAccessFile(out, "r").use {
                        it.seek(32)
                        assertTrue("Unity requires a compact bundle directory", it.readInt() < it.readInt())
                    }
                    val entry = CardBundle.unpack(out, original.name, raw)
                    java.io.RandomAccessFile(raw, "rw").use { it.setLength(entry.size.toLong()) }
                    assertEquals(font + " " + original.name, hash, DbTransfer.sha256(raw))
                }
            }
        } finally { work.deleteRecursively() }
    }
}
