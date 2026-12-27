package com.deabbo.mtgakrpatcher

import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.DataInputStream
import java.io.IOException
import java.nio.ByteBuffer
import java.nio.ByteOrder
import org.junit.Assert.*
import org.junit.Test

class WirelessTest {
    private fun header(tag: String, size: Int) = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN)
        .put(tag.toByteArray()).putInt(size).array()

    @Test fun inputValidation() {
        assertTrue(WirelessInput.validCode("001234"))
        for (value in listOf("12345", "1234567", "12345a", "１２３４５６")) {
            assertFalse(WirelessInput.validCode(value))
        }
        for (value in listOf("0", "-5", "65536", "host:12", "1;id", "")) assertNull(WirelessInput.port(value))
        assertEquals(65535, WirelessInput.port("65535"))
    }

    @Test fun onlyArenaFiles() {
        val path = WirelessInput.RAW + "/Raw_CardDatabase_abc123.mtga"
        assertTrue(WirelessInput.validPath(path))
        assertFalse(WirelessInput.validPath(path + ".tmp"))
        assertFalse(WirelessInput.validPath(path.replace("abc123", "../other")))
        assertFalse(WirelessInput.validPath(path.replace("abc123", "x'y")))
    }

    @Test fun binaryTransfer() {
        val data = ByteArray(180000) { it.toByte() }
        val sent = ByteArrayOutputStream()
        AdbSync(header("OKAY", 0).inputStream(), sent).push(data.inputStream(), "/sample")
        val raw = DataInputStream(sent.toByteArray().inputStream())
        fun tag() = String(ByteArray(4).also { raw.readFully(it) })
        fun size() = Integer.reverseBytes(raw.readInt())
        assertEquals("SEND", tag())
        assertEquals("/sample,33188", String(ByteArray(size()).also { raw.readFully(it) }))
        val frames = ByteArrayOutputStream()
        while (true) {
            val type = tag()
            if (type == "DONE") break
            assertEquals("DATA", type)
            val n = size()
            assertTrue(n in 1..65536)
            frames.write(header("DATA", n))
            frames.write(ByteArray(n).also { raw.readFully(it) })
        }
        frames.write(header("DONE", 0))
        val dest = ByteArrayOutputStream()
        AdbSync(frames.toByteArray().inputStream(), ByteArrayOutputStream()).pull("/sample", dest)
        assertArrayEquals(data, dest.toByteArray())
    }

    @Test fun interruptedAndFailedTransfers() {
        for (bytes in listOf(header("DATA", 9), header("DATA", 65537), header("FAIL", 0))) {
            assertThrows(IOException::class.java) {
                AdbSync(bytes.inputStream(), ByteArrayOutputStream()).pull("/sample", ByteArrayOutputStream())
            }
        }
        assertThrows(IOException::class.java) {
            AdbSync(header("FAIL", 0).inputStream(), ByteArrayOutputStream())
                .push(ByteArrayInputStream(byteArrayOf(1)), "/sample")
        }
    }
}
