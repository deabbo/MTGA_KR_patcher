package com.deabbo.mtgakrpatcher

import org.junit.Test
import org.junit.Assert.*
import org.junit.Rule
import org.junit.rules.TemporaryFolder

class DbTransferTest {
    @get:Rule val folder = TemporaryFolder()

    @Test fun failedTransfersPreserveOriginalAndAllowRestore() {
        val raw = folder.newFile("test.mtga").apply { writeText("original") }
        val tmp = folder.newFile("stage").apply { writeText("patched") }
        val old = DbTransfer.sha256(raw)
        val new = DbTransfer.sha256(tmp)
        fun replace() = DbTransfer.replace(raw, tmp, old, new)
        assertThrows(IllegalStateException::class.java) { DbTransfer.replace(raw, tmp, old, old) }
        assertThrows(IllegalStateException::class.java) { DbTransfer.replace(raw, tmp, new, new) }
        val wal = folder.newFile("test.mtga-wal")
        assertThrows(IllegalStateException::class.java) { replace() }
        assertEquals("original", raw.readText())
        assertTrue(wal.delete())
        replace()
        assertEquals("patched", raw.readText())
        tmp.writeText("original")
        DbTransfer.replace(raw, tmp, new, old)
        assertEquals("original", raw.readText())
    }
}
