package com.deabbo.mtgakrpatcher

import org.junit.Assert.*
import org.junit.Test
import java.net.URI
import java.io.ByteArrayOutputStream

class UpdatePolicyTest {
    @Test fun onlyReleaseAssets() {
        assertEquals(4, UpdatePolicy.code("mtga_KR_patcher-android-4.apk"))
        listOf("mtga_KR_patcher.apk", "../mtga_KR_patcher-android-4.apk", "mtga_KR_patcher-android-04.apk",
            "mtga_KR_patcher-android-9999999999.apk").forEach { assertNull(UpdatePolicy.code(it)) }
        assertTrue(UpdatePolicy.trusted(URI("https://release-assets.githubusercontent.com/a")))
        listOf("http://github.com", "https://github.com.invalid", "https://x@github.com", "https://github.com:443")
            .forEach { assertFalse(UpdatePolicy.trusted(URI(it))) }
    }

    @Test fun rejectDowngradeAndWrongSigner() {
        fun check(code: Long, pkg: String = "app", signer: Byte = 1, expected: Int = 4) =
            UpdatePolicy.accept(expected, 3, code, "app", pkg, byteArrayOf(1), byteArrayOf(signer))
        assertTrue(check(4))
        assertFalse(check(4, signer = 2))
        assertFalse(check(4, pkg = "other"))
        assertFalse(check(5))
        assertFalse(check(3, expected = 3))
        assertFalse(check(2, expected = 2))
    }

    @Test fun boundedHash() {
        val out = ByteArrayOutputStream()
        assertEquals("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
            UpdatePolicy.copy("abc".byteInputStream(), out, 3))
        assertThrows(IllegalArgumentException::class.java) { UpdatePolicy.copy("abcd".byteInputStream(), out, 3) }
    }
}
