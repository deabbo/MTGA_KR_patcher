package com.deabbo.mtgakrpatcher

import java.io.InputStream
import java.io.OutputStream
import java.net.URI
import java.security.MessageDigest

internal object UpdatePolicy {
    const val MAX_APK = 96L * 1024 * 1024
    private val name = Regex("mtga_KR_patcher-android-([1-9][0-9]{0,9})[.]apk")
    fun code(filename: String) = name.matchEntire(filename)?.groupValues?.get(1)?.toIntOrNull()
    fun trusted(uri: URI) = uri.scheme == "https" && uri.userInfo == null && uri.port == -1 &&
        uri.host in setOf("api.github.com", "github.com", "release-assets.githubusercontent.com", "objects.githubusercontent.com")

    fun copy(input: InputStream, out: OutputStream, limit: Long): String {
        val hash = MessageDigest.getInstance("SHA-256")
        val buffer = ByteArray(32768)
        var count = 0L
        while (true) {
            val n = input.read(buffer)
            if (n < 0) break
            count += n
            require(count <= limit)
            hash.update(buffer, 0, n)
            out.write(buffer, 0, n)
        }
        return hash.digest().joinToString("") { "%02x".format(it) }
    }

    fun accept(expected: Int, current: Long, candidate: Long, own: String, pkg: String?,
               installed: ByteArray, signing: ByteArray) =
        expected.toLong() == candidate && candidate > current && own == pkg &&
            installed.isNotEmpty() && installed.contentEquals(signing)
}
