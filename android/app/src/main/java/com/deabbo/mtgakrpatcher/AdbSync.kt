package com.deabbo.mtgakrpatcher

import java.io.DataInputStream
import java.io.InputStream
import java.io.OutputStream
import java.io.IOException
import java.nio.ByteBuffer
import java.nio.ByteOrder

/** ADB sync v1. Never use a terminal stream for SQLite bytes. */
internal class AdbSync(input: InputStream, private val output: OutputStream) {
    private val reply = DataInputStream(input)
    private val buffer = ByteArray(65536)

    private fun header(tag: String, size: Int) {
        output.write(ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN)
            .put(tag.toByteArray(Charsets.US_ASCII)).putInt(size).array())
    }

    private fun request(tag: String, path: String) {
        val bytes = path.toByteArray()
        require(bytes.size in 1..1024)
        header(tag, bytes.size)
        output.write(bytes)
        output.flush()
    }

    private fun response(): Pair<String, Int> {
        val tag = ByteArray(4)
        reply.readFully(tag)
        val type = String(tag, Charsets.US_ASCII)
        val size = Integer.reverseBytes(reply.readInt())
        if (type == "FAIL") {
            if (size !in 0..4096) throw IOException("ADB 응답 오류")
            val detail = ByteArray(size)
            reply.readFully(detail)
            throw IOException("ADB 파일 접근 실패: " + String(detail))
        }
        return type to size
    }

    fun pull(path: String, dest: OutputStream) {
        request("RECV", path)
        while (true) {
            val (tag, size) = response()
            if (tag == "DONE") return
            if (tag != "DATA" || size !in 1..buffer.size) throw IOException("ADB 수신 데이터 오류")
            reply.readFully(buffer, 0, size)
            dest.write(buffer, 0, size)
        }
    }

    fun push(source: InputStream, path: String) {
        request("SEND", "$path,33188")
        while (true) {
            val size = source.read(buffer)
            if (size < 0) break
            header("DATA", size)
            output.write(buffer, 0, size)
        }
        header("DONE", (System.currentTimeMillis() / 1000).toInt())
        output.flush()
        if (response().first != "OKAY") throw IOException("ADB 쓰기 완료 응답이 없습니다.")
    }
}
