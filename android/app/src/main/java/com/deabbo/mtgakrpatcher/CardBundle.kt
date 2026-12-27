package com.deabbo.mtgakrpatcher

import java.io.ByteArrayOutputStream
import java.io.DataInputStream
import java.io.DataOutputStream
import java.io.File
import java.io.RandomAccessFile
import java.util.zip.CRC32
import java.nio.ByteBuffer
import java.nio.ByteOrder

/** Android UnityFS v8 card fonts. Stream texture data instead of holding the atlas in RAM. */
internal object CardBundle {
    private val header = "UnityFS\u0000\u0000\u0000\u0000\b5.x.x\u00000.0.0\u0000".toByteArray()
    private const val LIMIT = 96 * 1024 * 1024
    private const val BLOCK = 131072
    data class Entry(val name: String, val size: Int, val total: Int, val crc: Int)

    private fun decode(bytes: ByteArray, size: Int): ByteArray {
        val out = ByteArray(size)
        var src = 0
        var dest = 0
        fun byte() = bytes[src++].toInt() and 255
        fun length(n: Int): Int {
            var value = n
            if (n == 15) do {
                val extra = byte()
                value += extra
                require(value <= size)
            } while (extra == 255)
            return value
        }
        while (src < bytes.size) {
            val token = byte()
            val literals = length(token ushr 4)
            bytes.copyInto(out, dest, src, src + literals)
            src += literals
            dest += literals
            if (src == bytes.size) break
            val distance = byte() + byte() * 256
            val count = length(token and 15) + 4
            require(distance in 1..dest && dest + count <= size)
            repeat(count) {
                out[dest] = out[dest - distance]
                dest++
            }
        }
        require(dest == size)
        return out
    }

    private fun DataInputStream.name(): String = buildString {
        while (true) {
            val c = readUnsignedByte()
            if (c == 0) break
            require(length < 64)
            append(c.toChar())
        }
    }

    fun unpack(file: File, filename: String, into: File? = null): Entry {
        val match = Regex("(?:Fonts|Bucket_Card[.]FieldFont_0)_([0-9a-f]{8})-[0-9a-f]{32}[.]mtga")
            .matchEntire(filename) ?: error("지원하지 않는 카드 글꼴 파일입니다.")
        val crc = match.groupValues[1].toLong(16).toInt()
        return DataInputStream(file.inputStream().buffered()).use { input ->
            require(file.length() in 1..LIMIT.toLong())
            require(ByteArray(header.size).also(input::readFully).contentEquals(header))
            require(input.readLong() == file.length())
            val packed = input.readInt()
            val plain = input.readInt()
            val flags = input.readInt()
            require(flags in 0x242..0x243 && packed in 1..1048576 && plain in 1..1048576)
            input.readFully(ByteArray(4))
            val info = DataInputStream(decode(ByteArray(packed).also(input::readFully), plain).inputStream())
            input.readFully(ByteArray((-packed) and 15))
            info.readFully(ByteArray(16))
            val count = info.readInt()
            require(count in 1..8192)
            var total = 0
            val sum = CRC32()
            into?.outputStream()?.buffered().use { output ->
                repeat(count) {
                    val size = info.readInt()
                    val compressed = info.readInt()
                    val kind = info.readUnsignedShort() and 63
                    require(size in 1..4194304 && compressed in 1..4194304 && total + size <= LIMIT)
                    val block = ByteArray(compressed).also(input::readFully)
                    val data = when (kind) {
                        0 -> block
                        2, 3 -> decode(block, size)
                        else -> error("지원하지 않는 글꼴 압축 방식입니다.")
                    }
                    require(data.size == size)
                    total += size
                    sum.update(data)
                    output?.write(data)
                }
            }
            check(input.read() == -1 && sum.value.toInt() == crc) { "카드 글꼴 파일 검증에 실패했습니다." }
            require(info.readInt() == 2 && info.readLong() == 0L)
            val size = info.readLong()
            require(size in 64L until total.toLong() && info.readInt() == 4)
            val name = info.name()
            require(name.matches(Regex("CAB-[0-9a-f]{32}")))
            require(info.readLong() == size && info.readLong() == total - size && info.readInt() == 0)
            require(info.name() == "$name.resS" && info.read() == -1)
            Entry(name, size.toInt(), total, crc)
        }
    }

    /** Independent LZ4 blocks. Preserve the last five literals and the last 12-byte match boundary. */
    private class Encoder {
        private val positions = IntArray(65536)
        private val output = ByteArrayOutputStream(BLOCK + 1024)

        fun compress(bytes: ByteArray, length: Int): ByteArray {
            positions.fill(-1)
            output.reset()
            val src = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN)
            fun extra(length: Int) {
                if (length < 15) return
                var n = length - 15
                while (n >= 255) { output.write(255); n -= 255 }
                output.write(n)
            }
            var anchor = 0
            var i = 0
            while (i <= length - 12) {
                val word = src.getInt(i)
                val hash = (word * -1640531535) ushr 16
                val prev = positions[hash]
                positions[hash] = i
                val gap = i - prev
                if (prev < 0 || gap > 65535 || src.getInt(prev) != word) {
                    i++
                    continue
                }
                val literals = i - anchor
                var end = i + 4
                while (end < length - 5 && bytes[end] == bytes[end - gap]) end++
                val match = end - i - 4
                output.write((minOf(literals, 15) shl 4) or minOf(match, 15))
                extra(literals)
                output.write(bytes, anchor, literals)
                output.write(gap)
                output.write(gap ushr 8)
                extra(match)
                i = end
                anchor = end
            }
            val tail = length - anchor
            output.write(minOf(tail, 15) shl 4)
            extra(tail)
            output.write(bytes, anchor, tail)
            return output.toByteArray()
        }
    }

    fun pack(entry: Entry, raw: File, source: File, result: File) {
        val size = raw.length().toInt()
        val total = size + entry.total - entry.size + 4
        require(size in 64..LIMIT && total in size..LIMIT)
        val count = (total + BLOCK - 1) / BLOCK
        val encoder = Encoder()
        val metadata = ByteArrayOutputStream()
        val info = DataOutputStream(metadata)
        info.write(ByteArray(16))
        info.writeInt(count)
        // Keep block data on disk until the final compressed directory size is known.
        val body = File.createTempFile("blocks-", ".tmp", result.parentFile)
        try {
            body.outputStream().buffered().use { out ->
                val buf = ByteArray(BLOCK)
                var used = 0
                var written = 0
                fun flushBlock() {
                    if (used == 0) return
                    val compressed = encoder.compress(buf, used)
                    val asLz4 = compressed.size < used
                    info.writeInt(used)
                    info.writeInt(if (asLz4) compressed.size else used)
                    info.writeShort(if (asLz4) 2 else 0)
                    if (asLz4) out.write(compressed) else out.write(buf, 0, used)
                    written += used
                    used = 0
                }
                val sum = CRC32()
                for (file in listOf(raw, source)) {
                    RandomAccessFile(file, "r").use { input ->
                        if (file == source) input.seek(entry.size.toLong())
                        while (true) {
                            val n = input.read(buf, used, buf.size - used)
                            if (n < 0) break
                            sum.update(buf, used, n)
                            used += n
                            if (used == BLOCK) flushBlock()
                        }
                    }
                }
                // Same four unused bytes after the texture stream as the desktop writer.
                var word = entry.crc.inv()
                repeat(32) {
                    val high = word ushr 31
                    word = ((word xor if (high == 1) 0xedb88320.toInt() else 0) shl 1) or high
                }
                val suffix = word xor sum.value.toInt().inv()
                repeat(4) { i ->
                    buf[used++] = (suffix ushr (8 * i)).toByte()
                    if (used == BLOCK) flushBlock()
                }
                flushBlock()
                check(written == total && metadata.size() == 20 + 10 * count)
            }
            info.writeInt(2)
            info.writeLong(0)
            info.writeLong(size.toLong())
            info.writeInt(4)
            info.writeBytes(entry.name + "\u0000")
            info.writeLong(size.toLong())
            info.writeLong((total - size).toLong())
            info.writeInt(0)
            info.writeBytes(entry.name + ".resS\u0000")
            val packed = encoder.compress(metadata.toByteArray(), metadata.size())
            check(packed.size < metadata.size()) { "카드 글꼴 목록을 압축할 수 없어 원본을 유지합니다." }
            val padding = (-packed.size) and 15
            DataOutputStream(result.outputStream().buffered()).use { out ->
                out.write(header)
                out.writeLong(48L + packed.size + padding + body.length())
                out.writeInt(packed.size)
                out.writeInt(metadata.size())
                out.writeInt(0x242)
                out.write(ByteArray(4))
                out.write(packed)
                out.write(ByteArray(padding))
                body.inputStream().use { it.copyTo(out, BLOCK) }
            }
        } finally { body.delete() }
    }
}
