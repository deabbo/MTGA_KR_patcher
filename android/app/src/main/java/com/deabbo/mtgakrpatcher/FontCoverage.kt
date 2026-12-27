package com.deabbo.mtgakrpatcher

import java.nio.ByteBuffer

/** Check the selected font's own Unicode map. Android Paint.hasGlyph also uses system fallback. */
internal class FontCoverage(bytes: ByteArray) {
    private val buf = ByteBuffer.wrap(bytes)
    private val table: Int
    private val format: Int
    init {
        require(bytes.size in 4096..(32 * 1024 * 1024) && buf.getInt(0) in listOf(0x00010000, 0x4f54544f))
        val cmap = (0 until u16(4)).map { 12 + it * 16 }.first { buf.getInt(it) == 0x636d6170 }
        val base = buf.getInt(cmap + 8)
        val unicode = (0 until u16(base + 2)).map { base + 4 + it * 8 }
            .filter { u16(it) == 0 || u16(it) == 3 && u16(it + 2) in listOf(1, 10) }
            .map { base + buf.getInt(it + 4) }.filter { u16(it) == 4 || u16(it) == 12 }
        table = unicode.maxByOrNull { u16(it) } ?: error("유니코드 글꼴을 선택하세요.")
        format = u16(table)
        require("한글매직대지생물".all { has(it.code) }) { "한글을 지원하는 글꼴을 선택하세요." }
    }
    private fun u16(pos: Int) = buf.getShort(pos).toInt() and 65535

    fun has(c: Int): Boolean {
        if (format == 12) {
            var low = 0
            var high = buf.getInt(table + 12).also { require(it in 1..0x110000) }
            while (low < high) {
                val mid = (low + high) / 2
                val offset = table + 16 + mid * 12
                val start = buf.getInt(offset)
                when {
                    c < start -> high = mid
                    c > buf.getInt(offset + 4) -> low = mid + 1
                    else -> return buf.getInt(offset + 8) + c - start != 0
                }
            }
            return false
        }
        if (c !in 0..65535) return false
        val n = u16(table + 6) / 2
        var low = 0
        var high = n
        while (low < high) {
            val mid = (low + high) / 2
            if (u16(table + 14 + mid * 2) < c) low = mid + 1 else high = mid
        }
        if (low == n) return false
        val startOffset = table + 16 + 2 * (n + low)
        val start = u16(startOffset)
        if (c < start) return false
        val delta = u16(startOffset + 2 * n)
        val at = startOffset + 4 * n
        val offset = u16(at)
        val glyph = if (offset == 0) c else u16(at + offset + (c - start) * 2)
        return glyph != 0 && ((glyph + delta) and 65535) != 0
    }
}
