package com.deabbo.mtgakrpatcher

import java.io.File
import java.io.RandomAccessFile
import java.nio.ByteBuffer
import java.nio.ByteOrder

/** Same TMP 1.1.0 field layout as the desktop editor, Android platform only. */
internal class CardFonts(
    private val font: ByteArray, private val size: Int, private val weight: Int,
    private val supports: (Int) -> Boolean
) {
    init {
        require(font.size in 4096..(32 * 1024 * 1024) && size in 85..120 && size % 5 == 0 && weight in -1..2)
    }

    private fun ByteArray.le() = ByteBuffer.wrap(this).order(ByteOrder.LITTLE_ENDIAN)
    private fun aligned(n: Int, by: Int = 4) = (n + by - 1) and -by
    private fun ByteArray.string(at: Int): String {
        if (at + 4 > this.size) return ""
        val len = le().getInt(at)
        return if (len in 1..127 && at + 4 + len <= this.size) String(this, at + 4, len, Charsets.US_ASCII) else ""
    }
    private fun ref(file: Int, id: Long) = ByteArray(12).le().putInt(file).putLong(id).array()
    private data class Item(val id: Long, val tag: Int, val entry: Int, val offset: Int, val bytes: Int, val name: String)
    private class Layout(val scale: Int, val source: Int, val dynamic: Boolean, val chars: Int, val routes: Int, val style: Int)

    private fun layout(raw: ByteArray): Layout {
        val b = raw.le()
        var p = 28
        fun count(): Int = b.getInt(p).also { require(it in 0..raw.size) }
        fun array(width: Int) {
            val n = count()
            require(n <= (raw.size - p - 4) / width)
            p += 4 + aligned(n * width)
        }
        array(1)
        require(raw.string(p) == "1.1.0")
        p += 16
        array(1); array(1)
        val scale = p + 4
        p += 84
        repeat(3) { array(1) }
        p += 36
        repeat(3) { array(1) }
        p += 16
        val source = p
        p += 12
        array(1)
        val mode = count()
        require(mode in 0..1)
        p += 8
        array(52)
        val chars = p
        array(16); array(12)
        p += 32
        array(16); array(16)
        for (multiple in listOf(true, false)) {
            val n = count()
            require(n <= 4096)
            p += 4
            repeat(n) {
                if (multiple) p += 4
                array(4)
                if (!multiple) p += 4
            }
        }
        array(44); array(24); array(24)
        p += 4
        val routes = p
        require(count() <= 32)
        array(12); array(24); array(24)
        require(b.getInt(p + 20) == 10)
        return Layout(scale, source, mode == 1, chars, routes, p)
    }

    private fun style(raw: ByteArray, fields: Layout) {
        val b = raw.le()
        require(b.getFloat(fields.scale) == 1f)
        b.putFloat(fields.scale, size / 100f)
        for (offset in listOf(fields.style, fields.style + 8)) {
            val old = b.getFloat(offset)
            require(old in -1f..1f)
            b.putFloat(offset, (old + weight * 0.12).toFloat())
        }
    }

    private fun material(raw: ByteArray) {
        val b = raw.le()
        for ((name, value) in listOf("_WeightNormal" to 0f, "_WeightBold" to .75f)) {
            val pos = (0..raw.size - 24 step 4).single { b.getInt(it) == name.length && raw.string(it) == name }
            val at = pos + 4 + aligned(name.length)
            require(b.getFloat(at) == value)
            b.putFloat(at, (value + weight * 0.12).toFloat())
        }
    }

    private fun rewrite(raw: ByteArray, name: String, file: Int, target: Long, source: Long): ByteArray {
        val fields = layout(raw)
        style(raw, fields)
        val b = raw.le()
        if (fields.dynamic) ref(file, source).copyInto(raw, fields.source)
        val dst = ByteArray(raw.size + 12).le()
        dst.put(raw, 0, fields.chars)
        dst.putInt(0)
        var n = 0
        var p = fields.chars + 4
        repeat(b.getInt(fields.chars)) {
            val code = b.getInt(p + 4)
            require(b.getInt(p) == 1 && code in 0..0x10ffff)
            if (code <= 32 || Character.isSpaceChar(code) || Character.getType(code) == Character.UNASSIGNED.toInt() ||
                Character.getType(code) in 13..19 || !supports(code)) {
                dst.put(raw, p, 16)
                n++
            }
            p += 16
        }
        dst.putInt(fields.chars, n)
        dst.put(raw, p, fields.routes - p)
        val route = ref(file, target)
        val count = b.getInt(fields.routes)
        val countAt = dst.position()
        dst.putInt(1)
        dst.put(route)
        p = fields.routes + 4
        var found = false
        repeat(count) {
            if (raw.copyOfRange(p, p + 12).contentEquals(route)) found = true
            else dst.put(raw, p, 12)
            p += 12
        }
        if (name == "Font_Default_KR" || name == "Font_Title_KR") require(found)
        dst.putInt(countAt, (dst.position() - countAt - 4) / 12)
        dst.put(raw, p, raw.size - p)
        return dst.array().copyOf(dst.position()).also { layout(it) }
    }

    private inner class Cab(val file: File, val entry: CardBundle.Entry) {
        val header: ByteArray
        val objects: List<Item>
        init {
            val input = RandomAccessFile(file, "r")
            input.use {
                it.seek(32)
                val base = it.readLong()
                require(base in 64L..1048576L && base < entry.size)
                header = ByteArray(base.toInt())
                it.seek(0)
                it.readFully(header)
                val be = ByteBuffer.wrap(header)
                require(be.getInt(8) == 22 && be.getLong(24) == entry.size.toLong() && header[16].toInt() == 0)
                val b = header.le()
                require(String(header, 48, 5, Charsets.US_ASCII) == "0.0.0" && b.getInt(54) == 13 && b.get(58).toInt() == 1)
                var p = 63
                val types = IntArray(b.getInt(59).also { n -> require(n in 1..256) })
                for (i in types.indices) {
                    types[i] = b.getInt(p)
                    p += 23 + if (types[i] == 114) 16 else 0
                    val nodes = b.getInt(p)
                    val strings = b.getInt(p + 4)
                    require(nodes in 1..32768 && strings in 0..header.size)
                    p += 8 + 32 * nodes + strings
                    p += 4 + 4 * b.getInt(p).also { n -> require(n in 0..32768) }
                }
                val count = b.getInt(p)
                require(count in 1..10000)
                p = aligned(p + 4)
                objects = List(count) { index ->
                    val at = p + index * 24
                    val tag = types[b.getInt(at + 20)]
                    val offset = base + b.getLong(at + 8)
                    val length = b.getInt(at + 16)
                    require(offset in base until entry.size.toLong() && length in 1..entry.size - offset.toInt())
                    it.seek(offset)
                    val prefix = ByteArray(minOf(180, length)).also(it::readFully)
                    Item(b.getLong(at), tag, at, offset.toInt(), length, prefix.string(if (tag == 114) 28 else 0))
                }.sortedBy { item -> item.offset }
                var cursor = base.toInt()
                for (item in objects) {
                    require(item.offset == aligned(cursor, 16))
                    cursor = item.offset + item.bytes
                }
                require(cursor == entry.size && objects.map { item -> item.id }.toSet().size == count)
            }
        }
        fun find(tag: Int, name: String) = objects.single { it.tag == tag && it.name == name }
    }

    private fun replace(cab: Cab, sources: Cab, newFile: File) {
        val fileId = if (cab === sources) 0 else 2
        val meta = cab.header.le()
        val body = sources.find(114, "Font_Default_KR_DynamicFallback")
        val title = sources.find(114, "Font_Title_KR_DynamicFallback")
        val regular = sources.find(128, "DFKMINCHO-MD-WIN-KSC-H")
        val heading = sources.find(128, "DFKGOTHIC-MD-WIN-KSC-H")
        RandomAccessFile(cab.file, "r").use { src ->
            RandomAccessFile(newFile, "rw").use { dst ->
                dst.setLength(0)
                dst.write(cab.header)
                for (obj in cab.objects) {
                    dst.write(ByteArray((-dst.filePointer.toInt()) and 15))
                    val start = dst.filePointer
                    src.seek(obj.offset.toLong())
                    val raw = ByteArray(obj.bytes).also(src::readFully)
                    val name = obj.name
                    val isTitle = name.startsWith("Font_Title")
                    val fallback = if (isTitle) title else body
                    val original = if (isTitle) heading else regular
                    when {
                        cab === sources && (obj == regular || obj == heading) -> {
                            val n = raw.le().getInt(92)
                            require(n in 4096..raw.size - 96 && raw.le().getLong(80) == 0L)
                            val tail = 96 + aligned(n)
                            dst.write(raw, 0, 92)
                            dst.writeInt(Integer.reverseBytes(font.size))
                            dst.write(font)
                            dst.write(ByteArray((-font.size) and 3))
                            dst.write(raw, tail, raw.size - tail)
                        }
                        cab === sources && obj == fallback -> {
                            val layout = layout(raw)
                            require(layout.dynamic && raw.le().getInt(layout.routes) == 0)
                            require(raw.copyOfRange(layout.source, layout.source + 12).contentEquals(ref(0, original.id)))
                            style(raw, layout)
                            dst.write(raw)
                        }
                        obj.tag == 21 && (name.startsWith("Font_Default_KR ") || name.startsWith("Font_Title_KR ") ||
                            name == regular.name + " Atlas Material" || name == heading.name + " Atlas Material") -> {
                            material(raw)
                            dst.write(raw)
                        }
                        obj.tag == 114 && (name.startsWith("Font_") || name.endsWith(" SDF")) &&
                            !name.endsWith("_DynamicFallback") && !name.endsWith("_MaterialMap") &&
                            raw.string(32 + aligned(name.length)) == "1.1.0" -> {
                            dst.write(rewrite(raw, name, fileId, fallback.id, original.id))
                        }
                        else -> dst.write(raw)
                    }
                    meta.putLong(obj.entry + 8, start - cab.header.size)
                    meta.putInt(obj.entry + 16, (dst.filePointer - start).toInt())
                }
                ByteBuffer.wrap(cab.header).putLong(24, dst.length())
                dst.seek(0)
                dst.write(cab.header)
            }
        }
    }

    fun build(sources: File, cards: File, sourcesName: String, cardsName: String,
              sourcesOut: File, cardsOut: File, work: File) {
        val first = File(work, "font.cab")
        val second = File(work, "card.cab")
        val edited = File(work, "edit.cab")
        try {
            val fonts = Cab(first, CardBundle.unpack(sources, sourcesName, first))
            val fields = Cab(second, CardBundle.unpack(cards, cardsName, second))
            require(String(fields.header, Charsets.ISO_8859_1).contains(fonts.entry.name))
            for (label in listOf("Font_Title", "Font_Default", "Font_Title_KR", "Font_Default_KR")) fields.find(114, label)
            for ((cab, out, name) in listOf(Triple(fonts, sourcesOut, sourcesName), Triple(fields, cardsOut, cardsName))) {
                replace(cab, fonts, edited)
                CardBundle.pack(cab.entry, edited, cab.file, out)
                val verified = CardBundle.unpack(out, name)
                require(verified.size == edited.length().toInt() && verified.name == cab.entry.name)
                Cab(edited, verified)
            }
        } finally {
            first.delete()
            second.delete()
            edited.delete()
        }
    }
}
