package com.deabbo.mtgakrpatcher

import android.content.Context
import java.io.IOException
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/** The pairing dialog and main activity share one connection to this device only. */
internal class AdbSessionManager(context: Context) : AdbFileChannel {
    private val app = context.applicationContext
    private val manager by lazy { AdbConnectionManager.getInstance(app) }

    companion object {
        private const val LOCAL = "127.0.0.1"
        private val timer = Executors.newSingleThreadScheduledExecutor()
    }

    fun pair(port: Int, code: String): Boolean {
        require(port in 1..65535 && WirelessInput.validCode(code))
        return manager.pair(LOCAL, port, code)
    }

    fun connect(port: Int): Boolean {
        require(port in 1..65535)
        disconnect()
        if (!manager.connect(LOCAL, port)) return false
        return try {
            check(shell("id -u").trim() == "2000") { "ADB shell 권한이 없습니다." }
            true
        } catch (e: Exception) {
            disconnect()
            throw e
        }
    }

    fun hasShell() = isConnected() && runCatching { shell("id -u").trim() == "2000" }.getOrDefault(false)
    fun isConnected() = AdbConnectionManager.active()
    fun disconnect() { runCatching { manager.disconnect() } }

    private fun <T> stream(service: String, seconds: Long,
                           block: (io.github.muntashirakon.adb.AdbStream) -> T): T {
        val stream = manager.openStream(service)
        val timeout = timer.schedule({ runCatching { stream.close() } }, seconds, TimeUnit.SECONDS)
        try {
            return block(stream)
        } finally {
            timeout.cancel(false)
            runCatching { stream.close() }
        }
    }

    override fun sync(block: (AdbSync) -> Unit) = stream("sync:", 300) {
        block(AdbSync(it.openInputStream(), it.openOutputStream()))
    }

    // Keep the channel open until the client consumes the exit status. A very short
    // command can otherwise close the libadb stream before its last packet is read.
    override fun shell(command: String): String {
        val script = "( $command ); echo __MTG_EXIT_\$?; read -r end"
        return stream("shell:$script", 30) { channel ->
            val reader = channel.openInputStream().bufferedReader()
            val lines = mutableListOf<String>()
            while (true) {
                val line = reader.readLine() ?: throw IOException("ADB 연결이 끊겼습니다. 다시 연결하세요.")
                if (line.startsWith("__MTG_EXIT_")) {
                    if (line != "__MTG_EXIT_0") throw IOException(lines.lastOrNull() ?: "ADB 작업 실패")
                    break
                }
                lines.add(line)
                if (lines.size > 100) throw IOException("ADB 응답이 너무 깁니다.")
            }
            lines.joinToString("\n")
        }
    }
}
