package com.deabbo.mtgakrpatcher

import android.os.ParcelFileDescriptor
import java.io.File

/** 기존 Shizuku UserService(IUserService AIDL)를 PrivilegedFileAccess로 감쌉니다. */
class ShizukuFileAccess(private val service: IUserService) : PrivilegedFileAccess {

    private val originals = mutableMapOf<String, String>()

    override fun locateDbPaths(): Pair<String?, String?> {
        val paths = service.locateDbPaths()
        val cardPath = paths.getOrNull(0)?.takeIf { it.isNotBlank() }
        val clientPath = paths.getOrNull(1)?.takeIf { it.isNotBlank() }
        return cardPath to clientPath
    }

    override fun locateFontPaths(): Pair<String, String> =
        WirelessInput.fontPaths(service.locateFontPaths().toList())

    override fun remoteHash(path: String): String = service.remoteHash(path)

    override fun pullToLocal(remotePath: String, localFile: File) {
        val pfd: ParcelFileDescriptor = service.openForRead(remotePath)
        ParcelFileDescriptor.AutoCloseInputStream(pfd).use { input ->
            localFile.outputStream().use { output -> input.copyTo(output) }
        }
        originals[remotePath] = DbTransfer.sha256(localFile)
    }

    override fun pushFromLocal(localFile: File, remotePath: String) {
        val before = checkNotNull(originals.remove(remotePath))
        val after = DbTransfer.sha256(localFile)
        if (before == after) return
        try {
            ParcelFileDescriptor.AutoCloseOutputStream(service.openForWrite(remotePath)).use { output ->
                localFile.inputStream().use { it.copyTo(output) }
                output.fd.sync()
            }
            service.commitWrite(remotePath, before, after)
        } catch (e: Exception) {
            runCatching { service.abortWrite(remotePath) }
            throw e
        }
    }

    override fun arenaRunning() = service.arenaRunning()
}
