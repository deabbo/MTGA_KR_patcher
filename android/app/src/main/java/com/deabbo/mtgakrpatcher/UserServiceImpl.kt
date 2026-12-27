package com.deabbo.mtgakrpatcher

import android.os.ParcelFileDescriptor
import java.io.File

/** Only validated Arena paths are exposed by this service. */
class UserServiceImpl : IUserService.Stub() {

    private fun checkedFile(path: String): File {
        require(WirelessInput.validPath(path))
        return File(path).also { require(it.canonicalPath == path && it.isFile) }
    }

    override fun destroy() {
        System.exit(0)
    }

    override fun locateDbPaths(): Array<String> {
        val paths = MtgaFileLocator.locate { }
        return arrayOf(
            paths.cardDbFile?.absolutePath ?: "",
            paths.clientLocDbFile?.absolutePath ?: ""
        )
    }

    override fun locateFontPaths(): Array<String> {
        val files = File(WirelessInput.ASSETS).listFiles().orEmpty()
        val (fonts, fields) = WirelessInput.fontPaths(files.filter { it.isFile }.map { it.absolutePath })
        return arrayOf(fonts, fields)
    }

    override fun remoteHash(path: String): String = DbTransfer.sha256(checkedFile(path))

    override fun openForRead(remotePath: String): ParcelFileDescriptor {
        return ParcelFileDescriptor.open(checkedFile(remotePath), ParcelFileDescriptor.MODE_READ_ONLY)
    }

    private val staged = mutableMapOf<String, File>()

    @Synchronized override fun openForWrite(remotePath: String): ParcelFileDescriptor {
        val file = checkedFile(remotePath)
        abortWrite(remotePath)
        val temp = File.createTempFile(".mtga-", ".tmp", file.parentFile)
        staged[remotePath] = temp
        return ParcelFileDescriptor.open(temp, ParcelFileDescriptor.MODE_WRITE_ONLY)
    }

    @Synchronized override fun commitWrite(remotePath: String, before: String, after: String) {
        val file = checkedFile(remotePath)
        val temp = checkNotNull(staged[remotePath])
        try { DbTransfer.replace(file, temp, before, after) }
        finally { abortWrite(remotePath) }
    }

    @Synchronized override fun abortWrite(remotePath: String) {
        staged.remove(remotePath)?.delete()
    }

    override fun arenaRunning(): Boolean {
        val process = ProcessBuilder("/system/bin/pidof", "com.wizards.mtga").start()
        return process.waitFor() != 1
    }
}
