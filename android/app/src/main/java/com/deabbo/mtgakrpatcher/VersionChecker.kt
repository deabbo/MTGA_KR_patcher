package com.deabbo.mtgakrpatcher

import android.content.Context
import android.content.pm.PackageInfo
import android.content.pm.PackageManager
import android.os.Build
import androidx.core.content.pm.PackageInfoCompat
import org.json.JSONArray
import java.io.ByteArrayOutputStream
import java.io.File
import java.io.OutputStream
import java.net.URI
import javax.net.ssl.HttpsURLConnection

/** GitHub APK distribution only. ADB and Shizuku are never used for installation. */
internal object VersionChecker {
    private const val REPO = "deabbo/MTGA_KR_patcher"
    data class Release(val code: Int, val tag: String, val name: String, val size: Long, val hash: String)

    private fun download(url: String, out: OutputStream, limit: Long): String {
        var uri = URI(url)
        repeat(5) {
            require(UpdatePolicy.trusted(uri))
            val connection = uri.toURL().openConnection() as HttpsURLConnection
            try {
                connection.instanceFollowRedirects = false
                connection.connectTimeout = 10000
                connection.readTimeout = 20000
                connection.setRequestProperty("User-Agent", "MTGA-KR-Patcher")
                when (connection.responseCode) {
                    301, 302, 303, 307, 308 -> uri = uri.resolve(requireNotNull(connection.getHeaderField("Location")))
                    200 -> return connection.inputStream.use { UpdatePolicy.copy(it, out, limit) }
                    else -> error("Release unavailable")
                }
            } finally { connection.disconnect() }
        }
        error("Redirect limit")
    }

    fun check(): Release? {
        val bytes = ByteArrayOutputStream()
        download("https://api.github.com/repos/$REPO/releases?per_page=20", bytes, 2097152)
        val releases = JSONArray(bytes.toString("UTF-8"))
        var best: Release? = null
        for (i in 0 until releases.length()) {
            val row = releases.getJSONObject(i)
            val tag = row.getString("tag_name")
            if (row.optBoolean("draft") || row.optBoolean("prerelease") ||
                !tag.matches(Regex("v[0-9]+([.][0-9]+){2}"))) continue
            val assets = row.getJSONArray("assets")
            for (j in 0 until assets.length()) {
                val asset = assets.getJSONObject(j)
                val name = asset.getString("name")
                val code = UpdatePolicy.code(name) ?: continue
                val size = asset.optLong("size")
                val digest = asset.optString("digest")
                if (code > (best?.code ?: 0) && size in 1..UpdatePolicy.MAX_APK &&
                    digest.matches(Regex("sha256:[a-f0-9]{64}"))) {
                    best = Release(code, tag, name, size, digest.substringAfter(':'))
                }
            }
        }
        return best
    }

    @Suppress("DEPRECATION")
    private fun cert(info: PackageInfo): ByteArray {
        val signatures = if (Build.VERSION.SDK_INT >= 28) info.signingInfo?.apkContentsSigners else info.signatures
        return requireNotNull(signatures?.singleOrNull()).toByteArray()
    }

    @Suppress("DEPRECATION")
    @Synchronized fun prepare(context: Context, release: Release): File {
        val dir = File(context.cacheDir, "verified-update").apply { mkdirs() }
        val temp = File.createTempFile("apk", ".apk", dir)
        try {
            val hash = temp.outputStream().use {
                download("https://github.com/$REPO/releases/download/${release.tag}/${release.name}", it, release.size)
            }
            require(temp.length() == release.size && hash == release.hash)
            val pm = context.packageManager
            val flags = if (Build.VERSION.SDK_INT >= 28) PackageManager.GET_SIGNING_CERTIFICATES else PackageManager.GET_SIGNATURES
            val own = pm.getPackageInfo(context.packageName, flags)
            val apk = requireNotNull(pm.getPackageArchiveInfo(temp.path, flags))
            require(UpdatePolicy.accept(release.code, PackageInfoCompat.getLongVersionCode(own),
                PackageInfoCompat.getLongVersionCode(apk), own.packageName, apk.packageName, cert(own), cert(apk)))
            val target = File(dir, "update.apk")
            check(temp.renameTo(target))
            return target
        } finally { temp.delete() }
    }
}
