package com.deabbo.mtgakrpatcher

import android.content.Context
import android.database.sqlite.SQLiteDatabase
import androidx.test.platform.app.InstrumentationRegistry
import androidx.test.ext.junit.runners.AndroidJUnit4
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.Assert.*
import java.io.File

@RunWith(AndroidJUnit4::class)
class DeviceSecurityTest {
    private val app = InstrumentationRegistry.getInstrumentation().targetContext

    @Test fun localKeyStorage() {
        assertEquals("com.deabbo.mtgakrpatcher.v2.debug", app.packageName)
        AdbConnectionManager.getInstance(app)
        val prefs = app.getSharedPreferences("adb_keys", Context.MODE_PRIVATE)
        assertFalse(prefs.contains("private_key"))
        assertTrue(prefs.contains("wrapped_key"))
        val sample = "local round trip".toByteArray()
        assertArrayEquals(sample, AdbKeyStorage.unwrap(AdbKeyStorage.wrap(sample)))
    }

    @Test fun launchRestoresPatchButton() {
        org.junit.Assume.assumeTrue(InstrumentationRegistry.getArguments().getString("verifyConnection") == "yes")
        assertEquals(ConnectionPrefs.Mode.ADB_DIRECT, ConnectionPrefs.getMode(app))
        val instrumentation = InstrumentationRegistry.getInstrumentation()
        val intent = android.content.Intent(app, MainActivity::class.java)
            .addFlags(android.content.Intent.FLAG_ACTIVITY_NEW_TASK)
        val activity = instrumentation.startActivitySync(intent) as MainActivity
        try {
            var ready = false
            repeat(100) {
                instrumentation.runOnMainSync {
                    ready = activity.findViewById<android.widget.Button>(R.id.runButton).isEnabled
                }
                if (ready) return
                Thread.sleep(200)
            }
            fail("Opening the app should enable patching without user interaction")
        } finally { instrumentation.runOnMainSync { activity.finish() } }
    }

    @Test fun existingConnection() {
        org.junit.Assume.assumeTrue(InstrumentationRegistry.getArguments().getString("verifyConnection") == "yes")
        val port = ConnectionPrefs.getConnectPort(app)
        assertTrue(port > 0)
        val session = AdbSessionManager(app)
        try { assertTrue(session.connect(port)) }
        finally { session.disconnect() }
    }

    @Test fun disposableSqliteReapplyRestore() {
        val db = File.createTempFile("disposable", ".db", app.cacheDir)
        val copy = File.createTempFile("staging", ".db", app.cacheDir)
        try {
            SQLiteDatabase.openOrCreateDatabase(copy, null).use {
                it.rawQuery("PRAGMA journal_mode=DELETE", null).use { row -> assertTrue(row.moveToFirst()) }
                it.execSQL("CREATE TABLE Loc(key TEXT PRIMARY KEY, koKR TEXT)")
                it.execSQL("INSERT INTO Loc VALUES ('key', 'original')")
            }
            copy.copyTo(db, overwrite = true)
            val original = db.readBytes()
            val oldHash = DbTransfer.sha256(db)
            repeat(2) {
                db.copyTo(copy, overwrite = true)
                LocalizationPatcher.patchClientLocalization(copy, """[{"Key":"key","KoKR":"patched"}]""") {}
                DbTransfer.replace(db, copy, DbTransfer.sha256(db), DbTransfer.sha256(copy))
                SQLiteDatabase.openDatabase(db.path, null, SQLiteDatabase.OPEN_READONLY).use { database ->
                    database.rawQuery("SELECT koKR FROM Loc", null).use {
                        assertTrue(it.moveToFirst())
                        assertEquals("patched", it.getString(0))
                    }
                }
            }
            copy.writeBytes(original)
            DbTransfer.replace(db, copy, DbTransfer.sha256(db), oldHash)
            assertArrayEquals(original, db.readBytes())
        } finally { SQLiteDatabase.deleteDatabase(db); SQLiteDatabase.deleteDatabase(copy) }
    }
}
