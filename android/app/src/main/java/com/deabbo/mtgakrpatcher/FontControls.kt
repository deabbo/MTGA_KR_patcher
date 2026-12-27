package com.deabbo.mtgakrpatcher

import android.app.Activity
import android.graphics.Typeface
import android.net.Uri
import android.view.View
import android.widget.AdapterView
import android.widget.ArrayAdapter
import android.widget.Spinner
import android.widget.TextView
import java.io.File
import java.nio.file.Files
import java.nio.file.StandardCopyOption

internal class FontControls(private val activity: Activity, private val changed: () -> Unit) {
    private val face = activity.findViewById<Spinner>(R.id.fontFace)
    private val size = activity.findViewById<Spinner>(R.id.fontSize)
    private val weight = activity.findViewById<Spinner>(R.id.fontWeight)
    private val preview = activity.findViewById<TextView>(R.id.preview)
    private val custom = File(activity.noBackupFilesDir, "selected-font")
    private val prefs = activity.getPreferences(Activity.MODE_PRIVATE)
    private val fonts = linkedMapOf(
        "변경 안 함" to "", "나눔고딕" to "NanumGothic", "나눔명조" to "NanumMyeongjo",
        "마루 부리" to "MaruBuri", "나눔손글씨 펜" to "NanumPen", "나눔손글씨 붓" to "NanumBrush",
        "나눔바른펜" to "NanumBarunpen", "나눔스퀘어" to "NanumSquare"
    )
    private val sizes = (85..120 step 5).toList()
    private val weights = listOf("얇게", "보통", "약간 굵게", "굵게")
    private var cached: Pair<String, Typeface>? = null

    private fun Spinner.bind(values: List<String>, selected: Int) {
        adapter = ArrayAdapter(activity, android.R.layout.simple_spinner_item, values).also {
            it.setDropDownViewResource(android.R.layout.simple_spinner_dropdown_item)
        }
        setSelection(selected.coerceIn(values.indices))
    }

    init {
        if (custom.isFile) fonts["내 글꼴"] = "custom"
        face.bind(fonts.keys.toList(), fonts.values.indexOf(prefs.getString("font", "")))
        size.bind(sizes.map { "$it%" }, prefs.getInt("fontSize", 3))
        weight.bind(weights, prefs.getInt("fontWeight", 1))
        val listener = object : AdapterView.OnItemSelectedListener {
            override fun onNothingSelected(parent: AdapterView<*>?) = Unit
            override fun onItemSelected(parent: AdapterView<*>?, v: View?, position: Int, id: Long) {
                draw()
                changed()
            }
        }
        for (control in listOf(face, size, weight)) control.onItemSelectedListener = listener
        draw()
    }

    val name get() = fonts[face.selectedItem]?.takeIf { it.isNotEmpty() }
    val percent get() = sizes[size.selectedItemPosition]
    val strength get() = weight.selectedItemPosition - 1
    private fun path(name: String) = "$name/$name-Regular.ttf"

    private fun draw() {
        val name = name
        activity.findViewById<View>(R.id.typeOptions).visibility = if (name == null) View.GONE else View.VISIBLE
        preview.visibility = if (name == null) View.GONE else View.VISIBLE
        prefs.edit().putString("font", name.orEmpty()).putInt("fontSize", size.selectedItemPosition)
            .putInt("fontWeight", weight.selectedItemPosition).apply()
        if (name == null) return
        val font = runCatching {
            cached?.takeIf { it.first == name }?.second ?: (if (name == "custom") Typeface.createFromFile(custom)
            else Typeface.createFromAsset(activity.assets, path(name))).also { cached = name to it }
        }.getOrNull() ?: Typeface.DEFAULT
        preview.typeface = if (android.os.Build.VERSION.SDK_INT >= 28)
            Typeface.create(font, 400 + strength * 150, false)
            else Typeface.create(font, if (strength > 0) Typeface.BOLD else Typeface.NORMAL)
        preview.textSize = 18 * percent / 100f
    }

    fun setEnabled(enabled: Boolean) {
        for (view in listOf(face, size, weight)) view.isEnabled = enabled
        activity.findViewById<View>(R.id.importFont).isEnabled = enabled
    }

    fun read(options: PatchOptions): FontChoice? {
        val name = options.name ?: return null
        val bytes = if (name == "custom") custom.readBytes()
            else activity.assets.open(path(name)).use { it.readBytes() }
        return FontChoice(bytes, options.size, options.weight)
    }

    fun importFile(uri: Uri) {
        val tmp = File.createTempFile("font-", ".tmp", custom.parentFile)
        try {
            requireNotNull(activity.contentResolver.openInputStream(uri)).use { input ->
                tmp.outputStream().use { UpdatePolicy.copy(input, it, 32L * 1024 * 1024) }
            }
            FontCoverage(tmp.readBytes())
            Typeface.createFromFile(tmp)
            Files.move(tmp.toPath(), custom.toPath(), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
        } finally { tmp.delete() }
    }

    fun selectImported() {
        cached = null
        fonts["내 글꼴"] = "custom"
        face.bind(fonts.keys.toList(), fonts.size - 1)
        draw()
        changed()
    }
}
