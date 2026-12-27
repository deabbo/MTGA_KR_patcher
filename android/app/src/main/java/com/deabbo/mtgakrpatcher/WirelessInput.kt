package com.deabbo.mtgakrpatcher

internal object WirelessInput {
    fun port(value: String): Int? = value.trim().takeIf { it.matches(Regex("[0-9]{1,5}")) }
        ?.toIntOrNull()?.takeIf { it in 1..65535 }

    fun validCode(code: String) = code.matches(Regex("[0-9]{6}"))

    const val RAW = "/storage/emulated/0/Android/data/com.wizards.mtga/files/Downloads/Raw"
    private val fileName = Regex("Raw_(CardDatabase|ClientLocalization)_[A-Za-z0-9_-]+[.]mtga")

    const val ASSETS = "/storage/emulated/0/Android/data/com.wizards.mtga/files/Downloads/AssetBundle"
    private val bundleName = Regex("(Fonts|Bucket_Card[.]FieldFont_0)_[0-9a-f]{8}-[0-9a-f]{32}[.]mtga")

    fun validPath(path: String) = (path.startsWith("$RAW/") && fileName.matches(path.removePrefix("$RAW/"))) ||
        (path.startsWith("$ASSETS/") && bundleName.matches(path.removePrefix("$ASSETS/")))

    fun fontPaths(paths: List<String>): Pair<String, String> {
        val matches = paths.filter { it.startsWith("$ASSETS/") && validPath(it) }
        fun one(prefix: String) = matches.singleOrNull { it.startsWith("$ASSETS/$prefix") }
            ?: error("현재 버전의 카드 글꼴 파일을 확인하세요. Arena의 다운로드를 먼저 완료하세요.")
        return one("Fonts_") to one("Bucket_Card.FieldFont_0_")
    }
}
