[CmdletBinding()]
param([string]$BackupPath, [switch]$RegisterGitHub)
$ErrorActionPreference = 'Stop'
$dir = Join-Path $env:LOCALAPPDATA 'MTGAKRSigning-v2'
$store = Join-Path $dir 'release.p12'
$pin = (Get-Content -LiteralPath "$PSScriptRoot/signer.sha256" -Raw).Trim()
if ($pin -notmatch '^[a-f0-9]{64}$' -or (Get-FileHash "$dir/signer.der").Hash -ne $pin) { throw 'Signer mismatch' }
if (-not $env:JAVA_HOME) { $env:JAVA_HOME = 'C:\Program Files\Java\jdk-21' }
$tools = Join-Path $env:LOCALAPPDATA 'Android/Sdk/build-tools/36.0.0'
$apkDir = "$PSScriptRoot/app/build/outputs/apk/release"
$meta = Get-Content "$PSScriptRoot/version.json" -Raw -Encoding UTF8 | ConvertFrom-Json
$apk = "$apkDir/mtga_KR_patcher-android-$($meta.versionCode).apk"
if ($BackupPath -and $RegisterGitHub) { throw 'Use only one mode.' }
if (-not $BackupPath -and -not $RegisterGitHub) {
    Push-Location $PSScriptRoot
    try {
        .\gradlew.bat --offline :app:testDebugUnitTest :app:assembleRelease
        if ($LASTEXITCODE) { throw 'Build failed' }
    } finally { Pop-Location }
    $permissions = & "$tools/aapt.exe" dump permissions "$apkDir/app-release-unsigned.apk"
    if ($LASTEXITCODE -or ($permissions -match 'READ_PHONE_STATE|READ_EXTERNAL_STORAGE|WRITE_EXTERNAL_STORAGE|MANAGE_EXTERNAL_STORAGE')) { throw 'Unexpected phone or storage permissions' }
    $manifest = & "$tools/aapt.exe" dump badging "$apkDir/app-release-unsigned.apk" | Select-Object -First 1
    if (-not $manifest.StartsWith("package: name='com.deabbo.mtgakrpatcher.v2' versionCode='$($meta.versionCode)' versionName='$($meta.version)'")) { throw 'Package or version mismatch' }
}
$secret = Get-Content -LiteralPath "$dir/password.dpapi" | ConvertTo-SecureString
try {
    $env:MTGA_P12_PASS = [Net.NetworkCredential]::new('', $secret).Password
    if ($BackupPath) {
        if (-not [IO.Path]::IsPathRooted($BackupPath) -or (Test-Path -LiteralPath $BackupPath)) { throw 'Choose a new absolute path on protected storage.' }
        & "$env:JAVA_HOME/bin/keytool.exe" -importkeystore -srckeystore $store -srcstoretype PKCS12 -srcstorepass:env MTGA_P12_PASS -destkeystore $BackupPath -deststoretype PKCS12
        if ($LASTEXITCODE) { throw 'Backup failed' }
    } elseif ($RegisterGitHub) {
        $repo = 'deabbo/MTGA_KR_patcher'
        [Convert]::ToBase64String([IO.File]::ReadAllBytes($store)) | gh secret set MTGA_V2_P12 --env android-release --repo $repo
        if ($LASTEXITCODE) { throw 'Secret registration failed' }
        $env:MTGA_P12_PASS | gh secret set MTGA_V2_PASSWORD --env android-release --repo $repo
        if ($LASTEXITCODE) { throw 'Password registration failed' }
    } else {
        & "$tools/apksigner.bat" sign --ks $store --ks-key-alias mtgakr2 --ks-pass env:MTGA_P12_PASS --out $apk "$apkDir/app-release-unsigned.apk"
        if ($LASTEXITCODE) { throw 'Signing failed' }
        $env:MTGA_P12_PASS = $null
        $result = & "$tools/apksigner.bat" verify --verbose --print-certs $apk
        if ($LASTEXITCODE -or @($result -match 'certificate SHA-256 digest:').Count -ne 1 -or
            $result -notcontains "Signer #1 certificate SHA-256 digest: $pin") { throw 'Signature verification failed' }
        Write-Output "Verified $apk"
        (Get-FileHash -LiteralPath $apk).Hash
    }
} finally {
    $env:MTGA_P12_PASS = $null
    $secret.Dispose()
}
