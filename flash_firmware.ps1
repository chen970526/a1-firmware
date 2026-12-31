param([string]$Port = "COM6")

# NOTE: 不能用 $ErrorActionPreference = "Stop"：esptool 与 ESP-IDF 的 export.ps1 会把
# 进度/提示写到 stderr，PowerShell 5.1 在 Stop 模式下会把这些 stderr 当成终止错误直接
# 中断脚本（之前的脚本因此没烧录就退出了）。这里统一用 Continue + 检查 $LASTEXITCODE。
$ErrorActionPreference = "Continue"
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8

$ExpectedMac = "1c:e4:cb:ae:af:e8"
$IdfPy = "C:\Users\www11\.espressif\python_env\idf5.5_py3.11_env\Scripts\python.exe"
$Project = "C:\Users\www11\Desktop\A1-ESP32\a1-bridge-usbhost-20261220"
$ExportPs1 = "C:\esp\esp-idf-v5.5.3\export.ps1"

if (-not (Test-Path $IdfPy)) {
    Write-Host "[ERROR] ESP-IDF python env not found: $IdfPy"
    exit 1
}
if (-not (Test-Path $ExportPs1)) {
    Write-Host "[ERROR] ESP-IDF export.ps1 not found: $ExportPs1"
    exit 1
}

Write-Host "[1/3] Reading chip MAC on $Port (must be $ExpectedMac) ..."
$macOut = (& $IdfPy -m esptool --chip esp32s3 --port $Port read_mac 2>&1 | Out-String)
Write-Host $macOut
if ($macOut -notmatch "(?i)1c:e4:cb:ae:af:e8") {
    Write-Host "[ABORT] MAC does not match the telesky board. Refusing to flash to avoid touching the Espressif official board."
    exit 1
}

Write-Host "[2/3] Activating ESP-IDF 5.5.3 ..."
# export.ps1 的提示信息写 stderr，这里整体静默，只看激活后 idf.py 是否可用
. $ExportPs1 *> $null
$idf = Get-Command idf.py -ErrorAction SilentlyContinue
if (-not $idf) {
    Write-Host "[ERROR] idf.py not available after activating ESP-IDF"
    exit 1
}

Write-Host "[3/3] MAC verified. Flashing $Port ..."
& idf.py -C $Project -p $Port flash
$code = $LASTEXITCODE
if ($code -ne 0) {
    Write-Host "[ERROR] idf.py flash failed with exit code $code"
    exit $code
}
Write-Host "[OK] Flash done. The A1 motor stays OFF after boot; open the viewer page and click Start Measurement."
exit 0
