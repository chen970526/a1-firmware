@echo off
chcp 65001 >nul
set "PORT=%~1"
if "%PORT%"=="" set "PORT=COM6"
powershell -NoProfile -ExecutionPolicy Bypass -File "C:\Users\www11\Desktop\A1-ESP32\a1-bridge-usbhost-20261220\flash_firmware.ps1" -Port %PORT%
if errorlevel 1 (
  echo.
  echo Flash failed or MAC mismatch. Check COM port and board connection.
) else (
  echo.
  echo Flash OK. Press any key to close.
)
pause >nul
