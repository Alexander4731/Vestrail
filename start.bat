@echo off
chcp 65001 >nul 2>&1
setlocal enabledelayedexpansion
cd /d "%~dp0"

if exist "%~dp0vestrail-launcher.exe" (
	"%~dp0vestrail-launcher.exe" %*
	set "code=!ERRORLEVEL!"
	if not "!code!"=="0" if not defined VESTRAIL_NO_PAUSE pause
	exit /b !code!
)

set "RESTART_CODE=75"
set "MAX_DELAY=60"
set /a delay=1

:loop
set "BIN=vestrail.exe"
if not exist "!BIN!" if exist "vestrail.upgrade.json" if exist "vestrail.old.exe" (
	mklink /H "!BIN!" "vestrail.old.exe" >nul 2>&1
)
if not exist "!BIN!" set "BIN=artex.exe"
if not exist "!BIN!" if exist "artex.upgrade.json" if exist "artex.old.exe" (
	mklink /H "!BIN!" "artex.old.exe" >nul 2>&1
)
if not exist "!BIN!" (
	echo [vestrail] 找不到启动程序，请检查 .old 备份和 .exe.failed 文件 1>&2
	if not defined VESTRAIL_NO_PAUSE pause
	exit /b 1
)
"!BIN!" %*
set "code=!ERRORLEVEL!"

if "!code!"=="0" (
	echo [vestrail] 正常退出
	exit /b 0
)

if "!code!"=="78" (
	echo [vestrail] 已有运行实例 1>&2
	exit /b 78
)

if "!code!"=="%RESTART_CODE%" (
	echo [vestrail] 请求重启（应用新版本）…
	set /a delay=1
	goto loop
)

echo [vestrail] 异常退出 ^(code=!code!^)，!delay!s 后重启 1>&2
set /a pings=!delay!+1
ping -n !pings! 127.0.0.1 >nul 2>&1
set /a delay=!delay!*2
if !delay! gtr %MAX_DELAY% set /a delay=%MAX_DELAY%
goto loop
