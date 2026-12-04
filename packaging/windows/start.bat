@echo off
chcp 65001 >nul 2>&1
setlocal
cd /d "%~dp0"
title Vestrail
if not exist "%~dp0vestrail-launcher.exe" (
    echo [Vestrail] The portable launcher is missing. Extract the complete Windows release ZIP.
    if not defined VESTRAIL_NO_PAUSE pause
    exit /b 1
)
"%~dp0vestrail-launcher.exe" %*
set "CODE=%ERRORLEVEL%"
if not "%CODE%"=="0" if not defined VESTRAIL_NO_PAUSE pause
exit /b %CODE%
