@echo off
chcp 65001 >nul
cd /d "%~dp0"
node update-cookie.js %*
set RC=%ERRORLEVEL%
echo.
pause
exit /b %RC%
