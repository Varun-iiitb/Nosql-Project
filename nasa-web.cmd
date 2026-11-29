@echo off
rem Windows launcher: starts the web interface inside WSL (Ubuntu) and opens it in the browser.
rem Close this window (or press Ctrl-C) to stop the web server.
start "" /b cmd /c "timeout /t 3 /nobreak >nul & start http://localhost:8000"
wsl -d Ubuntu --cd "%~dp0" -- ./nasa-web %*
