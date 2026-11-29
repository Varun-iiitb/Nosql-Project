@echo off
rem Windows launcher: runs the reporting script inside WSL (Ubuntu) from this folder.
wsl -d Ubuntu --cd "%~dp0" -- ./nasa-report %*
