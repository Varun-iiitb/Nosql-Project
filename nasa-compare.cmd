@echo off
rem Windows launcher: runs compare.py inside WSL (Ubuntu) from this folder.
wsl -d Ubuntu --cd "%~dp0" -- ./nasa-compare %*
