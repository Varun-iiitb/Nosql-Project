@echo off
rem Windows launcher: runs the ETL tool inside WSL (Ubuntu) from this folder.
wsl -d Ubuntu --cd "%~dp0" -- ./nasa-etl %*
