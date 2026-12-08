@echo off
cd /d "%~dp0"
python amt_dashboard.py --file BL.txt --port 8089
pause
