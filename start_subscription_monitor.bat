@echo off
setlocal
cd /d "%~dp0"
set "MONITOR_PYTHON=%LOCALAPPDATA%\Programs\Python\Python313\python.exe"
if exist "%MONITOR_PYTHON%" (
    "%MONITOR_PYTHON%" "%~dp0subscription_monitor.py" --open-browser %*
) else (
    python "%~dp0subscription_monitor.py" --open-browser %*
)
if errorlevel 1 pause
endlocal
