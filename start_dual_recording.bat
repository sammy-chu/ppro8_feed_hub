@echo off
setlocal
cd /d "%~dp0"
where python >nul 2>nul
if not errorlevel 1 (
    python "%~dp0market_recording_worker.py" --symbol-file BL.txt --symbol-file TR.txt --replay-output "%~dp0ReplayDATA" %*
    goto finished
)
where py >nul 2>nul
if not errorlevel 1 (
    py -3 "%~dp0market_recording_worker.py" --symbol-file BL.txt --symbol-file TR.txt --replay-output "%~dp0ReplayDATA" %*
    goto finished
)
set "REPLAY_PYTHON=%USERPROFILE%\.cache\codex-runtimes\codex-primary-runtime\dependencies\python\python.exe"
if exist "%REPLAY_PYTHON%" (
    "%REPLAY_PYTHON%" "%~dp0market_recording_worker.py" --symbol-file BL.txt --symbol-file TR.txt --replay-output "%~dp0ReplayDATA" %*
    goto finished
)
echo Python 3 was not found. Please install Python 3.
pause
exit /b 1
:finished
if errorlevel 1 (
    echo Dual recorder exited with an error. See details above.
    pause
    exit /b 1
)
endlocal
