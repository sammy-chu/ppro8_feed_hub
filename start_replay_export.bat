@echo off
setlocal
cd /d "%~dp0"

where python >nul 2>nul
if not errorlevel 1 (
    python -c "import tkinter" >nul 2>nul
    if not errorlevel 1 goto run_python
)

where py >nul 2>nul
if not errorlevel 1 (
    py -3 -c "import tkinter" >nul 2>nul
    if not errorlevel 1 goto run_py
)

set "REPLAY_PYTHON=%USERPROFILE%\.cache\codex-runtimes\codex-primary-runtime\dependencies\python\python.exe"
if exist "%REPLAY_PYTHON%" (
    "%REPLAY_PYTHON%" -c "import tkinter" >nul 2>nul
    if not errorlevel 1 goto run_bundled
)

echo Python with Tcl/Tk was not found.
echo Please install Python with Tcl/Tk and add it to PATH.
pause
exit /b 1

:run_python
python "%~dp0replay_export_gui.py"
goto finished

:run_py
py -3 "%~dp0replay_export_gui.py"
goto finished

:run_bundled
"%REPLAY_PYTHON%" "%~dp0replay_export_gui.py"

:finished
if errorlevel 1 (
    echo.
    echo Replay export tool exited with an error. See details above.
    pause
    exit /b 1
)
endlocal
