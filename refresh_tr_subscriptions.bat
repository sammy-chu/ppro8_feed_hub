@echo off
setlocal
cd /d "%~dp0"
set "TR_REFRESH_PYTHON=%LOCALAPPDATA%\Programs\Python\Python313\python.exe"
if exist "%TR_REFRESH_PYTHON%" (
    "%TR_REFRESH_PYTHON%" "%~dp0refresh_tr_subscriptions.py" %*
) else (
    python "%~dp0refresh_tr_subscriptions.py" %*
)
pause
endlocal
