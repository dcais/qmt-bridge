@echo off
setlocal
if not "%~2"=="" goto usage
if "%~1"=="staging" goto start
if "%~1"=="prd" goto start
goto usage

:start
pushd "%~dp0"
if errorlevel 1 exit /b 1
if not exist ".venv\Scripts\python.exe" (
    echo ERROR: Missing .venv\Scripts\python.exe. Set up the project virtual environment first.
    popd
    exit /b 1
)
if not exist "service\ipc_bridge\.env.%~1" (
    echo ERROR: Missing service\ipc_bridge\.env.%~1. Copy and configure its .example template first.
    popd
    exit /b 1
)
set "backoff=2"

:run_loop
set "start_epoch=0"
for /f %%T in ('powershell -NoProfile -Command "[int][DateTimeOffset]::UtcNow.ToUnixTimeSeconds()"') do set "start_epoch=%%T"
".venv\Scripts\python.exe" -m service.ipc_bridge --env-file "service\ipc_bridge\.env.%~1"
set "bridge_exit_code=%errorlevel%"
if not "%bridge_exit_code%"=="75" goto done

set "end_epoch=%start_epoch%"
for /f %%T in ('powershell -NoProfile -Command "[int][DateTimeOffset]::UtcNow.ToUnixTimeSeconds()"') do set "end_epoch=%%T"
set /a "elapsed=end_epoch-start_epoch"
if %elapsed% GEQ 60 set "backoff=2"
echo [start_ipc_bridge] Authority lost (exit 75). Restarting in %backoff%s...
set /a "pings=backoff+1"
ping -n %pings% 127.0.0.1 >nul
if %backoff% LSS 4 (
    set "backoff=4"
) else if %backoff% LSS 8 (
    set "backoff=8"
) else if %backoff% LSS 15 (
    set "backoff=15"
) else (
    set "backoff=30"
)
goto run_loop

:done
popd
exit /b %bridge_exit_code%

:usage
echo Usage: start_ipc_bridge staging ^| prd
exit /b 2
