@echo off
chcp 65001 > nul
title Trading Bot Launcher

echo.
echo  ==============================================
echo   Trading Bot v8.3  ^|  Launching...
echo  ==============================================
echo.

REM Check WSL is available
wsl --status > nul 2>&1
if %errorlevel% neq 0 (
    echo [ERROR] WSL not found. Please install WSL2.
    pause
    exit /b 1
)

echo  Starting bot in background...
wsl bash -c "pkill -9 -f trading_bot_v9_amr.py 2>/dev/null; sleep 2; cd /home/vpiro/bot; nohup python3 trading_bot_v9_amr.py >> bot.log 2>&1 & echo $! > .bot.pid"

echo  Starting dashboard in background...
wsl bash -lc "cd /home/vpiro/bot && ./Start.sh ui"

echo.
echo  Waiting for dashboard to start...
wsl bash -c "for i in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15; do ss -tlnp | grep -q :8080 && exit 0; sleep 1; done; exit 1" > nul 2>&1
if %errorlevel% equ 0 (
    echo  Dashboard ready!
) else (
    echo  [WARN] Dashboard may still be starting...
)

start "" "http://localhost:8080"

echo.
echo  Done. Dashboard: http://localhost:8080
echo  Bot log:    \\wsl.localhost\Ubuntu\home\vpiro\bot\bot.log
echo  WebUI log:  \\wsl.localhost\Ubuntu\home\vpiro\bot\webui.log
echo.
timeout /t 3 /nobreak > nul
