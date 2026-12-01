@echo off
setlocal
cd /d "%~dp0"

echo ============================================================
echo   XFuture Radio Bot
echo ============================================================
python -c "import json;print('  Bots found in config.json:', len(json.load(open('config.json', encoding='utf-8'))))"
echo   Starting all bots in this single window...
echo ============================================================
echo.

python main.py

pause
endlocal
