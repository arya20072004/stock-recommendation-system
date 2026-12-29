@echo off
rem Windows Task Scheduler entry point (weekdays 21:30 IST).
rem   1. src\pipeline\daily.py  - production data collection; settles the legacy Nifty-50 predictions already
rem                               made (that model was retired 2026-11-28 and makes no new ones)
rem   2. scripts\calls.py run   - Investor-mode BUY/HOLD/SELL calls for the next session (+ settle old calls)
rem   3. scripts\run_shadow.py  - shadow tracking of research candidates (reads the data step 1 stored)
rem   4. scripts\market.py nightly - web-app market data: per-stock prices, indices, fundamentals, snapshot, news
rem   5. scripts\flags.py run   - red-flag checks beside the calls (reads what steps 2 and 4 stored; never
rem                               changes a call, so a failure here leaves the published calls as they are)
rem   6. scripts\shortlist.py run - up to five BUYs without red flags, one per sector (reads steps 2 and 5)
rem   7. scripts\alerts.py run  - Telegram alerts and the weekly summary, for people who turned them on
rem   8. scripts\flag_test.py read - the AI reads articles for the blind test (docs\evaluation\), after the site's
rem                               own review; does nothing outside the test window
rem All steps write to one log in logs\shadow\. Each step runs even if an earlier one fails.
rem
rem daily.py exit codes: 0 success, 2 degraded, 3 blocked (holiday / not yet published), 1 failed.
rem calls.py exit codes: 0 called / already called, 4 NSE data not yet published (no calls stored), 1 error.
rem Task result = first problem found: 0 all fine (incl. holiday block), 1 daily failed, 2 daily degraded,
rem               20+N calls step returned N, 10+N shadow returned N, 30+N market step returned N
rem               (market: 1 = prices/snapshot failed, 5 = an optional source failed),
rem               40+N flags step returned N (4 = no call sheet, 5 = numbers failed or news stopped early),
rem               50+N shortlist step returned N (4 = no calls or flag results, 5 = too late to record),
rem               60+N alerts step returned N (5 = a message was not sent or read),
rem               70+N blind-test step returned N (4 = its frozen plan is missing or changed, 5 = stopped early).
cd /d "%~dp0.."
if not exist "logs\shadow" mkdir "logs\shadow"
for /f %%i in ('powershell -NoProfile -Command "Get-Date -Format yyyyMMdd_HHmm"') do set TS=%%i
set LOG=logs\shadow\shadow_%TS%.log
set PYTHONIOENCODING=utf-8

echo ==== daily pipeline %TS% ==== >> "%LOG%"
".venv\Scripts\python.exe" -m src.pipeline.daily >> "%LOG%" 2>&1
set DAILY_RC=%ERRORLEVEL%
echo daily pipeline exit code %DAILY_RC% >> "%LOG%"

echo ==== investor calls %TS% ==== >> "%LOG%"
".venv\Scripts\python.exe" scripts\calls.py run >> "%LOG%" 2>&1
set CALLS_RC=%ERRORLEVEL%
echo calls exit code %CALLS_RC% >> "%LOG%"

echo ==== shadow run %TS% ==== >> "%LOG%"
".venv\Scripts\python.exe" scripts\run_shadow.py >> "%LOG%" 2>&1
set SHADOW_RC=%ERRORLEVEL%
echo shadow exit code %SHADOW_RC% >> "%LOG%"

echo ==== market data %TS% ==== >> "%LOG%"
".venv\Scripts\python.exe" scripts\market.py nightly >> "%LOG%" 2>&1
set MARKET_RC=%ERRORLEVEL%
echo market exit code %MARKET_RC% >> "%LOG%"

echo ==== red flags %TS% ==== >> "%LOG%"
".venv\Scripts\python.exe" scripts\flags.py run >> "%LOG%" 2>&1
set FLAGS_RC=%ERRORLEVEL%
echo flags exit code %FLAGS_RC% >> "%LOG%"

echo ==== shortlist %TS% ==== >> "%LOG%"
".venv\Scripts\python.exe" scripts\shortlist.py run >> "%LOG%" 2>&1
set SHORTLIST_RC=%ERRORLEVEL%
echo shortlist exit code %SHORTLIST_RC% >> "%LOG%"

echo ==== alerts %TS% ==== >> "%LOG%"
".venv\Scripts\python.exe" scripts\alerts.py run >> "%LOG%" 2>&1
set ALERTS_RC=%ERRORLEVEL%
echo alerts exit code %ALERTS_RC% >> "%LOG%"

echo ==== blind test %TS% ==== >> "%LOG%"
".venv\Scripts\python.exe" scripts\flag_test.py read >> "%LOG%" 2>&1
set FLAGTEST_RC=%ERRORLEVEL%
echo blind test exit code %FLAGTEST_RC% >> "%LOG%"

set /a RC=0
if "%DAILY_RC%"=="1" set /a RC=1
if "%DAILY_RC%"=="2" set /a RC=2
if "%RC%"=="0" if not "%CALLS_RC%"=="0" set /a RC=20+%CALLS_RC%
if "%RC%"=="0" if not "%SHADOW_RC%"=="0" set /a RC=10+%SHADOW_RC%
if "%RC%"=="0" if not "%MARKET_RC%"=="0" set /a RC=30+%MARKET_RC%
if "%RC%"=="0" if not "%FLAGS_RC%"=="0" set /a RC=40+%FLAGS_RC%
if "%RC%"=="0" if not "%SHORTLIST_RC%"=="0" set /a RC=50+%SHORTLIST_RC%
if "%RC%"=="0" if not "%ALERTS_RC%"=="0" set /a RC=60+%ALERTS_RC%
if "%RC%"=="0" if not "%FLAGTEST_RC%"=="0" set /a RC=70+%FLAGTEST_RC%
echo task result %RC% >> "%LOG%"
exit /b %RC%
