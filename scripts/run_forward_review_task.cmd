@echo off
rem Windows Task Scheduler entry point for a forward review reminder (docs/calls/forward-review-plan.md).
rem   run_forward_review_task.cmd R1
rem Runs the review, saves it to logs\reviews\forward_review_<id>_<date>.md, opens it in Notepad
rem and shows a message box. Registered as a one-off task per review date.
cd /d "%~dp0.."
if not exist "logs\reviews" mkdir "logs\reviews"
for /f %%i in ('powershell -NoProfile -Command "Get-Date -Format yyyy-MM-dd"') do set D=%%i
set REPORT=logs\reviews\forward_review_%1_%D%.md
set PYTHONIOENCODING=utf-8
".venv\Scripts\python.exe" scripts\run_forward_review.py review > "%REPORT%" 2>&1
set RC=%ERRORLEVEL%
start "" notepad "%REPORT%"
powershell -NoProfile -Command "Add-Type -AssemblyName PresentationFramework; [void][System.Windows.MessageBox]::Show('Forward review %1 of the Investor calls is due today. The report is open in Notepad (%REPORT%). Judge it only by the frozen rules in docs\calls\forward-review-plan.md.', 'StockRecs - forward review %1')"
exit /b %RC%
