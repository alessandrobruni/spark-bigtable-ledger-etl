@echo off
rem Benchmark: the FULL job in six modes, alternating, N runs per mode (default 5):
rem parallel or serial computations, each with the jdbc-batch, bulk-copy and parallel-bulk-copy methods.
rem Alternating means a laptop that gets warmer slows both modes, not just the second one.
rem Timings are read from the database afterwards (job repository and out.job_audit), not from the console.
rem Usage, from the repository root:
rem   scripts\benchmark.cmd [runs]              run the benchmark, then print the report
rem   scripts\benchmark.cmd report <session>    only print the report of an earlier session
setlocal
cd /d "%~dp0.."

rem The application password, read from .env (lines starting with # are comments).
for /f "usebackq eol=# tokens=1,* delims==" %%A in (".env") do set "%%A=%%B"

if /i "%~1"=="report" (
    set "SESSION=%~2"
    goto :report
)

set "RUNS=%~1"
if "%RUNS%"=="" set "RUNS=5"

rem One label for all the runs of this benchmark, so the report ignores older runs.
for /f %%T in ('powershell -NoProfile -Command "Get-Date -Format yyyyMMdd-HHmmss"') do set "SESSION=%%T"
set "LOGS=target\benchmark\%SESSION%"
mkdir "%LOGS%" 2>nul

echo Benchmark %SESSION%: %RUNS% runs per mode, alternating. Logs in %LOGS%
for /L %%I in (1,1,%RUNS%) do (
    call :run parallel-jdbc false jdbc-batch %%I || goto :failed
    call :run serial-jdbc true jdbc-batch %%I || goto :failed
    call :run parallel-bulk false bulk-copy %%I || goto :failed
    call :run serial-bulk true bulk-copy %%I || goto :failed
    call :run parallel-pbulk false parallel-bulk-copy %%I || goto :failed
    call :run serial-pbulk true parallel-bulk-copy %%I || goto :failed
)
echo.
echo Report (the first run of each mode is a warm-up, left out of the summary):

:report
if "%SESSION%"=="" (
    echo Usage: scripts\benchmark.cmd report ^<session^>
    exit /b 1
)
set "SQLCMDPASSWORD=%APP_DB_PASSWORD%"
docker exec -i -e SQLCMDPASSWORD bt-ledger-sqlserver /opt/mssql-tools18/bin/sqlcmd -S localhost -U ledger_app -C -d ledger -W -s "|" -v SESSION="%SESSION%" -i /dev/stdin < scripts\benchmark-report.sql
exit /b %errorlevel%

rem Arguments: mode label, force-serial value, write method, run number.
:run
echo   run %4/%RUNS% %1
call mvnw.cmd -q spring-boot:run -Dspring-boot.run.arguments="mode=FULL bench=%1 bench.session=%SESSION% --ledger.orchestration.force-serial=%2 --ledger.io.write-method=%3" > "%LOGS%\%1-%4.log" 2>&1
exit /b %errorlevel%

:failed
echo Benchmark stopped: a run failed. See the logs in %LOGS%
exit /b 1
