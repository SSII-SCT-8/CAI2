@echo off
set CLIENTES=%1
set POOL=%2

if "%CLIENTES%"=="" set CLIENTES=13800
if "%POOL%"=="" set POOL=300

echo ========================================
echo Simulacion de Carga
echo ========================================
echo Clientes por escenario: %CLIENTES%
echo Pool de threads: %POOL%
echo ========================================
echo.

cd bin
java SimulacionClientes %CLIENTES% %POOL%
