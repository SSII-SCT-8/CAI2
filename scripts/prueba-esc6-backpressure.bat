@echo off
REM ========================================
REM ESC6: Prueba REAL de Backpressure
REM ========================================
echo.
echo ========================================
echo ESC6: PRUEBA DE BACKPRESSURE REAL
echo ========================================
echo.
echo Este script inicia el servidor con:
echo   - Cola pequeña (8 elementos)
echo   - 1 worker thread
echo   - Delay de 50ms por mensaje
echo   - Timeout de offer de 5ms
echo.

REM Verificar compilación
if not exist bin\KilometrajeServidor.class (
    echo Compilando...
    call scripts\compilar.bat
)

REM Detener servidores existentes
echo Deteniendo servidores existentes...
taskkill /F /FI "WINDOWTITLE eq Servidor*" >nul 2>&1
timeout /t 2 /nobreak >nul

REM Iniciar servidor configurado para backpressure
echo Iniciando servidor con configuracion de backpressure...
start "Servidor ESC6 Backpressure" cmd /c "java -Dqueue.capacity=8 -Dworker.threads=1 -Dworker.delay.ms=50 -Dqueue.offer.timeout.ms=5 -cp bin KilometrajeServidor"
timeout /t 3 /nobreak >nul

echo.
echo Enviando rafaga de 50 mensajes para saturar cola...
echo.

REM Enviar ráfaga rápida de mensajes
for /L %%i in (1,1,50) do (
    start /B cmd /c "java -cp bin KilometrajeCliente VH-BP-%%i 100 10.00 >nul 2>&1"
)

timeout /t 5 /nobreak >nul

echo.
echo Consultando estadisticas...
java -cp bin KilometrajeCliente STATS

echo.
echo ========================================
echo RESULTADO ESPERADO:
echo   - Algunas respuestas: ERROR:SERVER_BUSY
echo   - rechazadosColaLlena > 0 en STATS
echo ========================================
echo.
echo Deteniendo servidor de prueba...
taskkill /F /FI "WINDOWTITLE eq Servidor ESC6*" >nul 2>&1

pause
