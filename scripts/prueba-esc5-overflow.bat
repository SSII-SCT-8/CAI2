@echo off
REM ========================================
REM ESC5: Prueba REAL de Overflow
REM ========================================
echo.
echo ========================================
echo ESC5: PRUEBA DE OVERFLOW REAL
echo ========================================
echo.
echo Este script inicia el servidor con kmsTotal cerca de Long.MAX_VALUE
echo para provocar un overflow real al enviar un registro.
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

REM Iniciar servidor con acumulador cerca de MAX_VALUE
echo Iniciando servidor con test.init.kms=9223372036854775000...
start "Servidor ESC5 Overflow" cmd /c "java -Dtest.init.kms=9223372036854775000 -cp bin KilometrajeServidor"
timeout /t 3 /nobreak >nul

echo.
echo Enviando registro que provocara overflow...
java -cp bin KilometrajeCliente VH-OVERFLOW 500 50.00

echo.
echo Consultando estadisticas...
java -cp bin KilometrajeCliente STATS

echo.
echo ========================================
echo RESULTADO ESPERADO:
echo   - Respuesta: ERROR:OVERFLOW_ACUMULADO
echo   - erroresOverflow > 0 en STATS
echo ========================================
echo.
echo Deteniendo servidor de prueba...
taskkill /F /FI "WINDOWTITLE eq Servidor ESC5*" >nul 2>&1

pause
