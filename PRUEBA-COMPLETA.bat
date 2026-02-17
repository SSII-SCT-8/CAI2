@echo off
REM ========================================
REM Prueba Completa con Escenarios Yellow Team
REM ========================================
echo.
echo ========================================
echo COMPILANDO PROYECTO
echo ========================================
call scripts\compilar.bat
if errorlevel 1 (
    echo Error en compilacion
    exit /b 1
)

echo.
echo ========================================
echo INICIANDO SERVIDOR
echo ========================================
start "Servidor Kilometraje" cmd /c "java -cp bin KilometrajeServidor"
timeout /t 3 /nobreak >nul

echo.
echo ========================================
echo EJECUTANDO SIMULACION COMPLETA
echo ========================================
echo Ejecutando escenarios basicos + Yellow Team (ESC1-ESC8)
echo.
java -cp bin SimulacionClientes 100 50
if errorlevel 1 (
    echo.
    echo ========================================
    echo ERROR: SIMULACION FALLIDA
    echo ========================================
    echo Revise los errores arriba para mas detalles.
    echo.
    pause
    exit /b 1
)

echo.
echo ========================================
echo CONSULTANDO ESTADISTICAS FINALES
echo ========================================
java -cp bin KilometrajeCliente STATS

echo.
echo ========================================
echo PRUEBA COMPLETADA EXITOSAMENTE
echo ========================================
echo.
echo Para ejecutar prueba de 16k clientes:
echo   java -cp bin SimulacionClientes 16000 300
echo.
echo Para pruebas reales de ESC5/ESC6:
echo   scripts\prueba-esc5-overflow.bat
echo   scripts\prueba-esc6-backpressure.bat
echo.
echo Para detener el servidor, cierre la ventana "Servidor Kilometraje"
echo.
pause
