@echo off
echo ========================================
echo PRUEBA RAPIDA DE VALIDACION
echo ========================================
echo.
echo Este script compila y ejecuta una prueba basica
echo para verificar que el sistema funciona correctamente
echo.
pause

echo.
echo [1/4] Compilando proyecto...
call scripts\compilar.bat
if %ERRORLEVEL% NEQ 0 (
    echo ERROR: Fallo en compilacion
    pause
    exit /b 1
)

echo.
echo [2/4] Iniciando servidor en segundo plano...
start "Servidor Kilometraje" cmd /c "cd bin && java KilometrajeServidor"
timeout /t 3 /nobreak > nul

echo.
echo [3/4] Enviando 5 registros de prueba...
cd bin

echo Registro 1: VH-00001 (347 km, 52.30 L)
java KilometrajeCliente VH-00001 347 52.30

echo Registro 2: VH-00002 (289 km, 41.75 L)
java KilometrajeCliente VH-00002 289 41.75

echo Registro 3: VH-00003 (0 km, 0.00 L - sin recorrer)
java KilometrajeCliente VH-00003 0 0.00

echo Registro 4: VH-00001 (duplicado - debe ser ignorado)
java KilometrajeCliente VH-00001 347 52.30

echo Registro 5: INVALIDO (debe ser rechazado)
echo ID-MUY-LARGO-INVALIDO-QUE-SUPERA-20-CARACTERES;100;10.00 | java -cp . KilometrajeCliente

echo.
echo [4/4] Consultando estadisticas...
java KilometrajeCliente STATS

cd ..

echo.
echo ========================================
echo VALIDACION COMPLETADA
echo ========================================
echo.
echo Verifica que:
echo - Registro 1, 2, 3: Aceptados (OK)
echo - Registro 4: Duplicado ignorado (OK:DUPLICATE_IGNORED)
echo - Registro 5: Rechazado (ERROR:ID_INVALID)
echo.
echo En STATS deberia aparecer:
echo   kmsTotal=636 (347+289+0)
echo   litrosTotal=94.050 (52.30+41.75+0.00)
echo   aceptados=3
echo   duplicados=1
echo   invalidos=1
echo.
pause

echo.
echo Presiona cualquier tecla para cerrar el servidor...
pause > nul
taskkill /FI "WindowTitle eq Servidor Kilometraje*" /F > nul 2>&1
