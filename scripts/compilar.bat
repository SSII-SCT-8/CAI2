@echo off
echo ========================================
echo Compilando Sistema de Kilometraje
echo ========================================

if not exist "bin" mkdir bin

javac -d bin -sourcepath src src\KilometrajeServidor.java src\KilometrajeCliente.java src\SimulacionClientes.java

if %ERRORLEVEL% EQU 0 (
    echo.
    echo [OK] Compilacion exitosa
    echo Archivos .class generados en: bin\
) else (
    echo.
    echo [ERROR] Fallos en la compilacion
    exit /b 1
)
