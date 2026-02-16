@echo off
echo ========================================
echo Iniciando Servidor de Kilometraje
echo ========================================
echo Puerto: 7070
echo IO Threads: min(32, 2*cores)
echo Worker Threads: cores
echo ========================================
echo.

cd bin
java KilometrajeServidor
