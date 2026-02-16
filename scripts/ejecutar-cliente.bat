@echo off
if "%1"=="" (
    echo Uso: ejecutar-cliente.bat ^<idVehiculo^> ^<kms^> ^<litros^> [reenviar=true^|false]
    echo Ejemplo: ejecutar-cliente.bat VH-00001 347 52.30
    echo.
    echo O bien para generar datos aleatorios:
    echo   ejecutar-cliente.bat
    echo.
    echo Para consultar estadisticas:
    echo   ejecutar-cliente.bat STATS
    exit /b 1
)

cd bin
java KilometrajeCliente %*
