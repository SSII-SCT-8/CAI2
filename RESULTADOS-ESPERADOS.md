# RESULTADOS ESPERADOS

Este documento describe los resultados esperados de las pruebas del servidor.

---

## Prueba básica (100 clientes)

**Comando:**
```batch
java -cp bin SimulacionClientes 100 50
```

**Resultado esperado:**
```
---- Escenario normal ----
Esperado kms=XXXXX | Servidor delta kms=XXXXX | OK=true
Esperado litrosMl=XXXXXXX | Servidor delta litrosMl=XXXXXXX | OK=true
✅ INTEGRIDAD VERIFICADA

---- Escenario duplicados ----
Duplicados previstos=~20 | Duplicados servidor=~20 (debe coincidir)
✅ INTEGRIDAD VERIFICADA

---- Escenario invalidos ----
Invalidos previstos=~10 | Invalidos servidor=~10 (debe coincidir)
✅ INTEGRIDAD VERIFICADA

=== RESUMEN FINAL ===
✅ TODAS LAS PRUEBAS PASARON
```

**Criterio de éxito:**
- `OK=true` en kms y litros para cada escenario
- Duplicados detectados == Duplicados previstos
- Inválidos detectados == Inválidos previstos
- Exit code = 0

---

## Prueba de escalabilidad (16,000 registros)

**Comando:**
```batch
java -cp bin Prueba16k
```

**Resultado esperado:**
```
========================================
PRUEBA DE ESCALABILIDAD: 16,000 REGISTROS
========================================

STATS inicial: kmsTotal=0 litrosTotalMl=0

Generando 16000 registros únicos...
Esperado: kms=6370514 litrosMl=964265390

Enviando 16000 registros en 160 batches...
  Progreso: 20/160 batches
  ...
  Progreso: 160/160 batches

========================================
RESULTADOS
========================================
Duracion: ~5000 ms
Respuestas OK: 16000 / 16000
Errores: 0

Kms esperados:   6370514
Kms servidor:    6370514
Kms OK: true

Litros esperados (ml): 964265390
Litros servidor (ml):  964265390
Litros OK: true

✅ ESCALABILIDAD A 16,000 VERIFICADA - 100% INTEGRIDAD
```

**Criterio de éxito:**
- Respuestas OK = 16,000 (100%)
- Errores = 0
- Kms servidor == Kms esperados
- Litros servidor == Litros esperados
- Exit code = 0

---

## Estadísticas del servidor (STATS)

**Comando:**
```batch
java -cp bin KilometrajeCliente STATS
```

**Ejemplo de salida:**
```
date=2026-02-17;kmsTotal=6370514;litrosTotalMl=964265390;litrosTotal=964265.390;
recibidos=16000;aceptados=16000;duplicados=0;invalidos=0;rechazadosColaLlena=0;
erroresParsing=0;erroresOverflow=0;colaSize=0;colaCapacidad=4096
```

**Campos importantes:**
| Campo | Valor esperado | Significado |
|-------|---------------|-------------|
| `kmsTotal` | Suma de kms enviados | Kilómetros acumulados |
| `litrosTotalMl` | Suma de litros×1000 | Litros en mililitros |
| `aceptados` | = registros válidos únicos | Conteo correcto |
| `duplicados` | = reintentos del mismo registro | Deduplicación funcionando |
| `invalidos` | = registros mal formados | Validación funcionando |
| `rechazadosColaLlena` | 0 en condiciones normales | Backpressure activado |
| `erroresOverflow` | 0 (imposible en práctica) | Protección overflow activa |

---

## Respuestas del servidor

| Respuesta | Significado | Acción |
|-----------|-------------|--------|
| `OK` | Registro aceptado | Se suma a totales |
| `OK:DUPLICATE_IGNORED` | Duplicado detectado | NO se suma (idempotente) |
| `ERROR:ID_INVALID` | ID fuera de formato | Rechazado |
| `ERROR:KMS_OUT_OF_RANGE_0_800` | Kms fuera de rango | Rechazado |
| `ERROR:LITROS_OUT_OF_RANGE` | Litros fuera de rango | Rechazado |
| `ERROR:SERVER_BUSY` | Cola llena | Cliente debe reintentar |

---

## Verificación manual de integridad

Para verificar manualmente que no hay pérdida de datos:

1. **Iniciar servidor limpio:**
   ```batch
   # Detener si hay uno corriendo
   # Iniciar nuevo servidor
   .\scripts\ejecutar-servidor.bat
   ```

2. **Verificar STATS inicial:**
   ```batch
   java -cp bin KilometrajeCliente STATS
   # Debe mostrar kmsTotal=0, litrosTotalMl=0
   ```

3. **Enviar registro conocido:**
   ```batch
   java -cp bin KilometrajeCliente VH-TEST 500 50.00
   # Respuesta esperada: OK
   ```

4. **Verificar STATS:**
   ```batch
   java -cp bin KilometrajeCliente STATS
   # kmsTotal=500, litrosTotalMl=50000
   ```

5. **Reenviar mismo registro (prueba duplicados):**
   ```batch
   java -cp bin KilometrajeCliente VH-TEST 500 50.00
   # Respuesta esperada: OK:DUPLICATE_IGNORED
   ```

6. **Verificar que no se duplicó:**
   ```batch
   java -cp bin KilometrajeCliente STATS
   # kmsTotal=500 (sin cambio), litrosTotalMl=50000 (sin cambio)
   ```

---

## Resumen de garantías

| Garantía | Cómo se verifica |
|----------|------------------|
| **0% pérdida de datos** | `kms servidor == kms esperados` |
| **0% duplicaciones** | Duplicados no suman, contador coincide |
| **0% overflow** | `erroresOverflow=0` en condiciones normales |
| **Backpressure visible** | `rechazadosColaLlena` se incrementa si hay saturación |
| **Escalabilidad 16k** | Prueba16k pasa con 100% OK |
