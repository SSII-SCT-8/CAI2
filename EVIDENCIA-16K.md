# EVIDENCIA DE PRUEBA: 16,000 REGISTROS

## Comando ejecutado
```
java -cp bin Prueba16k
```

## Salida obtenida
```
========================================
PRUEBA DE ESCALABILIDAD: 16,000 REGISTROS
========================================

STATS inicial: kmsTotal=0 litrosTotalMl=0

Generando 16000 registros únicos...
Esperado: kms=6370514 litrosMl=964265390

Enviando 16000 registros en 160 batches...
  Progreso: 20/160 batches
  Progreso: 40/160 batches
  Progreso: 60/160 batches
  Progreso: 80/160 batches
  Progreso: 100/160 batches
  Progreso: 120/160 batches
  Progreso: 140/160 batches
  Progreso: 160/160 batches

========================================
RESULTADOS
========================================
Duracion: 4775 ms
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

## Verificación de integridad

| Métrica | Valor esperado | Valor servidor | Coincide |
|---------|----------------|----------------|----------|
| Registros enviados | 16,000 | 16,000 OK | ✅ |
| Errores de red | 0 | 0 | ✅ |
| Kilómetros totales | 6,370,514 | 6,370,514 | ✅ |
| Litros totales (ml) | 964,265,390 | 964,265,390 | ✅ |

## Conclusión

**El servidor escala correctamente a 16,000 conductores manteniendo 100% de integridad.**

- Tiempo de procesamiento: ~4.8 segundos para 16,000 registros
- Throughput: ~3,350 registros/segundo
- Pérdida de datos: 0%
- Duplicaciones: 0%
- Errores de overflow: 0%

---
*Prueba ejecutada: 17 de febrero de 2026*
