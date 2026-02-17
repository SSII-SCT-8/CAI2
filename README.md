# Sistema de Registro de Kilometraje - Servidor TCP/IP

**Consulta 1:** Servidor TCP/IP con 100% integridad para 13,800 vehículos.

---

## Problema a Resolver

Una empresa logística con 13,800 vehículos detectó inconsistencias en los datos de kilometraje. Los conductores envían diariamente:
- **ID del vehículo** (String)
- **Kilómetros recorridos** (Entero: 0-800)
- **Litros repostados** (Float: 0.00-120.00)

El servidor acumula estos datos en `kmsTotal` y `gastoTotal`. Las amenazas identificadas son:
1. Condiciones de carrera (race conditions)
2. Desbordamiento del buffer (pérdida de datos)
3. Duplicaciones
4. Overflow de enteros
5. Errores de parsing/precisión/encoding

---

## Solución Implementada

### Arquitectura

```
                    ┌─────────────────────────────────┐
                    │         SERVIDOR TCP/IP         │
                    │          Puerto 7070            │
                    ├─────────────────────────────────┤
 Conductores        │                                 │
 (13,800)    ──────►│  IO Thread Pool (2×cores)      │
                    │         ↓                       │
                    │  ArrayBlockingQueue (FIFO)     │──► Backpressure
                    │         ↓                       │
                    │  Worker Thread Pool (cores)     │
                    │         ↓                       │
                    │  ┌─────────────────────────┐   │
                    │  │ kmsTotal (AtomicLong)   │   │
                    │  │ litrosTotal (AtomicLong)│   │
                    │  └─────────────────────────┘   │
                    └─────────────────────────────────┘
```

### Cómo se resuelve cada amenaza

| Amenaza | Solución | Código |
|---------|----------|--------|
| **Race conditions** | `AtomicLong` + `synchronized` | Operaciones atómicas thread-safe |
| **Desbordamiento buffer** | `ArrayBlockingQueue` con `offer(timeout)` | Cola FIFO acotada con backpressure |
| **Duplicaciones** | `ConcurrentHashMap<vehículo+día>` | Deduplicación por vehículo/día |
| **Overflow enteros** | `Math.addExact()` | Detecta overflow antes de acumular |
| **Errores parsing** | Regex + validación de rangos | Rechaza datos malformados |
| **Errores precisión** | `BigDecimal` para litros | Exactitud decimal sin float |
| **Errores encoding** | `StandardCharsets.UTF_8` | Encoding explícito |

### Protocolo de comunicación

**Formato de entrada:**
```
id;kms;litros
```
Ejemplo: `VH-00001;347;52.30`

**Respuestas del servidor:**
- `OK` - Registro aceptado y acumulado
- `OK:DUPLICATE_IGNORED` - Duplicado detectado, no se acumula
- `ERROR:*` - Error de validación (ID_INVALID, KMS_OUT_OF_RANGE, etc.)
- `ERROR:SERVER_BUSY` - Servidor saturado (backpressure)

---

## Respuestas a las preguntas del enunciado

### ¿Cuántos hilos de ejecución?
- **IO Threads:** `min(32, 2 × núcleos CPU)` - Para lectura de red (I/O-bound)
- **Worker Threads:** `núcleos CPU` - Para procesamiento (CPU-bound)
- **Justificación:** Ratio 2:1 para I/O es estándar en servidores de red

### ¿Buffer compartido o uno por hilo?
**Buffer compartido (único).** Razones:
- Más simple de gestionar
- Evita fragmentación de memoria
- Deduplicación centralizada
- Backpressure global visible

### ¿FIFO o Ring buffer?
**FIFO (`ArrayBlockingQueue`).** Razones:
- Orden garantizado (no se salta ningún registro)
- Backpressure natural cuando se llena
- Implementación estándar de Java (robusta y probada)
- Ring buffer es más eficiente pero más complejo sin beneficio real aquí

### ¿Dimensionado del buffer?
**Fórmula:** `CAPACIDAD = tasa_pico × ventana_absorción`

```
Tasa pico estimada: 400 msg/s (13,800 en una hora = 3.8 msg/s promedio)
Ventana absorción: 10 segundos
Capacidad: 400 × 10 = 4,000 → Usamos 4,096
```

### ¿Escala a 16,000 conductores?
**SÍ.** Prueba ejecutada con éxito:
- 16,000 registros procesados
- 100% integridad verificada
- Tiempo: ~5 segundos
- Ver [EVIDENCIA-16K.md](EVIDENCIA-16K.md)

---

## Ejecución

### Compilar
```batch
.\scripts\compilar.bat
```

### Iniciar servidor
```batch
.\scripts\ejecutar-servidor.bat
```

### Enviar registro manual
```batch
.\scripts\ejecutar-cliente.bat VH-00001 347 52.30
```

### Consultar estadísticas
```batch
.\scripts\ejecutar-cliente.bat STATS
```

### Prueba de 16,000 registros
```batch
java -cp bin Prueba16k
```

---

## Estructura del proyecto

```
src/
├── KilometrajeServidor.java   # Servidor TCP/IP concurrente
├── KilometrajeCliente.java    # Cliente de prueba
├── SimulacionClientes.java    # Simulador de carga
└── Prueba16k.java             # Prueba de escalabilidad
scripts/
├── compilar.bat
├── ejecutar-servidor.bat
├── ejecutar-cliente.bat
└── ejecutar-simulacion.bat
```

---

## Métricas del servidor

El servidor expone estas métricas vía comando `STATS`:

| Métrica | Descripción |
|---------|-------------|
| `kmsTotal` | Kilómetros totales acumulados |
| `litrosTotalMl` | Litros totales en mililitros (precisión exacta) |
| `recibidos` | Total de registros recibidos |
| `aceptados` | Registros válidos acumulados |
| `duplicados` | Duplicados detectados (no acumulados) |
| `invalidos` | Registros rechazados por validación |
| `rechazadosColaLlena` | Rechazos por saturación (backpressure) |
| `erroresOverflow` | Intentos de overflow detectados |

---

## Verificación de integridad

La integridad se verifica comparando:
1. **Suma esperada** (calculada por cliente antes de enviar)
2. **Suma del servidor** (delta en `kmsTotal` y `litrosTotalMl`)

Si ambas coinciden → **100% integridad** ✅
