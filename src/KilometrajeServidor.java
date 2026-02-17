import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.math.BigDecimal;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.regex.Pattern;

public class KilometrajeServidor {

    private static final int PUERTO = 7070;
    private static final int BACKLOG = 2048;
    private static final int MAX_LINE_LENGTH = 180;
    private static final int KM_MIN = 0;
    private static final int KM_MAX = 800;
    private static final BigDecimal LITROS_MIN = new BigDecimal("0.00");
    private static final BigDecimal LITROS_MAX = new BigDecimal("120.00");
    
    // Propiedades configurables para pruebas
    private static final int QUEUE_CAPACITY = Math.max(1, Integer.getInteger("queue.capacity", 4096));
    private static final int QUEUE_OFFER_TIMEOUT_MS = Integer.getInteger("queue.offer.timeout.ms", 100);
    private static final int WORKER_THREADS = Math.max(1, Integer.getInteger("worker.threads", Runtime.getRuntime().availableProcessors()));
    private static final int IO_THREADS = Math.max(1, Integer.getInteger("io.threads", Math.min(32, WORKER_THREADS * 2)));
    private static final int WORKER_DELAY_MS = Integer.getInteger("worker.delay.ms", 0); // Retardo artificial para pruebas
    private static final long TEST_INIT_KMS = Long.getLong("test.init.kms", 0L);
    private static final long TEST_INIT_LITROS_ML = Long.getLong("test.init.litros.ml", 0L);
    private static final long REPLAY_WINDOW_MS = 24L * 60 * 60 * 1000; // 24 horas

    private static final Pattern ID_PATTERN = Pattern.compile("^[A-Za-z0-9_-]{1,20}$");
    private static final Pattern LITROS_PATTERN = Pattern.compile("^(?:0|[1-9][0-9]{0,2})\\.[0-9]{2}$");
    private static final Pattern MESSAGE_ID_PATTERN = Pattern.compile("^[A-Za-z0-9_-]{1,40}$");

    private static final BlockingQueue<Trabajo> REGISTRO_QUEUE = new ArrayBlockingQueue<>(QUEUE_CAPACITY);
    private static final ConcurrentHashMap<String, Long> DEDUP_INDEX = new ConcurrentHashMap<>();
    private static final AtomicReference<LocalDate> DEDUP_DAY = new AtomicReference<>(LocalDate.now(ZoneOffset.UTC));

    private static final AtomicLong KMS_TOTAL = new AtomicLong(TEST_INIT_KMS);
    private static final AtomicLong LITROS_TOTAL_ML = new AtomicLong(TEST_INIT_LITROS_ML);
    private static final Object TOTALS_LOCK = new Object();
    private static final Object DEDUP_ROTATION_LOCK = new Object();

    private static final LongAdder RECIBIDOS = new LongAdder();
    private static final LongAdder ACEPTADOS = new LongAdder();
    private static final LongAdder DUPLICADOS = new LongAdder();
    private static final LongAdder INVALIDOS = new LongAdder();
    private static final LongAdder RECHAZADOS_COLA_LLENA = new LongAdder();
    private static final LongAdder INTERRUPCIONES_COLA = new LongAdder();
    private static final LongAdder ERRORES_PARSING = new LongAdder();
    private static final LongAdder ERRORES_OVERFLOW = new LongAdder();
    private static final LongAdder ERRORES_REPLAY = new LongAdder();
    private static final AtomicInteger COLA_MAX_USO = new AtomicInteger(0);

    public static void main(String[] args) {
        ExecutorService workerPool = Executors.newFixedThreadPool(WORKER_THREADS);
        ExecutorService ioPool = new ThreadPoolExecutor(
                IO_THREADS,
                IO_THREADS,
                0L,
                TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(IO_THREADS * 200),
                new ThreadPoolExecutor.CallerRunsPolicy());
        ScheduledExecutorService monitor = Executors.newSingleThreadScheduledExecutor();

        for (int i = 0; i < WORKER_THREADS; i++) {
            workerPool.execute(KilometrajeServidor::workerLoop);
        }

        monitor.scheduleAtFixedRate(
                () -> log("INFO", "stats", buildStatsSnapshot()),
                10,
                10,
                TimeUnit.SECONDS);

        try (ServerSocket serverSocket = new ServerSocket(PUERTO, BACKLOG)) {
            serverSocket.setReuseAddress(true);
            log("INFO", "startup",
                    "port=" + PUERTO + " ioThreads=" + IO_THREADS + " workerThreads=" + WORKER_THREADS
                            + " queueCapacity=" + QUEUE_CAPACITY + " offerTimeoutMs=" + QUEUE_OFFER_TIMEOUT_MS
                            + " workerDelayMs=" + WORKER_DELAY_MS + " testInitKms=" + TEST_INIT_KMS
                            + " testInitLitrosMl=" + TEST_INIT_LITROS_ML);

            while (true) {
                Socket socket = serverSocket.accept();
                ioPool.execute(() -> handleClient(socket));
            }
        } catch (IOException e) {
            log("ERROR", "startup_failure", "message=" + e.getMessage());
        } finally {
            ioPool.shutdown();
            workerPool.shutdown();
            monitor.shutdown();
        }
    }

    private static void workerLoop() {
        while (!Thread.currentThread().isInterrupted()) {
            try {
                Trabajo trabajo = REGISTRO_QUEUE.take();
                // Retardo artificial configurable para pruebas de backpressure
                if (WORKER_DELAY_MS > 0) {
                    Thread.sleep(WORKER_DELAY_MS);
                }
                procesarTrabajo(trabajo);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                INTERRUPCIONES_COLA.increment();
            }
        }
    }

    private static void procesarTrabajo(Trabajo trabajo) {
        Registro registro = trabajo.registro();
        rotateDedupIfNeeded();

        // Clave primaria: messageId si existe, sino fallback a clave de negocio (con prefijos para evitar colisiones)
        String dedupKeyPrimary = registro.messageId() != null ? "M:" + registro.messageId() : 
                                "F:" + registro.idVehiculo() + "|" + registro.fecha();
        
        // Clave secundaria: idempotencia de negocio (vehículo+día) SIEMPRE
        String dedupKeyBusiness = "B:" + registro.idVehiculo() + "|" + registro.fecha();
        
        // Validar ventana temporal anti-replay (solo si hay timestamp)
        if (registro.timestampEvento() != null) {
            long now = Instant.now().toEpochMilli();
            long eventTime = registro.timestampEvento().toEpochMilli();
            long diff = Math.abs(now - eventTime);
            
            if (diff > REPLAY_WINDOW_MS) {
                ERRORES_REPLAY.increment();
                INVALIDOS.increment();
                log("WARN", "replay_outside_window", "idVehiculo=" + registro.idVehiculo() + 
                    " messageId=" + dedupKeyPrimary + " diff=" + diff + "ms");
                trabajo.complete("ERROR:REPLAY_OUTSIDE_WINDOW");
                return;
            }
        }
        
        // Doble deduplicación atómica: primero técnica (messageId), luego negocio (vehículo+día)
        Long existingPrimary = DEDUP_INDEX.putIfAbsent(dedupKeyPrimary, Instant.now().toEpochMilli());
        if (existingPrimary != null) {
            DUPLICADOS.increment();
            trabajo.complete("OK:DUPLICATE_IGNORED");
            return;
        }
        
        // Verificar también por clave de negocio para prevenir doble conteo del mismo vehículo/día
        Long existingBusiness = DEDUP_INDEX.putIfAbsent(dedupKeyBusiness, Instant.now().toEpochMilli());
        if (existingBusiness != null) {
            DEDUP_INDEX.remove(dedupKeyPrimary); // Rollback clave primaria
            DUPLICADOS.increment();
            trabajo.complete("OK:DUPLICATE_IGNORED");
            return;
        }

        try {
            synchronized (TOTALS_LOCK) {
                long newKms = Math.addExact(KMS_TOTAL.get(), registro.kms());
                long newLitros = Math.addExact(LITROS_TOTAL_ML.get(), registro.litrosMl());
                KMS_TOTAL.set(newKms);
                LITROS_TOTAL_ML.set(newLitros);
            }

            ACEPTADOS.increment();
            trabajo.complete("OK");
        } catch (ArithmeticException ex) {
            // Rollback de ambas claves en caso de overflow
            DEDUP_INDEX.remove(dedupKeyPrimary);
            DEDUP_INDEX.remove(dedupKeyBusiness);
            ERRORES_OVERFLOW.increment();
            log("ERROR", "overflow", "idVehiculo=" + registro.idVehiculo() + " reason=" + ex.getMessage());
            trabajo.complete("ERROR:OVERFLOW_ACUMULADO");
        }
    }

    private static void handleClient(Socket socket) {
        try (Socket client = socket;
             BufferedReader reader = new BufferedReader(new InputStreamReader(client.getInputStream(), StandardCharsets.UTF_8));
             BufferedWriter writer = new BufferedWriter(new OutputStreamWriter(client.getOutputStream(), StandardCharsets.UTF_8))) {

            client.setSoTimeout(5000); // 5s timeout para evitar bloqueo indefinido

            // Procesar múltiples líneas por conexión (framing correcto para mensajes "pegados")
            String line;
            while (true) {
                try {
                    line = readLineLimited(reader, MAX_LINE_LENGTH);
                } catch (ValidationException e) {
                    INVALIDOS.increment();
                    ERRORES_PARSING.increment();
                    writeLine(writer, "ERROR:" + e.getMessage());
                    continue; // Continuar procesando siguiente línea
                }

                if (line == null) {
                    // Fin de stream, cerrar conexión
                    break;
                }

                line = line.trim();
                if (line.isEmpty()) {
                    continue; // Ignorar líneas vacías
                }

                if ("STATS".equals(line)) {
                    writeLine(writer, buildStatsSnapshot());
                    continue;
                }

                RECIBIDOS.increment();

                Registro registro;
                try {
                    registro = parseRegistro(line);
                } catch (ValidationException e) {
                    INVALIDOS.increment();
                    ERRORES_PARSING.increment();
                    writeLine(writer, "ERROR:" + e.getMessage());
                    continue;
                }

                Trabajo trabajo = new Trabajo(registro);
                try {
                    // Usar offer con timeout en lugar de put para evitar bloqueo indefinido
                    boolean encolado = REGISTRO_QUEUE.offer(trabajo, QUEUE_OFFER_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                    if (!encolado) {
                        RECHAZADOS_COLA_LLENA.increment();
                        // NO incrementar INVALIDOS aquí - contabilidad separada
                        writeLine(writer, "ERROR:SERVER_BUSY");
                        continue;
                    }
                    updateQueueMax();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    INTERRUPCIONES_COLA.increment();
                    writeLine(writer, "ERROR:SERVER_INTERRUPTED");
                    break; // Salir del loop si hay interrupción
                }

                try {
                    String response = trabajo.resultado().get();
                    writeLine(writer, response);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    writeLine(writer, "ERROR:SERVER_INTERRUPTED");
                    break;
                } catch (ExecutionException e) {
                    writeLine(writer, "ERROR:INTERNAL_PROCESSING_ERROR");
                }
            }
        } catch (IOException e) {
            log("ERROR", "io", "message=" + e.getMessage());
        }
    }

    private static Registro parseRegistro(String line) throws ValidationException {
        String[] parts = line.split(";", -1);
        
        // Soportar formato antiguo (3 campos) y nuevo (6 campos)
        if (parts.length != 3 && parts.length != 6) {
            throw new ValidationException("FORMAT_EXPECTED_id;kms;litros[;messageId;timestampUTC;seq]");
        }

        String idVehiculo = parts[0].trim();
        String kmsRaw = parts[1].trim();
        String litrosRaw = parts[2].trim();

        if (!ID_PATTERN.matcher(idVehiculo).matches()) {
            throw new ValidationException("ID_INVALID");
        }

        int kms;
        try {
            kms = Integer.parseInt(kmsRaw);
        } catch (NumberFormatException e) {
            throw new ValidationException("KMS_NOT_INTEGER");
        }

        if (kms < KM_MIN || kms > KM_MAX) {
            throw new ValidationException("KMS_OUT_OF_RANGE_0_800");
        }

        if (!LITROS_PATTERN.matcher(litrosRaw).matches()) {
            throw new ValidationException("LITROS_FORMAT_EXPECTED_2_DECIMALS");
        }

        BigDecimal litros = new BigDecimal(litrosRaw);
        if (litros.compareTo(LITROS_MIN) < 0 || litros.compareTo(LITROS_MAX) > 0) {
            throw new ValidationException("LITROS_OUT_OF_RANGE_0.00_120.00");
        }

        long litrosMl = litros.movePointRight(3).longValueExact();
        
        // Procesar campos extendidos si están presentes
        String messageId = null;
        Instant timestampEvento = null;
        long seq = 0L;
        
        if (parts.length == 6) {
            messageId = parts[3].trim();
            String timestampRaw = parts[4].trim();
            String seqRaw = parts[5].trim();
            
            if (!MESSAGE_ID_PATTERN.matcher(messageId).matches()) {
                throw new ValidationException("MESSAGE_ID_INVALID");
            }
            
            try {
                long timestampMs = Long.parseLong(timestampRaw);
                timestampEvento = Instant.ofEpochMilli(timestampMs);
            } catch (NumberFormatException | ArithmeticException e) {
                throw new ValidationException("TIMESTAMP_INVALID");
            }
            
            try {
                seq = Long.parseLong(seqRaw);
                if (seq < 0) {
                    throw new ValidationException("SEQ_NEGATIVE");
                }
            } catch (NumberFormatException e) {
                throw new ValidationException("SEQ_NOT_INTEGER");
            }
        }
        
        // Usar fecha de evento si existe timestamp, sino fecha de procesamiento
        LocalDate fecha = timestampEvento != null ? 
                          timestampEvento.atZone(ZoneOffset.UTC).toLocalDate() : 
                          LocalDate.now(ZoneOffset.UTC);
        return new Registro(idVehiculo, kms, litrosMl, fecha, Instant.now(), messageId, timestampEvento, seq);
    }

    private static String readLineLimited(BufferedReader reader, int maxLength) throws IOException, ValidationException {
        StringBuilder sb = new StringBuilder();
        int ch;
        while ((ch = reader.read()) != -1) {
            if (ch == '\n') {
                break;
            }
            if (ch == '\r') {
                continue;
            }
            if (sb.length() >= maxLength) {
                throw new ValidationException("LINE_TOO_LONG_MAX_180");
            }
            sb.append((char) ch);
        }

        if (ch == -1 && sb.length() == 0) {
            return null;
        }
        return sb.toString();
    }

    private static void writeLine(BufferedWriter writer, String value) throws IOException {
        writer.write(value);
        writer.newLine();
        writer.flush();
    }

    private static void rotateDedupIfNeeded() {
        LocalDate today = LocalDate.now(ZoneOffset.UTC);
        LocalDate current = DEDUP_DAY.get();
        if (today.equals(current)) {
            return;
        }

        synchronized (DEDUP_ROTATION_LOCK) {
            LocalDate latest = DEDUP_DAY.get();
            if (!today.equals(latest)) {
                // Limpiar entradas antiguas fuera de ventana anti-replay
                long now = Instant.now().toEpochMilli();
                final int[] removidos = {0};
                DEDUP_INDEX.entrySet().removeIf(entry -> {
                    long entryTime = entry.getValue();
                    boolean shouldRemove = (now - entryTime) > REPLAY_WINDOW_MS;
                    if (shouldRemove) removidos[0]++;
                    return shouldRemove;
                });
                DEDUP_DAY.set(today);
                log("INFO", "dedup_rotation", "newDate=" + today + " removed=" + removidos[0]);
            }
        }
    }

    private static void updateQueueMax() {
        int queueSize = REGISTRO_QUEUE.size();
        while (true) {
            int previous = COLA_MAX_USO.get();
            if (queueSize <= previous) {
                return;
            }
            if (COLA_MAX_USO.compareAndSet(previous, queueSize)) {
                return;
            }
        }
    }

    private static String buildStatsSnapshot() {
        long litrosMl = LITROS_TOTAL_ML.get();
        return "date=" + LocalDate.now(ZoneOffset.UTC)
                + ";kmsTotal=" + KMS_TOTAL.get()
                + ";litrosTotalMl=" + litrosMl
                + ";litrosTotal=" + BigDecimal.valueOf(litrosMl, 3).toPlainString()
                + ";recibidos=" + RECIBIDOS.sum()
                + ";aceptados=" + ACEPTADOS.sum()
                + ";duplicados=" + DUPLICADOS.sum()
                + ";invalidos=" + INVALIDOS.sum()
                + ";rechazadosColaLlena=" + RECHAZADOS_COLA_LLENA.sum()
                + ";interrupcionesCola=" + INTERRUPCIONES_COLA.sum()
                + ";erroresParsing=" + ERRORES_PARSING.sum()
                + ";erroresOverflow=" + ERRORES_OVERFLOW.sum()
                + ";erroresReplay=" + ERRORES_REPLAY.sum()
                + ";colaSize=" + REGISTRO_QUEUE.size()
                + ";colaCapacidad=" + QUEUE_CAPACITY
                + ";colaMaxUso=" + COLA_MAX_USO.get()
                + ";dedupSize=" + DEDUP_INDEX.size()
                + ";ioThreads=" + IO_THREADS
                + ";workerThreads=" + WORKER_THREADS
                + ";workerDelayMs=" + WORKER_DELAY_MS
                + ";offerTimeoutMs=" + QUEUE_OFFER_TIMEOUT_MS;
    }

    private static void log(String level, String event, String details) {
        System.out.println(Instant.now() + " level=" + level + " event=" + event + " " + details);
    }

    private static final class Trabajo {
        private final Registro registro;
        private final CompletableFuture<String> resultado;

        private Trabajo(Registro registro) {
            this.registro = Objects.requireNonNull(registro, "registro");
            this.resultado = new CompletableFuture<>();
        }

        private Registro registro() {
            return registro;
        }

        private CompletableFuture<String> resultado() {
            return resultado;
        }

        private void complete(String value) {
            resultado.complete(value);
        }
    }

    private static final class ValidationException extends Exception {
        private ValidationException(String message) {
            super(message);
        }
    }

    private record Registro(String idVehiculo, int kms, long litrosMl, LocalDate fecha, Instant recibidoEn,
                            String messageId, Instant timestampEvento, long seq) {
    }
}
