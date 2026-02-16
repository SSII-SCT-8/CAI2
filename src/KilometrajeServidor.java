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
    private static final int MAX_LINE_LENGTH = 100;
    private static final int KM_MIN = 0;
    private static final int KM_MAX = 800;
    private static final BigDecimal LITROS_MIN = new BigDecimal("0.00");
    private static final BigDecimal LITROS_MAX = new BigDecimal("120.00");
    private static final int QUEUE_CAPACITY = Math.max(128, Integer.getInteger("queue.capacity", 4096));

    private static final int WORKER_THREADS = Math.max(1, Runtime.getRuntime().availableProcessors());
    private static final int IO_THREADS = Math.max(4, Math.min(32, WORKER_THREADS * 2));

    private static final Pattern ID_PATTERN = Pattern.compile("^[A-Za-z0-9_-]{1,20}$");
    private static final Pattern LITROS_PATTERN = Pattern.compile("^(?:0|[1-9][0-9]{0,2})\\.[0-9]{2}$");

    private static final BlockingQueue<Trabajo> REGISTRO_QUEUE = new ArrayBlockingQueue<>(QUEUE_CAPACITY);
    private static final ConcurrentHashMap<String, Boolean> DEDUP_INDEX = new ConcurrentHashMap<>();
    private static final AtomicReference<LocalDate> DEDUP_DAY = new AtomicReference<>(LocalDate.now(ZoneOffset.UTC));

    private static final AtomicLong KMS_TOTAL = new AtomicLong(0L);
    private static final AtomicLong LITROS_TOTAL_ML = new AtomicLong(0L);
    private static final Object TOTALS_LOCK = new Object();
    private static final Object DEDUP_ROTATION_LOCK = new Object();

    private static final LongAdder RECIBIDOS = new LongAdder();
    private static final LongAdder ACEPTADOS = new LongAdder();
    private static final LongAdder DUPLICADOS = new LongAdder();
    private static final LongAdder INVALIDOS = new LongAdder();
    private static final LongAdder RECHAZADOS_COLA_LLENA = new LongAdder();
    private static final LongAdder ERRORES_PARSING = new LongAdder();
    private static final LongAdder ERRORES_OVERFLOW = new LongAdder();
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
                            + " queueCapacity=" + QUEUE_CAPACITY);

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
                procesarTrabajo(trabajo);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static void procesarTrabajo(Trabajo trabajo) {
        Registro registro = trabajo.registro();
        rotateDedupIfNeeded(registro.fecha());

        String dedupKey = registro.idVehiculo() + "|" + registro.fecha();
        if (DEDUP_INDEX.putIfAbsent(dedupKey, Boolean.TRUE) != null) {
            DUPLICADOS.increment();
            trabajo.complete("OK:DUPLICATE_IGNORED");
            return;
        }

        try {
            synchronized (TOTALS_LOCK) {
                long currentKms = KMS_TOTAL.get();
                long currentLitrosMl = LITROS_TOTAL_ML.get();

                if (currentKms > Long.MAX_VALUE - registro.kms()) {
                    throw new ArithmeticException("kms overflow");
                }
                if (currentLitrosMl > Long.MAX_VALUE - registro.litrosMl()) {
                    throw new ArithmeticException("litros overflow");
                }

                KMS_TOTAL.set(currentKms + registro.kms());
                LITROS_TOTAL_ML.set(currentLitrosMl + registro.litrosMl());
            }

            ACEPTADOS.increment();
            trabajo.complete("OK");
        } catch (ArithmeticException ex) {
            DEDUP_INDEX.remove(dedupKey);
            ERRORES_OVERFLOW.increment();
            log("ERROR", "overflow", "idVehiculo=" + registro.idVehiculo() + " reason=" + ex.getMessage());
            trabajo.complete("ERROR:OVERFLOW_ACUMULADO");
        }
    }

    private static void handleClient(Socket socket) {
        try (Socket client = socket;
             BufferedReader reader = new BufferedReader(new InputStreamReader(client.getInputStream(), StandardCharsets.UTF_8));
             BufferedWriter writer = new BufferedWriter(new OutputStreamWriter(client.getOutputStream(), StandardCharsets.UTF_8))) {

            String line;
            try {
                line = readLineLimited(reader, MAX_LINE_LENGTH);
            } catch (ValidationException e) {
                INVALIDOS.increment();
                ERRORES_PARSING.increment();
                writeLine(writer, "ERROR:" + e.getMessage());
                return;
            }

            if (line == null) {
                writeLine(writer, "ERROR:EMPTY_REQUEST");
                return;
            }

            line = line.trim();
            if ("STATS".equals(line)) {
                writeLine(writer, buildStatsSnapshot());
                return;
            }

            RECIBIDOS.increment();

            Registro registro;
            try {
                registro = parseRegistro(line);
            } catch (ValidationException e) {
                INVALIDOS.increment();
                ERRORES_PARSING.increment();
                writeLine(writer, "ERROR:" + e.getMessage());
                return;
            }

            Trabajo trabajo = new Trabajo(registro);
            try {
                REGISTRO_QUEUE.put(trabajo);
                updateQueueMax();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                RECHAZADOS_COLA_LLENA.increment();
                writeLine(writer, "ERROR:SERVER_INTERRUPTED");
                return;
            }

            try {
                String response = trabajo.resultado().get();
                writeLine(writer, response);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                writeLine(writer, "ERROR:SERVER_INTERRUPTED");
            } catch (ExecutionException e) {
                writeLine(writer, "ERROR:INTERNAL_PROCESSING_ERROR");
            }
        } catch (IOException e) {
            log("ERROR", "io", "message=" + e.getMessage());
        }
    }

    private static Registro parseRegistro(String line) throws ValidationException {
        String[] parts = line.split(";", -1);
        if (parts.length != 3) {
            throw new ValidationException("FORMAT_EXPECTED_id;kms;litros");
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
        LocalDate fecha = LocalDate.now(ZoneOffset.UTC);

        return new Registro(idVehiculo, kms, litrosMl, fecha, Instant.now());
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
                throw new ValidationException("LINE_TOO_LONG_MAX_100");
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

    private static void rotateDedupIfNeeded(LocalDate recordDate) {
        LocalDate current = DEDUP_DAY.get();
        if (recordDate.equals(current)) {
            return;
        }

        synchronized (DEDUP_ROTATION_LOCK) {
            LocalDate latest = DEDUP_DAY.get();
            if (!recordDate.equals(latest)) {
                DEDUP_INDEX.clear();
                DEDUP_DAY.set(recordDate);
                log("INFO", "dedup_rotation", "newDate=" + recordDate);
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
                + ";erroresParsing=" + ERRORES_PARSING.sum()
                + ";erroresOverflow=" + ERRORES_OVERFLOW.sum()
                + ";colaSize=" + REGISTRO_QUEUE.size()
                + ";colaCapacidad=" + QUEUE_CAPACITY
                + ";colaMaxUso=" + COLA_MAX_USO.get()
                + ";dedupSize=" + DEDUP_INDEX.size()
                + ";ioThreads=" + IO_THREADS
                + ";workerThreads=" + WORKER_THREADS;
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

    private record Registro(String idVehiculo, int kms, long litrosMl, LocalDate fecha, Instant recibidoEn) {
    }
}
