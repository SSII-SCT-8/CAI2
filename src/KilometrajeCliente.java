import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;

public class KilometrajeCliente implements Runnable {

    private static final String HOST_POR_DEFECTO = "localhost";
    private static final int PUERTO_POR_DEFECTO = 7070;
    private static final ConcurrentHashMap<String, AtomicLong> SECUENCIAS = new ConcurrentHashMap<>();

    private final String host;
    private final int puerto;
    private final String idVehiculo;
    private final int kms;
    private final BigDecimal litros;
    private final boolean reenviar;
    private final boolean mostrarRespuesta;
    private final boolean formatoExtendido;

    public KilometrajeCliente(String idVehiculo, int kms, BigDecimal litros, boolean reenviar) {
        this(HOST_POR_DEFECTO, PUERTO_POR_DEFECTO, idVehiculo, kms, litros, reenviar, true, true);
    }

    public KilometrajeCliente(String host, int puerto, String idVehiculo, int kms, BigDecimal litros,
                              boolean reenviar, boolean mostrarRespuesta) {
        this(host, puerto, idVehiculo, kms, litros, reenviar, mostrarRespuesta, true);
    }

    public KilometrajeCliente(String host, int puerto, String idVehiculo, int kms, BigDecimal litros,
                              boolean reenviar, boolean mostrarRespuesta, boolean formatoExtendido) {
        this.host = host;
        this.puerto = puerto;
        this.idVehiculo = idVehiculo;
        this.kms = kms;
        this.litros = litros;
        this.reenviar = reenviar;
        this.mostrarRespuesta = mostrarRespuesta;
        this.formatoExtendido = formatoExtendido;
    }

    @Override
    public void run() {
        try {
            // Construir mensaje UNA VEZ para garantizar idempotencia en reenvíos
            String mensaje = formatoExtendido ? 
                            construirMensajeExtendido(idVehiculo, kms, litros) : 
                            construirMensaje(idVehiculo, kms, litros);
            
            String respuesta = enviarLinea(host, puerto, mensaje, mostrarRespuesta);
            
            if (reenviar) {
                // REUTILIZAR exactamente el mismo mensaje (mismo messageId/timestamp/seq)
                String respuestaDuplicado = enviarLinea(host, puerto, mensaje, mostrarRespuesta);
                if (mostrarRespuesta) {
                    System.out.println("Reenvio de " + idVehiculo + " -> " + respuestaDuplicado);
                }
            }
            if (mostrarRespuesta && respuesta == null) {
                System.err.println("Sin respuesta del servidor para " + idVehiculo);
            }
        } catch (IOException e) {
            System.err.println("Error del cliente para " + idVehiculo + ": " + e.getMessage());
        }
    }

    public static String enviarRegistro(String host, int puerto, String idVehiculo, int kms, BigDecimal litros,
                                        boolean mostrarRespuesta) throws IOException {
        return enviarRegistroExtendido(host, puerto, idVehiculo, kms, litros, mostrarRespuesta, true);
    }

    public static String enviarRegistroExtendido(String host, int puerto, String idVehiculo, int kms, 
                                                 BigDecimal litros, boolean mostrarRespuesta, 
                                                 boolean formatoExtendido) throws IOException {
        String mensaje = formatoExtendido ? 
                        construirMensajeExtendido(idVehiculo, kms, litros) : 
                        construirMensaje(idVehiculo, kms, litros);
        return enviarLinea(host, puerto, mensaje, mostrarRespuesta);
    }

    public static String enviarLinea(String host, int puerto, String linea, boolean mostrarRespuesta) throws IOException {
        try (Socket socket = new Socket(host, puerto);
             BufferedWriter salida = new BufferedWriter(new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8));
             BufferedReader entrada = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8))) {

            salida.write(linea);
            salida.newLine();
            salida.flush();

            String respuesta = entrada.readLine();
            if (mostrarRespuesta) {
                System.out.println("Cliente envio [" + linea + "] -> [" + respuesta + "]");
            }
            return respuesta;
        }
    }

    public static String construirMensaje(String idVehiculo, int kms, BigDecimal litros) {
        BigDecimal normalizado = litros.setScale(2, RoundingMode.HALF_UP);
        return idVehiculo + ";" + kms + ";" + normalizado.toPlainString();
    }

    public static String construirMensajeExtendido(String idVehiculo, int kms, BigDecimal litros) {
        BigDecimal normalizado = litros.setScale(2, RoundingMode.HALF_UP);
        String messageId = generarMessageId(idVehiculo);
        long timestamp = Instant.now().toEpochMilli();
        long seq = obtenerSiguienteSeq(idVehiculo);
        return idVehiculo + ";" + kms + ";" + normalizado.toPlainString() + 
               ";" + messageId + ";" + timestamp + ";" + seq;
    }

    private static String generarMessageId(String idVehiculo) {
        return idVehiculo + "-" + UUID.randomUUID().toString().substring(0, 13).replace("-", "");
    }

    private static long obtenerSiguienteSeq(String idVehiculo) {
        return SECUENCIAS.computeIfAbsent(idVehiculo, k -> new AtomicLong(0)).incrementAndGet();
    }

    public static String generarIdVehiculo(int indice) {
        return String.format("VH-%05d", indice);
    }

    public static int generarKmsAleatorios() {
        return ThreadLocalRandom.current().nextInt(0, 801);
    }

    public static BigDecimal generarLitrosAleatorios() {
        int centesimas = ThreadLocalRandom.current().nextInt(0, 12001);
        return BigDecimal.valueOf(centesimas, 2);
    }

    public static void main(String[] args) {
        try {
            if (args.length == 1 && "STATS".equalsIgnoreCase(args[0])) {
                String respuesta = enviarLinea(HOST_POR_DEFECTO, PUERTO_POR_DEFECTO, "STATS", true);
                System.out.println(respuesta);
                return;
            }

            if (args.length == 0) {
                String id = generarIdVehiculo(ThreadLocalRandom.current().nextInt(1, 99999));
                int kms = generarKmsAleatorios();
                BigDecimal litros = generarLitrosAleatorios();
                new KilometrajeCliente(id, kms, litros, false).run();
                return;
            }

            if (args.length < 3) {
                System.out.println("Uso: java KilometrajeCliente <idVehiculo> <kms> <litros> [reenviar=true|false]");
                System.out.println("O bien: java KilometrajeCliente STATS");
                return;
            }

            String id = args[0];
            int kms = Integer.parseInt(args[1]);
            BigDecimal litros = new BigDecimal(args[2]);
            boolean reenviar = args.length >= 4 && Boolean.parseBoolean(args[3]);

            new KilometrajeCliente(id, kms, litros, reenviar).run();
        } catch (Exception e) {
            System.err.println("Error en cliente: " + e.getMessage());
        }
    }
}
