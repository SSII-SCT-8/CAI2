import java.io.*;
import java.math.BigDecimal;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;

/**
 * Prueba simple de 16000 registros únicos para demostrar escalabilidad.
 * Evidencia para el requisito "¿Escala a 16.000 conductores?"
 */
public class Prueba16k {
    private static final String HOST = "localhost";
    private static final int PUERTO = 7070;
    private static final int TOTAL_REGISTROS = 16000;
    private static final int POOL_SIZE = 20; // Conservador para Windows

    public static void main(String[] args) throws Exception {
        System.out.println("========================================");
        System.out.println("PRUEBA DE ESCALABILIDAD: 16,000 REGISTROS");
        System.out.println("========================================\n");

        // Consultar STATS inicial
        String statsInicial = enviar("STATS");
        Map<String, Long> inicial = parseStats(statsInicial);
        System.out.println("STATS inicial: kmsTotal=" + inicial.get("kmsTotal") + 
                          " litrosTotalMl=" + inicial.get("litrosTotalMl"));

        // Generar 16000 registros únicos
        System.out.println("\nGenerando " + TOTAL_REGISTROS + " registros únicos...");
        List<String[]> registros = new ArrayList<>();
        long kmsEsperados = 0;
        long litrosEsperadosMl = 0;
        Random rand = new Random(42); // Seed fijo para reproducibilidad

        for (int i = 0; i < TOTAL_REGISTROS; i++) {
            String id = String.format("VH-%05d", i);
            int kms = rand.nextInt(801); // 0-800
            BigDecimal litros = BigDecimal.valueOf(rand.nextInt(12001), 2); // 0.00-120.00
            long litrosMl = litros.movePointRight(3).longValue();
            
            kmsEsperados += kms;
            litrosEsperadosMl += litrosMl;
            registros.add(new String[]{id, String.valueOf(kms), litros.toPlainString()});
        }

        System.out.println("Esperado: kms=" + kmsEsperados + " litrosMl=" + litrosEsperadosMl);

        // Enviar en batches pequeños con pausa
        ExecutorService executor = Executors.newFixedThreadPool(POOL_SIZE);
        int batchSize = 100;
        int batches = (TOTAL_REGISTROS + batchSize - 1) / batchSize;
        
        long inicio = System.currentTimeMillis();
        int okCount = 0;
        int errorCount = 0;

        System.out.println("\nEnviando " + TOTAL_REGISTROS + " registros en " + batches + " batches...");

        for (int b = 0; b < batches; b++) {
            int from = b * batchSize;
            int to = Math.min(from + batchSize, TOTAL_REGISTROS);
            
            List<Future<String>> futures = new ArrayList<>();
            for (int i = from; i < to; i++) {
                String[] r = registros.get(i);
                String mensaje = r[0] + ";" + r[1] + ";" + r[2];
                futures.add(executor.submit(() -> enviarConRetry(mensaje, 3)));
            }

            for (Future<String> f : futures) {
                String resp = f.get();
                if ("OK".equals(resp)) {
                    okCount++;
                } else {
                    errorCount++;
                }
            }

            // Pausa entre batches para liberar puertos
            if (b < batches - 1 && b % 10 == 9) {
                Thread.sleep(100);
            }
            
            // Progreso cada 20 batches
            if ((b + 1) % 20 == 0) {
                System.out.println("  Progreso: " + (b + 1) + "/" + batches + " batches");
            }
        }

        executor.shutdown();
        long duracion = System.currentTimeMillis() - inicio;

        // Pausa para que el servidor procese todo
        Thread.sleep(2000);

        // Consultar STATS final
        String statsFinal = enviar("STATS");
        Map<String, Long> fin = parseStats(statsFinal);

        long deltaKms = fin.get("kmsTotal") - inicial.get("kmsTotal");
        long deltaLitros = fin.get("litrosTotalMl") - inicial.get("litrosTotalMl");

        System.out.println("\n========================================");
        System.out.println("RESULTADOS");
        System.out.println("========================================");
        System.out.println("Duracion: " + duracion + " ms");
        System.out.println("Respuestas OK: " + okCount + " / " + TOTAL_REGISTROS);
        System.out.println("Errores: " + errorCount);
        System.out.println();
        System.out.println("Kms esperados:   " + kmsEsperados);
        System.out.println("Kms servidor:    " + deltaKms);
        System.out.println("Kms OK: " + (deltaKms == kmsEsperados));
        System.out.println();
        System.out.println("Litros esperados (ml): " + litrosEsperadosMl);
        System.out.println("Litros servidor (ml):  " + deltaLitros);
        System.out.println("Litros OK: " + (deltaLitros == litrosEsperadosMl));
        System.out.println();
        
        boolean exito = (deltaKms == kmsEsperados) && (deltaLitros == litrosEsperadosMl) && (errorCount == 0);
        if (exito) {
            System.out.println("✅ ESCALABILIDAD A 16,000 VERIFICADA - 100% INTEGRIDAD");
            System.exit(0);
        } else {
            System.out.println("❌ FALLO EN VERIFICACION");
            System.exit(1);
        }
    }

    private static String enviar(String mensaje) throws IOException {
        try (Socket socket = new Socket(HOST, PUERTO);
             BufferedWriter w = new BufferedWriter(new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8));
             BufferedReader r = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8))) {
            socket.setSoTimeout(10000);
            w.write(mensaje);
            w.newLine();
            w.flush();
            return r.readLine();
        }
    }

    private static String enviarConRetry(String mensaje, int maxRetries) {
        for (int i = 0; i < maxRetries; i++) {
            try {
                if (i > 0) Thread.sleep(50 * i);
                return enviar(mensaje);
            } catch (Exception e) {
                if (i == maxRetries - 1) return "ERROR:" + e.getMessage();
            }
        }
        return "ERROR:MAX_RETRIES";
    }

    private static Map<String, Long> parseStats(String line) {
        Map<String, Long> map = new HashMap<>();
        for (String pair : line.split(";")) {
            int eq = pair.indexOf('=');
            if (eq > 0) {
                String key = pair.substring(0, eq);
                String val = pair.substring(eq + 1);
                try {
                    map.put(key, Long.parseLong(val));
                } catch (NumberFormatException e) {
                    // Ignorar valores no numéricos
                }
            }
        }
        return map;
    }
}
