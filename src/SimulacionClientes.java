import java.io.IOException;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;

public class SimulacionClientes {

    private static final String HOST = "localhost";
    private static final int PUERTO = 7070;

    private static final int CLIENTES_POR_ESCENARIO_DEFECTO = 13800;
    private static final int POOL_CLIENTES_DEFECTO = 300;

    public static void main(String[] args) {
        int clientesPorEscenario = args.length >= 1 ? Integer.parseInt(args[0]) : CLIENTES_POR_ESCENARIO_DEFECTO;
        int poolClientes = args.length >= 2 ? Integer.parseInt(args[1]) : POOL_CLIENTES_DEFECTO;

        ExecutorService executor = Executors.newFixedThreadPool(poolClientes);
        try {
            System.out.println("Inicio simulacion con clientesPorEscenario=" + clientesPorEscenario + " poolClientes=" + poolClientes);
            ejecutarEscenario("ESC1", "normal", clientesPorEscenario, 0.00, 0.00, executor);
            ejecutarEscenario("ESC2", "duplicados", clientesPorEscenario, 0.20, 0.00, executor);
            ejecutarEscenario("ESC3", "invalidos", clientesPorEscenario, 0.00, 0.10, executor);
        } finally {
            executor.shutdown();
        }
    }

    private static void ejecutarEscenario(String codigoEscenario, String nombreEscenario, int clientes,
                                          double ratioDuplicados, double ratioInvalidos,
                                          ExecutorService executor) {
        StatsSnapshot statsInicio = consultarStats();
        if (statsInicio == null) {
            System.err.println("No se pudo leer STATS antes del escenario " + nombreEscenario);
            return;
        }

        CountDownLatch inicioPico = new CountDownLatch(1);
        List<Future<ResultadoCliente>> tareas = new ArrayList<>(clientes);

        long kmsEsperados = 0L;
        long litrosEsperadosMl = 0L;
        int duplicadosPrevistos = 0;
        int invalidosPrevistos = 0;

        for (int i = 0; i < clientes; i++) {
            PlanCliente plan = generarPlan(codigoEscenario, i, ratioDuplicados, ratioInvalidos);

            if (plan.invalido) {
                invalidosPrevistos++;
            } else {
                kmsEsperados += plan.kms;
                litrosEsperadosMl += litrosToMl(plan.litros);
                if (plan.duplicado) {
                    duplicadosPrevistos++;
                }
            }

            tareas.add(executor.submit(() -> ejecutarPlan(plan, inicioPico)));
        }

        long inicioMs = System.currentTimeMillis();
        inicioPico.countDown();

        long respuestasOk = 0L;
        long respuestasDuplicado = 0L;
        long respuestasError = 0L;

        for (Future<ResultadoCliente> tarea : tareas) {
            try {
                ResultadoCliente resultado = tarea.get();
                respuestasOk += resultado.ok;
                respuestasDuplicado += resultado.duplicateIgnored;
                respuestasError += resultado.error;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                System.err.println("Escenario interrumpido: " + nombreEscenario);
                return;
            } catch (ExecutionException e) {
                respuestasError++;
            }
        }

        long duracionMs = System.currentTimeMillis() - inicioMs;

        StatsSnapshot statsFin = consultarStats();
        if (statsFin == null) {
            System.err.println("No se pudo leer STATS despues del escenario " + nombreEscenario);
            return;
        }

        long deltaKms = statsFin.kmsTotal - statsInicio.kmsTotal;
        long deltaLitrosMl = statsFin.litrosTotalMl - statsInicio.litrosTotalMl;
        long deltaDuplicadosServidor = statsFin.duplicados - statsInicio.duplicados;
        long deltaInvalidosServidor = statsFin.invalidos - statsInicio.invalidos;

        boolean integraKms = deltaKms == kmsEsperados;
        boolean integraLitros = deltaLitrosMl == litrosEsperadosMl;

        System.out.println("---- Escenario " + nombreEscenario + " ----");
        System.out.println("Duracion(ms): " + duracionMs);
        System.out.println("Esperado kms=" + kmsEsperados + " | Servidor delta kms=" + deltaKms + " | OK=" + integraKms);
        System.out.println("Esperado litrosMl=" + litrosEsperadosMl + " | Servidor delta litrosMl=" + deltaLitrosMl + " | OK=" + integraLitros);
        System.out.println("Duplicados previstos=" + duplicadosPrevistos + " | Duplicados servidor=" + deltaDuplicadosServidor);
        System.out.println("Invalidos previstos=" + invalidosPrevistos + " | Invalidos servidor=" + deltaInvalidosServidor);
        System.out.println("Respuestas cliente: OK=" + respuestasOk + " DUPLICATE_IGNORED=" + respuestasDuplicado + " ERROR=" + respuestasError);
    }

    private static PlanCliente generarPlan(String codigoEscenario, int indice,
                                           double ratioDuplicados, double ratioInvalidos) {
        ThreadLocalRandom random = ThreadLocalRandom.current();

        boolean invalido = random.nextDouble() < ratioInvalidos;
        if (invalido) {
            String payloadInvalido = generarMensajeInvalido(codigoEscenario, indice);
            return PlanCliente.invalido(payloadInvalido);
        }

        String idVehiculo = String.format("%s-%05d", codigoEscenario, indice);
        int kms = random.nextInt(0, 801);
        BigDecimal litros = KilometrajeCliente.generarLitrosAleatorios();
        boolean duplicado = random.nextDouble() < ratioDuplicados;

        return PlanCliente.valido(idVehiculo, kms, litros, duplicado);
    }

    private static ResultadoCliente ejecutarPlan(PlanCliente plan, CountDownLatch inicioPico) {
        ResultadoCliente resultado = new ResultadoCliente();
        try {
            inicioPico.await();

            if (plan.invalido) {
                String respuestaInvalida = KilometrajeCliente.enviarLinea(HOST, PUERTO, plan.payloadInvalido, false);
                if (respuestaInvalida != null && respuestaInvalida.startsWith("ERROR:")) {
                    resultado.error++;
                } else {
                    resultado.ok++;
                }
                return resultado;
            }

            String respuesta = KilometrajeCliente.enviarRegistro(
                    HOST, PUERTO, plan.idVehiculo, plan.kms, plan.litros, false);
            clasificarRespuesta(respuesta, resultado);

            if (plan.duplicado) {
                String respuestaDuplicada = KilometrajeCliente.enviarRegistro(
                        HOST, PUERTO, plan.idVehiculo, plan.kms, plan.litros, false);
                clasificarRespuesta(respuestaDuplicada, resultado);
            }

            return resultado;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            resultado.error++;
            return resultado;
        } catch (IOException e) {
            resultado.error++;
            return resultado;
        }
    }

    private static void clasificarRespuesta(String respuesta, ResultadoCliente resultado) {
        if ("OK".equals(respuesta)) {
            resultado.ok++;
            return;
        }
        if ("OK:DUPLICATE_IGNORED".equals(respuesta)) {
            resultado.duplicateIgnored++;
            return;
        }
        resultado.error++;
    }

    private static long litrosToMl(BigDecimal litros) {
        return litros.movePointRight(3).longValueExact();
    }

    private static StatsSnapshot consultarStats() {
        try {
            String respuesta = KilometrajeCliente.enviarLinea(HOST, PUERTO, "STATS", false);
            return StatsSnapshot.parse(respuesta);
        } catch (IOException e) {
            return null;
        }
    }

    private static String generarMensajeInvalido(String codigoEscenario, int indice) {
        int tipo = indice % 4;
        if (tipo == 0) {
            return "ID-INVALIDO-CON-LONGITUD-MAYOR-DE-20;100;10.00";
        }
        if (tipo == 1) {
            return codigoEscenario + "X" + indice + ";900;10.00";
        }
        if (tipo == 2) {
            return codigoEscenario + "X" + indice + ";100;120.001";
        }
        return codigoEscenario + "X" + indice + ";abc;10.00";
    }

    private static final class PlanCliente {
        private final boolean invalido;
        private final String payloadInvalido;
        private final String idVehiculo;
        private final int kms;
        private final BigDecimal litros;
        private final boolean duplicado;

        private PlanCliente(boolean invalido, String payloadInvalido,
                            String idVehiculo, int kms, BigDecimal litros, boolean duplicado) {
            this.invalido = invalido;
            this.payloadInvalido = payloadInvalido;
            this.idVehiculo = idVehiculo;
            this.kms = kms;
            this.litros = litros;
            this.duplicado = duplicado;
        }

        private static PlanCliente invalido(String payloadInvalido) {
            return new PlanCliente(true, payloadInvalido, null, 0, null, false);
        }

        private static PlanCliente valido(String idVehiculo, int kms, BigDecimal litros, boolean duplicado) {
            return new PlanCliente(false, null, idVehiculo, kms, litros, duplicado);
        }
    }

    private static final class ResultadoCliente {
        private long ok;
        private long duplicateIgnored;
        private long error;
    }

    private static final class StatsSnapshot {
        private final long kmsTotal;
        private final long litrosTotalMl;
        private final long duplicados;
        private final long invalidos;

        private StatsSnapshot(long kmsTotal, long litrosTotalMl, long duplicados, long invalidos) {
            this.kmsTotal = kmsTotal;
            this.litrosTotalMl = litrosTotalMl;
            this.duplicados = duplicados;
            this.invalidos = invalidos;
        }

        private static StatsSnapshot parse(String line) {
            if (line == null || line.isBlank()) {
                throw new IllegalArgumentException("STATS vacio");
            }

            String[] pairs = line.split(";");
            Map<String, String> values = new HashMap<>();
            for (String pair : pairs) {
                int separator = pair.indexOf('=');
                if (separator > 0 && separator < pair.length() - 1) {
                    values.put(pair.substring(0, separator), pair.substring(separator + 1));
                }
            }

            return new StatsSnapshot(
                    parseLong(values, "kmsTotal"),
                    parseLong(values, "litrosTotalMl"),
                    parseLong(values, "duplicados"),
                    parseLong(values, "invalidos"));
        }

        private static long parseLong(Map<String, String> values, String key) {
            String value = values.get(key);
            if (value == null) {
                throw new IllegalArgumentException("Falta key en STATS: " + key);
            }
            return Long.parseLong(value);
        }
    }
}
