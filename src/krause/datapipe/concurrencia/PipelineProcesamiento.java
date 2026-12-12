package krause.datapipe.concurrencia;

import krause.datapipe.excepciones.PipeRotoException;
import krause.datapipe.infra.VolcadorCanal;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PipedInputStream;
import java.io.PipedOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * Motor asíncrono en RAM: Hilo Ingestor -> PipedOutputStream/PipedInputStream (4096 bytes)
 * -> Hilo Analizador (César +3) -> VolcadorCanal (NIO) -> disco.
 *
 * Rol B (Concurrencia y Flujos Activos): Valentín Parra.  Hilos y pipes.
 * Rol C (Resiliencia y QA): Valentín Parra.  try-with-resources cruzado, desvío de huérfanos.
 */
public final class PipelineProcesamiento {
    public static final int TAM_PIPE = 4096;      // buffer circular ampliado (el default es 1024)
    private static final int TAM_BLOQUE_EMISOR = 512;
    private static final int TAM_BLOQUE_RECEPTOR = 1024;

    public enum Estado { OK, RECEPTOR_ABORTADO, EMISOR_ABORTADO }

    public record Resultado(Estado estado, long total, long emitidos, long huerfanos,
                            long enDisco, String detalle, long nanos) { }

    /** Versión normal: pipe de 4096 bytes y sin fallas inyectadas. */
    public Resultado procesar(Path origen, Path destino, Path dirErrores) {
        return procesar(origen, destino, dirErrores, TAM_PIPE, GanchoFalla.NINGUNO, hilo -> { });
    }

    public Resultado procesar(Path origen, Path destino, Path dirErrores, int tamPipe,
                              GanchoFalla gancho, Consumer<Thread> observadorReceptor) {
        long t0 = System.nanoTime();
        AtomicLong emitidos = new AtomicLong();
        AtomicLong huerfanos = new AtomicLong();
        AtomicReference<Throwable> errorEmisor = new AtomicReference<>();
        AtomicReference<Throwable> errorReceptor = new AtomicReference<>();

        long total;
        PipedOutputStream emisorStream = new PipedOutputStream();
        PipedInputStream receptorStream;
        try {
            total = Files.size(origen);
            receptorStream = new PipedInputStream(emisorStream, tamPipe);   // acople + buffer ampliado
        } catch (IOException e) {
            return new Resultado(Estado.EMISOR_ABORTADO, 0, 0, 0, 0, "Inicialización: " + e, 0);
        }
        final PipedInputStream canalEntrada = receptorStream;
        String nombre = origen.getFileName().toString();

        // ---- Hilo Analizador / Criptográfico (receptor) ----
        Thread hiloReceptor = new Thread(() -> {
            byte[] bloque = new byte[TAM_BLOQUE_RECEPTOR];
            long acumulados = 0;
            // try-with-resources cruzado: se cierran el volcador y luego la tubería, pase lo que pase
            try (PipedInputStream in = canalEntrada;
                 VolcadorCanal volcador = new VolcadorCanal(destino, 8192)) {
                int n;
                while ((n = in.read(bloque)) != -1) {
                    acumulados += n;
                    gancho.enBloque(acumulados);
                    Cesar.cifrar(bloque, n);
                    volcador.escribir(bloque, 0, n);
                }
            } catch (IOException | RuntimeException e) {
                errorReceptor.set(e);
            }
        }, "Hilo-Analizador");

        // ---- Hilo Ingestor (emisor) ----
        Thread hiloEmisor = new Thread(() -> {
            byte[] bloque = new byte[TAM_BLOQUE_EMISOR];
            try (PipedOutputStream out = emisorStream;
                 InputStream in = new BufferedInputStream(Files.newInputStream(origen))) {
                int n;
                while ((n = in.read(bloque)) != -1) {
                    try {
                        out.write(bloque, 0, n);
                        out.flush();                  // despierta al receptor sin esperar 1 s
                        emisorContar(emitidos, n);
                    } catch (IOException pipeRoto) {
                        errorEmisor.set(new PipeRotoException(
                                "El receptor dejó de leer: " + pipeRoto.getMessage(), pipeRoto));
                        huerfanos.set(desviar(bloque, n, in, dirErrores, nombre));
                        break;
                    }
                }
            } catch (IOException e) {
                errorEmisor.compareAndSet(null, e);
            }
        }, "Hilo-Ingestor");

        hiloReceptor.start();
        observadorReceptor.accept(hiloReceptor);
        hiloEmisor.start();
        esperar(hiloEmisor);
        esperar(hiloReceptor);

        long enDisco = 0;
        try {
            if (Files.exists(destino)) enDisco = Files.size(destino);
        } catch (IOException ignorada) { /* dato informativo */ }

        Estado estado = Estado.OK;
        String detalle = "Sin errores";
        if (errorReceptor.get() != null) {
            estado = Estado.RECEPTOR_ABORTADO;
            detalle = describir(errorReceptor.get());
            if (errorEmisor.get() != null) detalle += " | Emisor: " + errorEmisor.get().getMessage();
        } else if (errorEmisor.get() != null) {
            estado = Estado.EMISOR_ABORTADO;
            detalle = describir(errorEmisor.get());
        }
        return new Resultado(estado, total, emitidos.get(), huerfanos.get(), enDisco, detalle,
                System.nanoTime() - t0);
    }

    private static void emisorContar(AtomicLong contador, int n) { contador.addAndGet(n); }

    /** Guarda en errores/ el bloque pendiente y todo lo que falta leer del origen. */
    private static long desviar(byte[] pendiente, int n, InputStream resto, Path dirErrores,
                                String nombre) throws IOException {
        Path destino = dirErrores.resolve(nombre + ".huerfano");
        try (OutputStream o = Files.newOutputStream(destino, StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
            o.write(pendiente, 0, n);
            return n + resto.transferTo(o);
        }
    }

    private static void esperar(Thread hilo) {
        try {
            hilo.join(30_000);
            if (hilo.isAlive()) {                 // red de seguridad: nunca congelar al operador
                hilo.interrupt();
                hilo.join(5_000);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static String describir(Throwable t) {
        StringBuilder sb = new StringBuilder(t.getClass().getSimpleName()).append(": ").append(t.getMessage());
        if (t.getCause() != null) {
            sb.append(" [causa: ").append(t.getCause().getClass().getSimpleName()).append(": ")
              .append(t.getCause().getMessage()).append("]");
        }
        return sb.toString();
    }
}
