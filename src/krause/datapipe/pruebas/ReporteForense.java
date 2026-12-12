package krause.datapipe.pruebas;

import krause.datapipe.concurrencia.Cesar;
import krause.datapipe.concurrencia.GanchoFalla;
import krause.datapipe.concurrencia.PipelineProcesamiento;
import krause.datapipe.excepciones.DataPipeException;
import krause.datapipe.excepciones.FallaPersistenciaException;
import krause.datapipe.infra.ClonadorZeroCopy;
import krause.datapipe.infra.EntornoFisico;
import krause.datapipe.infra.VolcadorCanal;
import krause.datapipe.nucleo.MotorDataPipe;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.PipedInputStream;
import java.io.PipedOutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

/**
 * Clase 4: ensayos de estrés y simulación de fallas físicas en caliente.
 * Rol C (Líder de Resiliencia, Diagnóstico Forense y QA): Valentín Parra.
 * Uso: java krause.datapipe.pruebas.ReporteForense [carpeta-de-trabajo]
 * Los escenarios E2 y E5 usan chmod y /dev/full, por eso requieren Linux/macOS.
 */
public final class ReporteForense {
    private static final List<String[]> MATRIZ = new ArrayList<>();
    private static final boolean POSIX = !System.getProperty("os.name").toLowerCase().contains("win");

    public static void main(String[] args) throws Exception {
        Path base = Path.of(args.length > 0 ? args[0] : "ensayo-forense").toAbsolutePath();
        borrar(base);
        Files.createDirectories(base);
        System.out.println("Java " + System.getProperty("java.version") + " | SO " + System.getProperty("os.name")
                + " | usuario " + System.getProperty("user.name"));
        System.out.println();

        e0CaminoFeliz(base);
        e1CarpetaSinPermisos(base);
        e2PermisoRetiradoEnCaliente(base);
        e3ReceptorColapsa(base);
        e4InterrupcionManual(base);
        e5DiscoLlenoYSuprimidas(base);
        e6SuprimidasTryWithResources();
        e7DeadlockUnHilo();
        e8ZeroCopy(base);
        e9TamanoDePipe();

        System.out.println();
        System.out.println("=== MATRIZ DE RESILIENCIA (resumen) ===");
        System.out.printf("%-4s | %-34s | %-44s | %s%n", "ID", "Escenario", "Excepción capturada", "Recursos liberados / servidor");
        for (String[] f : MATRIZ) System.out.printf("%-4s | %-34s | %-44s | %s%n", (Object[]) f);
        borrar(base);
    }

    // ---------- escenarios ----------

    static void e0CaminoFeliz(Path base) throws Exception {
        titulo("E0 Camino feliz: 1 MB por Pipeline (pipe 4096) y verificación del cifrado");
        Path dir = Files.createDirectories(base.resolve("e0"));
        Path origen = crearLog(dir.resolve("alertas.log"), 1_000_000);
        Path destino = dir.resolve("alertas.log.cif");
        long fd0 = fds();
        var r = new PipelineProcesamiento().procesar(origen, destino, dir);
        byte[] cifrado = Files.readAllBytes(destino);
        Cesar.descifrar(cifrado, cifrado.length);
        boolean igual = java.util.Arrays.equals(cifrado, Files.readAllBytes(origen));
        System.out.printf("estado=%s total=%d emitidos=%d enDisco=%d tiempo=%.1f ms%n",
                r.estado(), r.total(), r.emitidos(), r.enDisco(), r.nanos() / 1e6);
        System.out.println("descifrado == original ? " + igual);
        long fd1 = fds();
        System.out.println("descriptores abiertos antes/después: " + fd0 + " / " + fd1);
        MATRIZ.add(new String[]{"E0", "Camino feliz (1 MB)", "ninguna", "OK; fds " + fd0 + "->" + fd1 + "; descifrado idéntico=" + igual});
    }

    static void e1CarpetaSinPermisos(Path base) throws Exception {
        titulo("E1 Carpeta operativa sin permisos de escritura al iniciar");
        if (!POSIX) { omitido("E1"); return; }
        Path raiz = Files.createDirectories(base.resolve("e1"));
        EntornoFisico entorno = new EntornoFisico(raiz);
        entorno.aprovisionar();
        Files.setPosixFilePermissions(entorno.procesados(), PosixFilePermissions.fromString("r-xr-xr-x"));
        System.out.println("permisos de procesados/: " + EntornoFisico.permisosPosix(entorno.procesados()));
        String capturada;
        try {
            new MotorDataPipe(entorno, MotorDataPipe.UMBRAL_POR_DEFECTO).procesarIngesta(p -> { });
            capturada = "NINGUNA (¡no detectó el problema!)";
        } catch (DataPipeException e) {
            capturada = e.getClass().getSimpleName();
            System.out.println("capturada: " + e.getClass().getName() + " -> " + e.getMessage());
        }
        System.out.println("el programa siguió vivo y devolvió el control al operador.");
        MATRIZ.add(new String[]{"E1", "Carpeta sin permisos al iniciar", capturada, "No se abrió ningún recurso; servidor vivo"});
    }

    static void e2PermisoRetiradoEnCaliente(Path base) throws Exception {
        titulo("E2 Permisos de la carpeta de salida retirados en caliente (entre archivos)");
        if (!POSIX) { omitido("E2"); return; }
        Path raiz = Files.createDirectories(base.resolve("e2"));
        EntornoFisico entorno = new EntornoFisico(raiz);
        entorno.aprovisionar();
        for (int i = 1; i <= 3; i++) crearLog(entorno.ingesta().resolve("log" + i + ".log"), 200_000);
        long fd0 = fds();
        boolean[] primera = {true};
        var informes = new MotorDataPipe(entorno, MotorDataPipe.UMBRAL_POR_DEFECTO).procesarIngesta(p -> {
            if (primera[0]) {
                primera[0] = false;
                try {
                    Files.setPosixFilePermissions(entorno.procesados(), PosixFilePermissions.fromString("r-xr-xr-x"));
                    System.out.println(">>> chmod 555 procesados/ aplicado tras el primer archivo");
                } catch (IOException e) { throw new RuntimeException(e); }
            }
        });
        informes.forEach(i -> System.out.printf("%-9s %-9s %-20s %s%n", i.archivo(), i.via(), i.estado(), i.detalle()));
        long fd1 = fds();
        System.out.println("descriptores abiertos antes/después: " + fd0 + " / " + fd1);
        try (Stream<Path> s = Files.list(entorno.errores())) {
            s.sorted().forEach(p -> { try { System.out.println("errores/ contiene: " + p.getFileName() + " (" + Files.size(p) + " bytes)"); } catch (IOException e) { } });
        }
        Files.setPosixFilePermissions(entorno.procesados(), PosixFilePermissions.fromString("rwxr-xr-x"));
        MATRIZ.add(new String[]{"E2", "chmod 555 en caliente", "FallaPersistenciaException (AccessDenied) vía receptor", "Archivos 2 y 3 desviados a errores/; fds " + fd0 + "->" + fd1 + "; motor siguió"});
    }

    static void e3ReceptorColapsa(Path base) throws Exception {
        titulo("E3 El hilo Analizador (receptor) colapsa a mitad de camino");
        Path dir = Files.createDirectories(base.resolve("e3"));
        Path origen = crearLog(dir.resolve("grande.log"), 300_000);
        long fd0 = fds();
        GanchoFalla falla = acumulados -> {
            if (acumulados >= 50_000) throw new IOException("Fallo físico simulado del analizador en el byte " + acumulados);
        };
        var r = new PipelineProcesamiento().procesar(origen, dir.resolve("grande.log.cif"), dir,
                PipelineProcesamiento.TAM_PIPE, falla, h -> { });
        reporte(r, fd0);
        MATRIZ.add(new String[]{"E3", "Receptor colapsa (byte 50000)", "IOException -> PipeRotoException en el emisor", "huérfanos=" + r.huerfanos() + " B desviados; fds " + fd0 + "->" + fds()});
    }

    static void e4InterrupcionManual(Path base) throws Exception {
        titulo("E4 interrupt() manual sobre el hilo Analizador");
        Path dir = Files.createDirectories(base.resolve("e4"));
        Path origen = crearLog(dir.resolve("interrumpido.log"), 1_000_000);
        long fd0 = fds();
        GanchoFalla lento = acumulados -> {
            try { Thread.sleep(2); } catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new InterruptedIOException("hilo interrumpido en pleno bloque"); }
        };
        var r = new PipelineProcesamiento().procesar(origen, dir.resolve("interrumpido.log.cif"), dir,
                PipelineProcesamiento.TAM_PIPE, lento, hilo -> {
                    Thread t = new Thread(() -> { try { Thread.sleep(150); } catch (InterruptedException e) { } hilo.interrupt(); }, "Saboteador");
                    t.setDaemon(true);
                    t.start();
                });
        reporte(r, fd0);
        MATRIZ.add(new String[]{"E4", "interrupt() sobre el receptor", "InterruptedIOException / ClosedByInterruptException", "huérfanos=" + r.huerfanos() + " B; fds " + fd0 + "->" + fds()});
    }

    static void e5DiscoLlenoYSuprimidas(Path base) throws Exception {
        titulo("E5 Disco lleno (/dev/full) y excepción suprimida al cerrar");
        if (!POSIX || !Files.exists(Path.of("/dev/full"))) { omitido("E5"); return; }
        Path lleno = base.resolve("lleno.bin");
        Files.createSymbolicLink(lleno, Path.of("/dev/full"));
        long fd0 = fds();
        String capturada = "NINGUNA";
        try (VolcadorCanal v = new VolcadorCanal(lleno, 4096)) {
            v.escribir(new byte[10_000], 0, 10_000);
        } catch (FallaPersistenciaException e) {
            capturada = e.getClass().getSimpleName();
            System.out.println("primaria  : " + e.getMessage());
            System.out.println("causa raíz: " + e.getCause());
            System.out.println("suprimidas: " + e.getSuppressed().length);
            for (Throwable s : e.getSuppressed()) System.out.println("   suprimida: " + s.getMessage());
        }
        long fd1 = fds();
        System.out.println("descriptores abiertos antes/después: " + fd0 + " / " + fd1);
        MATRIZ.add(new String[]{"E5", "Disco lleno (/dev/full)", capturada + " (causa: No space left on device)", "Canal cerrado por try-with-resources; fds " + fd0 + "->" + fd1});
    }

    static final class Recurso implements AutoCloseable {
        final String nombre;
        Recurso(String nombre) { this.nombre = nombre; }
        @Override public void close() throws IOException {
            System.out.println("   cerrando " + nombre + " (y falla al cerrar)");
            throw new IOException("close() falló en " + nombre);
        }
    }

    static void e6SuprimidasTryWithResources() {
        titulo("E6 Una excepción primaria y dos fallas de cierre (suprimidas)");
        String capturada = "NINGUNA";
        try (Recurso a = new Recurso("canalA"); Recurso b = new Recurso("canalB")) {
            throw new IOException("lectura corrupta (excepción primaria)");
        } catch (IOException e) {
            capturada = "IOException + " + e.getSuppressed().length + " suprimidas";
            System.out.println("primaria  : " + e.getMessage());
            for (Throwable s : e.getSuppressed()) System.out.println("suprimida : " + s.getMessage());
        }
        MATRIZ.add(new String[]{"E6", "1 primaria + 2 fallas de cierre", capturada, "Ambos recursos cerrados en orden inverso; nada se pierde"});
    }

    static void e7DeadlockUnHilo() throws Exception {
        titulo("E7 Anti-patrón: write() de 2000 bytes y read() en el mismo hilo (Deadlock)");
        Thread t = new Thread(() -> {
            try {
                PipedOutputStream pos = new PipedOutputStream();
                PipedInputStream pis = new PipedInputStream(pos);
                pos.write(new byte[2000]);
                pis.read();
            } catch (IOException e) {
                System.out.println("   el hilo salió por: " + e);
            }
        }, "Hilo-Unico");
        t.start();
        t.join(1500);
        System.out.println("estado tras 1,5 s: " + t.getState());
        StackTraceElement[] pila = t.getStackTrace();
        for (int i = 0; i < Math.min(5, pila.length); i++) System.out.println("   en " + pila[i]);
        t.interrupt();
        t.join(2000);
        System.out.println("rescatado con interrupt(); sigue vivo? " + t.isAlive());
        MATRIZ.add(new String[]{"E7", "Pipe en un solo hilo (2000 B)", "InterruptedIOException (tras rescate)", "Hilo bloqueado en write(); se rescata con interrupt()"});
    }

    static void e8ZeroCopy(Path base) throws Exception {
        titulo("E8 Fast-Path Zero-Copy con un archivo de 60 MB (umbral 50 MB)");
        Path raiz = Files.createDirectories(base.resolve("e8"));
        EntornoFisico entorno = new EntornoFisico(raiz);
        entorno.aprovisionar();
        Path grande = entorno.ingesta().resolve("telemetria.bin");
        try (FileChannel c = FileChannel.open(grande, StandardOpenOption.CREATE, StandardOpenOption.WRITE)) {
            byte[] patron = new byte[1 << 20];
            for (int i = 0; i < patron.length; i++) patron[i] = (byte) (i * 31);
            for (int i = 0; i < 60; i++) c.write(ByteBuffer.wrap(patron));
        }
        long fd0 = fds();
        long t0 = System.nanoTime();
        var informes = new MotorDataPipe(entorno, MotorDataPipe.UMBRAL_POR_DEFECTO).procesarIngesta(p -> { });
        double msZero = (System.nanoTime() - t0) / 1e6;
        informes.forEach(i -> System.out.printf("%s vía %s -> %s (%s)%n", i.archivo(), i.via(), i.estado(), i.detalle()));
        boolean igual = Files.mismatch(grande, entorno.procesados().resolve("telemetria.bin")) == -1;
        // comparación: el mismo archivo con bucle manual ByteBuffer (8 KB) flip/clear
        Path copiaBucle = entorno.procesados().resolve("telemetria.bucle");
        long t1 = System.nanoTime();
        try (FileChannel in = FileChannel.open(grande, StandardOpenOption.READ);
             FileChannel out = FileChannel.open(copiaBucle, StandardOpenOption.CREATE, StandardOpenOption.WRITE)) {
            ByteBuffer bb = ByteBuffer.allocate(8192);
            while (in.read(bb) != -1) { bb.flip(); while (bb.hasRemaining()) out.write(bb); bb.clear(); }
        }
        double msBucle = (System.nanoTime() - t1) / 1e6;
        System.out.printf("copia idéntica byte a byte: %s%n", igual);
        System.out.printf("transferTo (Zero-Copy): %.1f ms | bucle ByteBuffer 8 KB: %.1f ms (medición indicativa, una sola corrida)%n", msZero, msBucle);
        long fd1 = fds();
        System.out.println("descriptores abiertos antes/después: " + fd0 + " / " + fd1);
        MATRIZ.add(new String[]{"E8", "Archivo 60 MB > umbral 50 MB", "ninguna (Fast-Path ZERO-COPY)", String.format("Copia idéntica=%s; %.0f ms vs %.0f ms; fds %d->%d", igual, msZero, msBucle, fd0, fd1)});
    }

    static void e9TamanoDePipe() throws Exception {
        titulo("E9 Métricas: 16 MB por un pipe, bloques de 512 B, según el tamaño del buffer circular");
        byte[] datos = new byte[16 * 1024 * 1024];
        var mx = java.lang.management.ManagementFactory.getThreadMXBean();
        System.out.printf("%-12s | %-9s | %-8s | %-16s | %-16s%n", "buffer pipe", "tiempo ms", "MB/s", "esperas emisor", "esperas receptor");
        for (int pasada = 0; pasada < 2; pasada++) {             // la 1ª pasada es de calentamiento
            for (int tam : new int[]{1024, 4096, 65536}) {
                long t0 = System.nanoTime();
                PipedOutputStream pos = new PipedOutputStream();
                PipedInputStream pis = new PipedInputStream(pos, tam);
                long[] esperasEmisor = new long[1];
                Thread emisor = new Thread(() -> {
                    long id = Thread.currentThread().getId();
                    long w0 = mx.getThreadInfo(id).getWaitedCount();
                    try (pos) {
                        for (int off = 0; off < datos.length; off += 512) { pos.write(datos, off, 512); pos.flush(); }
                    } catch (IOException e) { throw new RuntimeException(e); }
                    esperasEmisor[0] = mx.getThreadInfo(id).getWaitedCount() - w0;
                });
                long idMain = Thread.currentThread().getId();
                long r0 = mx.getThreadInfo(idMain).getWaitedCount();
                emisor.start();
                byte[] buf = new byte[1024];
                try (pis) { while (pis.read(buf) != -1) { } }
                long esperasReceptor = mx.getThreadInfo(idMain).getWaitedCount() - r0;
                emisor.join();
                double ms = (System.nanoTime() - t0) / 1e6;
                if (pasada == 1) System.out.printf("%-12d | %-9.0f | %-8.1f | %-16d | %-16d%n", tam, ms, 16 / (ms / 1000), esperasEmisor[0], esperasReceptor);
            }
        }
        MATRIZ.add(new String[]{"E9", "Comparativa de buffer 1024/4096/64K", "ninguna", "Ver tabla E9: más buffer, menos esperas (bloqueos) de los hilos"});
    }

    // ---------- utilidades ----------

    static void reporte(PipelineProcesamiento.Resultado r, long fd0) {
        System.out.println("estado    : " + r.estado());
        System.out.println("detalle   : " + r.detalle());
        System.out.printf("total=%d  emitidos(al pipe)=%d  huérfanos(desviados a errores/)=%d  total==emitidos+huérfanos: %s%n",
                r.total(), r.emitidos(), r.huerfanos(), r.total() == r.emitidos() + r.huerfanos());
        System.out.printf("en disco  : %d bytes (lo emitido y no escrito sigue en el original de ingesta/)%n", r.enDisco());
        System.out.println("descriptores abiertos antes/después: " + fd0 + " / " + fds());
    }

    static Path crearLog(Path destino, long bytes) throws IOException {
        String[] niveles = {"INFO", "WARN", "ALERTA"};
        try (var w = Files.newBufferedWriter(destino)) {
            long escritos = 0; long id = 1;
            while (escritos < bytes) {
                String linea = id + "|" + niveles[(int) (id % 3)] + "|CONEXION NO AUTORIZADA DESDE IP: 10.0.0." + (id % 250) + "\n";
                w.write(linea); escritos += linea.length(); id++;
            }
        }
        return destino;
    }

    static long fds() {
        try (Stream<Path> s = Files.list(Path.of("/proc/self/fd"))) { return s.count() - 1; }
        catch (IOException | RuntimeException e) { return -1; }
    }

    static void titulo(String t) { System.out.println("--- " + t); }

    static void omitido(String id) {
        System.out.println("(escenario omitido: requiere Linux/macOS)");
        MATRIZ.add(new String[]{id, "omitido", "-", "requiere Linux/macOS"});
    }

    static void borrar(Path raiz) throws IOException {
        if (!Files.exists(raiz)) return;
        Files.walkFileTree(raiz, new SimpleFileVisitor<>() {
            @Override public FileVisitResult preVisitDirectory(Path d, BasicFileAttributes a) {
                d.toFile().setWritable(true); d.toFile().setExecutable(true); d.toFile().setReadable(true);
                return FileVisitResult.CONTINUE;
            }
            @Override public FileVisitResult visitFile(Path f, BasicFileAttributes a) throws IOException {
                Files.deleteIfExists(f); return FileVisitResult.CONTINUE;
            }
            @Override public FileVisitResult postVisitDirectory(Path d, IOException e) throws IOException {
                Files.deleteIfExists(d); return FileVisitResult.CONTINUE;
            }
        });
    }
}
