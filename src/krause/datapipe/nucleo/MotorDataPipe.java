package krause.datapipe.nucleo;

import krause.datapipe.concurrencia.PipelineProcesamiento;
import krause.datapipe.excepciones.DataPipeException;
import krause.datapipe.infra.ClonadorZeroCopy;
import krause.datapipe.infra.EntornoFisico;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

/**
 * Orquestador: decide la ruta de cada archivo de /ingesta.
 *  - Si pesa más que el umbral (por defecto 50 MB) -> Fast-Path Zero-Copy (sin hilos ni pipes).
 *  - Si no -> Pipeline de hilos con pipes de 4096 bytes, cifrado César y volcado NIO.
 * Una falla en un archivo se informa y el motor sigue con el siguiente: nunca se cae.
 */
public final class MotorDataPipe {
    public static final long UMBRAL_POR_DEFECTO = 50L * 1024 * 1024;

    public record Informe(String archivo, String via, String estado, String detalle) { }

    private final EntornoFisico entorno;
    private final long umbralBytes;
    private final PipelineProcesamiento pipeline = new PipelineProcesamiento();

    public MotorDataPipe(EntornoFisico entorno, long umbralBytes) {
        this.entorno = entorno;
        this.umbralBytes = umbralBytes;
    }

    public List<Informe> procesarIngesta(Consumer<Path> trasCadaArchivo) throws DataPipeException {
        entorno.aprovisionar();
        List<Path> archivos = new ArrayList<>();
        try (DirectoryStream<Path> ds = Files.newDirectoryStream(entorno.ingesta())) {
            for (Path p : ds) if (Files.isRegularFile(p)) archivos.add(p);
        } catch (IOException e) {
            throw new krause.datapipe.excepciones.FallaInfraestructuraException(
                    "No se pudo listar " + entorno.ingesta(), e);
        }
        archivos.sort(Path::compareTo);

        List<Informe> informes = new ArrayList<>();
        for (Path archivo : archivos) {
            String nombre = archivo.getFileName().toString();
            try {
                if (Files.size(archivo) > umbralBytes) {
                    long n = ClonadorZeroCopy.clonar(archivo, entorno.procesados().resolve(nombre));
                    informes.add(new Informe(nombre, "ZERO-COPY", "OK", n + " bytes copiados"));
                } else {
                    var r = pipeline.procesar(archivo, entorno.procesados().resolve(nombre + ".cif"),
                            entorno.errores());
                    informes.add(new Informe(nombre, "PIPELINE", r.estado().name(),
                            r.detalle() + " (total=" + r.total() + ", huérfanos=" + r.huerfanos() + ")"));
                }
            } catch (DataPipeException e) {
                informes.add(new Informe(nombre, "?", "FALLO " + e.categoria(), e.getMessage()));
            } catch (IOException | RuntimeException e) {
                informes.add(new Informe(nombre, "?", "FALLO INESPERADO", e.toString()));
            }
            trasCadaArchivo.accept(archivo);
        }
        return informes;
    }

    /** Uso: java krause.datapipe.nucleo.MotorDataPipe <carpeta-raiz> [umbralEnMB] */
    public static void main(String[] args) {
        Path raiz = Path.of(args.length > 0 ? args[0] : "datapipe-datos");
        long umbral = args.length > 1 ? Long.parseLong(args[1]) * 1024 * 1024 : UMBRAL_POR_DEFECTO;
        try {
            var motor = new MotorDataPipe(new EntornoFisico(raiz), umbral);
            motor.procesarIngesta(p -> { }).forEach(i ->
                    System.out.printf("%-20s %-10s %-22s %s%n", i.archivo(), i.via(), i.estado(), i.detalle()));
        } catch (DataPipeException e) {
            System.err.println("[" + e.categoria() + "] " + e.getMessage());
        }
    }
}
