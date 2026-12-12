package krause.datapipe.infra;

import krause.datapipe.excepciones.FallaPersistenciaException;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * Laboratorio 3 y ruta rápida (Fast-Path) del motor: copia con transferTo() (Zero-Copy).
 * Sin ByteBuffer y sin bucles de bytes: el kernel mueve los datos de archivo a archivo.
 * Rol A (Ingeniero de Infraestructura y E/S Avanzada): Valentín Parra.
 */
public final class ClonadorZeroCopy {
    private ClonadorZeroCopy() { }

    /** Copia origen -> destino y devuelve la cantidad de bytes copiados. */
    public static long clonar(Path origen, Path destino) throws FallaPersistenciaException {
        try (FileChannel in = FileChannel.open(origen, StandardOpenOption.READ);
             FileChannel out = FileChannel.open(destino, StandardOpenOption.CREATE,
                     StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
            long total = in.size();
            long copiados = in.transferTo(0, total, out);   // llamada principal Zero-Copy
            // transferTo puede copiar menos de lo pedido; se completa llamando de nuevo
            // (esto repite la llamada al kernel, no es un bucle de bytes).
            while (copiados < total) {
                copiados += in.transferTo(copiados, total - copiados, out);
            }
            return copiados;
        } catch (IOException e) {
            throw new FallaPersistenciaException("Falla Zero-Copy " + origen + " -> " + destino
                    + ": " + e.getMessage(), e);
        }
    }

    /** Uso: java krause.datapipe.infra.ClonadorZeroCopy <origen> <destino> */
    public static void main(String[] args) {
        if (args.length != 2) {
            System.err.println("Uso: ClonadorZeroCopy <origen> <destino>");
            return;
        }
        Path origen = Path.of(args[0]);
        Path destino = Path.of(args[1]);
        long t0 = System.nanoTime();
        try {
            long bytes = clonar(origen, destino);
            System.out.printf("Copiados %d bytes con transferTo() en %.1f ms%n",
                    bytes, (System.nanoTime() - t0) / 1e6);
        } catch (FallaPersistenciaException e) {
            System.err.println("ERROR: " + e.getMessage() + " | causa: " + e.getCause());
        }
    }
}
