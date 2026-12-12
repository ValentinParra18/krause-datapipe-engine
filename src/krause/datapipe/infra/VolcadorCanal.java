package krause.datapipe.infra;

import krause.datapipe.excepciones.FallaPersistenciaException;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * Volcado masivo a disco con FileChannel + ByteBuffer.
 * Coreografía de punteros: put() -> flip() -> write() -> compact().
 * Es AutoCloseable, así que se puede usar en try-with-resources.
 * Rol A (Ingeniero de Infraestructura y E/S Avanzada): Valentín Parra.
 */
public final class VolcadorCanal implements AutoCloseable {
    private final Path destino;
    private final FileChannel canal;
    private final ByteBuffer buffer;
    private boolean cerrado;

    public VolcadorCanal(Path destino, int capacidad) throws FallaPersistenciaException {
        this.destino = destino;
        try {
            this.canal = FileChannel.open(destino, StandardOpenOption.CREATE,
                    StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
        } catch (IOException e) {
            throw new FallaPersistenciaException("No se pudo abrir el canal de escritura " + destino, e);
        }
        this.buffer = ByteBuffer.allocate(capacidad);
    }

    /** Copia los bytes al buffer; cuando se llena, lo vuelca al canal. */
    public void escribir(byte[] datos, int desde, int cantidad) throws FallaPersistenciaException {
        while (cantidad > 0) {
            int n = Math.min(cantidad, buffer.remaining());
            buffer.put(datos, desde, n);        // modo ESCRITURA: position avanza
            desde += n;
            cantidad -= n;
            if (!buffer.hasRemaining()) {
                volcar();
            }
        }
    }

    /** flip() -> write() -> compact(): pasa a lectura, vuelca y conserva lo que no se escribió. */
    private void volcar() throws FallaPersistenciaException {
        try {
            buffer.flip();                      // position=0, limit=bytes guardados
            canal.write(buffer);                // puede escribir de menos
            buffer.compact();                   // lo no escrito pasa al inicio; vuelve a modo escritura
        } catch (IOException e) {
            buffer.compact();                   // vuelve a modo escritura SIN perder lo que quedó pendiente
            throw new FallaPersistenciaException("Falla al volcar a disco " + destino
                    + ": " + e.getMessage(), e);
        }
    }

    public String estado() {
        return "position=" + buffer.position() + " limit=" + buffer.limit() + " capacity=" + buffer.capacity();
    }

    private void vaciar() throws FallaPersistenciaException {
        while (buffer.position() > 0) {
            volcar();
        }
    }

    /**
     * Vacía lo pendiente y cierra el canal SIEMPRE, aunque el vaciado falle.
     * Si ambas cosas fallan, la segunda queda como excepción suprimida de la primera.
     */
    @Override
    public void close() throws FallaPersistenciaException {
        if (cerrado) return;
        cerrado = true;
        FallaPersistenciaException primaria = null;
        try {
            vaciar();
        } catch (FallaPersistenciaException e) {
            primaria = e;
        }
        try {
            canal.close();
        } catch (IOException e) {
            if (primaria == null) {
                primaria = new FallaPersistenciaException("Falla al cerrar el canal " + destino, e);
            } else {
                primaria.addSuppressed(e);
            }
        }
        if (primaria != null) throw primaria;
    }
}
