package krause.datapipe.actividades;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.WritableByteChannel;

/**
 * Entregable de la Clase 3: estados reales de position / limit / capacity en las tres fases
 * del bucle (escritura -> lectura -> compactación), con un canal "lento" que escribe de menos,
 * y la respuesta numérica de la Sección III (ByteBuffer de 128 con 40 bytes).
 * Rol A (Ingeniero de Infraestructura y E/S Avanzada): Valentín Parra.
 */
public final class TablaPunteros {

    /** Canal de prueba que acepta como máximo 12 bytes por write(): simula escrituras parciales. */
    static final class CanalLento implements WritableByteChannel {
        long escritos;
        @Override public int write(ByteBuffer src) {
            int n = Math.min(12, src.remaining());
            for (int i = 0; i < n; i++) { src.get(); }
            escritos += n;
            return n;
        }
        @Override public boolean isOpen() { return true; }
        @Override public void close() { }
    }

    static void fila(String paso, ByteBuffer b) {
        System.out.printf("| %-48s | %8d | %5d | %8d |%n", paso, b.position(), b.limit(), b.capacity());
    }

    public static void main(String[] args) throws IOException {
        System.out.println("== Tabla de punteros del bucle operativo (capacity=32) ==");
        System.out.printf("| %-48s | %8s | %5s | %8s |%n", "Paso", "position", "limit", "capacity");
        ByteBuffer b = ByteBuffer.allocate(32);
        CanalLento canal = new CanalLento();

        fila("FASE 1 - allocate(32)  [modo escritura]", b);
        b.put(new byte[20]);
        fila("FASE 1 - put de 20 bytes", b);
        b.flip();
        fila("FASE 2 - flip()  [modo lectura]", b);
        canal.write(b);
        fila("FASE 2 - canal.write() acepta solo 12 bytes", b);
        b.compact();
        fila("FASE 3 - compact()  [vuelve a escritura, conserva 8]", b);
        b.put(new byte[10]);
        fila("FASE 3 - put de 10 bytes más (8 viejos + 10 nuevos)", b);
        b.flip();
        fila("FASE 2 (otra vuelta) - flip()", b);
        while (b.hasRemaining()) canal.write(b);
        fila("FASE 2 - canal.write() hasta vaciar", b);
        b.clear();
        fila("FASE 3 - clear()  [position=0, limit=capacity]", b);

        System.out.println();
        System.out.println("== Sección III, pregunta 2: capacity=128 y 40 bytes de texto ==");
        ByteBuffer c = ByteBuffer.allocate(128);
        c.put(new byte[40]);
        System.out.println("Antes de flip():   position=" + c.position() + " limit=" + c.limit());
        c.flip();
        System.out.println("Después de flip(): position=" + c.position() + " limit=" + c.limit());
    }
}
