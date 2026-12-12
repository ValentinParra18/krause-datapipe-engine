package krause.datapipe.concurrencia;

import java.io.IOException;

/**
 * Punto de inyección de fallas para las pruebas de estrés (Clase 4).
 * Se invoca en el hilo Analizador cada vez que procesa un bloque.
 * Rol C (Resiliencia y QA): Valentín Parra.
 */
@FunctionalInterface
public interface GanchoFalla {
    void enBloque(long bytesAcumulados) throws IOException;

    GanchoFalla NINGUNO = acumulados -> { };
}
