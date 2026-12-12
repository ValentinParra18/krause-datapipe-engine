package krause.datapipe.excepciones;

import java.io.IOException;

/**
 * Raíz polimórfica de los errores del motor Krause DataPipe Engine.
 * Rol C (Resiliencia y QA): Valentín Parra.
 * Extiende IOException para integrarse con java.io y java.nio, pero permite
 * capturar "cualquier falla del motor" sin capturar IOException genérica.
 */
public abstract class DataPipeException extends IOException {
    private static final long serialVersionUID = 1L;

    protected DataPipeException(String mensaje) { super(mensaje); }
    protected DataPipeException(String mensaje, Throwable causa) { super(mensaje, causa); }

    /** Categoría legible para el reporte forense. */
    public abstract String categoria();
}
