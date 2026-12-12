package krause.datapipe.excepciones;

/**
 * Envoltura (Exception Wrapping) de cualquier error físico al escribir en disco:
 * disco lleno, permisos, canal cerrado por interrupción, etc. La causa original
 * viaja en getCause(). Rol C: Valentín Parra.
 */
public class FallaPersistenciaException extends DataPipeException {
    private static final long serialVersionUID = 1L;

    public FallaPersistenciaException(String mensaje) { super(mensaje); }
    public FallaPersistenciaException(String mensaje, Throwable causa) { super(mensaje, causa); }

    @Override public String categoria() { return "PERSISTENCIA"; }
}
