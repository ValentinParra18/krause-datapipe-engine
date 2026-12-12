package krause.datapipe.excepciones;

/** Falla al preparar el entorno físico (carpetas, permisos). Rol C: Valentín Parra. */
public class FallaInfraestructuraException extends DataPipeException {
    private static final long serialVersionUID = 1L;

    public FallaInfraestructuraException(String mensaje) { super(mensaje); }
    public FallaInfraestructuraException(String mensaje, Throwable causa) { super(mensaje, causa); }

    @Override public String categoria() { return "INFRAESTRUCTURA"; }
}
