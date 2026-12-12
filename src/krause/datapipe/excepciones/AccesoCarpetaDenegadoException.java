package krause.datapipe.excepciones;

/** Una carpeta operativa existe pero el usuario no puede leerla/escribirla. Rol C: Valentín Parra. */
public class AccesoCarpetaDenegadoException extends FallaInfraestructuraException {
    private static final long serialVersionUID = 1L;

    public AccesoCarpetaDenegadoException(String mensaje) { super(mensaje); }
    public AccesoCarpetaDenegadoException(String mensaje, Throwable causa) { super(mensaje, causa); }

    @Override public String categoria() { return "ACCESO_DENEGADO"; }
}
