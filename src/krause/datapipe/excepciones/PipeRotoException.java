package krause.datapipe.excepciones;

/** El hilo receptor murió y la tubería quedó rota ("Pipe broken" / "Pipe closed"). Rol C: Valentín Parra. */
public class PipeRotoException extends DataPipeException {
    private static final long serialVersionUID = 1L;

    public PipeRotoException(String mensaje) { super(mensaje); }
    public PipeRotoException(String mensaje, Throwable causa) { super(mensaje, causa); }

    @Override public String categoria() { return "PIPE_ROTO"; }
}
