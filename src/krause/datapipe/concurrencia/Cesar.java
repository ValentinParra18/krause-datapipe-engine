package krause.datapipe.concurrencia;

/**
 * Transformación en RAM: Cifrado César de +3 sobre cada byte (con desborde natural de byte).
 * Rol B (Concurrencia y Flujos Activos): Valentín Parra.
 */
public final class Cesar {
    public static final int DESPLAZAMIENTO = 3;

    private Cesar() { }

    public static void cifrar(byte[] datos, int cantidad) {
        for (int i = 0; i < cantidad; i++) {
            datos[i] = (byte) (datos[i] + DESPLAZAMIENTO);
        }
    }

    public static void descifrar(byte[] datos, int cantidad) {
        for (int i = 0; i < cantidad; i++) {
            datos[i] = (byte) (datos[i] - DESPLAZAMIENTO);
        }
    }
}
