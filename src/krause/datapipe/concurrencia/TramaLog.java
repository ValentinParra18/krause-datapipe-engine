package krause.datapipe.concurrencia;

/**
 * Contrato de datos (Clase 1): estructura del mensaje de log que viaja por el sistema.
 * Formato de línea: id|NIVEL|mensaje
 * Rol B (Concurrencia y Flujos Activos): Valentín Parra.
 */
public record TramaLog(long id, String nivel, String mensaje) {

    public String aLinea() {
        return id + "|" + nivel + "|" + mensaje + "\n";
    }

    public static TramaLog desdeLinea(String linea) {
        String[] partes = linea.split("\\|", 3);
        return new TramaLog(Long.parseLong(partes[0]), partes[1], partes[2]);
    }
}
