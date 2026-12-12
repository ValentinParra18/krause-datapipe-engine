package krause.datapipe.actividades;

import java.io.PipedInputStream;
import java.io.PipedOutputStream;

/**
 * Laboratorio 1 (Pipes): diagnóstico del bloqueo con un solo hilo.
 * Muestra el estado real del hilo trabado y luego la versión corregida con dos hilos.
 * Rol B (Concurrencia y Flujos Activos): Valentín Parra.
 */
public final class Lab1DiagnosticoBloqueo {

    static void codigoErroneo() throws Exception {
        PipedOutputStream pos = new PipedOutputStream();
        PipedInputStream pis = new PipedInputStream(pos);        // buffer por defecto: 1024
        System.out.println("Iniciando escritura...");
        byte[] datos = new byte[2000];                           // 2000 > 1024
        pos.write(datos);                                        // <-- SE TRABA ACÁ
        System.out.println("Leyendo datos...");                  // nunca se imprime
        int leido = pis.read();
        System.out.println("Primer byte: " + leido);
    }

    static void codigoCorregido() throws Exception {
        PipedOutputStream pos = new PipedOutputStream();
        PipedInputStream pis = new PipedInputStream(pos);
        Thread escritor = new Thread(() -> {
            try (pos) {
                pos.write(new byte[2000]);
            } catch (Exception e) {
                System.out.println("Escritor: " + e);
            }
        }, "Escritor");
        escritor.start();
        int total = 0;
        while (pis.read() != -1) total++;                        // el lector es otro hilo (main)
        System.out.println("Corregido: se leyeron " + total + " bytes sin bloqueo.");
    }

    public static void main(String[] args) throws Exception {
        Thread t = new Thread(() -> {
            try {
                codigoErroneo();
            } catch (Exception e) {
                System.out.println("El hilo salió por: " + e);
            }
        }, "Hilo-Unico-Defectuoso");
        t.start();
        t.join(1500);
        System.out.println("Estado del hilo tras 1,5 s: " + t.getState());
        StackTraceElement[] pila = t.getStackTrace();
        for (int i = 0; i < Math.min(5, pila.length); i++) {
            System.out.println("   en " + pila[i]);
        }
        t.interrupt();                                           // lo rescatamos para poder seguir
        t.join(2000);
        System.out.println("Tras interrupt(), el hilo sigue vivo? " + t.isAlive());
        codigoCorregido();
    }
}
