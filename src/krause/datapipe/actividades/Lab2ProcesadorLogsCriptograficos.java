package krause.datapipe.actividades;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.PipedReader;
import java.io.PipedWriter;

/**
 * Laboratorio 2 (Pipes): generador de alertas -> PipedWriter/PipedReader (buffer 4096)
 * -> procesador criptográfico (César +3 sobre cada char).
 * Con el argumento --abortar-cripto se aborta el hilo criptográfico a propósito
 * para mostrar la alerta forense.
 * Rol B (Concurrencia y Flujos Activos): Valentín Parra.
 */
public final class Lab2ProcesadorLogsCriptograficos {
    private static final int TAM_PIPE = 4096;
    private static final int DESPLAZAMIENTO = 3;

    private static final String[] ALERTAS = {
        "CONEXIÓN NO AUTORIZADA DESDE IP: 10.0.0.5",
        "MÚLTIPLES INTENTOS DE LOGIN FALLIDOS: usuario admin",
        "ESCANEO DE PUERTOS DETECTADO DESDE IP: 192.168.1.77",
        "PAQUETE MALFORMADO EN EL PUERTO 443",
        "ACCESO A /etc/passwd BLOQUEADO",
        "TRÁFICO ANÓMALO HACIA 203.0.113.9",
        "CONEXIÓN NO AUTORIZADA DESDE IP: 10.0.0.9",
        "REINICIO INESPERADO DEL SERVICIO SSH"
    };

    public static void main(String[] args) throws Exception {
        boolean abortar = args.length > 0 && args[0].equals("--abortar-cripto");

        PipedWriter escritorBase = new PipedWriter();
        PipedReader lectorBase = new PipedReader(escritorBase, TAM_PIPE);   // buffer explícito de 4096

        Thread generador = new Thread(() -> {
            try (BufferedWriter bw = new BufferedWriter(escritorBase)) {
                for (String alerta : ALERTAS) {
                    bw.write(alerta);
                    bw.newLine();
                    bw.flush();                       // entrega la línea completa al pipe
                    System.out.println("[GENERADOR] " + alerta);
                    Thread.sleep(100);
                }
            } catch (IOException e) {
                System.err.println("[GENERADOR] Pipe roto, el procesador ya no lee: " + e.getMessage());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, "Hilo-Generador");

        Thread cripto = new Thread(() -> {
            try (BufferedReader br = new BufferedReader(lectorBase)) {
                String linea;
                while ((linea = br.readLine()) != null) {
                    StringBuilder cifrada = new StringBuilder();
                    for (char c : linea.toCharArray()) {
                        cifrada.append((char) (c + DESPLAZAMIENTO));
                    }
                    System.out.println("[CRIPTO   ] " + cifrada);
                }
                System.out.println("[CRIPTO   ] Fin de flujo (EOF).");
            } catch (InterruptedIOException e) {
                System.err.println("[ALERTA FORENSE] El hilo criptográfico fue abortado (interrupción). "
                        + "Las alertas restantes NO se cifraron.");
            } catch (IOException e) {
                System.err.println("[ALERTA FORENSE] Error de E/S en el procesador: " + e.getMessage());
            }
        }, "Hilo-Criptografico");

        cripto.start();
        generador.start();
        if (abortar) {
            Thread.sleep(450);
            cripto.interrupt();                       // simula el aborto del hilo criptográfico
        }
        generador.join();
        cripto.join();
    }
}
