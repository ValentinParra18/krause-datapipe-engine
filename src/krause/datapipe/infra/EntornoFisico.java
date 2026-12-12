package krause.datapipe.infra;

import krause.datapipe.excepciones.AccesoCarpetaDenegadoException;
import krause.datapipe.excepciones.FallaInfraestructuraException;

import java.io.IOException;
import java.nio.file.AccessDeniedException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.List;
import java.util.Objects;

/**
 * Aprovisionamiento del entorno físico con NIO.2 (Path y Files, sin java.io.File).
 * Rol A (Ingeniero de Infraestructura y E/S Avanzada): Valentín Parra.
 */
public final class EntornoFisico {
    private final Path raiz;

    public EntornoFisico(Path raiz) {
        this.raiz = Objects.requireNonNull(raiz).toAbsolutePath().normalize();
    }

    public Path raiz()       { return raiz; }
    public Path ingesta()    { return raiz.resolve("ingesta"); }
    public Path procesados() { return raiz.resolve("procesados"); }
    public Path errores()    { return raiz.resolve("errores"); }

    /** Crea las carpetas que falten y valida que se pueda leer, escribir y entrar en cada una. */
    public void aprovisionar() throws FallaInfraestructuraException {
        for (Path carpeta : List.of(ingesta(), procesados(), errores())) {
            try {
                Files.createDirectories(carpeta);
            } catch (AccessDeniedException e) {
                throw new AccesoCarpetaDenegadoException("Sin permiso para crear " + carpeta, e);
            } catch (IOException e) {
                throw new FallaInfraestructuraException("No se pudo crear " + carpeta, e);
            }
            validar(carpeta);
        }
    }

    private void validar(Path carpeta) throws AccesoCarpetaDenegadoException {
        if (!Files.isDirectory(carpeta)) {
            throw new AccesoCarpetaDenegadoException(carpeta + " existe pero no es una carpeta");
        }
        if (!Files.isReadable(carpeta) || !Files.isWritable(carpeta) || !Files.isExecutable(carpeta)) {
            throw new AccesoCarpetaDenegadoException("Permisos insuficientes en " + carpeta
                    + " (POSIX: " + permisosPosix(carpeta) + ")");
        }
    }

    /** Devuelve algo como "rwxr-xr-x", o "n/d" si el sistema de archivos no es POSIX (ej. Windows). */
    public static String permisosPosix(Path carpeta) {
        try {
            if (FileSystems.getDefault().supportedFileAttributeViews().contains("posix")) {
                return PosixFilePermissions.toString(Files.getPosixFilePermissions(carpeta));
            }
        } catch (IOException ignorada) { /* solo informativo */ }
        return "n/d";
    }
}
