# Krause DataPipe Engine

Proyecto integrador del primer bimestre, 6to Computación, EEST N°1 "Ing. Otto Krause"
(Programación sobre Redes y Sistemas Concurrentes).
Equipo unipersonal: Valentín Parra asume los tres roles (A, B y C).

## Cómo funciona

1. Los archivos caen en `ingesta/`.
2. Si pesan más que el umbral (50 MB), van por la **ruta rápida Zero-Copy** (`transferTo`).
3. Si no, pasan por el **pipeline**: Hilo Ingestor -> pipe en RAM de 4096 bytes -> Hilo Analizador
   (cifrado César +3) -> volcado a disco con `FileChannel` + `ByteBuffer` (`flip()` / `compact()`).
4. El resultado queda en `procesados/`. Si algo falla, el motor informa el error, guarda los datos
   que no llegaron en `errores/` y sigue con el siguiente archivo.

## Roles y paquetes

| Rol | Paquete / clases |
|-----|------------------|
| A - Infraestructura y E/S (NIO / NIO.2) | `infra`: `EntornoFisico`, `VolcadorCanal`, `ClonadorZeroCopy`; `actividades.TablaPunteros` |
| B - Concurrencia y Pipes | `concurrencia`: `TramaLog`, `Cesar`, `PipelineProcesamiento`; `actividades.Lab1...`, `Lab2...` |
| C - Resiliencia, Forense y QA | `excepciones`: `DataPipeException` y subclases; `concurrencia.GanchoFalla`; `pruebas.ReporteForense` |

## Compilar y ejecutar (JDK 17+)

```
./compilar.sh            (Windows: compilar.bat)

java -cp out krause.datapipe.nucleo.MotorDataPipe datapipe-datos 50
java -cp out krause.datapipe.pruebas.ReporteForense          (E2 y E5 requieren Linux/macOS)
java -cp out krause.datapipe.actividades.Lab1DiagnosticoBloqueo
java -cp out krause.datapipe.actividades.Lab2ProcesadorLogsCriptograficos [--abortar-cripto]
java -cp out krause.datapipe.actividades.TablaPunteros
java -cp out krause.datapipe.infra.ClonadorZeroCopy <origen> <destino>
```

La carpeta `evidencia/` guarda las salidas reales de las pruebas que se citan en el portafolio.
