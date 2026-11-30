# Streaming Facturas

Práctica de Spark Structured Streaming con PySpark: un programa que vigila una carpeta donde las
sucursales de una empresa dejan archivos JSON de facturas y separa cada factura en una fila por
artículo. Primero en batch y después en streaming, con trigger, checkpoint, `maxFilesPerTrigger` y
`cleanSource`, más la monitorización de la consulta y una prueba de tolerancia a fallos con una
caída simulada.

**Kevin Daniel Aguilar Rodriguez**
Ingeniería en Datos e Inteligencia Artificial
Universidad Politécnica de Querétaro
Manejo Masivo de Datos, noviembre de 2026

| Componente | Versión |
| --- | --- |
| Apache Spark / PySpark | 3.5.3 |
| Java | OpenJDK 17 |
| Python | 3.12 |
| Modo | `local[*]` |

## Contenido

```
Streaming-Facturas/
├── datos/
│   └── invoices.zip                                 # 3 archivos JSON (repositorio josepgarcia/datos)
├── notebooks/
│   └── practica_facturas_streaming.ipynb            # Batch, streaming, monitorización y fallos (ya ejecutado)
├── src/
│   ├── facturas_streaming.py                        # Versión en streaming con awaitTermination()
│   └── simular_sucursales.py                        # Prepara carpetas y mueve archivos a ENTRADA
├── entrega/
│   └── Practica_Streaming_Facturas_Kevin_Aguilar.pdf
├── herramientas/
│   └── html_a_pdf.py                                # HTML -> PDF con Firefox headless
├── env.sh                                           # JAVA_HOME y PYSPARK_PYTHON
├── ejecutar.sh                                      # Ejecuta el notebook y genera el PDF
└── requirements.txt
```

La carpeta de trabajo `invoices/` (`DATOS_TMP`, `ENTRADA`, `SALIDA`, `ARCHIVO` y el checkpoint) no se
versiona: el notebook y `simular_sucursales.py` la crean desde `datos/invoices.zip`.

## Cómo ejecutarlo

Se necesita Java 11 o 17 y Python 3.8 o superior.

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt

source env.sh          # ajustar JAVA_HOME si Java está en otra ruta
./ejecutar.sh          # ejecuta el notebook (1-2 minutos) y genera el PDF
```

### Demo en vivo

```bash
source env.sh
.venv/bin/python src/simular_sucursales.py preparar                # deja Invoice-set1.json en ENTRADA
.venv/bin/python src/facturas_streaming.py --trigger "10 seconds"  # se queda esperando archivos

# en otra terminal, cada vez que se quiera simular la llegada de un archivo:
.venv/bin/python src/simular_sucursales.py siguiente
.venv/bin/python src/simular_sucursales.py estado
```

Sin `--trigger` usa los 5 minutos del enunciado. Si se detiene con `Ctrl+C` y se vuelve a lanzar,
continúa desde el checkpoint sin repetir archivos.

## Resultados

El dataset tiene tres archivos. Una factura con 4 artículos se convierte en 4 filas:

| Archivo | Facturas | Líneas de artículo |
| --- | --- | --- |
| `Invoice-set1.json` | 500 | 1,249 |
| `Invoice-set2.json` | 500 | 1,257 |
| `Invoice-set3.json` | 590 | 1,484 |
| **Total** | **1,590** | **3,990** |

### Versión batch

`spark.read.json` → `selectExpr(..., "explode(InvoiceLineItems) as LineItem")` → `withColumn` con
`expr("LineItem.campo")` para aplanar el struct → `write` en JSON (`salidatmp.json`) y en Parquet
(`SALIDA_BATCH`). Con `Invoice-set1.json`: 500 facturas y 1,249 filas.

### Ejercicio: versión en streaming

| Batch | Streaming | Por qué |
| --- | --- | --- |
| `read` | `readStream` + `schema(invoice_schema)` | En streaming Spark no infiere el esquema de una fuente de archivos |
| `write` | `writeStream` | |
| `.mode("overwrite")` | `.outputMode("append")` | Cada archivo solo agrega filas nuevas; sin agregaciones `complete` no está permitido |
| `.save()` | `.start()` | `writeStream` no tiene `save()` |
| archivo | carpeta `SALIDA/` | Cada micro-batch escribe sus propios `part-*.json` |
| | `trigger(processingTime="10 seconds")` | 5 minutos en producción |
| | `checkpointLocation` | Reanudar sin perder ni repetir datos |

Ampliación: `maxFilesPerTrigger = 1` (un archivo por micro-batch) y `cleanSource = "archive"` con
`sourceArchiveDir`, que movió los archivos procesados a `ARCHIVO`.

| Batch | Archivo | Facturas (`numInputRows`) | Líneas acumuladas en SALIDA |
| --- | --- | --- | --- |
| 0 | `Invoice-set1.json` | 500 | 1,249 |
| 1 | `Invoice-set2.json` | 500 | 2,506 |
| 2 | `Invoice-set3.json`, tras la caída | 590 | 3,990 |

### Monitorización

El notebook usa `explain(True)`, `status`, `lastProgress` y `recentProgress`. En el plan físico,
`FileScan json` lee solo las 8 columnas del esquema declarado (cada factura trae 17), y Catalyst agrega un
`Filter size(InvoiceLineItems) > 0` que no está en el código porque `explode` descartaría esas
facturas de todos modos.

### Checkpoint: tolerancia a fallos

Con set1 y set2 ya procesados, detengo la consulta, muevo `Invoice-set3.json` a `ENTRADA` mientras está
caída y la arranco otra vez con el mismo `checkpointLocation`:

- La consulta reanuda en el **batch 2**, no en el 0, y solo procesa `Invoice-set3.json`.
- `SALIDA` queda con **3,990 filas**. Comparadas con `exceptAll` contra el resultado batch de los tres
  archivos originales: **0 duplicados y 0 pérdidas**.

Se cumple *exactly-once* porque se dan los cuatro requisitos: mismo checkpoint, una fuente que se
puede volver a leer (archivos), lógica determinista y un sink idempotente (el sink de archivos
registra los batches confirmados en `SALIDA/_spark_metadata`).

**Pregunta: ¿y con un socket (`nc`) como fuente?** No se puede garantizar *exactly-once*. Al
reiniciar, Spark sabe qué batch quedó incompleto, pero el socket no guarda nada: las líneas que ya
pasaron por la conexión no se pueden volver a pedir. Falla el requisito de una fuente reproducible.

## Notas

- **`CreatedTime`.** El esquema de ayuda del enunciado lo declara `StringType`, pero en los archivos es
  un número (milisegundos desde 1970), así que uso `LongType`, que es lo que infiere la versión batch.
- **`SALIDA_BATCH`.** La copia en Parquet de la versión batch no va a `SALIDA`: el sink de archivos en
  streaming lleva su propio registro (`_spark_metadata`) y no conviene mezclarlo.
- **`awaitTermination(segundos)`.** En el notebook espero con un tiempo límite para poder mover archivos
  desde las celdas siguientes; `src/facturas_streaming.py` usa `awaitTermination()` sin límite.
- **Archivado.** `cleanSource` no archiva un archivo en el mismo batch que lo leyó, sino al confirmar
  batches posteriores.
- **PDF.** `ejecutar.sh` exporta el notebook a HTML y lo imprime a PDF con Firefox headless a través
  de geckodriver (`herramientas/html_a_pdf.py`), así que no hace falta LaTeX.

## Referencias

- Apache Software Foundation. (s.f.). *Structured Streaming programming guide*. Apache Spark. https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html
- Armbrust, M., Das, T., Torres, J., Yavuz, B., Zhu, S., Xin, R., Ghodsi, A., Stoica, I., & Zaharia, M. (2018). Structured streaming: A declarative API for real-time applications in Apache Spark. En *Proceedings of the 2018 International Conference on Management of Data (SIGMOD '18)* (pp. 601–613). ACM. https://doi.org/10.1145/3183713.3190664
- García, J. (s.f.). *datos: invoices* [Conjunto de datos]. GitHub. https://github.com/josepgarcia/datos
