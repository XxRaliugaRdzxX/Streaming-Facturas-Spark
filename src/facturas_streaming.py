"""Facturas en Spark Structured Streaming: versión para ejecutar en vivo.

Vigila invoices/ENTRADA, separa cada factura en una fila por artículo y escribe el resultado en
invoices/SALIDA en JSON. Se queda esperando archivos nuevos hasta Ctrl+C.

    python src/simular_sucursales.py preparar               # terminal 1: deja set1 en ENTRADA
    python src/facturas_streaming.py --trigger "10 seconds"  # terminal 2: la aplicación
    python src/simular_sucursales.py siguiente              # terminal 1: llega otro archivo

Si se detiene y se vuelve a lanzar, continúa desde el checkpoint sin repetir archivos.
"""

import argparse
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import expr
from pyspark.sql.types import (ArrayType, DoubleType, IntegerType, LongType, StringType,
                               StructField, StructType)

INV = Path(__file__).resolve().parent.parent / "invoices"

invoice_schema = StructType([
    StructField("InvoiceNumber", StringType(), True),
    StructField("CreatedTime", LongType(), True),
    StructField("StoreID", StringType(), True),
    StructField("PosID", StringType(), True),
    StructField("CustomerType", StringType(), True),
    StructField("PaymentMethod", StringType(), True),
    StructField("DeliveryType", StringType(), True),
    StructField("InvoiceLineItems", ArrayType(StructType([
        StructField("ItemCode", StringType(), True),
        StructField("ItemDescription", StringType(), True),
        StructField("ItemPrice", DoubleType(), True),
        StructField("ItemQty", IntegerType(), True),
        StructField("TotalValue", DoubleType(), True)
    ])), True)
])


def main():
    parser = argparse.ArgumentParser(description="Facturas en streaming")
    parser.add_argument("--trigger", default="5 minutes", help='intervalo, por ejemplo "10 seconds"')
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("Streaming Facturas")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # READ: readStream con esquema explícito, un archivo por micro-batch y archivado de procesados
    raw_df = (
        spark.readStream
        .format("json")
        .schema(invoice_schema)
        .option("path", str(INV / "ENTRADA"))
        .option("maxFilesPerTrigger", 1)
        .option("cleanSource", "archive")
        .option("sourceArchiveDir", str(INV / "ARCHIVO"))
        .load()
    )

    # Transformación: una fila por artículo de la factura
    explode_df = raw_df.selectExpr(
        "InvoiceNumber", "CreatedTime", "StoreID",
        "PosID", "CustomerType",
        "PaymentMethod", "DeliveryType",
        "explode(InvoiceLineItems) as LineItem"
    )
    limpio_df = explode_df \
        .withColumn("ItemCode", expr("LineItem.ItemCode")) \
        .withColumn("ItemDescription", expr("LineItem.ItemDescription")) \
        .withColumn("ItemPrice", expr("LineItem.ItemPrice")) \
        .withColumn("ItemQty", expr("LineItem.ItemQty")) \
        .withColumn("TotalValue", expr("LineItem.TotalValue")) \
        .drop("LineItem")

    # WRITE: writeStream en modo append, a una carpeta, con trigger y checkpoint
    facturaWriterQuery = (
        limpio_df.writeStream
        .format("json")
        .queryName("Facturas Writer")
        .outputMode("append")
        .option("path", str(INV / "SALIDA"))
        .option("checkpointLocation", str(INV / "chk-point-dir"))
        .trigger(processingTime=args.trigger)
        .start()
    )
    print(f"Vigilando {INV / 'ENTRADA'} cada {args.trigger}. Spark UI: {spark.sparkContext.uiWebUrl}")

    try:
        facturaWriterQuery.explain(True)
        facturaWriterQuery.awaitTermination()
    except KeyboardInterrupt:
        facturaWriterQuery.stop()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
