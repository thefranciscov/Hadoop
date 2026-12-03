import os
import sys
import time
from datetime import datetime
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import (
    col, from_json, row_number, count, sum as spark_sum, when
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, LongType, DoubleType
)

TOPICO = "bicing_abastecimiento_thefranciscov"
KAFKA_BOOTSTRAP = "172.27.1.16:9092"
CHECKPOINT_DIR = "/tmp/checkpoint_bicing_thefranciscov"
RUTA_PARQUET_STREAM = "/tmp/bicing_eventos_stream"
RUTA_SALIDA_JSON_SPARK = "/tmp/indicadores_spark_out"

esquema_bicing = StructType([
    StructField("station_id", StringType(), True),
    StructField("num_bikes_available", IntegerType(), True),
    StructField("num_docks_available", IntegerType(), True),
    StructField("last_reported", LongType(), True)
])

esquema_resultado = StructType([
    StructField("fecha_calculo", StringType(), False),
    StructField("total_estaciones", IntegerType(), False),
    StructField("estaciones_sin_bicicletas", IntegerType(), False),
    StructField("estaciones_con_bicicletas", IntegerType(), False),
    StructField("porcentaje_estaciones_sin_bicicletas", DoubleType(), True)
])


def calcular_indicadores_spark(df_eventos):
    ventana = Window.partitionBy("station_id").orderBy(
        col("last_reported").desc(),
        col("num_bikes_available").asc(),
        col("num_docks_available").asc()
    )
    df_ultima_obs = (
        df_eventos
        .withColumn("rn", row_number().over(ventana))
        .filter(col("rn") == 1)
        .drop("rn")
    )

    fila = df_ultima_obs.agg(
        count("*").alias("total_estaciones"),
        spark_sum(when(col("num_bikes_available") == 0, 1).otherwise(0)).alias("estaciones_sin_bicicletas"),
        spark_sum(when(col("num_bikes_available") > 0, 1).otherwise(0)).alias("estaciones_con_bicicletas")
    ).collect()[0]

    total = int(fila["total_estaciones"] or 0)
    sin_bici = int(fila["estaciones_sin_bicicletas"] or 0)
    con_bici = int(fila["estaciones_con_bicicletas"] or 0)
    porcentaje = round((sin_bici / float(total)) * 100.0, 2) if total > 0 else None
    fecha_calculo = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S UTC")

    return {
        "fecha_calculo": fecha_calculo,
        "total_estaciones": total,
        "estaciones_sin_bicicletas": sin_bici,
        "estaciones_con_bicicletas": con_bici,
        "porcentaje_estaciones_sin_bicicletas": porcentaje
    }


def procesar_micro_lote(batch_df, batch_id):
    total_lote = batch_df.count()
    if total_lote == 0:
        return
    batch_df.write.mode("append").option("compression", "uncompressed").parquet(RUTA_PARQUET_STREAM)
    spark = SparkSession.builder.getOrCreate()
    df_acumulado = spark.read.parquet(RUTA_PARQUET_STREAM)
    ind = calcular_indicadores_spark(df_acumulado)
    print(
        "\n[STREAMING - Micro-lote {}] Registros recibidos: {} | "
        "Estaciones unicas: {} | Sin bicicletas: {} | "
        "Porcentaje sin bicicletas: {}%".format(
            batch_id,
            total_lote,
            ind["total_estaciones"],
            ind["estaciones_sin_bicicletas"],
            ind["porcentaje_estaciones_sin_bicicletas"]
        )
    )
    sys.stdout.flush()


def main():
    spark = (
        SparkSession.builder
        .appName("Evaluacion_Kafka_Forma_B_Bicing")
        .config("spark.sql.parquet.compression.codec", "uncompressed")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    df_kafka = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPICO)
        .option("startingOffsets", "earliest")
        .load()
    )

    df_parseado = (
        df_kafka
        .select(from_json(col("value").cast("string"), esquema_bicing).alias("datos"))
        .select("datos.*")
        .filter(col("station_id").isNotNull() & col("last_reported").isNotNull())
    )

    consulta_streaming = (
        df_parseado.writeStream
        .foreachBatch(procesar_micro_lote)
        .option("checkpointLocation", CHECKPOINT_DIR)
        .start()
    )

    print("=== Iniciando Spark Structured Streaming ===")
    sys.stdout.flush()

    tiempo_espera = 0
    while tiempo_espera < 25:
        time.sleep(5)
        tiempo_espera += 5
        if os.path.exists(RUTA_PARQUET_STREAM) and tiempo_espera >= 15:
            break

    print("\nDeteniendo streaming y ejecutando calculo analitico final en Spark...")
    sys.stdout.flush()
    consulta_streaming.stop()

    df_final = spark.read.parquet(RUTA_PARQUET_STREAM)
    indicadores = calcular_indicadores_spark(df_final)

    df_resultado = spark.createDataFrame([indicadores], schema=esquema_resultado)
    print("\n=== CALCULO ANALITICO FINAL - INDICADORES FORMA B ===")
    df_resultado.show(truncate=False)

    df_resultado.coalesce(1).write.mode("overwrite").json(RUTA_SALIDA_JSON_SPARK)
    print("Archivo JSON generado por Spark en: {}".format(RUTA_SALIDA_JSON_SPARK))
    sys.stdout.flush()
    spark.stop()


if __name__ == "__main__":
    main()
