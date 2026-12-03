# Evaluación Final Práctica - Apache Kafka y Spark Structured Streaming (Forma B)

- **Estudiante:** Francisco Javier Valenzuela Farías
- **Asignatura:** Big Data - INACAP
- **Tópico Kafka:** `bicing_abastecimiento_thefranciscov`
- **Dashboard Looker Studio:** [https://datastudio.google.com/reporting/2fce1bff-6d7c-4cf8-b48d-24b52e720415](https://datastudio.google.com/reporting/2fce1bff-6d7c-4cf8-b48d-24b52e720415)

## Ejecución

1. Levantar contenedores Docker:
   ```bash
   docker compose up -d
   ```
2. Crear tópico con 3 particiones y factor de replicación 1:
   ```bash
   docker exec -it kafka kafka-topics --create --topic bicing_abastecimiento_thefranciscov --bootstrap-server 172.27.1.16:9092 --partitions 3 --replication-factor 1
   ```
3. Ejecutar productor Python:
   ```bash
   python3 Evaluacion_Kafka_B/productor_citybikes.py
   ```
4. Ejecutar procesamiento en Apache Spark Structured Streaming:
   ```bash
   docker cp Evaluacion_Kafka_B/procesamiento_spark.py spark-master:/tmp/procesamiento_spark.py
   docker exec -it spark-master /spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 /tmp/procesamiento_spark.py
   ```
