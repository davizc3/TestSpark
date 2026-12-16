import json
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, avg, min, max

print("\nIniciando Domotic Gold Processor")
spark = SparkSession.builder.appName("DomoticGoldProcessor").master("local[*]").getOrCreate()


print("*TRACE* Leyendo documentos silver")

pending_silver = Path("silver").glob("*.json")

silver_files = [
    str(file.resolve())
    for file in pending_silver
]

silver_df = spark.read.option(
    "multiLine", True
).json(silver_files)

print("\nProcesando lecturas de termostato")
thermostat_df = silver_df.filter(
    col("device_type") == "THERMOSTAT"
)
thermostat_gold_df = thermostat_df.groupBy(
    col("device_type")
).agg(
    count("*").alias("total_measurements")
    , avg("measurements.temperature").alias("avg_temperature")
    , min("measurements.temperature").alias("min_temperature")
    , max("measurements.temperature").alias("max_temperature")
    , avg("measurements.humidity").alias("avg_humidity")
)

print("\nProcesando lecturas de calidad del aire")
air_quality_df = silver_df.filter(
    col("device_type") == "AIR_QUALITY"
)
air_quality_gold_df = air_quality_df.groupBy(
    col("device_type")
).agg(
    count("*").alias("total_measurements")
    , avg("measurements.co2_level").alias("avg_co2_level")
    , min("measurements.co2_level").alias("min_co2_level")
    , max("measurements.co2_level").alias("max_co2_level")
    , avg("measurements.particle_level").alias("avg_particle_level")
)


print("\n*TRACE* Limpiando gold")

gold_path = Path("gold")

for file in gold_path.glob("*.json"):
    file.unlink()

print("\n*TRACE* Escribiendo gold")

print("\n*TRACE* Escribiendo gold de termostato")
thermostat_documents = thermostat_gold_df.toJSON().collect()
for document in thermostat_documents:
    json_path="gold/domotic_thermostat_gold.json"

    with open(json_path,"w",encoding="utf-8") as json_file:
        json.dump(
            json.loads(document)
            , json_file
            , ensure_ascii=False
            ,indent = 4
        )


print("\n*TRACE* Escribiendo gold de air quality")
air_quality_documents = air_quality_gold_df.toJSON().collect()
for document in air_quality_documents:
    json_path="gold/domotic_air_quality_gold.json"

    with open(json_path,"w",encoding="utf-8") as json_file:
        json.dump(
            json.loads(document)
            , json_file
            , ensure_ascii=False
            ,indent = 4
        )

print("\n*TRACE* Procesamiento gold terminado")

spark.stop()