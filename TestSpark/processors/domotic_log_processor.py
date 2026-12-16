import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, create_map, lit

spark = SparkSession.builder.appName("DomoticSparkProcessor").master("local[*]").getOrCreate()

print("*TRACE* Iniciando Domotic Spark Processor")

print("*TRACE* Leyendo ficheros de logs (Bronze)")

pending_logs = Path("logs").glob("*.json")

log_files =[
    str(log.resolve())
    for log in pending_logs
]

logs_df = spark.read.option(
    "multiLine", True
).json(log_files)

thermostat_df = logs_df.filter(
    col("device_type") == "THERMOSTAT"
).select(
    col("device_type")
    , create_map(
        lit("temperature"), col("temperature")
        , lit("humidity"), col("humidity")
    ).alias("measurements")
)

air_quality_df = logs_df.filter(
    col("device_type") == "AIR_QUALITY"
).select(
    col("device_type")
    , create_map(
        lit("co2_level"), col("co2_level")
        , lit("particle_level"), col("particle_level").cast("double")
    ).alias("measurements")
)

silver_df = thermostat_df.unionByName(air_quality_df)

# print("*TRACE*  Mostrando resultados silver")
#
# silver_df.show(truncate=False)

print("*TRACE* Escribiendo Silver")

silver_path = Path("silver")

#Limpiamos silver.
for file in silver_path.glob("*.json"):
    file.unlink()

silver_documents = silver_df.toJSON().collect()
for index, document in enumerate(silver_documents,start=1):
    json_path="silver/domotic_log_"+ str(index) + ".json"

    with open(json_path,"w",encoding="utf-8") as json_file:
        json.dump(
            json.loads(document)
            , json_file
            , ensure_ascii=False
            ,indent = 4
        )

print("\n\n*TRACE* Procesamiento terminado")

spark.stop()