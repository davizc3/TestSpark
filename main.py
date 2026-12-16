from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, sum, avg, min, max, count
from pyspark.sql.types import (
    StructType
    , StructField
    , IntegerType
    , StringType
    , FloatType
)

spark = SparkSession.builder.appName("TestSpark").master("local[*]").getOrCreate()

data = [
    (1,"THERMOSTAT",10.0,20.0)
    , (2,"THERMOSTAT",20.0,30.0)
    , (3,"AIR_QUALITY",40.0,50.0)
    , (4,"AIR_QUALITY",60.0,70.0)
]

schema = StructType(
    [
        StructField("id",IntegerType(),False)
        , StructField("device_type",StringType(),False)
        , StructField("measurement_1",FloatType(),True)
        , StructField("measurement_2",FloatType(),True)
    ]
)

df = spark.createDataFrame(
    data
    , schema
)

print("\n*TRACE* El contenido del dataframe es: ")
df.show()

# print("\n*TRACE* El esquema del dataframe es: ")
# df.printSchema()
#
# print("\n*TRACE* Las columnas del esquema son: ")
# print(df.columns)

# print("\n*TRACE* Los nombres y los tipos de las columnas son: ")
# print(df.dtypes)

# print("\nEn el esquema hay " + str(df.count()) + " registros")

# print("\n\nCONSULTAS")

# print("\nSeleccionamos columnas determinadas")
# df.select(
#     "device_type"
#     , "measurement_1"
# ).show()
#
# print("\nFiltrar registros")
# df.filter(
#     df.device_type == "THERMOSTAT"
# ).show()
#
# print("\nOtro filtro, vale con where")
# df.where(
#     df["measurement_1"] > 30
# ).show()
#
# print("\nSe pueden hacer agrupaciones")
# df.groupBy(
#     "device_type"
# ).count().show()
#
# print("\nSe pueden ordenar resultados")
# df.where(
#     df.device_type == "AIR_QUALITY"
# ).orderBy(df.measurement_1.desc()).show()

print("\nTRANSFORMACIONES")

# print("\nA la segunda medida le aplicamos una correción de -20")
# df.withColumn(
#     "measurement_2_minus_20"
#     , col("measurement_2") - 20
# ).show()
#
# print("\nNueva columna en base a valor calculado en base a otra columna")
# df.withColumn(
#     "measurement_rank"
#     , when(col("measurement_1") >= 60, "HIGH")
#     .when((col("measurement_1") < 60) & (col("measurement_1") > 30) , "AVERAGE")
#     .otherwise("LOW")
# ).show()


# print("\nQuitar una columna, renombrar otra y añadir otra calculada")
# (df.drop("measurement_2")
#  .withColumnRenamed("measurement_1", "measurement")
#  .withColumn(
#     "device_popularity"
#     , when(col("device_type") == "THERMOSTAT", "POPULAR").otherwise("NOT POPULAR")
# ).show())

# print("\nAGREGACIONES")
#
# print("\nVarias agreagciones con alias")
#
# df.groupBy("device_type").agg(
#     count("*").alias("total_logs")
#     , sum("measurement_1").alias("total_measurement_1")
#     , avg("measurement_1").alias("average_measurement_1")
#     , min("measurement_1").alias("min_measurement_1")
#     , max("measurement_1").alias("max_measurement_1")
# ).show()





spark.stop()

# print(spark.version)
#
# data = [(1,"Carlos"), (2,"Pepe")]
#
# df = spark.createDataFrame(
#     data
#     , ["id","name"]
# )
#
# df.show()
# df.printSchema()