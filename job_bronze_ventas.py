import sys

from datetime import datetime
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F

# ==================================================
# 1. RECEPCION DE PARAMETROS
# ==================================================

args = getResolvedOptions(
    sys.argv,
    ["JOB_NAME", "FECHA_PROCESO"]
)

fecha_proceso = args["FECHA_PROCESO"]

fecha = datetime.strptime(fecha_proceso, "%Y-%m-%d")

anio = fecha.strftime("%Y")
mes = fecha.strftime("%m")
dia = fecha.strftime("%d")

# ==================================================
# 2. INICIALIZACION DE GLUE Y SPARK
# ==================================================

sc = SparkContext.getOrCreate()

glueContext = GlueContext(sc)

spark = glueContext.spark_session

job = Job(glueContext)

job.init(args["JOB_NAME"], args)

# ==================================================
# 3. CONSTRUCCION DEL PREDICADO
# ==================================================

predicado = (
    f"partition_0 = '{anio}' AND "
    f"partition_1 = '{mes}' AND "
    f"partition_2 = '{dia}'"
)

print(f"Fecha de proceso: {fecha_proceso}")
print(f"Predicado: {predicado}")

# ==================================================
# 4. LECTURA DESDE GLUE DATA CATALOG
# ==================================================

dyf_landing = glueContext.create_dynamic_frame.from_catalog(
    database="db_lake_ventas",
    table_name="landing_ventas",
    push_down_predicate=predicado,
    transformation_ctx="dyf_landing"
)

# ==================================================
# 5. CONVERSION A DATAFRAME
# ==================================================

df_landing = dyf_landing.toDF()

if df_landing.isEmpty():
    raise Exception(
        f"No existen datos para la fecha {fecha_proceso}"
    )

# ==================================================
# 6. INCORPORACION DE CAMPOS DE AUDITORIA
# ==================================================

df_bronze = df_landing.withColumns({
    "fecha_procesamiento": F.current_timestamp(),
    "archivo_origen": F.regexp_extract(
        F.input_file_name(), r"([^/]+)$", 1
    ),
    "fecha_carga": F.lit(fecha_proceso).cast("date")
})

# Eliminar columnas tecnicas del particionamiento
# de Landing

df_bronze = df_bronze.drop(
    "partition_0",
    "partition_1",
    "partition_2"
)

# ==================================================
# 7. DEFINICION DE LA RUTA DESTINO
# ==================================================

ruta_bronze = (
    f"s3://lablake/bronze/ventas/"
    f"fecha_carga={fecha_proceso}/"
)

print(f"Ruta destino: {ruta_bronze}")

# ==================================================
# 8. ESCRITURA EN FORMATO PARQUET
# ==================================================

df_bronze.drop("fecha_carga").write \
    .mode("overwrite") \
    .parquet(ruta_bronze)

# ==================================================
# 9. FINALIZACION DEL JOB
# ==================================================

job.commit()

print(f"Proceso finalizado: {fecha_proceso}")
