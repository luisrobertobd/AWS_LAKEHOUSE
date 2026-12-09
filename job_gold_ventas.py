
import sys
from datetime import datetime
from awsglue.utils import getResolvedOptions
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# ==========================================================
# 1. INICIALIZAR SPARK
# ==========================================================
# Tecnologia: Apache Spark
# Objetivo: Inicializar la sesion para trabajar con Iceberg.

spark = SparkSession.builder.getOrCreate()


# ==========================================================
# 2. RECIBIR PARAMETROS
# ==========================================================
# Tecnologia: AWS Glue Job Parameters
# Objetivo: Permitir la ejecucion parametrizada por fecha.

args = getResolvedOptions(
    sys.argv,
    ["JOB_NAME", "FECHA_PROCESO"]
)

fecha_proceso = args["FECHA_PROCESO"]

datetime.strptime(fecha_proceso, "%Y-%m-%d")

print(f"Fecha de proceso: {fecha_proceso}")


# ==========================================================
# 3. LEER TABLA SILVER
# ==========================================================
# Tecnologia: Apache Iceberg / Partition Pruning
# Objetivo: Leer solamente los registros de la fecha
# solicitada, aprovechando el particionamiento de Silver.

df_ventas = (
    spark.table("glue_catalog.db_lake_ventas.silver_ventas")
    .filter(
        F.col("fecha_carga") ==
        F.lit(fecha_proceso).cast("date")
    )
)

total_silver = df_ventas.count()

print("Registros Silver:", total_silver)

if total_silver == 0:
    raise Exception(
        f"No existen ventas para {fecha_proceso}"
    )


# ==========================================================
# 4. LEER DIMENSION FECHA
# ==========================================================
# Tecnologia: Apache Iceberg
# Objetivo: Obtener la clave dimensional correspondiente
# a la fecha de cada venta.

df_dim_fecha = (
    spark.table("glue_catalog.db_lake_ventas.dim_fecha")
    .select("id_fecha", "fecha")
)


# ==========================================================
# 5. CONSTRUIR DATAFRAME DE LA TABLA DE HECHOS
# ==========================================================
# Tecnologia: Broadcast Join
# Objetivo: Distribuir la dimension fecha entre los
# ejecutores para evitar el shuffle de las ventas.
#
# Se utiliza LEFT JOIN para identificar ventas que no
# tengan una fecha asociada en la dimension.

df_fact = (
    df_ventas.alias("v")
    .join(
        F.broadcast(df_dim_fecha).alias("d"),
        F.col("v.fecha_venta") == F.col("d.fecha"),
        "left"
    )
    .select(
        F.col("v.id_venta"),
        F.col("d.id_fecha"),
        F.col("v.fecha_venta"),
        F.col("v.id_cliente"),
        F.col("v.id_producto"),
        F.col("v.cantidad"),
        F.col("v.precio_unitario"),
        F.col("v.importe_venta"),
        F.col("v.fecha_carga"),
        F.current_timestamp().alias("fecha_procesamiento")
    )
)


# ==========================================================
# 6. ALMACENAR DATAFRAME EN CACHE
# ==========================================================
# Tecnologia: Spark DataFrame Cache
# Objetivo: Reutilizar el resultado del JOIN durante las
# validaciones y la carga de la tabla de hechos.
#
# Lazy Evaluation:
# El cache se materializa con la primera accion que
# requiere los datos de df_fact.

###df_fact = df_fact.cache()

df_fact = df_fact.localCheckpoint(eager=True)


# ==========================================================
# 7. VALIDAR INTEGRIDAD REFERENCIAL
# ==========================================================
# Concepto: Referential Integrity
# Objetivo: Garantizar que todas las ventas tengan una
# fecha asociada en la dimension.
#
# El count() desencadena la materializacion del cache.

df_sin_dimension = df_fact.filter(
    F.col("id_fecha").isNull()
)

total_sin_dimension = df_sin_dimension.count()

print("Ventas sin dimension fecha:", total_sin_dimension)

if total_sin_dimension > 0:

    df_sin_dimension.show(20, truncate=False)

    raise Exception(
        "Error de integridad referencial con dim_fecha"
    )


# ==========================================================
# 8. VALIDAR CUADRE DE REGISTROS
# ==========================================================
# Concepto: Data Reconciliation
# Objetivo: Garantizar que el JOIN no genere perdida
# ni multiplicacion de registros.

total_fact = df_fact.count()

print("Registros Silver:", total_silver)
print("Registros Gold preparados:", total_fact)

if total_silver != total_fact:

    raise Exception(
        "Error en el cuadre de registros Silver-Gold"
    )


# ==========================================================
# 9. VALIDAR DUPLICADOS
# ==========================================================
# Concepto: Data Uniqueness
# Objetivo: Garantizar la unicidad de la clave de negocio
# id_venta antes de realizar el MERGE.

df_duplicados = (
    df_fact
    .groupBy("id_venta")
    .count()
    .filter(F.col("count") > 1)
)

if df_duplicados.count() > 0:

    df_duplicados.show(truncate=False)

    raise Exception(
        "Se encontraron ventas duplicadas"
    )


# ==========================================================
# 10. CREAR VISTA TEMPORAL
# ==========================================================
# Tecnologia: Spark SQL Temporary View
# Objetivo: Exponer el DataFrame como una vista SQL
# para utilizarlo como origen del MERGE.

df_fact.createOrReplaceTempView("tmp_fact_ventas")


# ==========================================================
# 11. CARGAR TABLA DE HECHOS
# ==========================================================
# Tecnologia: Apache Iceberg / MERGE INTO
# Conceptos: Upsert, Incremental Loading, ACID
#
# Actualizar ventas existentes e insertar nuevas ventas
# utilizando id_venta como clave de negocio.

spark.sql("""
    MERGE INTO glue_catalog.db_lake_ventas.fact_ventas AS tgt
    USING tmp_fact_ventas AS src

    ON tgt.id_venta = src.id_venta

    WHEN MATCHED THEN
        UPDATE SET *

    WHEN NOT MATCHED THEN
        INSERT *
""")

print("Carga Gold finalizada correctamente")


# ==========================================================
# 12. VERIFICAR RESULTADOS
# ==========================================================
# Concepto: Data Auditing
# Objetivo: Generar un resumen de la informacion cargada
# en la tabla de hechos.

spark.sql("""
    SELECT
        fecha_carga,
        COUNT(*) AS total_ventas,
        SUM(cantidad) AS total_unidades,
        SUM(importe_venta) AS total_importe
    FROM glue_catalog.db_lake_ventas.fact_ventas
    GROUP BY fecha_carga
    ORDER BY fecha_carga
""").show(truncate=False)


# ==========================================================
# 13. LIBERAR RECURSOS
# ==========================================================
# Tecnologia: Spark Unpersist
# Objetivo: Liberar los recursos utilizados por el cache.

df_fact.unpersist()

print("======================================")
print("Proceso Gold finalizado correctamente")
print("======================================")
