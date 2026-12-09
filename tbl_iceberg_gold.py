
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# =====================================================
# 1. INICIALIZAR SESION SPARK
# =====================================================
# Tecnologia: Apache Spark
# Proposito: Ejecutar instrucciones SQL sobre Iceberg.

spark = SparkSession.builder.getOrCreate()





# =====================================================
# CREAR TABLA DE HECHOS DE VENTAS
# =====================================================
# Tecnologia: Apache Iceberg
# Proposito: Crear una estructura orientada al analisis.
# Particionamiento oculto por mes de la fecha de venta.

spark.sql("""
    CREATE TABLE IF NOT EXISTS
        glue_catalog.db_lake_ventas.fact_ventas
    (
        id_venta              BIGINT,
        id_fecha              INT,
        fecha_venta           DATE,
        id_cliente            BIGINT,
        id_producto           BIGINT,
        cantidad              INT,
        precio_unitario       DECIMAL(18,2),
        importe_venta         DECIMAL(18,2),
        fecha_carga           DATE,
        fecha_procesamiento   TIMESTAMP
    )
    USING iceberg
    PARTITIONED BY (months(fecha_venta))
    LOCATION 's3://lablake/gold/fact_ventas/'
    TBLPROPERTIES (
        'format-version' = '2'
    )
""")

# =====================================================
# VALIDAR ESTRUCTURA
# =====================================================

spark.sql("""
    DESCRIBE TABLE EXTENDED
        glue_catalog.db_lake_ventas.fact_ventas
""").show(100, truncate=False)

print("Tabla fact_ventas creada correctamente")







# =====================================================
# 2. CREAR DIMENSION FECHA
# =====================================================
# Tecnologia: Apache Iceberg
# Proposito: Definir la estructura dimensional en Gold.
# No se utiliza particionamiento debido al bajo volumen.

spark.sql("""
    CREATE TABLE IF NOT EXISTS
        glue_catalog.db_lake_ventas.dim_fecha
    (
        id_fecha        INT,
        fecha           DATE,
        dia             INT,
        mes             INT,
        nombre_mes      STRING,
        trimestre       INT,
        anio            INT,
        dia_semana      INT,
        nombre_dia      STRING,
        es_fin_semana   BOOLEAN
    )
    USING iceberg
    LOCATION 's3://lablake/gold/dim_fecha/'
    TBLPROPERTIES (
        'format-version' = '2'
    )
""")

# =====================================================
# 3. VALIDAR ESTRUCTURA DE LA TABLA
# =====================================================

spark.sql("""
    DESCRIBE TABLE glue_catalog.db_lake_ventas.dim_fecha
""").show(truncate=False)

print("Dimension fecha creada correctamente")


# =====================================================
# 2. DEFINIR RANGO DE FECHAS
# =====================================================

fecha_inicio = "2020-01-01"
fecha_fin = "2030-12-31"

# =====================================================
# 3. GENERAR SECUENCIA DE FECHAS
# =====================================================
# Tecnologia: Spark SQL - sequence y explode
# Proposito: Generar un registro por cada dia calendario
# sin depender de archivos de origen.

df_fecha = spark.sql(f"""
    SELECT explode(
        sequence(
            DATE '{fecha_inicio}',
            DATE '{fecha_fin}',
            INTERVAL 1 DAY
        )
    ) AS fecha
""")

# =====================================================
# 4. GENERAR ATRIBUTOS DIMENSIONALES
# =====================================================
# Tecnologia: PySpark DataFrame
# Proposito: Obtener diferentes perspectivas temporales
# para el analisis de datos.

df_fecha = (
    df_fecha
    .withColumn(
        "id_fecha",
        F.date_format("fecha", "yyyyMMdd").cast("int")
    )
    .withColumn("dia", F.dayofmonth("fecha"))
    .withColumn("mes", F.month("fecha"))
    .withColumn("nombre_mes", F.date_format("fecha", "MMMM"))
    .withColumn("trimestre", F.quarter("fecha"))
    .withColumn("anio", F.year("fecha"))
    .withColumn("dia_semana", F.dayofweek("fecha"))
    .withColumn("nombre_dia", F.date_format("fecha", "EEEE"))
    .withColumn(
        "es_fin_semana",
        F.col("dia_semana").isin(1, 7)
    )
)

# =====================================================
# 5. ORGANIZAR COLUMNAS
# =====================================================

df_fecha = df_fecha.select(
    "id_fecha",
    "fecha",
    "dia",
    "mes",
    "nombre_mes",
    "trimestre",
    "anio",
    "dia_semana",
    "nombre_dia",
    "es_fin_semana"
)

# =====================================================
# 6. VALIDAR DATOS GENERADOS
# =====================================================

total_registros = df_fecha.count()
total_fechas = df_fecha.select("id_fecha").distinct().count()

print("Total registros generados:", total_registros)
print("Total fechas unicas:", total_fechas)

if total_registros != total_fechas:
    raise Exception("Se encontraron fechas duplicadas")

df_fecha.orderBy("fecha").show(10, truncate=False)

# =====================================================
# 7. CARGAR DIMENSION FECHA
# =====================================================
# Tecnologia: Apache Iceberg - DataFrameWriterV2
# Proposito: Realizar una carga completa de la dimension.
# La sobrescritura evita duplicados en reprocesamientos.

df_fecha.writeTo(
    "glue_catalog.db_lake_ventas.dim_fecha"
).overwrite(F.lit(True))

