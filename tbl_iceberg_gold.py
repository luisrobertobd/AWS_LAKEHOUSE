
from pyspark.sql import SparkSession

# =====================================================
# 1. INICIALIZAR SESION SPARK
# =====================================================
# Tecnologia: Apache Spark
# Proposito: Ejecutar instrucciones SQL sobre Iceberg.

spark = SparkSession.builder.getOrCreate()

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

