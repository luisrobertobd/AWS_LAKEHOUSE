from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

print("Iniciando creación de tabla Iceberg")

##tabla de rechazos  en silver  
spark.sql("""
    CREATE TABLE IF NOT EXISTS
        glue_catalog.db_lake_ventas.silver_ventas_rechazos
    (
        id_venta STRING,
        fecha_venta STRING,
        id_cliente STRING,
        id_producto STRING,
        cantidad STRING,
        precio_unitario STRING,
        importe_venta STRING,
        motivo_rechazo STRING,
        fecha_procesamiento TIMESTAMP,
        archivo_origen STRING,
        fecha_carga DATE
    )
    USING iceberg
    PARTITIONED BY (fecha_carga)
    LOCATION 's3://lablake/silver/ventas_rechazos/'
    TBLPROPERTIES ('format-version' = '2')
""")



## tabla de carga en silver
spark.sql("""
    CREATE TABLE IF NOT EXISTS
        glue_catalog.db_lake_ventas.silver_ventas
    (
        id_venta BIGINT,
        fecha_venta DATE,
        id_cliente BIGINT,
        id_producto BIGINT,
        cantidad INT,
        precio_unitario DECIMAL(18,2),
        importe_venta DECIMAL(18,2),
        fecha_procesamiento TIMESTAMP,
        archivo_origen STRING,
        fecha_carga DATE
    )
    USING iceberg
    PARTITIONED BY (fecha_carga)
    LOCATION 's3://lablake/silver/ventas/'
    TBLPROPERTIES ('format-version' = '2')
""")

spark.sql("""
    DESCRIBE TABLE
        glue_catalog.db_lake_ventas.silver_ventas
""").show(truncate=False)

print("Tablas Iceberg creada correctamente")

