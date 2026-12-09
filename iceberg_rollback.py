from pyspark.sql import SparkSession

# ==================================================
# 1. INICIALIZAR SPARK
# ==================================================
spark = SparkSession.builder.getOrCreate()

# ==================================================
# 2. CONSULTAR ESTADO ACTUAL
# ==================================================
print("Estado antes del Rollback")

spark.sql("""
    SELECT COUNT(*) AS total_registros
    FROM glue_catalog.db_lake_ventas.fact_ventas
""").show()

# ==================================================
# 3. RESTAURAR SNAPSHOT ANTERIOR
# ==================================================
# Tecnologia: Apache Iceberg
# Objetivo: Restaurar una version anterior de la tabla
# sin reprocesar los datos.
# REEMPLAZAR EL  SNAPSHOT_ID 

spark.sql("""
    CALL glue_catalog.system.rollback_to_snapshot(
        table => 'db_lake_ventas.fact_ventas',
        snapshot_id => 5229816994857779959
    )
""").show(truncate=False)

# ==================================================
# 4. VERIFICAR ESTADO RESTAURADO
# ==================================================
print("Estado despues del Rollback")

spark.sql("""
    SELECT COUNT(*) AS total_registros
    FROM glue_catalog.db_lake_ventas.fact_ventas
""").show()

print("Rollback finalizado correctamente")
