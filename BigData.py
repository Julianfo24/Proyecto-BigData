
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count

# =========================
# 1. CREAR SESIÓN SPARK
# =========================
spark = SparkSession.builder \
    .appName("EDA_Tips") \
    .getOrCreate()

# =========================
# 2. CARGAR DATOS
# =========================
df = spark.read.csv("tips.csv", header=True, inferSchema=True)

print("===== DATA ORIGINAL =====")
df.show(5)

# =========================
# 3. LIMPIEZA DE DATOS
# =========================
df_clean = df.dropna().dropDuplicates()

print("===== DATA LIMPIA =====")
df_clean.show(5)

# =========================
# 4. TRANSFORMACIÓN
# =========================

# Convertir tip a double (por seguridad)
df_trans = df_clean.withColumn("tip_double", col("tip").cast("double"))

# Crear propina proporcional
df_trans = df_trans.withColumn("tip_ratio", col("tip") / col("total_bill"))

print("===== DATA TRANSFORMADA =====")
df_trans.show(5)

# =========================
# 5. EDA (EXPLORACIÓN)
# =========================

print("===== ESQUEMA =====")
df_trans.printSchema()

print("===== ESTADÍSTICAS =====")
df_trans.describe().show()

print("===== TOTAL REGISTROS =====")
print(df_trans.count())

# =========================
# 6. AGRUPACIONES
# =========================


df_trans.groupBy("day").agg(avg("tip").alias("avg_tip")).show()

print("===== PROPINA POR SEXO =====")
df_trans.groupBy("sex").agg(avg("tip").alias("avg_tip")).show()


df_trans.groupBy("smoker").agg(avg("tip").alias("avg_tip")).show()

print("===== CUENTA POR DÍA =====")
df_trans.groupBy("day").agg(count("*").alias("total")).show()

# =========================
# 7. FILTROS
# =========================


df_trans.filter(col("total_bill") > 20).show()



spark.stop()