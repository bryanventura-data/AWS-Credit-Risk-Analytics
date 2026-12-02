import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F

# =====================================================================
# 1. CONFIGURACION  (cambia SOLO estas 3 lineas)
# =====================================================================
BUCKET = "YOUR-S3-BUCKET-NAME"             # nombre exacto de tu bucket de S3
DATABASE = "creditrisk_db"       # base de datos del Glue Data Catalog
TABLE_RAW = "credit_risk_raw"    # tabla que creo el primer crawler

# =====================================================================
# 2. INICIO DEL JOB (codigo estandar de Glue, no se toca)
# =====================================================================
args = getResolvedOptions(sys.argv, ["JOB_NAME"])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

# =====================================================================
# 3. LEER los datos crudos desde el Data Catalog
# =====================================================================
raw_dyf = glueContext.create_dynamic_frame.from_catalog(
    database=DATABASE, table_name=TABLE_RAW
)
df = raw_dyf.toDF()               # lo convertimos a DataFrame de Spark
filas_leidas = df.count()
print("Filas leidas:", filas_leidas)

# === INICIO TRANSFORMACION ===
# 3.1 Forzar el tipo de cada columna (asi no dependemos de lo que infiera el crawler)
df = (
    df.withColumn("person_age", F.col("person_age").cast("int"))
      .withColumn("person_income", F.col("person_income").cast("long"))
      .withColumn("person_emp_length", F.col("person_emp_length").cast("double"))
      .withColumn("loan_amnt", F.col("loan_amnt").cast("long"))
      .withColumn("loan_int_rate", F.col("loan_int_rate").cast("double"))
      .withColumn("loan_status", F.col("loan_status").cast("int"))
      .withColumn("loan_percent_income", F.col("loan_percent_income").cast("double"))
      .withColumn("cb_person_cred_hist_length", F.col("cb_person_cred_hist_length").cast("int"))
)

# 3.2 Texto limpio: sin espacios sobrantes y en MAYUSCULAS
for c in ["person_home_ownership", "loan_intent", "loan_grade", "cb_person_default_on_file"]:
    df = df.withColumn(c, F.upper(F.trim(F.col(c))))

# 3.3 Quitar filas duplicadas exactas
df = df.dropDuplicates()

# 3.4 Quitar errores evidentes de digitacion:
#     - edades mayores a 100 anos
#     - antiguedad laboral mayor a 60 anos (los nulos NO se eliminan)
df = df.filter(F.col("person_age") <= 100)
df = df.filter(F.col("person_emp_length").isNull() | (F.col("person_emp_length") <= 60))

# 3.5 Banderas para los datos faltantes (no inventamos valores, solo los marcamos)
df = (
    df.withColumn("int_rate_missing", F.when(F.col("loan_int_rate").isNull(), 1).otherwise(0))
      .withColumn("emp_length_missing", F.when(F.col("person_emp_length").isNull(), 1).otherwise(0))
)

# 3.6 Columnas derivadas para el dashboard
df = (
    df.withColumn("loan_id", F.monotonically_increasing_id())
      .withColumn(
          "loan_status_label",
          F.when(F.col("loan_status") == 1, "Default").otherwise("Pago"),
      )
      .withColumn(
          "risk_segment",
          F.when(F.col("loan_grade").isin("A", "B"), "Bajo")
           .when(F.col("loan_grade") == "C", "Medio")
           .otherwise("Alto"),
      )
      .withColumn(
          "income_bracket",
          F.when(F.col("person_income") < 30000, "1. Menos de 30K")
           .when(F.col("person_income") < 60000, "2. 30K a 60K")
           .when(F.col("person_income") < 100000, "3. 60K a 100K")
           .otherwise("4. Mas de 100K"),
      )
      .withColumn(
          "lti_bracket",
          F.when(F.col("loan_percent_income") < 0.10, "1. Menos de 10%")
           .when(F.col("loan_percent_income") < 0.20, "2. 10% a 20%")
           .when(F.col("loan_percent_income") < 0.30, "3. 20% a 30%")
           .otherwise("4. 30% o mas"),
      )
      .withColumn(
          "age_group",
          F.when(F.col("person_age") <= 25, "1. Hasta 25")
           .when(F.col("person_age") <= 35, "2. 26 a 35")
           .when(F.col("person_age") <= 50, "3. 36 a 50")
           .otherwise("4. Mas de 50"),
      )
)

# 3.7 Orden final de columnas
df_curated = df.select(
    "loan_id", "person_age", "age_group", "person_income", "income_bracket",
    "person_home_ownership", "person_emp_length", "emp_length_missing",
    "loan_intent", "loan_grade", "risk_segment", "loan_amnt",
    "loan_int_rate", "int_rate_missing", "loan_percent_income", "lti_bracket",
    "cb_person_default_on_file", "cb_person_cred_hist_length",
    "loan_status", "loan_status_label",
)
# === FIN TRANSFORMACION ===

# =====================================================================
# 4. ESCRIBIR el resultado en S3 como Parquet (un solo archivo)
# =====================================================================
output_path = "s3://" + BUCKET + "/curated/credit_risk_curated/"
df_curated.coalesce(1).write.mode("overwrite").parquet(output_path)
print("Filas escritas:", df_curated.count(), "en", output_path)

job.commit()
