import os
import sys

os.environ["JAVA_HOME"] = "/usr/lib/jvm/java-17-openjdk-amd64"
os.environ["PYSPARK_PYTHON"] = "python3"
os.environ["PYSPARK_DRIVER_PYTHON"] = "python3"
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
if "SPARK_HOME" in os.environ:
    del os.environ["SPARK_HOME"]

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, DoubleType
from pyspark.sql.functions import from_json, col, current_timestamp
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import LogisticRegressionModel

spark = SparkSession.builder \
    .appName("LiveHealthMonitoring") \
    .master("local[*]") \
    .config("spark.driver.bindAddress", "127.0.0.1") \
    .config("spark.driver.extraJavaOptions", "-Djava.net.preferIPv4Stack=true") \
    .config("spark.executor.extraJavaOptions", "-Djava.net.preferIPv4Stack=true") \
    .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.2,org.postgresql:postgresql:42.6.0") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

current_dir = os.path.dirname(os.path.abspath(__file__))
trained_model = LogisticRegressionModel.load(os.path.join(current_dir, "models", "health_monitoring_model"))

schema = StructType([
    StructField("heart_rate_bpm", DoubleType(), True),
    StructField("saturasi_oksigen", DoubleType(), True),
    StructField("gejala_pusing", DoubleType(), True)
])

raw_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "vitals_topic") \
    .option("startingOffsets", "latest") \
    .load()

json_df = raw_df.selectExpr("CAST(value AS STRING)")
streaming_df = json_df.withColumn("data", from_json(col("value"), schema)).select("data.*")

assembler = VectorAssembler(
    inputCols=["heart_rate_bpm", "saturasi_oksigen", "gejala_pusing"],
    outputCol="features"
)
featurized_stream = assembler.transform(streaming_df)

prediction_df = trained_model.transform(featurized_stream)
result_df = prediction_df.select("heart_rate_bpm", "saturasi_oksigen", "gejala_pusing", "prediction")

result_with_time_df = result_df.withColumn("timestamp", current_timestamp())

def write_to_postgres(batch_df, batch_id):
    batch_df.write \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://aws-0-ap-southeast-1.pooler.supabase.com:5432/postgres") \
        .option("dbtable", "vitals") \
        .option("user", "postgres.kyfdbcwxwwlneyxaklyg") \
        .option("password", "#SmartHelathMonitoring01") \
        .option("driver", "org.postgresql.Driver") \
        .mode("append") \
        .save()

checkpoint_dir = os.path.join(current_dir, "checkpoint")
os.makedirs(checkpoint_dir, exist_ok=True)

query = result_with_time_df.writeStream \
    .foreachBatch(write_to_postgres) \
    .option("checkpointLocation", checkpoint_dir) \
    .start()

query.awaitTermination()