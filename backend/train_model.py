import os
import sys

os.environ["JAVA_HOME"] = "/usr/lib/jvm/java-17-openjdk-amd64"
os.environ["PYSPARK_PYTHON"] = "python3"
os.environ["PYSPARK_DRIVER_PYTHON"] = "python3"
if "SPARK_HOME" in os.environ:
    del os.environ["SPARK_HOME"]

from pyspark.sql import SparkSession
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import LogisticRegression

spark = SparkSession.builder \
    .appName("TrainHealthModel") \
    .master("local[*]") \
    .config("spark.driver.bindAddress", "127.0.0.1") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

data_historis = [
    (75.0, 98.0, 0.0, 0),    
    (82.0, 97.0, 0.0, 0),    
    (60.0, 99.0, 0.0, 0),   
    (145.0, 91.0, 1.0, 1),   
    (40.0, 88.0, 1.0, 1),    
    (150.0, 95.0, 0.0, 1)   
]

columns = ["heart_rate_bpm", "saturasi_oksigen", "gejala_pusing", "label"]
df_train = spark.createDataFrame(data_historis, columns)

print("Data Historis Medis Latihan:")
df_train.show()


fitur_cols = ["heart_rate_bpm", "saturasi_oksigen", "gejala_pusing"]
assembler = VectorAssembler(inputCols=fitur_cols, outputCol="features")
df_final = assembler.transform(df_train)

lr = LogisticRegression(featuresCol="features", labelCol="label")
model_terlatih = lr.fit(df_final)


output_model_path = "./models/health_monitoring_model"
model_terlatih.write().overwrite().save(output_model_path)

print(f"\n Training Done!")
spark.stop()