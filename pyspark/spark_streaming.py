# -*- coding: utf-8 -*-
import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
from pyspark.ml import PipelineModel

# Cấu hình logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# Khởi tạo Spark Session
spark = (
    SparkSession.builder

    .master("spark://spark-master:7077")

    .appName("CustomerChurnStreaming")

    .config(
        "spark.sql.catalog.iceberg",
        "org.apache.iceberg.spark.SparkCatalog"
    )

    .config(
        "spark.sql.catalog.iceberg.catalog-impl",
        "org.apache.iceberg.rest.RESTCatalog"
    )

    .config(
        "spark.sql.catalog.iceberg.uri",
        "http://iceberg-rest:8181"
    )

    .config(
        "spark.sql.catalog.iceberg.warehouse",
        "hdfs://namenode:9000/user/hive/warehouse"
    )

    .config(
        "spark.sql.catalog.iceberg.io-impl",
        "org.apache.iceberg.hadoop.HadoopFileIO"
    )

    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Schema đồng bộ với JSON (loại bỏ khoảng trắng để tránh lỗi SQL)
kafka_schema = StructType([
    StructField("CustomerID", StringType(), True),
    StructField("Age", StringType(), True),
    StructField("Gender", StringType(), True),
    StructField("Tenure", StringType(), True),
    StructField("Usage_Frequency", StringType(), True),
    StructField("Support_Calls", StringType(), True),
    StructField("Payment_Delay", StringType(), True),
    StructField("Subscription_Type", StringType(), True),
    StructField("Contract_Length", StringType(), True),
    StructField("Total_Spend", StringType(), True),
    StructField("Last_Interaction", StringType(), True)
])

# 1. Đọc stream từ Kafka
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "customer-churn-data") \
    .option("startingOffsets", "earliest") \
    .load()

raw_json_df = kafka_df.selectExpr("CAST(value AS STRING) as json_payload") \
    .select(from_json(col("json_payload"), kafka_schema).alias("data")) \
    .select("data.*")

# Cast kiểu dữ liệu
features_df = raw_json_df.select(
    col("CustomerID"),
    col("Age").cast(IntegerType()),
    col("Gender"),
    col("Tenure").cast(IntegerType()),
    col("Usage_Frequency").cast(IntegerType()),
    col("Support_Calls").cast(IntegerType()),
    col("Payment_Delay").cast(IntegerType()),
    col("Subscription_Type"),
    col("Contract_Length"),
    col("Total_Spend").cast(DoubleType()),
    col("Last_Interaction").cast(IntegerType())
)

# Load Model (đảm bảo path này có tồn tại trong container)
churn_model = PipelineModel.load("/app/Classification_Model")

# 2. Ghi vào SQL Server
def write_to_sql_server(batch_df, batch_id):
    if batch_df.isEmpty(): return
    model_df = batch_df \
        .withColumnRenamed("Usage_Frequency",  "Usage Frequency") \
        .withColumnRenamed("Support_Calls",    "Support Calls") \
        .withColumnRenamed("Payment_Delay",    "Payment Delay") \
        .withColumnRenamed("Subscription_Type","Subscription Type") \
        .withColumnRenamed("Contract_Length",  "Contract Length") \
        .withColumnRenamed("Total_Spend",      "Total Spend") \
        .withColumnRenamed("Last_Interaction", "Last Interaction")
    predictions = churn_model.transform(model_df)
    final_df = predictions.select(
            col("CustomerID"),
            col("Age"),
            col("Gender"),
            col("Tenure"),
            col("Usage Frequency").alias("Usage_Frequency"),
            col("Support Calls").alias("Support_Calls"),
            col("Payment Delay").alias("Payment_Delay"),
            col("Subscription Type").alias("Subscription_Type"),
            col("Contract Length").alias("Contract_Length"),
            col("Total Spend").alias("Total_Spend"),
            col("Last Interaction").alias("Last_Interaction"),
            col("prediction").cast(IntegerType()).alias("Prediction_Churn")
        )
    final_df.write \
        .format("jdbc") \
        .option("url", "jdbc:sqlserver://host.docker.internal:1433;databaseName=ChurnDB;encrypt=false;") \
        .option("dbtable", "customer_predictions") \
        .option("user", "sa") \
        .option("password", "sa123456") \
        .option("driver", "com.microsoft.sqlserver.jdbc.SQLServerDriver")\
        .mode("append") \
        .save()

query_sql = features_df.writeStream \
    .foreachBatch(write_to_sql_server) \
    .option("checkpointLocation", "hdfs://namenode:9000/user/hive/warehouse/cp_sql") \
    .start()

query_iceberg = features_df.writeStream \
    .format("iceberg") \
    .outputMode("append") \
    .option("checkpointLocation", "hdfs://namenode:9000/user/hive/warehouse/cp_iceberg") \
    .toTable("iceberg.default.churn_raw_data")

try:
    spark.streams.awaitAnyTermination()
except Exception as e:
    logging.error(f"Stream terminated: {e}")
    spark.streams.resetTerminated()