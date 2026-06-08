# -*- coding: utf-8 -*-
import os
import logging
from pyspark.sql import SparkSession
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.classification import LogisticRegression
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

spark = SparkSession.builder \
    .appName("TrainCustomerChurnLogisticRegression") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
logging.info("=====> KHOI TAO SPARK SESSION THANH CONG <=====")

TRAIN_DATASET_PATH = "data\customer_churn_dataset-training-master.csv"
TEST_DATASET_PATH = "data\customer_churn_dataset-testing-master.csv"
MODEL_EXPORT_PATH = "E:/20252/GR1/project_customer_churn/hihi"

if not os.path.exists(TRAIN_DATASET_PATH) or not os.path.exists(TEST_DATASET_PATH):
    logging.error("Khong tim thay file train hoac test trong thu muc data. Vui long kiem tra lai!")
    exit(1)

logging.info("Dang doc du lieu va lam sach tu 2 tap Train va Test...")
train_df_raw = spark.read.csv(TRAIN_DATASET_PATH, header=True, inferSchema=True)
test_df_raw = spark.read.csv(TEST_DATASET_PATH, header=True, inferSchema=True)

train_df = train_df_raw.dropna()
test_df = test_df_raw.dropna()

logging.info(f"Tap Huan luyen (Train) - Ban dau: {train_df_raw.count()} -> Sau khi sach Null: {train_df.count()}")
logging.info(f"Tap Kiem thu (Test)   - Ban dau: {test_df_raw.count()} -> Sau khi sach Null: {test_df.count()}")

exclude_cols = ["CustomerID", "Churn"] 
feature_cols = [c for c in train_df.columns if c not in exclude_cols]


logging.info("Dang thiet lappp cac cong doan tien xu ly (Pipeline Stages)...")
stages = []

categorical_cols = ["Gender", "Subscription Type", "Contract Length"]

indexer_gender = StringIndexer(inputCol="Gender", outputCol="Gender_Indexed", handleInvalid="keep")
indexer_gender._resetUid("0_StringIndexer")
stages.append(indexer_gender)

indexer_sub = StringIndexer(inputCol="Subscription Type", outputCol="Subscription Type_Indexed", handleInvalid="keep")
indexer_sub._resetUid("1_StringIndexer")
stages.append(indexer_sub)

indexer_contract = StringIndexer(inputCol="Contract Length", outputCol="Contract Length_Indexed", handleInvalid="keep")
indexer_contract._resetUid("2_StringIndexer")
stages.append(indexer_contract)

numerical_cols = [c for c in feature_cols if c not in categorical_cols]
indexed_categorical_cols = [f"{c}_Indexed" for c in categorical_cols]
all_features_ready = numerical_cols + indexed_categorical_cols

assembler = VectorAssembler(inputCols=all_features_ready, outputCol="features", handleInvalid="skip")
assembler._resetUid("3_VectorAssembler")
stages.append(assembler)

logging.info("Dang cau hinh thuat toan Logistic Regression...")
lr = LogisticRegression(featuresCol="features", labelCol="Churn", maxIter=20, regParam=0.1, elasticNetParam=0.8)
lr._resetUid("4_LogisticRegression")
stages.append(lr)

pipeline = Pipeline(stages=stages)

logging.info(">>>>>> DANG TIEN HANH HUAN LUYEN MO HINH (PROCESS FIT)... <<<<<<")
pipeline_model = pipeline.fit(train_df)
logging.info(">>>>>> HUAN LUYEN HOAN TAT! <<<<<<")

logging.info("Dang danh gia mo hinh tren tap kiem thu doc lap...")
predictions = pipeline_model.transform(test_df)

# Đánh giá chỉ số AUC (Area Under ROC)
evaluator_auc = BinaryClassificationEvaluator(rawPredictionCol="rawPrediction", labelCol="Churn", metricName="areaUnderROC")
auc = evaluator_auc.evaluate(predictions)

# Đánh giá chỉ số Accuracy (Độ chính xác phân lớp)
evaluator_acc = MulticlassClassificationEvaluator(predictionCol="prediction", labelCol="Churn", metricName="accuracy")
accuracy = evaluator_acc.evaluate(predictions)

logging.info(f"====== KET QUA KIEM THU MO HINH CHINH CHU ======")
logging.info(f"-> Accuracy (Do chinh xac tong quan): {accuracy * 100:.2f}%")
logging.info(f"-> Area Under ROC (AUC): {auc:.4f}")

logging.info(f"Dang dong goi va xuat thu muc mo hinh tai: {MODEL_EXPORT_PATH}")
pipeline_model.write().overwrite().save(MODEL_EXPORT_PATH)


# Giải phóng tài nguyên Spark
spark.stop()