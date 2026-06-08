# Project Customer Churn

Short overview
- This repo runs a local big-data stack (HDFS, Hive metastore, Trino, Spark, Kafka, Grafana, Airflow, ...) via Docker Compose and provides a Jupyter notebook for a Customer Churn ML workflow.

Prerequisites
- Windows machine
- Docker Desktop (with Docker Compose)

Quick start (Windows PowerShell)
1. Open PowerShell and go to the docker folder:
    ```
    cd E:\20252\GR1\project_customer_churn\docker
    ```

2. Start all services:
    ```
    docker-compose up -d
    ```

3. Check containers:
    ```
    docker-compose ps
    docker ps
    ```
4. Trigger DAG on Airflow webserver: http://localhost:8088

5. RUN docker exec spark-master /opt/spark/bin/spark-submit /app/Pyspark/spark_streaming.py 


Useful ports (exposed by compose)
- Namenode web UI: http://localhost:9870  
- HDFS filesystem: hdfs://localhost:9000  
- Datanode web UI: http://localhost:9864  
- Iceberg REST: http://localhost:8181  
- Trino coordinator: http://localhost:8090  
- Kafka broker: localhost:9092 (and 29092 internal)  
- AKHQ UI: http://localhost:8085  
- Spark master UI: http://localhost:8080  
- Spark worker UI: http://localhost:8081  
- Grafana: http://localhost:3000 (user/password from docker-compose)  
- Airflow webserver: http://localhost:8088

Stop / restart / rebuild
- Stop everything:
  ```
  docker-compose down
  ```
- Remove volumes and reset state (WARNING: deletes metastore & other volumes):
  ```
  docker-compose down -v
  ```
- Rebuild a specific service (example spark-master):
  ```
  docker-compose build spark-master
  docker-compose up -d spark-master
  ```

Troubleshooting (Hive Metastore common issue)
- If metastore shows: `MetaException: Version information not found in metastore.` the DB schema was not initialized or the volume is corrupted.
  - Inspect logs:
    ```
    docker logs --tail 200 hive-metastore
    docker-compose logs -f hive-metastore
    ```
  - Quick fix (loses metastore metadata):
    ```
    docker-compose down -v
    docker-compose up -d
    ```

What to check if services fail to start
- Ensure Docker Desktop has enough resources (RAM/CPU).
- Inspect container logs for Exceptions and share the error lines when asking for help.
