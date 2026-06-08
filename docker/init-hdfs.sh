#!/bin/bash

until hdfs dfs -ls /; do
    echo "Waiting for HDFS..."
    sleep 5
done

echo "Creating warehouse..."

hdfs dfs -mkdir -p /user/hive/warehouse
hdfs dfs -chmod 777 /user/hive/warehouse

hdfs dfs -mkdir -p /user/hive/warehouse/cp_sql
hdfs dfs -mkdir -p /user/hive/warehouse/cp_iceberg

echo "Done!"