import sys
import os
import pymongo
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, avg, count, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, TimestampType

# Import config & Config cha
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '../..')))
from config import config as main_config # Config của project (Java Opts)
from speed_layer.config import kafka_config

# --- HÀM GHI MONGODB ---
def write_to_mongo(batch_df, batch_id):
    if batch_df.isEmpty(): return
    print(f"⚡ Processing Batch: {batch_id}")
    
    # Convert sang Pandas để ghi (Cách an toàn nhất trên Windows Local)
    pdf = batch_df.toPandas()
    
    try:
        client = pymongo.MongoClient(kafka_config.MONGO_URI)
        db = client[kafka_config.DB_NAME]
        col_realtime = db[kafka_config.COL_REALTIME]
        
        for index, row in pdf.iterrows():
            # Upsert vào MongoDB
            col_realtime.update_one(
                {"movie_id": row['movie_id']},
                {
                    "$set": {
                        "avg_rating": row['avg_rating'],
                        "vote_count": row['vote_count'],
                        "last_updated": datetime.now()
                    }
                },
                upsert=True
            )
        client.close()
    except Exception as e:
        print(f"❌ Mongo Error: {e}")

# --- MAIN JOB ---
def run_streaming_job():
    # 1. Khởi tạo Spark với Kafka Package
    # QUAN TRỌNG: Thêm package org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0
    # (Bạn cần chỉnh version 3.x.x khớp với version Spark bạn cài, ở đây ví dụ 3.5.0)
    spark_version = "3.5.0" # Hoặc 3.4.1 tùy máy bạn
    scala_version = "2.12"
    kafka_package = f"org.apache.spark:spark-sql-kafka-0-10_{scala_version}:{spark_version}"

    os.environ['PYSPARK_SUBMIT_ARGS'] = f'--packages {kafka_package} --driver-java-options "{main_config.JAVA_OPTS}" pyspark-shell'

    spark = SparkSession.builder \
        .appName("SpeedLayer_Kafka_Spark") \
        .config("spark.driver.extraJavaOptions", main_config.JAVA_OPTS) \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")

    # 2. Đọc từ Kafka (ReadStream)
    print("🎧 Listening to Kafka Topic: ", kafka_config.TOPIC_RATINGS)
    
    df_raw = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_config.KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", kafka_config.TOPIC_RATINGS) \
        .option("startingOffsets", "latest") \
        .load()

    # 3. Parse JSON & Windowing
    # Chuyển binary value thành JSON
    schema = StructType([
        StructField("user_id", IntegerType()),
        StructField("movie_id", StringType()),
        StructField("rating", DoubleType()),
        StructField("timestamp", DoubleType()) # Unix timestamp
    ])

    df_parsed = df_raw.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")
    
    # Chuyển timestamp số sang dạng TimeStampType để dùng Window
    df_clean = df_parsed.withColumn("event_time", col("timestamp").cast("timestamp"))

    # 4. Aggregation Logic (Chuẩn Pro)
    # Tính toán trong cửa sổ 5 phút (Tumbling Window) hoặc Global
    # Ở đây ta tính Global State cập nhật liên tục (Update Mode) cho Web App dễ hiển thị
    
    analysis = df_clean.groupBy("movie_id") \
        .agg(
            avg("rating").alias("avg_rating"),
            count("rating").alias("vote_count")
        )

    # 5. Ghi Output (Sink to MongoDB)
    query = analysis.writeStream \
        .outputMode("update") \
        .foreachBatch(write_to_mongo) \
        .option("checkpointLocation", "speed_layer/checkpoints") \
        .start()

    query.awaitTermination()

if __name__ == "__main__":
    from datetime import datetime
    run_streaming_job()