import sys
import os
import pymongo
from pyspark.sql import SparkSession
from pyspark.ml.recommendation import ALS
from pyspark.ml.feature import StringIndexer, IndexToString
from pyspark.sql.functions import col, explode, collect_list, struct

# Thêm đường dẫn cha để import config
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from config import config

def get_spark_session():
    """Khởi tạo Spark với cấu hình fix lỗi Java"""
    os.environ['PYSPARK_SUBMIT_ARGS'] = f'--driver-java-options "{config.JAVA_OPTS}" pyspark-shell'
    return SparkSession.builder \
        .appName("Gold_Layer_AI") \
        .config("spark.driver.extraJavaOptions", config.JAVA_OPTS) \
        .config("spark.executor.memory", "2g") \
        .getOrCreate()

def run_gold_job(spark=None):
    print("--- [GOLD] BẮT ĐẦU HUẤN LUYỆN MÔ HÌNH AI ---")
    
    if not spark:
        spark = get_spark_session()

    # 1. Đọc dữ liệu Ratings từ MongoDB (Bronze/Silver -> Gold Input)
    # Lưu ý: Trong thực tế Big Data, ta đọc từ Parquet. 
    # Nhưng ở đây để tiện đồng bộ, ta đọc từ MongoDB 'ratings' (do bạn đã tạo giả lập vào đó)
    try:
        client = pymongo.MongoClient(config.MONGO_URI)
        db = client[config.DB_NAME]
        ratings_cursor = db[config.COL_RATINGS].find({}, {"_id": 0})
        ratings_list = list(ratings_cursor)
        client.close()
    except Exception as e:
        print(f"❌ [GOLD] Lỗi kết nối MongoDB: {e}")
        return None

    if not ratings_list:
        print("❌ [GOLD] Không tìm thấy dữ liệu ratings. Hãy chạy generate_ratings.py trước.")
        return None

    # Chuyển sang Spark DataFrame
    df_ratings = spark.createDataFrame(ratings_list)
    print(f"✅ [GOLD] Đã tải {df_ratings.count()} lượt đánh giá vào Spark.")

    # 2. Xử lý dữ liệu (Feature Engineering)
    # Chuyển đổi Movie ID (String) -> Int cho thuật toán ALS
    indexer = StringIndexer(inputCol="movie_id", outputCol="movie_id_int")
    indexer_model = indexer.fit(df_ratings)
    df_transformed = indexer_model.transform(df_ratings)

    # 3. Huấn luyện (Training)
    print("🧠 [GOLD] Đang chạy thuật toán ALS...")
    als = ALS(
        maxIter=5, 
        regParam=0.1, 
        userCol="user_id", 
        itemCol="movie_id_int", 
        ratingCol="rating",
        coldStartStrategy="drop",
        nonnegative=True
    )
    model = als.fit(df_transformed)

    # 4. Dự đoán (Inference)
    print("🔮 [GOLD] Đang tạo danh sách gợi ý cho tất cả User...")
    user_recs = model.recommendForAllUsers(10)

    # 5. Hậu xử lý (Post-processing)
    # Convert ngược ID số về chuỗi "tt..." để lưu trữ
    recs_exploded = user_recs.select(col("user_id"), explode("recommendations").alias("rec"))
    
    recs_flattened = recs_exploded.select(
        col("user_id"),
        col("rec.movie_id_int").alias("movie_id_int"), 
        col("rec.rating").alias("predicted_rating")
    )
    
    converter = IndexToString(inputCol="movie_id_int", outputCol="movie_id", labels=indexer_model.labels)
    recs_with_ids = converter.transform(recs_flattened)
    
    # Gom nhóm lại thành cấu trúc cuối cùng
    final_df = recs_with_ids.groupBy("user_id").agg(
        collect_list(struct(col("movie_id"), col("predicted_rating"))).alias("recommendations")
    )
    
    print("✅ [GOLD] Hoàn tất tính toán AI.")
    return final_df

if __name__ == "__main__":
    run_gold_job()