# Cấu hình Kafka chuẩn
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_RATINGS = "movie.ratings"  # Tên topic chuẩn như tài liệu tham khảo

# Cấu hình MongoDB (để lưu kết quả)
MONGO_URI = "mongodb://admin:himeko@localhost:27018/"
DB_NAME = "movie_system"
COL_REALTIME = "realtime_stats"