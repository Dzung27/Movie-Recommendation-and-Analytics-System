import os

# --- 1. CẤU HÌNH ĐƯỜNG DẪN DỰ ÁN ---
# Lấy đường dẫn thư mục gốc của dự án (thư mục cha của thư mục config)
# Ví dụ: C:\Users\Asus\Desktop\Final
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# Đường dẫn đến file dữ liệu thô (Bronze Layer)
# File này nằm trong: data/bronze/movies_verified.json
RAW_DATA_PATH = os.path.join(BASE_DIR, "data", "bronze", "movies_verified.json")

# Đường dẫn thư mục Poster (dùng cho logic xử lý ảnh)
POSTERS_DIR_REL = "data/bronze/posters" 

# --- 2. CẤU HÌNH MONGODB ---
MONGO_URI = "mongodb://admin:himeko@localhost:27018/"
DB_NAME = "movie_system"
COL_MOVIES = "movies"           # Metadata phim
COL_RATINGS = "ratings"         # Rating người dùng
COL_RECS = "recommendations"    # Kết quả gợi ý AI

# --- 3. CẤU HÌNH SPARK & JAVA ---
# Các tham số JVM để chạy Spark trên Java 17+
JAVA_OPTS = "--add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/sun.nio.cs=ALL-UNNAMED --add-opens=java.base/sun.security.action=ALL-UNNAMED --add-opens=java.base/sun.util.calendar=ALL-UNNAMED --add-opens=java.security.jgss/sun.security.jgss.krb5=ALL-UNNAMED"