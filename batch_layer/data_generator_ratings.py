import sys
import os
import pymongo
import random
import time
from datetime import datetime

# Thêm đường dẫn cha để import config
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from config import config

# --- CẤU HÌNH GIẢ LẬP ---
NUM_USERS = 80000            # Số lượng người dùng giả lập
MAX_RATINGS_PER_USER = 36   # Mỗi người chấm tối đa bao nhiêu phim
IMDB_SEED_USER_ID = 0       # User đặc biệt đại diện cho IMDB
IMDB_WEIGHT = 100           # 1 đánh giá của IMDB = 100 đánh giá thường (để neo điểm)

def generate_synthetic_data():
    print("--- [GENERATOR] BẮT ĐẦU TẠO DỮ LIỆU RATING ---")
    
    # 1. Kết nối DB và Lấy danh sách Movie ID + IMDB Rating
    try:
        client = pymongo.MongoClient(config.MONGO_URI)
        db = client[config.DB_NAME]
        # Chỉ lấy trường _id và imdb_rating
        movies = list(db[config.COL_MOVIES].find({}, {"_id": 1, "imdb_rating": 1}))
    except Exception as e:
        print(f"❌ Lỗi kết nối DB: {e}")
        return
    
    if not movies:
        print("❌ Lỗi: Không tìm thấy phim nào trong collection 'movies'. Hãy chạy Silver Layer trước!")
        return

    print(f"✅ Đã tải {len(movies)} phim từ Database.")
    print(f"⏳ Đang xử lý logic: Scale 0-10 và Seed IMDB Rating (Trọng số {IMDB_WEIGHT})...")

    all_ratings = []
    start_time = time.time()

    # --- BƯỚC A: TẠO SEED DATA TỪ IMDB (USER 0) ---
    # Mục đích: Đảm bảo phim nào cũng có ít nhất 1 rating chuẩn từ IMDB
    # Và rating này có trọng số cao (coi như 100 người đã vote điểm này)
    print("   -> Đang tạo Seed Data từ IMDB...")
    for movie in movies:
        imdb_score = movie.get('imdb_rating', 0.0)
        if imdb_score is None: imdb_score = 0.0
        
        # Lưu ý: Vì hệ thống recommendation thường không hỗ trợ "trọng số" trực tiếp cho từng row,
        # ta có thể hack bằng cách duplicate dòng này IMDB_WEIGHT lần (cách đơn giản nhất cho ALS học),
        # HOẶC chỉ add 1 dòng nhưng coi nó là "ý kiến chuyên gia".
        # Ở đây ta add 1 dòng đại diện cho IMDB User.
        
        doc = {
            "user_id": IMDB_SEED_USER_ID,
            "movie_id": movie['_id'],
            "rating": float(imdb_score), # Giữ nguyên thang 10
            "timestamp": int(time.time()),
            "is_seed": True # Đánh dấu đây là dữ liệu mồi
        }
        all_ratings.append(doc)

    # --- BƯỚC B: TẠO USER GIẢ LẬP (USER 1 -> 1000) ---
    print(f"   -> Đang giả lập hành vi cho {NUM_USERS} người dùng...")
    for user_id in range(1, NUM_USERS + 1):
        # Random số lượng phim user này đã xem
        num_reviews = random.randint(5, MAX_RATINGS_PER_USER)
        
        # Chọn ngẫu nhiên phim từ danh sách
        user_movies = random.sample(movies, min(num_reviews, len(movies)))
        
        for movie in user_movies:
            # Logic: User chấm xoay quanh điểm IMDB gốc
            base_score = movie.get('imdb_rating', 5.0)
            if base_score is None: base_score = 5.0
            
            # Tạo độ lệch ngẫu nhiên rộng hơn (-2.5 đến +2.5) cho thang 10
            simulated_rating = base_score + random.uniform(-2.5, 2.5)
            
            # Kẹp giá trị từ 0.0 đến 10.0
            final_rating = max(0.0, min(10.0, simulated_rating))
            final_rating = round(final_rating * 2) / 2 # Làm tròn 0.5 (vd: 7.5, 8.0)

            doc = {
                "user_id": user_id,
                "movie_id": movie['_id'],
                "rating": final_rating,
                "timestamp": int(time.time()) - random.randint(0, 365*24*3600)
            }
            all_ratings.append(doc)

    # 3. Ghi vào MongoDB
    if all_ratings:
        rating_col = db[config.COL_RATINGS]
        rating_col.delete_many({}) # Xóa cũ
        print("🗑️  Đã xóa dữ liệu rating cũ.")
        
        try:
            # Chia batch để insert nếu quá lớn
            batch_size = 5000
            for i in range(0, len(all_ratings), batch_size):
                batch = all_ratings[i:i + batch_size]
                rating_col.insert_many(batch)
                
            print(f"🚀 THÀNH CÔNG: Đã tạo {len(all_ratings)} lượt đánh giá (bao gồm IMDB Seed).")
            
            # Tạo Index
            rating_col.create_index("user_id")
            rating_col.create_index("movie_id")
            
        except Exception as e:
            print(f"❌ Lỗi ghi dữ liệu: {e}")
            
    print(f"⏱️ Hoàn thành trong {time.time() - start_time:.2f} giây.")
    client.close()

if __name__ == "__main__":
    generate_synthetic_data()