# -*- coding: utf-8 -*-
import sys
import os
import json
import pymongo
import re
from datetime import datetime

# Thêm đường dẫn cha để import config
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from config import config

# --- CẤU HÌNH SERVER ẢNH LOCAL ---
# URL này trỏ về máy tính của bạn khi chạy "python -m http.server 8000"
IMAGE_SERVER_URL = "http://localhost:8000"

def run_silver_job():
    print("==================================================")
    print("--- [SILVER] BẮT ĐẦU QUY TRÌNH TRANSFORMATION ---")
    print("==================================================")
    
    # 1. Đọc dữ liệu thô (Bronze Layer - JSON)
    print(f"📂 Đang đọc file thô: {config.RAW_DATA_PATH}")
    try:
        with open(config.RAW_DATA_PATH, 'r', encoding='utf-8') as f:
            raw_data = json.load(f)
            print(f"✅ Đã tải {len(raw_data)} bản ghi thô.")
    except FileNotFoundError:
        print(f"❌ Lỗi: Không tìm thấy file tại '{config.RAW_DATA_PATH}'")
        return
    except Exception as e:
        print(f"❌ Lỗi đọc file JSON: {e}")
        return

    # 2. Xử lý & Làm sạch (Cleaning Logic)
    print("⏳ Đang làm sạch, chuẩn hóa và xử lý ảnh...")
    
    unique_movies = {}
    valid_count = 0
    skipped_count = 0

    for item in raw_data:
        # Lọc rác: Bỏ qua nếu thiếu ID hoặc Tên phim
        imdb_id = item.get('imdbID')
        title = item.get('Title')
        
        if not imdb_id or not title:
            skipped_count += 1
            continue

        # --- A. XỬ LÝ POSTER (FORCE LOCALHOST) ---
        # Mục tiêu: Biến mọi đường dẫn thành http://localhost:8000/data/bronze/posters/tt...jpg
        
        poster_path = item.get('PosterPath')
        relative_path = ""
        
        if poster_path and poster_path != "N/A":
            # Chuẩn hóa dấu gạch chéo (Windows \ -> Web /)
            clean_path = poster_path.replace('\\', '/')
            
            # Lấy tên file cuối cùng (ví dụ: tt123456.jpg)
            # Logic này an toàn dù đường dẫn gốc là tuyệt đối hay tương đối
            file_name = os.path.basename(clean_path)
            
            # Tạo đường dẫn chuẩn theo cấu trúc thư mục mới
            # data/bronze/posters/tt123456.jpg
            relative_path = f"data/bronze/posters/{file_name}"
        else:
            # Fallback: Nếu không có path, tự đoán tên file theo ID
            relative_path = f"data/bronze/posters/{imdb_id}.jpg"

        # Ghép thành URL hoàn chỉnh
        final_poster_url = f"{IMAGE_SERVER_URL}/{relative_path}"

        # --- B. XỬ LÝ DỮ LIỆU SỐ & MẢNG ---
        
        # 1. Genre: "Action, Drama" -> ["Action", "Drama"]
        raw_genre = item.get('Genre', '')
        genres = [g.strip() for g in raw_genre.split(',')] if raw_genre and raw_genre != 'N/A' else []
        
        # 2. Rating: "5.9" -> 5.9 (Float)
        try:
            rating_str = str(item.get('imdbRating', 0))
            rating = float(rating_str) if rating_str != 'N/A' else 0.0
        except:
            rating = 0.0

        # 3. Year: "2014–" -> 2014 (Int)
        try:
            year_str = str(item.get('Year', '0'))
            year = int(year_str[:4]) # Lấy 4 ký tự đầu
        except:
            year = 0
            
        # 4. Runtime: "94 min" -> 94 (Int)
        try:
            runtime_str = str(item.get('Runtime', '0'))
            runtime_match = re.search(r'\d+', runtime_str)
            runtime = int(runtime_match.group()) if runtime_match else 0
        except:
            runtime = 0

        # --- C. TẠO DOCUMENT CHUẨN ---
        doc = {
            "_id": imdb_id,          # Khóa chính
            "title": title,
            "year": year,
            "genres": genres,
            "director": item.get('Director', 'N/A'),
            "actors": item.get('Actors', 'N/A'),
            "plot": item.get('Plot', ''),
            "poster": final_poster_url,  # URL ảnh Localhost
            "imdb_rating": rating,
            "imdb_votes": item.get('imdbVotes', '0'),
            "runtime_min": runtime,
            "rated": item.get('Rated', 'N/A'),
            "awards": item.get('Awards', 'N/A'),
            "updated_at": datetime.now()
        }
        
        # Lưu vào dict để khử trùng lặp (ID trùng sẽ bị ghi đè bởi bản mới nhất)
        unique_movies[imdb_id] = doc
        valid_count += 1

    cleaned_docs = list(unique_movies.values())
    print(f"ℹ️  Thống kê xử lý:")
    print(f"   - Tổng bản ghi hợp lệ: {valid_count}")
    print(f"   - Bản ghi bị bỏ qua (lỗi): {skipped_count}")
    print(f"   - Số phim duy nhất sau khử trùng: {len(cleaned_docs)}")

    # 3. Ghi vào MongoDB (Load to Silver Layer)
    if cleaned_docs:
        print("💾 Đang ghi dữ liệu sạch vào MongoDB...")
        try:
            client = pymongo.MongoClient(config.MONGO_URI)
            db = client[config.DB_NAME]
            col = db[config.COL_MOVIES]
            
            # Chiến lược: Full Refresh (Xóa cũ ghi mới)
            col.delete_many({}) 
            print("   🗑️  Đã xóa dữ liệu cũ.")
            
            # Bulk Insert
            col.insert_many(cleaned_docs, ordered=False)
            print(f"   🚀 THÀNH CÔNG: Đã nạp {len(cleaned_docs)} phim vào collection '{config.COL_MOVIES}'.")
            
            # Tạo Index
            col.create_index([("title", pymongo.TEXT)])
            print("   🔍 Đã tạo Text Index cho tiêu đề.")
            
            # Kiểm tra mẫu
            print(f"   ℹ️  Ví dụ URL ảnh: {cleaned_docs[0]['poster']}")
            
            client.close()
        except Exception as e:
            print(f"❌ Lỗi ghi Database: {e}")
    else:
        print("⚠️ Không có dữ liệu sạch để import.")

if __name__ == "__main__":
    run_silver_job()