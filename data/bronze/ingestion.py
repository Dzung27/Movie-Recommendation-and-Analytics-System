import requests
import time
import json
import csv
import os
from datetime import datetime

# --- CẤU HÌNH BRONZE LAYER ---
# API Config
API_URL = "http://www.omdbapi.com/"
API_KEY = "47a026fb"
DELAY = 0.5
RETRIES = 3

# Đường dẫn Input (Danh sách Title cần crawl)
SOURCE_CSV = r"C:\Users\Asus\Desktop\BigData\titles_only.csv"

# Đường dẫn Output (Bronze Layer Storage)
# Tự động tạo thư mục data/bronze nếu chưa có
BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))) 
# Hoặc hardcode đường dẫn nếu bạn chạy lẻ: 
# BASE_DIR = r"C:\Users\Asus\Desktop\Big Data Real"

BRONZE_DIR = os.path.join(BASE_DIR, "data", "bronze")
POSTERS_DIR = os.path.join(BRONZE_DIR, "posters")
OUTPUT_JSON = os.path.join(BRONZE_DIR, "movies_raw.json")

# Tạo thư mục nếu chưa tồn tại
os.makedirs(POSTERS_DIR, exist_ok=True)

def omdb_request(params):
    """Gửi request lên OMDB API"""
    params["apikey"] = API_KEY
    for _ in range(RETRIES):
        try:
            resp = requests.get(API_URL, params=params, timeout=15)
            if resp.status_code != 200:
                time.sleep(2)
                continue

            data = resp.json()
            if data.get("Response") == "False":
                return None
            return data
        except:
            time.sleep(2)
    return None

def download_poster(imdb_id, url, save_dir):
    """Tải poster và lưu vào thư mục Bronze/Posters"""
    if not url or url == "N/A":
        return None

    # Lưu ảnh với tên là ID phim để dễ map
    path = os.path.join(save_dir, f"{imdb_id}.jpg")

    try:
        resp = requests.get(url, timeout=15)
        if resp.status_code == 200:
            with open(path, "wb") as f:
                f.write(resp.content)
            # Trả về đường dẫn tương đối để lưu vào JSON
            return f"data/bronze/posters/{imdb_id}.jpg"
    except:
        pass
    return None

def pop_first_title(csv_file):
    """Lấy title đầu và xóa khỏi CSV (Queue processing)"""
    lines = []
    title = None

    try:
        with open(csv_file, encoding="utf-8") as f:
            reader = csv.reader(f)
            try:
                header = next(reader) # header: ["title"]
            except StopIteration:
                return None # File rỗng

            for row in reader:
                if row and row[0].strip():
                    if title is None:
                        title = row[0].strip()
                    else:
                        lines.append([row[0].strip()])
        
        # Ghi lại file CSV
        with open(csv_file, "w", encoding="utf-8", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(["title"])
            writer.writerows(lines)
            
    except FileNotFoundError:
        print(f"❌ Không tìm thấy file input: {csv_file}")
        return None

    return title

def run_bronze_ingestion():
    print(f"[BRONZE] Bắt đầu quy trình Ingestion...")
    print(f"Output JSON: {OUTPUT_JSON}")
    print(f"Output Posters: {POSTERS_DIR}")

    # Load dữ liệu cũ để append (nếu có)
    results = []
    if os.path.exists(OUTPUT_JSON):
        try:
            with open(OUTPUT_JSON, 'r', encoding='utf-8') as f:
                results = json.load(f)
        except:
            results = []

    count = 0
    while True:
        title = pop_first_title(SOURCE_CSV)

        if not title:
            print("[BRONZE] Hoàn tất! Không còn title nào trong CSV.")
            break

        print(f"\nProcessing: {title}")

        # 1. Search ID bằng Title
        search = omdb_request({"s": title, "type": "movie"})
        if not search or "Search" not in search:
            print(f"Không tìm thấy trên OMDB -> Skip")
            continue

        movie = search["Search"][0]
        imdb_id = movie["imdbID"]

        # 2. Lấy chi tiết (Full Metadata)
        detail = omdb_request({"i": imdb_id, "plot": "full"})
        if not detail:
            print(f"Lỗi lấy chi tiết -> Skip")
            continue

        # 3. Tải Poster (Raw Binary -> File)
        poster_path = download_poster(imdb_id, detail.get("Poster"), POSTERS_DIR)
        detail["PosterPath"] = poster_path
        
        # 4. Thêm Metadata của Bronze Layer
        # Quan trọng: Đánh dấu thời điểm thu thập dữ liệu
        detail["ingested_at"] = datetime.now().isoformat()
        detail["source_file"] = SOURCE_CSV

        results.append(detail)
        count += 1

        # 5. Lưu checkpoint (liên tục)
        with open(OUTPUT_JSON, "w", encoding="utf-8") as f:
            json.dump(results, f, ensure_ascii=False, indent=2)

        print(f"Saved: {detail.get('Title')} ({detail.get('Year')})")
        print(f"Removed from queue.")

        time.sleep(DELAY)

if __name__ == "__main__":
    run_bronze_ingestion()