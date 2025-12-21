# -*- coding: utf-8 -*-
import sys
import os
import json
import pymongo
from kafka import KafkaConsumer
from datetime import datetime

# --- CONFIG ---
try:
    sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '../..')))
    from config import config
    MONGO_URI = config.MONGO_URI
    DB_NAME = config.DB_NAME
except:
    MONGO_URI = "mongodb://admin:himeko@localhost:27018/"
    DB_NAME = "movie_system"

KAFKA_TOPIC = "movie.ratings"
KAFKA_SERVER = "localhost:9092"
COL_REALTIME = "realtime_stats"

def run_streaming():
    print(f"🚀 STARTING SPEED LAYER (Python Native Consumer)...")
    print(f"🎧 Listening to Kafka Topic: {KAFKA_TOPIC}")

    # 1. Connect to MongoDB
    try:
        client = pymongo.MongoClient(MONGO_URI)
        db = client[DB_NAME]
        col_realtime = db[COL_REALTIME]
        print("✅ Connected to MongoDB.")
    except Exception as e:
        print(f"❌ MongoDB Connection Failed: {e}")
        return

    # 2. Connect to Kafka
    try:
        consumer = KafkaConsumer(
            KAFKA_TOPIC,
            bootstrap_servers=[KAFKA_SERVER],
            auto_offset_reset='latest',
            enable_auto_commit=True,
            group_id='speed-layer-group',
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        print("✅ Connected to Kafka.")
    except Exception as e:
        print(f"❌ Kafka Connection Failed: {e}")
        print("💡 Hint: Is Docker running? (docker-compose up -d)")
        return

    print("⚡ Waiting for data...")

    # 3. Process Messages
    for message in consumer:
        event = message.value
        movie_id = event.get('movie_id')
        rating = event.get('rating')
        action = event.get('action') # Lấy thêm action "view"
        
        if not movie_id: continue

        try:
            # Lấy trạng thái hiện tại
            current_stat = col_realtime.find_one({"movie_id": movie_id})
            
            if current_stat:
                old_count = current_stat.get('vote_count', 0)
                old_avg = current_stat.get('avg_rating', 0.0)
            else:
                old_count = 0
                old_avg = 0.0

            # LOGIC CẬP NHẬT
            if rating is not None:
                # Trường hợp 1: Có Rating (Đánh giá sao)
                new_count = old_count + 1
                new_rating = float(rating)
                if old_count > 0:
                    new_avg = ((old_avg * old_count) + new_rating) / new_count
                else:
                    new_avg = new_rating
            else:
                # Trường hợp 2: Chỉ Click xem (View only)
                # Chỉ tăng Count, giữ nguyên Avg Rating
                new_count = old_count + 1
                new_avg = old_avg

            # Ghi vào DB
            col_realtime.update_one(
                {"movie_id": movie_id},
                {
                    "$set": {
                        "avg_rating": new_avg,
                        "vote_count": new_count, # Tăng view lên
                        "last_updated": datetime.now()
                    }
                },
                upsert=True
            )
            
            print(f"⚡ Updated {movie_id}: View {new_count} | Rating {new_avg:.1f}")

        except Exception as e:
            print(f"❌ Error: {e}")

if __name__ == "__main__":
    run_streaming()