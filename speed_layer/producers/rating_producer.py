import time
import json
import random
import sys
import os
from kafka import KafkaProducer

# Import config
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '../..')))
from speed_layer.config import kafka_config

def json_serializer(data):
    return json.dumps(data).encode("utf-8")

def run_producer():
    print(f"--- 🚀 KAFKA PRODUCER: {kafka_config.TOPIC_RATINGS} ---")
    
    # Kết nối Kafka
    try:
        producer = KafkaProducer(
            bootstrap_servers=[kafka_config.KAFKA_BOOTSTRAP_SERVERS],
            value_serializer=json_serializer
        )
    except Exception as e:
        print(f"❌ Không thể kết nối Kafka: {e}")
        print("💡 Gợi ý: Kiểm tra docker-compose đã chạy chưa?")
        return

    # Danh sách phim mẫu (Giả lập)
    movie_ids = ["tt0111161", "tt0468569", "tt0050534", "tt1375666", "tt0133093"]

    try:
        while True:
            # Tạo 1-5 rating mỗi lần
            num_events = random.randint(1, 5)
            
            for _ in range(num_events):
                data = {
                    "user_id": random.randint(1, 1000),
                    "movie_id": random.choice(movie_ids),
                    "rating": round(random.uniform(1.0, 10.0) * 2) / 2,
                    "timestamp": time.time() # Unix timestamp
                }
                
                # Gửi vào Kafka
                producer.send(kafka_config.TOPIC_RATINGS, data)
                print(f"📤 Sent: {data['movie_id']} - {data['rating']}⭐")
            
            time.sleep(2) # Nghỉ 2 giây
            
    except KeyboardInterrupt:
        print("🛑 Dừng Producer.")
        producer.close()

if __name__ == "__main__":
    run_producer()