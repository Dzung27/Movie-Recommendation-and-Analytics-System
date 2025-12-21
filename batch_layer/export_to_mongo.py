import sys
import os
import pymongo
from datetime import datetime

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from config import config
from batch_layer.gold_ai_recs import run_gold_job # Import job Gold

def run_export_job():
    print("--- [EXPORT] STARTING EXPORT TO MONGODB ---")
    
    # 1. Chạy Job Gold để lấy dữ liệu
    # Trong thực tế Airflow, bước này tách biệt và đọc từ file trung gian
    # Nhưng chạy local thì gọi trực tiếp cho nhanh
    final_df = run_gold_job()
    
    if final_df:
        # 2. Convert to Pandas
        pdf = final_df.toPandas()
        pdf["updated_at"] = datetime.now()
        data_dict = pdf.to_dict("records")

        # 3. Write to Mongo
        client = pymongo.MongoClient(config.MONGO_URI)
        col = client[config.DB_NAME][config.COL_RECS]
        
        col.delete_many({})
        col.insert_many(data_dict)
        col.create_index("user_id")
        
        print(f"🚀 [EXPORT] Successfully exported recommendations for {len(data_dict)} users.")
        client.close()

if __name__ == "__main__":
    run_export_job()