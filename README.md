🎬 Cinema Pro - Hệ thống Gợi ý Phim & Phân tích Big Data

Xây dựng hệ thống Recommendation System End-to-End sử dụng Kiến trúc Lambda (Lambda Architecture), tích hợp Apache Spark, Kafka, MongoDB và Machine Learning.

📖 Tổng Quan Dự Án

Dự án này giải quyết bài toán gợi ý phim với quy mô dữ liệu lớn, đảm bảo tính cá nhân hóa (Personalization) và khả năng phản hồi thời gian thực (Real-time). Hệ thống được thiết kế theo mô hình Lambda Architecture với 3 lớp xử lý chính:

Batch Layer (Lớp Lô): Xử lý dữ liệu lịch sử, làm sạch dữ liệu (ETL) và huấn luyện mô hình AI (Collaborative Filtering) để đưa ra gợi ý chính xác.

Speed Layer (Lớp Tốc độ): Xử lý luồng sự kiện (Clickstream) từ Kafka, tính toán xu hướng (Trending) ngay lập tức khi người dùng tương tác.

Serving Layer (Lớp Phục vụ): Hợp nhất kết quả từ Batch và Speed để hiển thị lên ứng dụng Web giao diện Netflix-style.

🌟 Tính Năng Nổi Bật

👤 Dành cho Người dùng (User)

Netflix UI: Giao diện Dark Mode hiện đại, mượt mà, hỗ trợ tìm kiếm và lọc phim nâng cao.

Hybrid Recommendation: Gợi ý thông minh kết hợp giữa:

🤖 AI (ALS Model): Dựa trên lịch sử đánh giá của cộng đồng.

❤️ Content-based: Dựa trên danh sách yêu thích (Favorites) của chính bạn.

Real-time Trending: Danh sách "Đang thịnh hành" cập nhật từng giây dựa trên lượt xem thực tế.

Tương tác: Đánh giá phim (Rating), Thêm vào yêu thích (Favorite).

🛡️ Dành cho Quản trị viên (Admin)

Dashboard chuyên nghiệp: Biểu đồ phân tích tăng trưởng User, xu hướng phim (sử dụng Plotly).

Quản lý nội dung: Thêm/Xóa phim trực tiếp trên giao diện.

Giám sát hệ thống: Theo dõi User Online và tổng quan dữ liệu.

🏗️ Kiến Trúc Hệ Thống

Lớp (Layer)

Vai Trò & Công Nghệ

Ingestion

Thu thập dữ liệu JSON, Server Ảnh Local, Kafka Producer giả lập traffic.

Batch Layer

Apache Spark thực hiện ETL (Bronze $\to$ Silver), huấn luyện mô hình ALS (Gold) và lưu kết quả vào MongoDB.

Speed Layer

Spark Structured Streaming đọc từ Kafka, tính toán Window Aggregation và cập nhật MongoDB (Upsert).

Serving Layer

Streamlit Web App kết nối MongoDB, tích hợp xác thực bảo mật (Bcrypt).

📂 Cấu Trúc Thư Mục

movie-recommendation-system/
├── batch_layer/                # [Batch] Xử lý Lô & AI
│   ├── silver_transformation.py # ETL: Raw -> Clean Data
│   ├── data_generator_ratings.py # Tạo dữ liệu giả lập (Simulation)
│   ├── gold_ai_recs.py         # Logic huấn luyện AI
│   └── export_to_mongo.py      # Pipeline chạy AI -> DB
├── speed_layer/                # [Speed] Xử lý Luồng
│   ├── rating_producer.py      # Giả lập hành vi User -> Kafka
│   ├── streaming_jobs/spark_streaming.py # Spark Consumer
├── serving_layer/              # [Serving] Web App
│   └── app.py                  # Mã nguồn chính của Website
├── data/                       # Dữ liệu
│   └── bronze/                 # Chứa movies_verified.json và folder posters/
├── config/                     # Cấu hình chung (DB, Spark)
├── tools/                      # Công cụ phụ trợ
│   └── simulate_traffic.py     # Script tạo Traffic ảo số lượng lớn
├── docker-compose.yml          # Hạ tầng (Mongo, Kafka, Zookeeper)
└── requirements.txt            # Danh sách thư viện


🚀 Hướng Dẫn Cài Đặt & Chạy

1. Chuẩn bị môi trường

Cài đặt Docker Desktop & Python 3.11.

Cài đặt thư viện:

pip install -r requirements.txt


2. Khởi động Hạ tầng (Infrastructure)

Dựng MongoDB và Kafka bằng Docker:

docker-compose up -d


Mongo Express (Quản lý DB): http://localhost:8082 (User: admin / Pass: himeko)

3. Chạy Batch Layer (Khởi tạo dữ liệu)

Thực hiện lần lượt để nạp dữ liệu và huấn luyện AI:

# 1. Nạp phim sạch vào DB
python -m batch_layer.silver_transformation

# 2. Tạo 1000 user và 100k rating giả lập
python -m batch_layer.data_generator_ratings

# 3. Huấn luyện AI và tạo gợi ý
python -m batch_layer.export_to_mongo


4. Chạy Speed Layer (Real-time)

Mở một terminal riêng để Spark lắng nghe Kafka:

python -m speed_layer.streaming_jobs.spark_streaming


5. Khởi chạy Web App

Mở 2 terminal riêng biệt:

Server Ảnh (CDN Local):

python -m http.server 8000


Web App:

python -m streamlit run serving_layer/app.py


👉 Truy cập: http://localhost:8501

🎮 Kịch Bản Demo (Showcase)

Demo 1: Admin Dashboard & Traffic Simulation

Đăng nhập Admin: admin / himeko.

Mở terminal, chạy script giả lập traffic khủng:

python tools/simulate_traffic.py


Trên Dashboard, xem biểu đồ "Top Phim Hôm Nay" và số liệu "User Online" nhảy số liên tục.

Demo 2: Personalization & Real-time Trending

Đăng nhập User thường.

Vào một phim bất kỳ, bấm "❤️ Yêu thích".

Quay ra trang chủ, phần "Gợi ý cho bạn" sẽ thay đổi ngay lập tức dựa trên phim vừa thích.

Bấm xem một phim ở mục "Thể loại".

Quay ra trang chủ, phim đó sẽ leo lên top "🔥 Đang Thịnh Hành".

💡 Điểm Nhấn Kỹ Thuật (Technical Highlights)

Winutils Automation: Tự động vá lỗi thiếu Hadoop native trên Windows giúp Spark chạy mượt mà.

Smart Anti-Flood: Thuật toán hiển thị phim thông minh, tự động loại bỏ các phim vừa xem khỏi danh sách gợi ý để tăng trải nghiệm khám phá.

Secure Auth: Hệ thống đăng nhập bảo mật với bcrypt, phân quyền User/Admin chặt chẽ.

Local CDN Strategy: Tối ưu hóa tốc độ tải ảnh bằng Server nội bộ, không phụ thuộc đường truyền quốc tế.
