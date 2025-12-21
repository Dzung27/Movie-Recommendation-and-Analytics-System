Batch Layer Documentation
Tài liệu này mô tả chi tiết kiến trúc, quy trình và cách vận hành Batch Layer trong hệ thống Gợi ý Phim. Đây là nơi chịu trách nhiệm xử lý dữ liệu lịch sử, làm sạch dữ liệu và huấn luyện mô hình Machine Learning.

Data Pipeline
Batch Layer được thiết kế theo mô hình Medallion Architecture, chia dữ liệu thành 3 tầng để đảm bảo chất lượng:

Tầng (Layer)  Nhiệm vụ                                     Input                                    Output
Bronze        Lưu trữ dữ liệu thô, chưa qua xử lý.         File JSON crawler, Ảnh Poster gốc.       (File System)

Silver        Làm sạch, Chuẩn hóa , xử lý lặp              Dữ liệu Bronze.                          Collection movies

Gold          Tạo dữ liệu giả lập, Huấn luyện, Tạo gợi ý.  Dữ liệu Silver.                     Collection ratings, recommendations

Công Nghệ & Kỹ Thuật
Ngôn ngữ: Python 3.11
Xử lý phân tán: Apache Spark (PySpark) - Chạy chế độ Local Standalone.
Database: MongoDB (chạy trên Docker).
Machine Learning: Spark MLlib (Collaborative Filtering - ALS).
Giải pháp Windows: Tích hợp script tự động tải winutils.exe để giả lập môi trường Hadoop trên Windows.

📂 Cấu Trúc Thư Mục Batch Layer

batch_layer/
├── silver_transformation.py   # [ETL] Đọc JSON thô -> Làm sạch -> Nạp vào MongoDB
├── data_generator_ratings.py  # [Simulation] Tạo dữ liệu rating giả lập (Scale 0-10)
├── gold_ai_recs.py            # [AI Core] Logic huấn luyện mô hình ALS
└── export_to_mongo.py         # [Orchestration] Chạy AI và xuất kết quả ra DB


Quy Trình Vận Hành
Để chạy lại toàn bộ quy trình Batch từ đầu (Full Refresh), thực hiện các lệnh sau tại thư mục gốc dự án:
Bước 1: Khởi động Database
Đảm bảo MongoDB đã chạy:
docker-compose up -d


Bước 2: Chạy Tầng Silver (ETL Metadata)
Làm sạch dữ liệu phim, xử lý đường dẫn ảnh về Localhost và nạp vào DB.
python -m batch_layer.silver_transformation
Logic xử lý:
Khử trùng lặp dựa trên imdbID.
Ép kiểu dữ liệu (Year: Int, Rating: Float).
Force Localhost Poster: Chuyển đổi mọi link ảnh online thành đường dẫn nội bộ (http://localhost:8000/...) để đảm bảo tốc độ tải trang.

Bước 3: Tạo Dữ liệu Giả lập (Simulation)
Vì chưa có người dùng thật, hệ thống tạo ra 80,000 user ảo.
python -m batch_layer.data_generator_ratings

Logic giả lập:
IMDB Seed (Imdb-ratings): đánh giá tất cả phim đúng bằng điểm IMDB gốc (Trọng số cao). Mục đích: Để neo chất lượng phim.
User thường: Chấm điểm ngẫu nhiên xoay quanh điểm gốc (Scale 0-10).

Bước 4: Chạy Tầng Gold (Huấn luyện AI & Export)
Bước quan trọng nhất: Spark đọc dữ liệu, học và đưa ra dự đoán.
python -m batch_layer.export_to_mongo

Thuật toán: Alternating Least Squares (ALS).
Tham số: maxIter=5, regParam=0.1.
Kết quả: Tính toán Top 10 phim phù hợp nhất cho mỗi User và lưu vào collection recommendations.

Các Điểm Nhấn Kỹ Thuật (Key Highlights)
Xử lý dữ liệu đa phương tiện (Multimedia Handling):
Thay vì lưu Binary ảnh vào Database (gây nặng), hệ thống sử dụng cơ chế Local Image Server.
Batch Layer tự động chuẩn hóa đường dẫn ảnh trong MongoDB trỏ về Server ảnh nội bộ.
Giải quyết vấn đề "Cold Start" (Khởi đầu lạnh):
Sử dụng kỹ thuật Seeding với User ID 0 (đại diện cho IMDB) để đảm bảo mọi bộ phim đều có ít nhất một đánh giá chất lượng ngay từ đầu, giúp thuật toán ALS hoạt động chính xác ngay khi chưa có nhiều user.

Tương thích môi trường:
Sử dụng python -m module để giải quyết các vấn đề về đường dẫn (Relative Import).
Tự động cấu hình JVM Flags (--add-opens) để Spark chạy mượt mà trên Java 17/21 mới nhất.

📊 Kết Quả Đầu Ra (Artifacts)
Sau khi chạy xong Pipeline, MongoDB sẽ chứa 3 Collection phục vụ cho Serving Layer:
movies: ~25,000 bộ phim (Thông tin chi tiết, Poster, Trailer...).
ratings: ~1,000,000+ lượt đánh giá (Dữ liệu huấn luyện).

recommendations: Danh sách gợi ý đã tính toán sẵn cho 80,000 user (Truy xuất < 10ms).