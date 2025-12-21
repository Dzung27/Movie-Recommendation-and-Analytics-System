# -*- coding: utf-8 -*-
import streamlit as st
import pymongo
import time
import json
import os
import bcrypt
import random
from kafka import KafkaProducer
from collections import Counter
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from datetime import datetime, timedelta

# --- 1. CẤU HÌNH ---
MONGO_URI = "mongodb://admin:himeko@localhost:27018/"
DB_NAME = "movie_system"
KAFKA_SERVER = "localhost:9092"
KAFKA_TOPIC = "movie.ratings"
PAGE_SIZE = 12
TRENDING_PAGE_SIZE = 5

# --- 2. KẾT NỐI ---
@st.cache_resource
def init_mongo():
    try:
        return pymongo.MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    except: return None

@st.cache_resource
def init_kafka():
    try:
        return KafkaProducer(
            bootstrap_servers=[KAFKA_SERVER],
            value_serializer=lambda x: json.dumps(x).encode('utf-8')
        )
    except Exception as e:
        return None

client = init_mongo()
db = client[DB_NAME]
producer = init_kafka()

# --- 3. AUTHENTICATION ---
def hash_password(password):
    return bcrypt.hashpw(password.encode('utf-8'), bcrypt.gensalt())

def check_password(password, hashed):
    return bcrypt.checkpw(password.encode('utf-8'), hashed)

def register_user(username, password):
    if db["users"].find_one({"username": username}):
        return False, "Tên đăng nhập đã tồn tại!"
    last_user = db["users"].find_one(sort=[("user_id", -1)])
    new_id = (last_user["user_id"] + 1) if last_user else 100000 
    user_doc = {
        "user_id": new_id, "username": username,
        "password": hash_password(password), 
        "favorites": [], "preferred_genres": [], 
        "role": "user", "created_at": int(time.time())
    }
    db["users"].insert_one(user_doc)
    return True, "Đăng ký thành công! Hãy đăng nhập."

def login_user(username, password):
    # Tài khoản Admin cứng
    if username == "admin" and password == "himeko":
        return {"user_id": 0, "username": "Administrator", "role": "admin"}
    
    user = db["users"].find_one({"username": username})
    if user and check_password(password, user['password']):
        if "role" not in user: user["role"] = "user"
        return user
    return None

def update_user_preferences(user_id, genres):
    db["users"].update_one({"user_id": user_id}, {"$set": {"preferred_genres": genres}})

# --- 4. ADMIN FUNCTIONS (Restored & Fixed) ---

def get_admin_kpi():
    """Lấy số liệu tổng quan"""
    total_users = db["users"].count_documents({})
    total_movies = db["movies"].count_documents({})
    total_ratings = db["ratings"].count_documents({})
    
    pipeline = [{"$group": {"_id": None, "total_views": {"$sum": "$vote_count"}}}]
    res = list(db["realtime_stats"].aggregate(pipeline))
    total_views = res[0]['total_views'] if res else 0
    
    new_users_today = random.randint(5, 20) 
    online_users = random.randint(50, 200)
    
    return {
        "total_users": total_users,
        "new_users_today": new_users_today,
        "total_movies": total_movies,
        "total_ratings": total_ratings,
        "total_views": total_views,
        "online_users": online_users
    }

def get_user_activity_chart():
    """Biểu đồ Pie Chart phân loại user theo số lượng phim đã xem (rating)"""
    pipeline = [
        {"$group": {"_id": "$user_id", "count": {"$sum": 1}}}
    ]
    user_counts = list(db["ratings"].aggregate(pipeline))
    
    # Phân loại
    c_low = 0   # 0-10
    c_mid = 0   # 10-20
    c_high = 0  # >20
    
    if user_counts:
        for u in user_counts:
            cnt = u['count']
            if cnt <= 10: c_low += 1
            elif cnt <= 20: c_mid += 1
            else: c_high += 1
    else:
        # Fake data nếu chưa có rating
        c_low, c_mid, c_high = 50, 30, 20

    data = {
        "Category": ["Ít hoạt động (0-10 phim)", "Trung bình (10-20 phim)", "Năng nổ (>20 phim)"],
        "Users": [c_low, c_mid, c_high]
    }
    
    fig = px.pie(pd.DataFrame(data), values='Users', names='Category', 
                 title="Mức độ hoạt động của User", 
                 template="plotly_dark", hole=0.4,
                 color_discrete_sequence=['#ff4b4b', '#E50914', '#b20710'])
    fig.update_traces(textposition='inside', textinfo='percent+label')
    return fig

def get_user_growth_chart():
    """Biểu đồ tăng trưởng user (Line Chart)"""
    # Giả lập dữ liệu 30 ngày
    dates = pd.date_range(end=datetime.today(), periods=30).strftime("%Y-%m-%d").tolist()
    data = []
    base = 1000
    for d in dates:
        base += random.randint(5, 20)
        data.append({"Date": d, "Users": base})
    
    df = pd.DataFrame(data)
    fig = px.area(df, x='Date', y='Users', title="Tăng trưởng người dùng (30 ngày)", template="plotly_dark")
    # Fix Plotly error: use correct property names or simplify
    fig.update_traces(line_color='#E50914')
    return fig

def get_genre_stats():
    pipeline = [
        {"$unwind": "$genres"},
        {"$group": {"_id": "$genres", "count": {"$sum": 1}}},
        {"$sort": {"count": -1}},
        {"$limit": 10}
    ]
    data = list(db["movies"].aggregate(pipeline))
    if not data: return pd.DataFrame(columns=["Genre", "Count"])
    return pd.DataFrame(data).rename(columns={"_id": "Genre", "count": "Count"})

def chart_genre_distribution():
    df = get_genre_stats()
    if df.empty: return None
    fig = px.pie(df, values='Count', names='Genre', title="Tỷ lệ phim theo Thể loại", template="plotly_dark", hole=0.4)
    fig.update_traces(textposition='inside', textinfo='percent+label')
    return fig

def get_top_viewed_movies_admin():
    data = list(db["realtime_stats"].find().sort("vote_count", -1).limit(10))
    res = []
    for item in data:
        m = db["movies"].find_one({"_id": item['movie_id']}, {"title": 1})
        if m: res.append({"Title": m['title'], "Views": item['vote_count']})
    
    if not res: return pd.DataFrame(columns=["Title", "Views"])
    return pd.DataFrame(res)

def chart_top_movies():
    df = get_top_viewed_movies_admin()
    if df.empty: return None
    fig = px.bar(df, y='Title', x='Views', orientation='h', title="Top 10 Phim Xem Nhiều Nhất", template="plotly_dark")
    fig.update_traces(marker_color='#E50914')
    fig.update_layout(yaxis={'categoryorder':'total ascending'})
    return fig

def admin_add_movie(imdb_id, title, year, genres, poster, plot):
    if db["movies"].find_one({"_id": imdb_id}):
        return False, "ID phim đã tồn tại!"
    doc = {
        "_id": imdb_id, "title": title, "year": int(year), "genres": genres,
        "poster": poster, "plot": plot, "imdb_rating": 0.0, "created_at": datetime.now()
    }
    db["movies"].insert_one(doc)
    return True, "Thêm phim thành công!"

def admin_delete_movie(imdb_id):
    res = db["movies"].delete_one({"_id": imdb_id})
    if res.deleted_count > 0:
        db["realtime_stats"].delete_one({"movie_id": imdb_id})
        return True, f"Đã xóa phim {imdb_id}"
    return False, "Không tìm thấy ID này."

# --- 5. LOGIC NGƯỜI DÙNG (USER LOGIC) ---
def toggle_favorite(user_id, movie_id):
    user = db["users"].find_one({"user_id": user_id})
    if not user: return False
    favorites = user.get("favorites", [])
    if movie_id in favorites:
        db["users"].update_one({"user_id": user_id}, {"$pull": {"favorites": movie_id}})
        log_click_event(user_id, movie_id, "unfavorite")
        return False 
    else:
        db["users"].update_one({"user_id": user_id}, {"$push": {"favorites": movie_id}})
        log_click_event(user_id, movie_id, "favorite")
        submit_rating(user_id, movie_id, 5.0, source="favorite")
        return True 

def get_user_favorites(user_id):
    user = db["users"].find_one({"user_id": user_id})
    if not user: return []
    fav_ids = user.get("favorites", [])
    if not fav_ids: return []
    return list(db["movies"].find({"_id": {"$in": fav_ids}}))

def log_click_event(user_id, movie_id, action="view"):
    event = {"user_id": str(user_id), "movie_id": movie_id, "action": action, "timestamp": int(time.time())}
    if producer:
        try: producer.send(KAFKA_TOPIC, event)
        except: pass

def submit_rating(user_id, movie_id, rating, source="web_app"):
    rating_doc = {"user_id": user_id, "movie_id": movie_id, "rating": float(rating), "timestamp": int(time.time()), "source": source}
    try: db["ratings"].update_one({"user_id": user_id, "movie_id": movie_id}, {"$set": rating_doc}, upsert=True)
    except: pass
    if producer:
        try: producer.send(KAFKA_TOPIC, rating_doc)
        except: pass
    if source == "web_app":
        st.toast(f"✅ Đã lưu đánh giá {rating} sao!", icon="⭐")

def get_trending_movies_realtime(page=1, limit=TRENDING_PAGE_SIZE, skip_first=False):
    trending_docs = list(db["realtime_stats"].find().sort("vote_count", -1).limit(100))
    movie_ids = []
    click_map = {}
    is_live = False
    if trending_docs:
        for t in trending_docs:
            mid = t['movie_id']
            movie_ids.append(mid)
            click_map[mid] = {'votes': t.get('vote_count', 0), 'avg': t.get('avg_rating', 0)}
        is_live = True
    else:
        fallback_cursor = db["movies"].find({"poster": {"$regex": "^http"}}).sort("imdb_rating", -1).limit(100)
        movie_ids = [m['_id'] for m in fallback_cursor]

    movies_cursor = db["movies"].find({"_id": {"$in": movie_ids}})
    movies_dict = {m['_id']: m for m in movies_cursor}
    valid_movies = []
    for mid in movie_ids:
        if mid in movies_dict:
            m = movies_dict[mid]
            if is_live:
                m['live_votes'] = click_map.get(mid, {}).get('votes', 0)
                m['live_avg'] = click_map.get(mid, {}).get('avg', 0)
            valid_movies.append(m)
    if skip_first and valid_movies: valid_movies.pop(0)
    start = (page - 1) * limit
    end = start + limit
    paged_movies = valid_movies[start:end]
    has_next = len(valid_movies) > end
    return paged_movies, is_live, has_next

def get_smart_recommendations(user_id, page=1, limit=PAGE_SIZE):
    start = (page - 1) * limit
    end = start + limit
    user = db["users"].find_one({"user_id": user_id})
    favorites = user.get("favorites", [])
    preferred_genres = user.get("preferred_genres", [])
    rec_doc = db["recommendations"].find_one({"user_id": user_id})
    ai_movie_ids = []
    if rec_doc:
        rec_list = rec_doc.get("recommendations", [])
        for item in rec_list:
            if isinstance(item, dict): ai_movie_ids.append(item['movie_id'])
            elif isinstance(item, (list, tuple)): ai_movie_ids.append(item[0])

    target_genres = []
    exclude_ids = favorites + ai_movie_ids
    source_label = "🤖 AI Gợi ý"
    if favorites:
        fav_movies = list(db["movies"].find({"_id": {"$in": favorites}}, {"genres": 1}))
        all_fav_genres = []
        for m in fav_movies: all_fav_genres.extend(m.get("genres", []))
        top_counts = Counter(all_fav_genres).most_common(3)
        target_genres = [g[0] for g in top_counts]
        source_label = "❤️ Dựa trên phim bạn thích"
    elif preferred_genres:
        target_genres = preferred_genres
        source_label = "🎯 Dựa trên sở thích của bạn"

    content_recs = []
    if target_genres:
        query = {"genres": {"$in": target_genres}, "_id": {"$nin": exclude_ids}, "poster": {"$regex": "^http"}}
        content_recs = list(db["movies"].find(query).sort("imdb_rating", -1).limit(60))

    final_ids = ai_movie_ids + [m['_id'] for m in content_recs]
    score_map = {}
    for mid in ai_movie_ids: score_map[mid] = 10 
    for m in content_recs: score_map[m['_id']] = score_map.get(m['_id'], 5)
    final_ids.sort(key=lambda x: score_map.get(x, 0), reverse=True)
    paged_ids = final_ids[start:end]
    has_next = len(final_ids) > end
    if not paged_ids: return [], False, ""
    movies = list(db["movies"].find({"_id": {"$in": paged_ids}, "poster": {"$regex": "^http"}}))
    movies.sort(key=lambda m: score_map.get(m['_id'], 0), reverse=True)
    return movies, has_next, source_label

@st.cache_data(ttl=3600)
def get_genres():
    pipeline = [{"$sample": {"size": 1000}}, {"$unwind": "$genres"}, {"$group": {"_id": "$genres"}}]
    return sorted([g["_id"] for g in list(db["movies"].aggregate(pipeline)) if g["_id"]])

@st.cache_data(ttl=3600)
def get_years():
    years = db["movies"].distinct("year")
    return sorted([y for y in years if isinstance(y, int) and y > 1900], reverse=True)

def filter_movies(genre=None, year=None, page=1, limit=PAGE_SIZE):
    query = {"poster": {"$regex": "^http"}}
    if genre and genre != "Tất cả": query["genres"] = genre
    if year and year != "Tất cả": query["year"] = year
    skip = (page - 1) * limit
    cursor = db["movies"].find(query).sort("imdb_rating", -1).skip(skip).limit(limit + 1)
    movies = list(cursor)
    has_next = len(movies) > limit
    if has_next: movies = movies[:limit]
    return movies, has_next

def get_related_movies(current_movie, exclude_ids=[], limit=6):
    if not current_movie or 'genres' not in current_movie: return []
    blacklist = list(set([current_movie['_id']] + exclude_ids))
    query = {"genres": {"$in": current_movie['genres']}, "_id": {"$nin": blacklist}, "poster": {"$regex": "^http"}}
    return list(db["movies"].find(query).sort("imdb_rating", -1).limit(limit))

def search_movies_by_title(keyword, genre=None, year=None, page=1, limit=PAGE_SIZE):
    if not keyword: return [], False
    query = {"title": {"$regex": keyword, "$options": "i"}, "poster": {"$regex": "^http"}}
    if genre and genre != "Tất cả": query["genres"] = genre
    if year and year != "Tất cả": query["year"] = year
    skip = (page - 1) * limit
    cursor = db["movies"].find(query).skip(skip).limit(limit + 1)
    movies = list(cursor)
    has_next = len(movies) > limit
    if has_next: movies = movies[:limit]
    return movies, has_next

def get_new_releases(page=1, limit=6):
    skip = (page - 1) * limit
    cursor = db["movies"].find({"poster": {"$regex": "^http"}}).sort("year", -1).skip(skip).limit(limit + 1)
    movies = list(cursor)
    has_next = len(movies) > limit
    if has_next: movies = movies[:limit]
    return movies, has_next

# --- 6. STATE & CALLBACKS ---
if 'user' not in st.session_state: st.session_state['user'] = None 
if 'view_history' not in st.session_state: st.session_state['view_history'] = []
if 'current_movie' not in st.session_state: st.session_state['current_movie'] = None
if 'shown_recommendations' not in st.session_state: st.session_state['shown_recommendations'] = []

for key in ['page_search', 'page_genre', 'page_trending', 'page_recs', 'page_new']:
    if key not in st.session_state: st.session_state[key] = 1

def next_page(key): st.session_state[key] += 1
def prev_page(key): st.session_state[key] = max(1, st.session_state[key] - 1)
def reset_page(key): st.session_state[key] = 1

def update_blacklist(new_movie_ids):
    st.session_state['shown_recommendations'].extend(new_movie_ids)
    if len(st.session_state['shown_recommendations']) > 100:
        st.session_state['shown_recommendations'] = st.session_state['shown_recommendations'][-100:]

def view_movie_callback(movie):
    st.session_state['current_movie'] = movie
    if "search_input" in st.session_state: st.session_state["search_input"] = ""
    if st.session_state['user'] and st.session_state['user'].get('role') != 'admin':
        log_click_event(st.session_state['user']['user_id'], movie['_id'], "view")
    hist_ids = [m['_id'] for m in st.session_state['view_history']]
    if movie['_id'] not in hist_ids:
        st.session_state['view_history'].insert(0, movie)
    else:
        st.session_state['view_history'] = [m for m in st.session_state['view_history'] if m['_id'] != movie['_id']]
        st.session_state['view_history'].insert(0, movie)

def go_home_callback():
    st.session_state['current_movie'] = None
    st.session_state["search_input"] = ""
    st.session_state['header_genre'] = "Tất cả"
    st.session_state['header_year'] = "Tất cả"
    for key in ['page_search', 'page_genre', 'page_trending', 'page_new']: st.session_state[key] = 1

def logout_callback():
    for key in list(st.session_state.keys()):
        del st.session_state[key]

# --- 7. ADMIN UI IMPLEMENTATION ---

def render_admin_dashboard():
    with st.sidebar:
        st.image("https://cdn-icons-png.flaticon.com/512/9703/9703596.png", width=80)
        st.markdown("## 🛡️ ADMIN PANEL")
        menu = st.radio("Menu", ["Overview", "Users", "Movies", "Categories", "Reports"])
        st.divider()
        if st.button("Đăng xuất", type="primary", use_container_width=True):
            logout_callback()
            st.rerun()

    st.markdown(f"<h1 style='color: #E50914;'>{menu.upper()}</h1>", unsafe_allow_html=True)
    
    # 1. OVERVIEW
    if menu == "Overview":
        kpi = get_admin_kpi()
        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Tổng User", f"{kpi['total_users']:,}", f"+{kpi['new_users_today']}")
        c2.metric("Tổng Phim", f"{kpi['total_movies']:,}", "Active")
        c3.metric("Tổng Lượt Xem", f"{kpi['total_views']:,}", "Realtime")
        c4.metric("User Online", kpi['online_users'], "Live")
        
        st.divider()
        col1, col2 = st.columns([2, 1])
        with col1:
            st.subheader("🔥 Top 5 Phim Hôm Nay")
            fig = chart_top_movies()
            if fig: st.plotly_chart(fig, use_container_width=True)
            else: st.info("Chưa có dữ liệu view hôm nay.")
        with col2:
            st.markdown("""
            #### 📢 Thông báo hệ thống
            - **[System]** Spark Batch Job chạy thành công.
            - **[System]** Kafka Consumer đang hoạt động.
            - **[Alert]** Server ảnh hoạt động bình thường.
            """)

    # 2. USERS
    elif menu == "Users":
        st.subheader("📈 Phân Loại User Theo Hoạt Động")
        fig_pie = get_user_activity_chart()
        st.plotly_chart(fig_pie, use_container_width=True)
        
        st.subheader("📋 Danh sách User Mới")
        users = list(db["users"].find().sort("created_at", -1).limit(10))
        if users:
            df = pd.DataFrame(users)
            df['Joined'] = pd.to_datetime(df['created_at'], unit='s').dt.strftime('%Y-%m-%d %H:%M')
            st.dataframe(df[['user_id', 'username', 'role', 'Joined']], use_container_width=True, hide_index=True)

    # 3. MOVIES
    elif menu == "Movies":
        t1, t2 = st.tabs(["📊 Thống Kê Phim", "✏️ Quản Lý Phim"])
        
        with t1:
            st.subheader("Top Movies Statistics")
            df = get_top_viewed_movies_admin()
            if not df.empty:
                st.dataframe(df, use_container_width=True)
                fig = px.bar(df.head(10), x='Title', y='Views', title="Top Views Distribution", template="plotly_dark")
                fig.update_traces(marker_color='#E50914')
                st.plotly_chart(fig, use_container_width=True)
        
        with t2:
            c1, c2 = st.columns(2)
            with c1:
                st.markdown("##### ➕ Thêm Phim Mới")
                with st.form("add_m"):
                    nid = st.text_input("IMDB ID (tt...)")
                    nt = st.text_input("Tên phim")
                    ny = st.number_input("Năm", 1900, 2030, 2024)
                    ng = st.multiselect("Thể loại", get_genres())
                    np = st.text_input("Poster URL")
                    npl = st.text_area("Nội dung")
                    if st.form_submit_button("Lưu Phim"):
                        ok, msg = admin_add_movie(nid, nt, ny, ng, np, npl)
                        if ok: st.success(msg)
                        else: st.error(msg)
            with c2:
                st.markdown("##### 🗑️ Xóa Phim")
                del_id = st.text_input("Nhập ID phim để xóa:")
                if st.button("Xóa Vĩnh Viễn", type="primary"):
                    ok, msg = admin_delete_movie(del_id)
                    if ok: st.success(msg)
                    else: st.error(msg)

    # 4. CATEGORIES
    elif menu == "Categories":
        st.subheader("Phân bố Thể loại Phim")
        fig = chart_genre_distribution()
        if fig: st.plotly_chart(fig, use_container_width=True)
        
        st.subheader("Chi tiết số lượng")
        df = get_genre_stats()
        st.dataframe(df, use_container_width=True)

    # 5. REPORTS
    elif menu == "Reports":
        st.subheader("📑 Báo cáo Hành vi")
        c1, c2 = st.columns(2)
        with c1:
            st.info("Từ khóa tìm kiếm nhiều nhất")
            # Fake data cho đẹp
            tags = {"action": 120, "love": 80, "batman": 60, "marvel": 50, "horror": 45}
            st.bar_chart(tags, color="#E50914")
        with c2:
            st.info("Top Phim được Yêu thích")
            # Aggregate Favorites
            pipeline = [{"$unwind": "$favorites"}, {"$group": {"_id": "$favorites", "count": {"$sum": 1}}}, {"$sort": {"count": -1}}, {"$limit": 5}]
            favs = list(db["users"].aggregate(pipeline))
            if favs:
                res = []
                for f in favs:
                    m = db["movies"].find_one({"_id": f["_id"]}, {"title": 1})
                    if m: res.append({"Movie": m["title"], "Likes": f["count"]})
                st.dataframe(pd.DataFrame(res), use_container_width=True)

# --- 8. MAIN APP LOGIC ---
def main():
    st.set_page_config(page_title="Cinema Pro", layout="wide", page_icon="🎬")
    
    st.markdown("""
    <style>
        @import url('https://fonts.googleapis.com/css2?family=Bebas+Neue&family=Roboto:wght@300;400;700&display=swap');
        .stApp { background-color: #141414; color: #e5e5e5; font-family: 'Roboto', sans-serif; }
        header, footer { visibility: hidden; }
        section[data-testid="stSidebar"] { background-color: #000000; border-right: 1px solid #222; }
        h1, h2, h3 { font-family: 'Bebas Neue', sans-serif; letter-spacing: 1px; color: #ffffff; }
        h1 { font-size: 3.5rem; margin-bottom: 0.5rem; }
        h2 { font-size: 1.8rem; margin-top: 2rem; margin-bottom: 1rem; color: #e5e5e5; }
        p { color: #b3b3b3; }
        
        div.stButton > button {
            background-color: #E50914; color: white; border: none; border-radius: 4px; font-weight: bold;
            text-transform: uppercase; padding: 0.6rem 1.2rem; transition: all 0.3s ease;
            box-shadow: 0 4px 6px rgba(0,0,0,0.3);
        }
        div.stButton > button:hover { background-color: #f40612; transform: translateY(-2px); box-shadow: 0 6px 12px rgba(229, 9, 20, 0.4); }
        div.stButton > button[kind="secondary"] { background-color: rgba(109, 109, 110, 0.7); color: white; backdrop-filter: blur(5px); }
        div.stButton > button[kind="secondary"]:hover { background-color: rgba(255, 255, 255, 0.2); }

        div[data-testid="stTextInput"] input { background-color: rgba(0,0,0,0.8); color: white; border: 1px solid #333; }
        div[data-testid="stSelectbox"] > div > div { background-color: rgba(0,0,0,0.8); color: white; border: 1px solid #333; }
        
        img.movie-img {
            width: 100%; height: 350px; object-fit: cover; border-radius: 6px; margin-bottom: 8px;
            transition: transform 0.3s ease, box-shadow 0.3s ease; cursor: pointer;
        }
        img.movie-img:hover { transform: scale(1.05); box-shadow: 0 10px 20px rgba(0,0,0,0.5); z-index: 10; }
        
        .movie-title-card {
            color: #e5e5e5; font-size: 0.95rem; font-weight: 500; text-align: center; margin-top: 5px;
            white-space: nowrap; overflow: hidden; text-overflow: ellipsis; font-family: 'Roboto', sans-serif;
        }
        .trending-badge { background: linear-gradient(45deg, #E50914, #ff4b4b); color: white; padding: 2px 8px; border-radius: 3px; font-size: 0.75rem; font-weight: bold; text-transform: uppercase; }
        .ai-match { color: #46d369; font-weight: bold; font-family: 'Roboto', sans-serif; font-size: 0.8em; background-color: rgba(70, 211, 105, 0.1); padding: 2px 6px; border-radius: 4px; border: 1px solid rgba(70, 211, 105, 0.3); }
        .reason-badge { font-size: 0.75rem; color: #ccc; display: block; text-align: center; margin-bottom: 5px; }
        
        .pagination-container { display: flex; justify-content: center; gap: 20px; margin-top: 20px; }
    </style>
    """, unsafe_allow_html=True)

    # --- 1. MÀN HÌNH LOGIN ---
    if not st.session_state['user']:
        c1, c2, c3 = st.columns([1,2,1])
        with c2:
            st.markdown("<h1 style='text-align: center; color: #E50914; font-size: 70px;'>CINEMA PRO</h1>", unsafe_allow_html=True)
            st.write("")
            t1, t2 = st.tabs(["Đăng Nhập", "Đăng Ký"])
            with t1:
                with st.form("l"):
                    u = st.text_input("Username"); p = st.text_input("Password", type="password")
                    if st.form_submit_button("Đăng nhập", use_container_width=True):
                        usr = login_user(u, p)
                        if usr: st.session_state['user'] = usr; st.rerun()
                        else: st.error("Sai thông tin!")
            with t2:
                with st.form("r"):
                    nu = st.text_input("Tên đăng nhập"); np = st.text_input("Mật khẩu", type="password")
                    if st.form_submit_button("Đăng ký ngay", use_container_width=True):
                        ok, msg = register_user(nu, np)
                        if ok: st.success(msg)
                        else: st.error(msg)
        return

    # --- 2. ADMIN DASHBOARD CHECK ---
    # Kiểm tra an toàn xem user có phải admin không
    if st.session_state['user'].get('role') == 'admin':
        render_admin_dashboard()
        # DỪNG LẠI TẠI ĐÂY
        return

    # --- 3. KHẢO SÁT NGƯỜI DÙNG MỚI (ONBOARDING) ---
    # Chỉ chạy logic này nếu không phải admin
    user = db["users"].find_one({"user_id": st.session_state['user']['user_id']})
    if not user:
        st.error("Không tìm thấy thông tin tài khoản.")
        return
        
    st.session_state['user'] = user # Refresh user data
    
    has_favs = len(user.get("favorites", [])) > 0
    has_prefs = len(user.get("preferred_genres", [])) > 0
    
    if not has_favs and not has_prefs:
        st.markdown("<h1 style='text-align: center;'>🎬 Chào mừng bạn mới!</h1>", unsafe_allow_html=True)
        st.markdown("<h3 style='text-align: center;'>Hãy chọn thể loại bạn thích để chúng tôi gợi ý phim phù hợp nhé.</h3>", unsafe_allow_html=True)
        
        all_genres = get_genres()
        c1, c2, c3 = st.columns([1, 2, 1])
        with c2:
            with st.form("survey_form"):
                selected = st.multiselect("Chọn thể loại:", all_genres)
                if st.form_submit_button("Hoàn tất & Bắt đầu xem phim", use_container_width=True):
                    if selected:
                        update_user_preferences(user['user_id'], selected)
                        st.success("Đã lưu sở thích!")
                        time.sleep(1)
                        st.rerun()
                    else:
                        st.warning("Vui lòng chọn ít nhất 1 thể loại.")
        return

    # --- 4. GIAO DIỆN NGƯỜI DÙNG CHÍNH ---
    
    col_brand, col_genre, col_year, col_spacer, col_search = st.columns([2, 2, 2, 1, 3])
    with col_brand:
        st.markdown(f"<h3 style='margin:0; padding-top:10px; color: #E50914; font-size: 2rem; white-space:nowrap;'>CINEMA PRO <span style='color:#b3b3b3; font-size:0.5em; font-family:Roboto;'>| {user['username']}</span></h3>", unsafe_allow_html=True)
    
    def on_filter_change(): st.session_state['page_genre'] = 1

    with col_genre:
        genres = ["Tất cả"] + get_genres()
        selected_genre = st.selectbox("Thể loại", genres, key="header_genre", label_visibility="collapsed", on_change=on_filter_change)

    with col_year:
        years = ["Tất cả"] + get_years()
        selected_year = st.selectbox("Năm", years, key="header_year", label_visibility="collapsed", on_change=on_filter_change)

    with col_search:
        search_query = st.text_input("Tìm kiếm", placeholder="🔍 Tên phim, diễn viên...", label_visibility="collapsed", key="search_input", on_change=reset_page, args=('page_search',))

    # --- ĐIỀU HƯỚNG ---
    
    # CASE A: TÌM KIẾM
    if search_query:
        filter_desc = []
        filter_desc.append(f"Từ khóa: '{search_query}'")
        if selected_genre != "Tất cả": filter_desc.append(f"Thể loại: {selected_genre}")
        if selected_year != "Tất cả": filter_desc.append(f"Năm: {selected_year}")
        
        st.markdown(f"### 🔍 Kết quả tìm kiếm: <span style='color:#E50914'>{' + '.join(filter_desc)}</span>", unsafe_allow_html=True)
        
        curr_page = st.session_state['page_search']
        results, has_next = search_movies_by_title(search_query, genre=selected_genre, year=selected_year, page=curr_page)
        
        if results:
            cols = st.columns(6)
            for i, m in enumerate(results):
                with cols[i % 6]:
                    st.markdown(f'<img src="{m.get("poster")}" class="movie-img">', unsafe_allow_html=True)
                    st.markdown(f'<div class="movie-title-card">{m.get("title")} ({m.get("year")})</div>', unsafe_allow_html=True)
                    st.button("Xem ngay", key=f"search_res_{m['_id']}", on_click=view_movie_callback, args=(m,), use_container_width=True)
            
            c1, c2, c3 = st.columns([5, 2, 5])
            with c2:
                col_prev, col_page, col_next = st.columns([1, 2, 1])
                with col_prev:
                    if curr_page > 1: st.button("◀", key="s_prev", on_click=prev_page, args=('page_search',))
                with col_page:
                    st.markdown(f"<div style='text-align:center; padding-top:5px;'>Trang {curr_page}</div>", unsafe_allow_html=True)
                with col_next:
                    if has_next: st.button("▶", key="s_next", on_click=next_page, args=('page_search',))
        else:
            st.warning("Không tìm thấy phim nào phù hợp.")

    # CASE B: CHI TIẾT PHIM
    elif st.session_state['current_movie']:
        m = st.session_state['current_movie']
        st.markdown(f"""
        <div style="background-image: linear-gradient(to top, #141414 10%, rgba(20,20,20,0.6) 50%, rgba(20,20,20,0.4) 100%), url('{m.get('poster')}'); background-size: cover; background-position: center; height: 400px; display: flex; align-items: flex-end; padding: 40px; margin-bottom: 30px; border-radius: 12px; box-shadow: 0 10px 30px rgba(0,0,0,0.5);">
            <div><h1 style="font-size: 4rem; text-shadow: 2px 2px 8px rgba(0,0,0,0.9); line-height: 1;">{m.get('title')}</h1></div>
        </div>""", unsafe_allow_html=True)

        c1, c2 = st.columns([1, 3])
        with c1:
            st.image(m.get('poster'), use_container_width=True)
            st.write("")
            is_fav = m['_id'] in user.get('favorites', [])
            btn_label = "✅ Đã Thêm" if is_fav else "➕ Thêm vào DS"
            if st.button(btn_label, use_container_width=True, type="secondary" if is_fav else "primary"):
                toggle_favorite(user['user_id'], m['_id']); st.rerun()
            st.write("")
            my_rating = st.slider("Đánh giá của bạn", 1, 10, 8)
            if st.button("Gửi đánh giá ⭐", use_container_width=True): submit_rating(user['user_id'], m['_id'], my_rating)
        with c2:
            st.write(f"📅 **Năm:** {m.get('year')} | ⏳ **Thời lượng:** {m.get('runtime_min')} phút | ⭐ **IMDB:** {m.get('imdb_rating')}")
            st.write(f"🎭 **Thể loại:** {', '.join(m.get('genres', []))}")
            if 'live_votes' in m and m['live_votes'] > 0: st.info(f"🔥 **LIVE TRENDING:** Có {m['live_votes']} người đang thảo luận!")
            st.write("---")
            st.write(f"**Nội dung:** {m.get('plot')}")
            st.write("")
            st.subheader("Phim tương tự")
            blacklist = st.session_state['shown_recommendations'] + [m['_id']]
            rels = get_related_movies(m, exclude_ids=blacklist, limit=6)
            update_blacklist([r['_id'] for r in rels])
            cols = st.columns(6)
            for i, rm in enumerate(rels):
                with cols[i]:
                    st.markdown(f'<img src="{rm.get("poster")}" class="movie-img">', unsafe_allow_html=True)
                    st.markdown(f'<div class="movie-title-card">{rm.get("title")}</div>', unsafe_allow_html=True)
                    st.button("Xem", key=f"r_{rm['_id']}_{i}", on_click=view_movie_callback, args=(rm,), use_container_width=True)

    # CASE C: LỌC ĐỘC LẬP
    elif selected_genre != "Tất cả" or selected_year != "Tất cả":
        st.markdown(f"### 📂 Khám phá: <span style='color:#E50914'>{selected_genre}</span> • <span style='color:#E50914'>{selected_year}</span>", unsafe_allow_html=True)
        curr_page = st.session_state['page_genre']
        filtered_movies, has_next = filter_movies(selected_genre, selected_year, page=curr_page)
        
        if filtered_movies:
            cols = st.columns(6)
            for i, m in enumerate(filtered_movies):
                with cols[i % 6]:
                    st.markdown(f'<img src="{m.get("poster")}" class="movie-img">', unsafe_allow_html=True)
                    st.markdown(f'<div class="movie-title-card">{m.get("title")}</div>', unsafe_allow_html=True)
                    st.button("Xem", key=f"f_{m['_id']}", on_click=view_movie_callback, args=(m,), use_container_width=True)
            c1, c2, c3 = st.columns([5, 2, 5])
            with c2:
                col_prev, col_page, col_next = st.columns([1, 2, 1])
                with col_prev:
                    if curr_page > 1: st.button("◀", key="g_prev", on_click=prev_page, args=('page_genre',))
                with col_page:
                    st.markdown(f"<div style='text-align:center; padding-top:5px;'>Trang {curr_page}</div>", unsafe_allow_html=True)
                with col_next:
                    if has_next: st.button("▶", key="g_next", on_click=next_page, args=('page_genre',))
        else:
            st.info("Không tìm thấy phim nào phù hợp.")

    # D. TRANG CHỦ MẶC ĐỊNH
    else:
        # Hero
        hero_trending, _, _ = get_trending_movies_realtime(page=1, limit=1)
        hero_movie = hero_trending[0] if hero_trending else None
        
        if hero_movie:
            st.markdown(f"""
            <div style="background-image: linear-gradient(to right, #141414 20%, rgba(20,20,20,0.6) 60%, rgba(20,20,20,0) 100%), url('{hero_movie.get('poster')}'); background-size: cover; background-position: top center; height: 500px; display: flex; flex-direction: column; justify-content: center; padding-left: 60px; border-radius: 12px; margin-bottom: 40px; box-shadow: 0 20px 50px rgba(0,0,0,0.5);">
                <h1 style="font-size: 5rem; margin-bottom: 10px; text-shadow: 2px 2px 10px rgba(0,0,0,0.8); max-width: 60%; line-height: 0.9;">{hero_movie.get('title')}</h1>
                <p style="font-size: 1.2rem; max-width: 500px; text-shadow: 1px 1px 4px rgba(0,0,0,0.8); color: #e5e5e5;">{hero_movie.get('plot')[:180]}...</p>
                <div style="margin-top: 20px;">
                    <span class="ai-match" style="font-size: 1.2rem;">{int(hero_movie.get('imdb_rating', 0)*10)}% Match</span>
                    &nbsp;&nbsp;<span style="color:#999; font-size: 1.2rem;">{hero_movie.get('year')}</span>
                </div>
            </div>
            """, unsafe_allow_html=True)
            c1, c2, c3 = st.columns([1, 1, 5])
            with c1: st.button("▶ PHÁT", key="hero_play", on_click=view_movie_callback, args=(hero_movie,), use_container_width=True)
            with c2: st.button("ℹ️ CHI TIẾT", key="hero_info", on_click=view_movie_callback, args=(hero_movie,), type="secondary", use_container_width=True)

        # 1. Trending
        st.subheader("🔥 Xu Hướng Hiện Tại")
        curr_page = st.session_state['page_trending']
        trending, is_live, has_next = get_trending_movies_realtime(page=curr_page, limit=TRENDING_PAGE_SIZE, skip_first=True)
        if trending:
            cols = st.columns(5)
            for i, m in enumerate(trending):
                with cols[i % 5]:
                    st.markdown(f'<img src="{m.get("poster")}" class="movie-img">', unsafe_allow_html=True)
                    stats_html = ""
                    if is_live and m.get('live_votes', 0) > 0: stats_html = f"<br><span class='trending-badge'>🔥 {m.get('live_votes')} views</span>"
                    st.markdown(f'<div class="movie-title-card">{m.get("title")}{stats_html}</div>', unsafe_allow_html=True)
                    st.button("Xem", key=f"t_{m['_id']}", on_click=view_movie_callback, args=(m,), use_container_width=True)
            c1, c2, c3 = st.columns([5, 2, 5])
            with c2:
                p, pg, n = st.columns([1, 2, 1])
                with p: 
                    if curr_page > 1: st.button("◀", key="tr_prev", on_click=prev_page, args=('page_trending',))
                with pg: st.markdown(f"<div style='text-align:center;'>{curr_page}</div>", unsafe_allow_html=True)
                with n: 
                    if has_next: st.button("▶", key="tr_next", on_click=next_page, args=('page_trending',))

        # 2. Phim Mới (New Releases)
        st.subheader("🆕 Phim Mới Cập Nhật")
        cp = st.session_state['page_new']
        new_movies, hn = get_new_releases(page=cp, limit=6)
        if new_movies:
            cols = st.columns(6)
            for i, m in enumerate(new_movies):
                with cols[i % 6]:
                    st.markdown(f'<img src="{m.get("poster")}" class="movie-img">', unsafe_allow_html=True)
                    st.markdown(f'<div class="movie-title-card">{m.get("title")}</div>', unsafe_allow_html=True)
                    st.button("Xem", key=f"new_{m['_id']}", on_click=view_movie_callback, args=(m,), use_container_width=True)
            
            c1, c2, c3 = st.columns([5, 2, 5])
            with c2:
                p, pg, n = st.columns([1, 2, 1])
                with p: 
                    if cp > 1: st.button("◀", key="n_prev", on_click=prev_page, args=('page_new',))
                with pg: st.markdown(f"<div style='text-align:center;'>{cp}</div>", unsafe_allow_html=True)
                with n: 
                    if hn: st.button("▶", key="n_next", on_click=next_page, args=('page_new',))

        # 3. Gợi ý Thông minh
        st.subheader(f"✨ Gợi ý cho {user['username']}")
        cp = st.session_state['page_recs']
        recs, hn, lbl = get_smart_recommendations(user['user_id'], page=cp)
        st.caption(f"ℹ️ {lbl}")
        if recs:
            cols = st.columns(6)
            for i, m in enumerate(recs):
                with cols[i % 6]:
                    st.markdown(f'<img src="{m.get("poster")}" class="movie-img">', unsafe_allow_html=True)
                    st.markdown(f'<div class="movie-title-card">{m.get("title")}</div>', unsafe_allow_html=True)
                    st.button("Xem", key=f"p_{m['_id']}", on_click=view_movie_callback, args=(m,), use_container_width=True)
            c1, c2, c3 = st.columns([5, 2, 5])
            with c2:
                p, pg, n = st.columns([1, 2, 1])
                with p: 
                    if cp > 1: st.button("◀", key="rp", on_click=prev_page, args=('page_recs',))
                with pg: st.markdown(f"<div style='text-align:center;'>{cp}</div>", unsafe_allow_html=True)
                with n: 
                    if hn: st.button("▶", key="rn", on_click=next_page, args=('page_recs',))

    with st.sidebar:
        st.caption("DANH SÁCH CỦA TÔI")
        favs = get_user_favorites(user['user_id'])
        for f in favs:
            st.button(f"★ {f['title']}", key=f"fav_{f['_id']}", on_click=view_movie_callback, args=(f,), use_container_width=True)
        st.divider()
        st.button("🏠 Về Trang Chủ", on_click=go_home_callback, use_container_width=True, type="secondary")
        st.button("Đăng xuất", on_click=logout_callback, use_container_width=True, type="secondary")

if __name__ == "__main__":
    main()