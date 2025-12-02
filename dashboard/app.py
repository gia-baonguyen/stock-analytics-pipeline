import streamlit as st
import redis
import psycopg2
import pandas as pd
import json
import time
import plotly.graph_objects as go
from datetime import datetime

# === CẤU HÌNH ===
REDIS_HOST = 'localhost'
DB_HOST = 'localhost'
DB_NAME = 'stock_db'
DB_USER = 'postgres'
DB_PASS = 'password'

st.set_page_config(page_title="Real-time Stock Dashboard", layout="wide")
st.title("🚀 Real-time Stock Analytics Pipeline")

# --- KẾT NỐI DATA SOURCES ---
@st.cache_resource
def get_redis_client():
    return redis.Redis(host=REDIS_HOST, port=6379, db=0)

@st.cache_resource
def get_db_connection():
    return psycopg2.connect(
        host=DB_HOST, database=DB_NAME, user=DB_USER, password=DB_PASS
    )

try:
    r = get_redis_client()
    conn = get_db_connection()
except Exception as e:
    st.error(f"❌ Lỗi kết nối: {e}")
    st.stop()

# --- HÀM LẤY DANH SÁCH MÃ CHỨNG KHOÁN (MỚI) ---
def get_active_symbols():
    """Quét DB để lấy danh sách các mã đã có dữ liệu"""
    try:
        query = "SELECT DISTINCT symbol FROM market_candles ORDER BY symbol"
        df = pd.read_sql(query, conn)
        symbols = df['symbol'].tolist()
        
        # Nếu DB chưa có gì (lần đầu chạy), trả về list mặc định để không lỗi
        if not symbols:
            return ["VN30", "VCB", "FPT", "MWG"]
        return symbols
    except Exception:
        # Fallback nếu lỗi query
        return ["VN30", "VCB", "FPT", "MWG"]

# --- SIDEBAR ---
st.sidebar.header("Cấu hình")
view_mode = st.sidebar.radio("Chế độ xem:", ["Live Streaming (Redis)", "Lịch sử (TimescaleDB)"])

# --- CẬP NHẬT: Dùng Selectbox thay vì Text Input ---
available_symbols = get_active_symbols()
symbol = st.sidebar.selectbox("Chọn Mã Chứng Khoán:", available_symbols)

# --- HÀM VẼ BIỂU ĐỒ NẾN ---
def plot_candle(df, title):
    fig = go.Figure(data=[go.Candlestick(
        x=df['time'],
        open=df['open'], high=df['high'],
        low=df['low'], close=df['close']
    )])
    fig.update_layout(title=title, height=500)
    return fig

# --- LOGIC HIỂN THỊ ---
placeholder = st.empty()

if view_mode == "Live Streaming (Redis)":
    st.sidebar.success(f"Đang theo dõi {symbol} từ RAM...")
    
    # Vòng lặp refresh liên tục
    while True:
        with placeholder.container():
            # 1. Lấy giá hiện tại
            price = r.get(f"ticker:{symbol}:price")
            current_price = float(price) if price else 0.0
            
            # 2. Lấy dữ liệu biểu đồ
            chart_data = r.lrange(f"ticker:{symbol}:chart", 0, -1)
            
            # Metric lớn
            col1, col2 = st.columns(2)
            col1.metric(f"Giá {symbol}", f"{current_price:,.2f}")
            col1.caption(f"Last Update: {datetime.now().strftime('%H:%M:%S')}")
            
            if chart_data:
                # Parse JSON
                data_list = [json.loads(d) for d in chart_data]
                df = pd.DataFrame(data_list)
                
                # Vẽ biểu đồ (Đã fix lỗi Duplicate ID bằng key)
                st.plotly_chart(
                    plot_candle(df, f"{symbol} - Live 1 Minute Candles"), 
                    use_container_width=True,
                    key=f"live_{symbol}_{time.time()}" 
                )
                
                with st.expander("Xem dữ liệu thô"):
                    st.dataframe(df.sort_values('time', ascending=False).head(10))
            else:
                st.warning(f"Chưa có dữ liệu live cho mã {symbol}. Đợi Spark tính toán...")
                
        time.sleep(1) 

else: # Chế độ xem Lịch sử
    st.sidebar.info("Truy vấn từ đĩa cứng (TimescaleDB)...")
    
    days = st.sidebar.slider("Khoảng thời gian (ngày):", 1, 30, 7)
    
    if st.button("Tải dữ liệu"):
        query = f"""
            SELECT time, open, high, low, close, volume 
            FROM market_candles 
            WHERE symbol = '{symbol}' 
            AND time > NOW() - INTERVAL '{days} days'
            ORDER BY time DESC
        """
        df = pd.read_sql(query, conn)
        
        if not df.empty:
            st.plotly_chart(plot_candle(df, f"{symbol} - History ({days} days)"), use_container_width=True)
            st.dataframe(df)
        else:
            st.info(f"Không tìm thấy dữ liệu lịch sử cho {symbol}.")