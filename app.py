import threading, time, json, websocket, logging, sqlite3, os, atexit, urllib.request, gzip, zlib
from datetime import datetime
import plotly.graph_objs as go
from dash import Dash, dcc, html
from dash.dependencies import Input, Output
from collections import deque

# Logging: INFO seviyesinde (debug logları kapalı)
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# ================= AYARLAR =================
MAX_POINTS = 43200  # 30 gün @ 60s = 43200 kayıt
EXCHANGES = {
    "Binance": "wss://stream.binance.com:9443/ws/xrpusdt@trade",
    "Kraken": "wss://ws.kraken.com",
    "Coinbase": "wss://ws-feed.exchange.coinbase.com",
    "Bybit": "wss://stream.bybit.com/v5/public/spot",
    "OKX": "wss://ws.okx.com:8443/ws/v5/public",
    "Upbit": "wss://api.upbit.com/websocket/v1"
}

app = Dash(__name__)
server = app.server

# ================= SHARED STATE (SQLite) =================
DB_FILE = "/tmp/xrp_cvd.db"

def init_db():
    """SQLite database'i initialize et - multi-process safe."""
    conn = sqlite3.connect(DB_FILE)
    c = conn.cursor()
    
    # Data table
    c.execute('''CREATE TABLE IF NOT EXISTS cvd_data (
        exchange TEXT,
        timestamp DATETIME,
        delta REAL,
        PRIMARY KEY (exchange, timestamp)
    )''')
    
    # Price table
    c.execute('''CREATE TABLE IF NOT EXISTS price_data (
        timestamp DATETIME PRIMARY KEY,
        avg_price REAL
    )''')
    
    # Cleanup eski data (600 maksimum tutmak için)
    for exchange in EXCHANGES.keys():
        c.execute(f'''DELETE FROM cvd_data WHERE exchange = ? AND timestamp NOT IN (
            SELECT timestamp FROM cvd_data WHERE exchange = ? 
            ORDER BY timestamp DESC LIMIT ?
        )''', (exchange, exchange, MAX_POINTS))
    
    c.execute(f'''DELETE FROM price_data WHERE timestamp NOT IN (
        SELECT timestamp FROM price_data 
        ORDER BY timestamp DESC LIMIT ?
    )''', (MAX_POINTS,))
    
    conn.commit()
    conn.close()
    logger.info("Database initialized")

init_db()

def get_cvd_data(exchange):
    """Exchange'in tüm CVD verisini al."""
    try:
        conn = sqlite3.connect(DB_FILE)
        c = conn.cursor()
        c.execute('SELECT timestamp, delta FROM cvd_data WHERE exchange = ? ORDER BY timestamp', (exchange,))
        rows = c.fetchall()
        conn.close()
        return rows
    except Exception as e:
        logger.error(f"DB read error: {e}")
        return []

def add_cvd_data(exchange, timestamp, delta):
    """CVD verisini ekle."""
    try:
        conn = sqlite3.connect(DB_FILE)
        c = conn.cursor()
        c.execute('INSERT OR REPLACE INTO cvd_data VALUES (?, ?, ?)', 
                  (exchange, timestamp, delta))
        conn.commit()
        conn.close()
    except Exception as e:
        logger.error(f"DB write error: {e}")

def add_price_data(timestamp, avg_price):
    """Ortalama fiyat verisini ekle."""
    try:
        conn = sqlite3.connect(DB_FILE)
        c = conn.cursor()
        c.execute('INSERT OR REPLACE INTO price_data VALUES (?, ?)', 
                  (timestamp, avg_price))
        conn.commit()
        conn.close()
    except Exception as e:
        logger.error(f"DB write error (price): {e}")

def get_price_data():
    """Tüm fiyat verisini al."""
    try:
        conn = sqlite3.connect(DB_FILE)
        c = conn.cursor()
        c.execute('SELECT timestamp, avg_price FROM price_data ORDER BY timestamp')
        rows = c.fetchall()
        conn.close()
        return rows
    except Exception as e:
        logger.error(f"DB read error (price): {e}")
        return []

# In-memory cache (DB query'den daha hızlı)
data_cache = {name: deque(maxlen=MAX_POINTS) for name in EXCHANGES.keys()}
temp_buffer = {name: 0.0 for name in EXCHANGES.keys()}
price_cache = deque(maxlen=MAX_POINTS)
# Sadece Binance'den fiyat alıyoruz (uygulamayı hafifletmek için)
price_buffer = {"Binance": []}  # list of prices for Binance only
lock = threading.Lock()
cache_lock = threading.Lock()

# ================= WEBSOCKET İŞLEMLERİ =================
def start_ws(name, url):
    message_count = {"total": 0, "trades": 0, "other": 0}
    
    def on_message(ws, message):
        global temp_buffer
        message_count["total"] += 1
        
        try:
            # WebSocket message may be bytes (possibly compressed). Try to decode.
            raw_msg = message
            if isinstance(message, (bytes, bytearray)):
                try:
                    message = message.decode('utf-8')
                except Exception:
                    try:
                        message = gzip.decompress(message).decode('utf-8')
                    except Exception:
                        try:
                            message = zlib.decompress(message, 16+zlib.MAX_WBITS).decode('utf-8')
                        except Exception as e:
                            logger.debug(f"{name}: could not decode binary message: {e}")
                            return

            data = json.loads(message)
            delta = 0
            is_trade = False
            
            if name == "Binance":
                # Binance: her gelen message bir trade'dir
                if 'q' in data and 'm' in data:
                    qty = float(data['q'])
                    delta = qty if data['m'] else -qty
                    is_trade = True
                    message_count["trades"] += 1
                    # Fiyat topla
                    if 'p' in data:
                        try:
                            price = float(data['p'])
                            price_buffer[name].append(price)
                        except (ValueError, TypeError):
                            pass
                else:
                    message_count["other"] += 1
                    logger.debug(f"Binance: non-trade message: {list(data.keys())}")
                    
            elif name == "Bybit":
                # Bybit: subscription response kontrolü
                if data.get("op") == "subscribe" or "success" in data:
                    message_count["other"] += 1
                    logger.info(f"Bybit: Subscription response: success={data.get('success', data.get('ret'))}")
                    return
                
                # Bybit: heartbeat/pong mesaj'ları
                if "topic" not in data or "data" not in data:
                    message_count["other"] += 1
                    logger.debug(f"Bybit: Non-trade message: {list(data.keys())}")
                    return
                
                # Bybit: gerçek trade mesaj'ları
                if "data" in data:
                    trades = data['data'] if isinstance(data['data'], list) else [data['data']]
                    for t in trades:
                        if 'v' in t and 'S' in t and 'p' in t:  # valid trade check
                            v = float(t['v'])
                            side = str(t['S']).lower()
                            trade_delta = -v if side == 'sell' else v
                            delta += trade_delta
                            is_trade = True
                    
                    if is_trade:
                        message_count["trades"] += 1
                        logger.debug(f"Bybit: {len(trades)} trade(s) parsed, total delta={delta}")
                    else:
                        message_count["other"] += 1
                        logger.debug(f"Bybit: Invalid trade format in data")
                    
            elif name == "Coinbase":
                # Coinbase: subscription/heartbeat kontrolü
                msg_type = data.get("type", "unknown")
                
                if msg_type in ["subscriptions", "heartbeat"]:
                    message_count["other"] += 1
                    logger.info(f"Coinbase: {msg_type} message received")
                    return
                
                # Coinbase: match mesaj'ları
                if msg_type in ["match", "last_match"]:
                    if "size" in data and "side" in data:
                        size = float(data['size'])
                        side = data['side'].lower()
                        delta = size if side == 'buy' else -size
                        is_trade = True
                        message_count["trades"] += 1
                        logger.debug(f"Coinbase: match parsed, side={side}, size={size}, delta={delta}")
                    else:
                        message_count["other"] += 1
                        logger.warning(f"Coinbase: match message missing size/side: {list(data.keys())}")
                else:
                    message_count["other"] += 1
                    logger.debug(f"Coinbase: Non-trade message type: {msg_type}")
                        
            elif name == "OKX":
                # OKX: subscription response kontrolü
                if data.get("op") == "subscribe" or "code" in data:
                    message_count["other"] += 1
                    logger.info(f"OKX: Subscription response: code={data.get('code')}")
                    return
                
                # OKX: trade mesaj'ları
                if "data" in data and isinstance(data["data"], list):
                    trades = data["data"]
                    for t in trades:
                        if "sz" in t and "side" in t:
                            try:
                                sz = float(t["sz"])
                                side = str(t["side"]).lower()
                                trade_delta = sz if side == "buy" else -sz
                                delta += trade_delta
                                is_trade = True
                            except (ValueError, TypeError):
                                continue
                    
                    if is_trade:
                        message_count["trades"] += 1
                        logger.debug(f"OKX: {len(trades)} trade(s) parsed, total delta={delta}")
                    else:
                        message_count["other"] += 1
                        logger.debug(f"OKX: Invalid trade format in data")
                else:
                    message_count["other"] += 1
                    logger.debug(f"OKX: Non-trade message: {list(data.keys())}")
                        
            elif name == "Upbit":
                # Upbit websocket: messages can be dict or list; look for trade fields
                msg = data[0] if isinstance(data, list) and len(data) > 0 else data
                
                # Recognize trade by presence of trade fields
                if isinstance(msg, dict):
                    # Try several common volume keys
                    vol = None
                    for k in ("trade_volume", "volume", "trade_amount", "tv", "v"):
                        if k in msg:
                            try:
                                vol = float(msg[k])
                                break
                            except Exception:
                                vol = None
                    if vol is None:
                        # Fallback: try to parse numeric-looking fields
                        for k, v in msg.items():
                            if isinstance(v, (int, float)) and k.lower().find('volume') >= 0:
                                vol = float(v)
                                break

                    if vol is None:
                        message_count["other"] += 1
                        logger.debug(f"Upbit: No volume field found")
                    else:
                        # Check 'ab' field (Upbit's ask_bid field)
                        side = (msg.get('ab') or msg.get('ask_bid') or msg.get('side') or msg.get('bs') or '').upper()
                        
                        if side in ('BID', 'BUY', 'B'):
                            delta = vol
                        else:
                            delta = -vol
                        is_trade = True
                        message_count["trades"] += 1
                        logger.debug(f"Upbit: side={side}, vol={vol}, delta={delta}")
                else:
                    message_count["other"] += 1
                    logger.debug(f"Upbit: Non-dict message type: {type(msg)}")
                        
            elif name == "Kraken":
                # Kraken: subscription response kontrolü
                if isinstance(data, dict):
                    if "subscription" in data or "subscriptionStatus" in data:
                        message_count["other"] += 1
                        logger.info(f"Kraken: Subscription response: {data}")
                        return
                
                # Kraken: trade mesaj'ları [channel_name, [[trades]], subscription_info]
                if isinstance(data, list) and len(data) > 1:
                    if isinstance(data[1], list) and isinstance(data[1][0], (list, tuple)):
                        for t in data[1]:
                            if len(t) >= 4:
                                try:
                                    volume = float(t[1])
                                    side = str(t[3]).lower()
                                    trade_delta = -volume if side == 's' else volume
                                    delta += trade_delta
                                    is_trade = True
                                except (ValueError, IndexError):
                                    continue
                        
                        if is_trade:
                            message_count["trades"] += 1
                            logger.debug(f"Kraken: {len(data[1])} trade(s) parsed, total delta={delta}")
                        else:
                            message_count["other"] += 1
                    else:
                        message_count["other"] += 1
                        logger.debug(f"Kraken: Non-trade message format")
                else:
                    message_count["other"] += 1
            
            # Buffer'a ekle
            if delta != 0:
                with lock:
                    temp_buffer[name] += delta
                    
        except json.JSONDecodeError:
            logger.error(f"{name}: Invalid JSON: {message[:100]}")
        except Exception as e:
            logger.error(f"{name} parse error: {type(e).__name__}: {str(e)[:100]}")

    def on_open(ws):
        logger.info(f"{name} WebSocket bağlandı, subscription gönderiliyor...")
        message_count["total"] = 0
        message_count["trades"] = 0
        message_count["other"] = 0
        time.sleep(0.5)
        
        try:
            if name == "Bybit":
                ws.send(json.dumps({"op": "subscribe", "args": ["publicTrade.XRPUSDT"]}))
                logger.info(f"{name}: Subscribe message sent")
            elif name == "Coinbase":
                ws.send(json.dumps({"type": "subscribe", "product_ids": ["XRP-USD"], "channels": ["matches"]}))
                logger.info(f"{name}: Subscribe message sent")
            elif name == "Kraken":
                ws.send(json.dumps({"event": "subscribe", "pair": ["XRP/USD"], "subscription": {"name": "trade"}}))
                logger.info(f"{name}: Subscribe message sent")
            elif name == "OKX":
                ws.send(json.dumps({"op": "subscribe", "args": [{"channel": "trades", "instId": "XRP-USDT"}]}))
                logger.info(f"{name}: Subscribe message sent")
            elif name == "Upbit":
                # Upbit requires an array subscription message. Subscribe to trade for KRW-XRP
                try:
                    sub_msg = [
                        {"ticket": "xrp_sub"},
                        {"type": "trade", "codes": ["KRW-XRP"]},
                        {"format": "SIMPLE"}
                    ]
                    ws.send(json.dumps(sub_msg))
                    logger.info(f"{name}: Subscribe message sent: KRW-XRP")
                except Exception as e:
                    logger.error(f"{name} subscribe send error: {e}")
        except Exception as e:
            logger.error(f"{name} subscription error: {e}")

    def on_error(ws, error):
        logger.error(f"{name} WebSocket error: {error}")
    
    def on_close(ws, *args):
        logger.warning(f"{name} WebSocket kapandı (trades={message_count['trades']}), yeniden bağlanmayı deniyor...")

    while True:
        try:
            ws = websocket.WebSocketApp(
                url,
                on_message=on_message,
                on_open=on_open,
                on_error=on_error,
                on_close=on_close
            )
            ws.run_forever(ping_interval=25)
        except Exception as e:
            logger.error(f"{name} WebSocket exception: {e}, 5 saniye sonra retry...")
            time.sleep(5)

# ================= RAM KAYIT SİSTEMİ (KALP ATIŞI) =================
def background_aggregator():
    while True:
        time.sleep(60)
        ts = datetime.now().isoformat()
        with lock:
            for name in EXCHANGES.keys():
                # temp_buffer'daki delta'yı database'e ekle
                delta = temp_buffer[name]
                add_cvd_data(name, ts, delta)
                temp_buffer[name] = 0.0
                
                # Cache'i güncelle
                with cache_lock:
                    data_cache[name].append((ts, delta))
            
            # Ortalama fiyatı sadece Binance verisinden hesapla ve kaydet
            if price_buffer.get("Binance"):
                try:
                    avg_price = sum(price_buffer["Binance"]) / len(price_buffer["Binance"]) 
                    price_buffer["Binance"] = []
                    add_price_data(ts, avg_price)
                    with cache_lock:
                        price_cache.append((ts, avg_price))
                except Exception as e:
                    logger.error(f"Price aggregation error: {e}")

# Servisleri başlat
for ename, eurl in EXCHANGES.items():
    threading.Thread(target=start_ws, args=(ename, eurl), daemon=True).start()
threading.Thread(target=background_aggregator, daemon=True).start()

# ================= DASH ARAYÜZÜ =================
app.layout = html.Div([
    html.H2("XRP GLOBAL CVD - REAL-TIME SYNC (RAM BASED)", 
            style={'color': '#00ffcc', 'textAlign': 'center', 'fontFamily': 'sans-serif'}),
    dcc.Graph(id='live-graph', config={'displayModeBar': False}),
    dcc.Interval(id='graph-update', interval=5000)
], style={'backgroundColor': '#000', 'minHeight': '100vh', 'padding': '10px'})

@app.callback(Output('live-graph', 'figure'), [Input('graph-update', 'n_intervals')])
def update_graph(n):
    fig = go.Figure()
    colors = {"Binance": "#F3BA2F", "Kraken": "#9D4EDD", "Coinbase": "#00D9FF", "Bybit": "#FF6600", "OKX": "#FF1493", "Upbit": "#00FF66"}

    # Tüm exchange verilerini topla (total CVD hesaplamak için)
    all_timestamps = set()
    exchange_data = {}

    for name in EXCHANGES.keys():
        # Cache'ten veya DB'den veri al
        with cache_lock:
            if len(data_cache[name]) > 0:
                points = list(data_cache[name])
            else:
                points = get_cvd_data(name)
        
        if len(points) < 1:
            continue
        
        # Delta dict'i oluştur (total hesaplamak için)
        exchange_data[name] = {pt[0]: pt[1] for pt in points}
        all_timestamps.update([pt[0] for pt in points])
        
        times = []
        cumulative_values = []
        running_sum = 0
        
        # Delta'lardan cumulative hesapla (runtime'da)
        for item in points:
            if isinstance(item, tuple) and len(item) >= 2:
                ts, delta = item[0], item[1]
            else:
                continue
                
            try:
                delta = float(delta)
                running_sum += delta
                times.append(ts)
                cumulative_values.append(running_sum)
            except (ValueError, TypeError):
                continue
        
        if not cumulative_values:
            continue
        
        # İlk değerden başlat
        base_val = cumulative_values[0]
        y_vals = [v - base_val for v in cumulative_values]
        
        fig.add_trace(go.Scatter(
            x=times, y=y_vals, name=name,
            mode='lines', line=dict(width=3, color=colors.get(name)),
            connectgaps=True
        ))

    # Tüm borsaların toplam CVD'si
    if exchange_data and all_timestamps:
        sorted_timestamps = sorted(list(all_timestamps))
        total_times = []
        total_cumulative = []
        total_running_sum = 0
        
        for ts in sorted_timestamps:
            total_delta = sum(exchange_data[name].get(ts, 0) for name in exchange_data.keys())
            total_running_sum += total_delta
            total_times.append(ts)
            total_cumulative.append(total_running_sum)
        
        if total_cumulative:
            base_val = total_cumulative[0]
            y_vals = [v - base_val for v in total_cumulative]
            
            fig.add_trace(go.Scatter(
                x=total_times, y=y_vals, name="TOTAL CVD",
                mode='lines', line=dict(width=5, color='#FFFFFF', dash='dash'),
                connectgaps=True
            ))

    # XRP ortalama fiyat
    with cache_lock:
        if len(price_cache) > 0:
            price_points = list(price_cache)
        else:
            price_points = get_price_data()
    
    if price_points:
        price_times = [pt[0] for pt in price_points]
        price_vals = [pt[1] for pt in price_points]
        
        fig.add_trace(go.Scatter(
            x=price_times, y=price_vals, name="XRP Price",
            mode='lines', line=dict(width=3, color='#FFD700'),
            connectgaps=True,
            yaxis='y2'  # Secondary axis
        ))

    fig.update_layout(
        template='plotly_dark', uirevision='constant', height=750,
        xaxis=dict(gridcolor='#222', zeroline=False),
        yaxis=dict(side="left", gridcolor='#222', zeroline=True, zerolinecolor='#666', title='CVD'),
        yaxis2=dict(side="right", gridcolor='#222', zeroline=False, title='Price (USD)', overlaying='y'),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="center", x=0.5),
        margin=dict(l=10, r=10, t=50, b=10)
    )
    return fig

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=8080, debug=False)
