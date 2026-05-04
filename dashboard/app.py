"""
dashboard/app.py — Production-grade Crypto Pulse live dashboard.

Panels:
  - 6 live metric cards  : price, session high/low, VWAP, volume, buy pressure
  - Plotly candlestick   : OHLCV with VWAP overlay + volume subplot
  - Buy/sell gauge       : Plotly indicator
  - Rolling avg chart    : 30 s / 1 min / 5 min MAs
  - Live trades table    : colour-coded by side (green = buy, red = sell)

Config (all via .env):
  DUCKDB_PATH  path to trades.duckdb
"""

import os
import time
from datetime import datetime

import duckdb
import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import streamlit as st
from dotenv import load_dotenv

load_dotenv()

DUCKDB_PATH = os.getenv("DUCKDB_PATH", "data/trades.duckdb")

# ── Page config ───────────────────────────────────────────────────────────────
st.set_page_config(
    page_title="Crypto Pulse | BTC/USDT",
    page_icon="B",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ── Global CSS ────────────────────────────────────────────────────────────────
st.markdown(
    """
    <style>
        /* Base */
        .stApp { background-color: #0d1117; }
        .block-container { padding-top: 1rem; }

        /* Metric cards */
        [data-testid="stMetric"] {
            background: #161b22;
            border: 1px solid #30363d;
            border-radius: 10px;
            padding: 18px 16px 14px 16px;
        }
        [data-testid="stMetricValue"] {
            font-size: 1.35rem !important;
            font-weight: 700 !important;
        }

        /* Big price card */
        .price-card {
            background: #161b22;
            border: 1px solid #30363d;
            border-radius: 10px;
            padding: 18px 16px 14px 16px;
            line-height: 1.2;
        }
        .price-label {
            font-size: 0.72rem;
            font-weight: 600;
            text-transform: uppercase;
            letter-spacing: 1px;
            color: #8b949e;
            margin-bottom: 4px;
        }
        .price-value {
            font-size: 2.1rem;
            font-weight: 800;
            letter-spacing: -1px;
        }
        .price-delta { font-size: 0.85rem; margin-top: 2px; }
        .up   { color: #26a69a; }
        .down { color: #ef5350; }
        .flat { color: #8b949e; }

        /* LIVE badge */
        .badge-live {
            display: inline-block;
            background: rgba(38,166,154,0.15);
            color: #26a69a;
            border: 1px solid #26a69a55;
            border-radius: 20px;
            padding: 3px 10px;
            font-size: 0.72rem;
            font-weight: 700;
            letter-spacing: 1px;
        }
        .badge-stale {
            display: inline-block;
            background: rgba(240,185,11,0.15);
            color: #f0b90b;
            border: 1px solid #f0b90b55;
            border-radius: 20px;
            padding: 3px 10px;
            font-size: 0.72rem;
            font-weight: 700;
        }

        /* Section headers */
        .section-title {
            font-size: 0.78rem;
            font-weight: 700;
            text-transform: uppercase;
            letter-spacing: 1.5px;
            color: #8b949e;
            margin: 0 0 10px 0;
            border-bottom: 1px solid #21262d;
            padding-bottom: 6px;
        }

        /* Sidebar */
        [data-testid="stSidebar"] {
            background: #161b22 !important;
            border-right: 1px solid #30363d;
        }
        [data-testid="stSidebarContent"] { padding-top: 1rem; }

        /* DataFrame */
        [data-testid="stDataFrame"] {
            border: 1px solid #30363d !important;
            border-radius: 8px;
        }

        /* Divider */
        hr { border-color: #21262d !important; }

        /* Hide default chrome */
        #MainMenu, footer, header { visibility: hidden; }
    </style>
    """,
    unsafe_allow_html=True,
)

# ── Session state ─────────────────────────────────────────────────────────────
if "prev_price"    not in st.session_state:
    st.session_state.prev_price    = None
if "session_open"  not in st.session_state:
    st.session_state.session_open  = None
if "tick_count"    not in st.session_state:
    st.session_state.tick_count    = 0

# ── Sidebar ───────────────────────────────────────────────────────────────────
with st.sidebar:
    st.markdown("### Crypto Pulse")
    st.caption("BTC/USDT  ·  Real-time feed")
    st.divider()

    auto_refresh  = st.toggle("Auto-refresh", value=True)
    refresh_secs  = st.slider(
        "Interval (seconds)", 1, 30, 2,
        disabled=not auto_refresh,
    )

    st.divider()
    st.markdown("**Chart window**")
    time_range = st.selectbox(
        "Time range",
        ["1 min", "5 min", "15 min", "1 hour"],
        index=1,
        label_visibility="collapsed",
    )

    # bucket size and lookback in seconds, keyed by range label
    _cfg = {
        "1 min":  ("5 seconds",  60),
        "5 min":  ("15 seconds", 300),
        "15 min": ("30 seconds", 900),
        "1 hour": ("2 minutes",  3600),
    }
    bucket_interval, lookback_secs = _cfg[time_range]

    st.divider()
    st.markdown("**Data source**")
    if os.path.exists(DUCKDB_PATH):
        st.success("DuckDB connected", icon="✅")
    else:
        st.error("Database not found", icon="❌")
        st.code("python mock_pipeline.py --fast", language="bash")

    st.divider()
    st.caption(f"DB: `{DUCKDB_PATH}`")
    st.caption(f"Tick #{st.session_state.tick_count}")
    st.caption(f"Clock: {datetime.now().strftime('%H:%M:%S')}")

# ── DB query helper ───────────────────────────────────────────────────────────
_EMPTY = pd.DataFrame(
    columns=["symbol", "price", "quantity", "trade_time", "is_buyer_maker"]
)


def query_db(sql: str, retries: int = 8, delay: float = 0.15) -> pd.DataFrame:
    """Read-only DuckDB query with retry for Windows file-lock."""
    if not os.path.exists(DUCKDB_PATH):
        return _EMPTY
    last_err = None
    for _ in range(retries):
        conn = None
        try:
            conn = duckdb.connect(DUCKDB_PATH, read_only=True)
            return conn.execute(sql).df()
        except duckdb.IOException as e:
            last_err = e
            time.sleep(delay)
        except Exception:
            return _EMPTY
        finally:
            if conn:
                conn.close()
    return _EMPTY                       # all retries exhausted


# ── SQL definitions ───────────────────────────────────────────────────────────
OHLCV_SQL = f"""
    SELECT
        time_bucket(INTERVAL '{bucket_interval}', trade_time)  AS bucket,
        arg_min(price, trade_time)                             AS open,
        max(price)                                             AS high,
        min(price)                                             AS low,
        arg_max(price, trade_time)                             AS close,
        sum(quantity)                                          AS volume,
        sum(price * quantity) / sum(quantity)                  AS vwap
    FROM trades
    WHERE trade_time >= CURRENT_TIMESTAMP - INTERVAL '{lookback_secs} seconds'
    GROUP BY bucket
    ORDER BY bucket
"""

STATS_SQL = f"""
    SELECT
        arg_max(price, trade_time)                                          AS last_price,
        max(price)                                                          AS session_high,
        min(price)                                                          AS session_low,
        sum(price * quantity) / sum(quantity)                               AS vwap,
        sum(quantity)                                                       AS total_volume,
        count(*)                                                            AS trade_count,
        count(*) FILTER (WHERE is_buyer_maker = false) * 100.0 / count(*)  AS buy_pct
    FROM trades
    WHERE trade_time >= CURRENT_TIMESTAMP - INTERVAL '{lookback_secs} seconds'
"""

MA_SQL = f"""
    SELECT
        trade_time,
        price,
        avg(price) OVER (
            ORDER BY trade_time
            ROWS BETWEEN 5 PRECEDING AND CURRENT ROW
        ) AS ma_fast,
        avg(price) OVER (
            ORDER BY trade_time
            ROWS BETWEEN 11 PRECEDING AND CURRENT ROW
        ) AS ma_mid,
        avg(price) OVER (
            ORDER BY trade_time
            ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
        ) AS ma_slow
    FROM trades
    WHERE trade_time >= CURRENT_TIMESTAMP - INTERVAL '{lookback_secs} seconds'
    ORDER BY trade_time
"""

TRADES_SQL = """
    SELECT trade_time, symbol, price, quantity, is_buyer_maker
    FROM trades
    ORDER BY trade_time DESC
    LIMIT 50
"""

# ── Fetch all data in parallel (DuckDB opens are fast) ───────────────────────
ohlcv_df  = query_db(OHLCV_SQL)
stats_df  = query_db(STATS_SQL)
ma_df     = query_db(MA_SQL)
trades_df = query_db(TRADES_SQL)

st.session_state.tick_count += 1

no_data = (
    stats_df.empty
    or stats_df["last_price"].iloc[0] is None
)

# ── Header row ────────────────────────────────────────────────────────────────
hdr_left, hdr_right = st.columns([5, 1])
with hdr_left:
    st.markdown(
        "<h2 style='margin:0;color:#e6edf3'>Crypto Pulse"
        "<span style='color:#8b949e;font-size:1rem;font-weight:400;margin-left:12px'>"
        "BTC / USDT</span></h2>",
        unsafe_allow_html=True,
    )
with hdr_right:
    badge = (
        '<span class="badge-live">&#9679; LIVE</span>'
        if not no_data
        else '<span class="badge-stale">&#9679; WAITING</span>'
    )
    st.markdown(
        f'<div style="text-align:right;padding-top:14px">{badge}</div>',
        unsafe_allow_html=True,
    )

if no_data:
    st.warning(
        "No data in the selected window. "
        "Run `python mock_pipeline.py --fast` in a separate terminal, then refresh."
    )
    if auto_refresh:
        time.sleep(refresh_secs)
        st.rerun()
    st.stop()

# ── Extract stats ─────────────────────────────────────────────────────────────
s            = stats_df.iloc[0]
last_price   = float(s["last_price"])
session_hi   = float(s["session_high"])
session_lo   = float(s["session_low"])
vwap         = float(s["vwap"])
total_vol    = float(s["total_volume"])
trade_count  = int(s["trade_count"])
buy_pct      = float(s["buy_pct"]) if s["buy_pct"] is not None else 50.0
sell_pct     = 100.0 - buy_pct

# Session open (persists across reruns)
if st.session_state.session_open is None:
    st.session_state.session_open = last_price
session_open = st.session_state.session_open

# Tick-over-tick delta
prev_price   = st.session_state.prev_price or last_price
tick_delta   = last_price - prev_price
tick_pct     = (tick_delta / prev_price * 100) if prev_price else 0
st.session_state.prev_price = last_price

# Session change
sess_delta   = last_price - session_open
sess_pct     = (sess_delta / session_open * 100) if session_open else 0

def _dir(v):
    return "up" if v > 0 else ("down" if v < 0 else "flat")

def _arrow(v):
    return "+" if v >= 0 else ""

# ── Metric row ────────────────────────────────────────────────────────────────
c1, c2, c3, c4, c5, c6 = st.columns(6)

# Card 1: big price card (custom HTML)
with c1:
    dir_cls = _dir(tick_delta)
    st.markdown(
        f"""
        <div class="price-card">
            <div class="price-label">Last Price</div>
            <div class="price-value {dir_cls}">${last_price:,.2f}</div>
            <div class="price-delta {dir_cls}">
                {'&#9650;' if tick_delta >= 0 else '&#9660;'}
                ${abs(tick_delta):.2f} &nbsp;({_arrow(tick_pct)}{tick_pct:.3f}%)
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )

with c2:
    st.metric(
        "Session High",
        f"${session_hi:,.2f}",
        delta=f"{_arrow(session_hi - session_open)}${abs(session_hi - session_open):,.2f}",
    )
with c3:
    st.metric(
        "Session Low",
        f"${session_lo:,.2f}",
        delta=f"{_arrow(session_lo - session_open)}${abs(session_lo - session_open):,.2f}",
        delta_color="inverse",
    )
with c4:
    vwap_diff = last_price - vwap
    st.metric(
        "VWAP",
        f"${vwap:,.2f}",
        delta=f"Price {_arrow(vwap_diff)}${abs(vwap_diff):.2f} vs VWAP",
    )
with c5:
    st.metric(
        "Volume",
        f"{total_vol:.4f} BTC",
        delta=f"{trade_count:,} trades",
    )
with c6:
    st.metric(
        "Buy Pressure",
        f"{buy_pct:.1f}%",
        delta=f"Sell {sell_pct:.1f}%",
        delta_color="off",
    )

st.divider()

# ── Candlestick + Volume chart ────────────────────────────────────────────────
st.markdown('<p class="section-title">Price Action &nbsp;·&nbsp; OHLCV + VWAP</p>', unsafe_allow_html=True)

if len(ohlcv_df) >= 2:
    fig = make_subplots(
        rows=2, cols=1,
        shared_xaxes=True,
        vertical_spacing=0.03,
        row_heights=[0.72, 0.28],
        subplot_titles=("", ""),
    )

    # Candlestick
    fig.add_trace(
        go.Candlestick(
            x=ohlcv_df["bucket"],
            open=ohlcv_df["open"],
            high=ohlcv_df["high"],
            low=ohlcv_df["low"],
            close=ohlcv_df["close"],
            name="OHLCV",
            increasing=dict(line=dict(color="#26a69a"), fillcolor="#26a69a"),
            decreasing=dict(line=dict(color="#ef5350"), fillcolor="#ef5350"),
            whiskerwidth=0.3,
        ),
        row=1, col=1,
    )

    # VWAP overlay
    fig.add_trace(
        go.Scatter(
            x=ohlcv_df["bucket"],
            y=ohlcv_df["vwap"],
            name="VWAP",
            mode="lines",
            line=dict(color="#f0b90b", width=1.5, dash="dot"),
            opacity=0.9,
        ),
        row=1, col=1,
    )

    # Volume bars — green if close >= open, red otherwise
    vol_colors = [
        "#26a69a" if c >= o else "#ef5350"
        for c, o in zip(ohlcv_df["close"], ohlcv_df["open"])
    ]
    fig.add_trace(
        go.Bar(
            x=ohlcv_df["bucket"],
            y=ohlcv_df["volume"],
            name="Volume (BTC)",
            marker_color=vol_colors,
            marker_line_width=0,
            opacity=0.75,
        ),
        row=2, col=1,
    )

    fig.update_layout(
        template="plotly_dark",
        paper_bgcolor="#0d1117",
        plot_bgcolor="#161b22",
        margin=dict(l=0, r=0, t=8, b=0),
        height=430,
        legend=dict(
            orientation="h",
            bgcolor="rgba(0,0,0,0)",
            yanchor="bottom", y=1.01,
            xanchor="right",  x=1,
            font=dict(size=11),
        ),
        xaxis_rangeslider_visible=False,
        hovermode="x unified",
    )
    fig.update_xaxes(
        gridcolor="#21262d",
        showgrid=True,
        zeroline=False,
        tickfont=dict(size=10, color="#8b949e"),
    )
    fig.update_yaxes(
        gridcolor="#21262d",
        showgrid=True,
        zeroline=False,
        tickprefix="$",
        tickfont=dict(size=10, color="#8b949e"),
        row=1, col=1,
    )
    fig.update_yaxes(
        gridcolor="#21262d",
        showgrid=True,
        zeroline=False,
        tickprefix="",
        ticksuffix=" B",
        tickfont=dict(size=10, color="#8b949e"),
        row=2, col=1,
    )

    st.plotly_chart(fig, use_container_width=True)
else:
    st.info(f"Need at least 2 OHLCV buckets — {len(ohlcv_df)} so far. Keep the generator running.")

st.divider()

# ── Lower row: buy/sell gauge | MA chart | live trades ────────────────────────
col_gauge, col_ma, col_trades = st.columns([1, 1.6, 1.6])

# ── Buy/sell gauge ────────────────────────────────────────────────────────────
with col_gauge:
    st.markdown('<p class="section-title">Buy / Sell Pressure</p>', unsafe_allow_html=True)

    gauge_color = "#26a69a" if buy_pct >= 50 else "#ef5350"
    gauge_fig = go.Figure(go.Indicator(
        mode="gauge+number+delta",
        value=buy_pct,
        delta=dict(reference=50, valueformat=".1f", suffix="%"),
        number=dict(suffix="% buy", font=dict(size=26, color=gauge_color)),
        gauge=dict(
            axis=dict(
                range=[0, 100],
                tickvals=[0, 25, 50, 75, 100],
                ticktext=["0", "25", "50", "75", "100"],
                tickcolor="#8b949e",
                tickfont=dict(size=10),
            ),
            bar=dict(color=gauge_color, thickness=0.25),
            bgcolor="#161b22",
            bordercolor="#30363d",
            borderwidth=1,
            steps=[
                dict(range=[0,  40], color="#3d1a1a"),
                dict(range=[40, 60], color="#1a2233"),
                dict(range=[60, 100], color="#1a3d2e"),
            ],
            threshold=dict(
                line=dict(color="#f0b90b", width=2),
                thickness=0.8,
                value=50,
            ),
        ),
    ))
    gauge_fig.update_layout(
        template="plotly_dark",
        paper_bgcolor="#0d1117",
        plot_bgcolor="#0d1117",
        height=230,
        margin=dict(l=20, r=20, t=20, b=10),
        font=dict(color="#e6edf3"),
    )
    st.plotly_chart(gauge_fig, use_container_width=True)

    # Mini stats beneath gauge
    if not ohlcv_df.empty:
        recent_6 = ohlcv_df.tail(6)
        avg_vol   = recent_6["volume"].mean()
        price_rng = recent_6["high"].max() - recent_6["low"].min()
        st.markdown(
            f"<div style='font-size:0.8rem;color:#8b949e;line-height:2'>"
            f"Avg bucket vol &nbsp;<b style='color:#e6edf3'>{avg_vol:.5f} BTC</b><br>"
            f"Range (6 buckets) &nbsp;<b style='color:#e6edf3'>${price_rng:,.2f}</b><br>"
            f"Buckets &nbsp;<b style='color:#e6edf3'>{len(ohlcv_df)}</b> &nbsp;&nbsp;"
            f"Window &nbsp;<b style='color:#e6edf3'>{time_range}</b>"
            f"</div>",
            unsafe_allow_html=True,
        )

# ── Moving averages chart ─────────────────────────────────────────────────────
with col_ma:
    st.markdown('<p class="section-title">Moving Averages &nbsp;·&nbsp; 6 / 12 / 30 ticks</p>', unsafe_allow_html=True)

    if len(ma_df) >= 6:
        ma_fig = go.Figure()
        ma_fig.add_trace(go.Scatter(
            x=ma_df["trade_time"], y=ma_df["price"],
            name="Price",
            mode="lines",
            line=dict(color="#30363d", width=1),
            opacity=0.5,
        ))
        ma_fig.add_trace(go.Scatter(
            x=ma_df["trade_time"], y=ma_df["ma_fast"],
            name="MA-6",
            mode="lines",
            line=dict(color="#58a6ff", width=1.5),
        ))
        ma_fig.add_trace(go.Scatter(
            x=ma_df["trade_time"], y=ma_df["ma_mid"],
            name="MA-12",
            mode="lines",
            line=dict(color="#f0b90b", width=1.5),
        ))
        ma_fig.add_trace(go.Scatter(
            x=ma_df["trade_time"], y=ma_df["ma_slow"],
            name="MA-30",
            mode="lines",
            line=dict(color="#bc8cff", width=1.5),
        ))
        ma_fig.update_layout(
            template="plotly_dark",
            paper_bgcolor="#0d1117",
            plot_bgcolor="#161b22",
            height=310,
            margin=dict(l=0, r=0, t=4, b=0),
            legend=dict(
                orientation="h",
                bgcolor="rgba(0,0,0,0)",
                yanchor="bottom", y=1.0,
                xanchor="right",  x=1,
                font=dict(size=10),
            ),
            hovermode="x unified",
        )
        ma_fig.update_xaxes(gridcolor="#21262d", tickfont=dict(size=9, color="#8b949e"))
        ma_fig.update_yaxes(gridcolor="#21262d", tickprefix="$", tickfont=dict(size=9, color="#8b949e"))
        st.plotly_chart(ma_fig, use_container_width=True)
    else:
        st.info(f"Need 30 trades for MA-30 — {len(ma_df)} so far.")

# ── Live trades table ─────────────────────────────────────────────────────────
with col_trades:
    st.markdown('<p class="section-title">Live Trades &nbsp;·&nbsp; Last 50</p>', unsafe_allow_html=True)

    if not trades_df.empty:
        display = trades_df.copy()
        display["Side"]       = display["is_buyer_maker"].map({False: "BUY", True: "SELL"})
        display["Price"]      = display["price"].map(lambda p: f"${p:,.2f}")
        display["Qty (BTC)"]  = display["quantity"].map(lambda q: f"{q:.6f}")
        display["Time"]       = display["trade_time"].dt.strftime("%H:%M:%S")
        display["Pair"]       = display["symbol"]

        tbl = display[["Time", "Pair", "Price", "Qty (BTC)", "Side"]]

        def _row_color(row):
            if row["Side"] == "BUY":
                bg = "rgba(38,166,154,0.10)"
                fg = "#26a69a"
            else:
                bg = "rgba(239,83,80,0.10)"
                fg = "#ef5350"
            styles = [f"background-color:{bg}" for _ in row]
            # colour just the Side cell more strongly
            styles[-1] = f"background-color:{bg};color:{fg};font-weight:700"
            return styles

        st.dataframe(
            tbl.style.apply(_row_color, axis=1),
            use_container_width=True,
            height=310,
            hide_index=True,
        )
    else:
        st.info("No trades yet.")

# ── Footer ────────────────────────────────────────────────────────────────────
st.divider()
st.markdown(
    f"<div style='font-size:0.72rem;color:#8b949e;text-align:center'>"
    f"Crypto Pulse &nbsp;&#183;&nbsp; "
    f"Window: <b>{time_range}</b> &nbsp;&#183;&nbsp; "
    f"Bucket: <b>{bucket_interval}</b> &nbsp;&#183;&nbsp; "
    f"Refresh: <b>{refresh_secs}s</b> &nbsp;&#183;&nbsp; "
    f"Tick: <b>#{st.session_state.tick_count}</b> &nbsp;&#183;&nbsp; "
    f"Updated: <b>{datetime.now().strftime('%H:%M:%S.%f')[:-3]}</b>"
    f"</div>",
    unsafe_allow_html=True,
)

# ── Auto-refresh ──────────────────────────────────────────────────────────────
if auto_refresh:
    time.sleep(refresh_secs)
    st.rerun()
