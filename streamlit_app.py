import sqlite3
import math
import html
import json
import os
import urllib.parse
import threading
import time
import uuid
import requests
import websocket
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

import ccxt
import numpy as np
import pandas as pd
import streamlit as st
import streamlit.components.v1 as components
import yfinance as yf
from streamlit_autorefresh import st_autorefresh


# ============================================================
# MONEY MAKER AI V24 — LIVE LAST-TRADE PRICES + BACKGROUND SCANNER
# KuCoin Spot + KuCoin Futures + Stocks
# Fast / Medium Scalping / Day Trading / Swing Trading
# Organized results table
# ADX + Relative Volume + RSI
# Analysis only - NO automatic orders
# ============================================================

APP_TITLE = "💰 MONEY MAKER AI V24"
DB_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "money_maker_history.db")

st.set_page_config(
    page_title=APP_TITLE,
    page_icon="💰",
    layout="wide"
)

# Background scanner: keeps Streamlit free to repaint live KuCoin prices.
_SCAN_EXECUTOR = ThreadPoolExecutor(max_workers=3, thread_name_prefix="mm-scan")

# Original CSS/background styling preserved.
st.markdown("""
<style>
.block-container {
    padding-top: 1rem;
    padding-left: 0.65rem;
    padding-right: 0.65rem;
    max-width: 100%;
}
[data-testid="stMetric"] {
    padding: 7px 9px;
    border: 1px solid rgba(128,128,128,.22);
    border-radius: 9px;
}
[data-testid="stMetricValue"] {
    font-size: 1.15rem;
}
[data-testid="stMetricLabel"] {
    font-size: .78rem;
}
.result-card {
    border: 1px solid rgba(128,128,128,.28);
    border-radius: 12px;
    padding: 12px;
    margin-bottom: 12px;
}
.indicator-title {
    font-size: .75rem;
    opacity: .75;
    margin-bottom: 2px;
}
.indicator-value {
    font-size: 1rem;
    font-weight: 700;
}
.small-note {
    font-size: .78rem;
    opacity: .8;
}

/* Prevent Streamlit from fading the page while a script rerun is active.
   This targets stale/running content only; it does not change the theme. */
[data-testid="stAppViewBlockContainer"],
[data-testid="stAppViewBlockContainer"][data-stale="true"],
[data-testid="stAppViewContainer"],
[data-testid="stVerticalBlock"],
.stApp,
.stApp * {
    transition-property: none !important;
}
[data-testid="stAppViewBlockContainer"][data-stale="true"],
[data-testid="stAppViewContainer"][data-stale="true"],
[data-stale="true"] {
    opacity: 1 !important;
    filter: none !important;
}
.stApp[data-test-script-state="running"],
.stApp[data-test-script-state="running"] [data-testid="stAppViewBlockContainer"],
[data-testid="stApp"][data-test-script-state="running"] {
    opacity: 1 !important;
    filter: none !important;
}
div[data-testid="stExpander"] {
    border-radius: 10px;
}
</style>
""", unsafe_allow_html=True)


TIMEFRAMES = ["1m", "5m", "15m", "30m", "1h", "4h", "1d"]

STRATEGIES = {
    "Fast Scalping": {
        "entry": "1m", "confirm": "5m",
        "required_score": 0.70, "min_adx": 15,
        "min_volume": 1.20, "atr_multiplier": 1.35,
        "stop_atr_multiplier": 1.35,
        "tp1_atr_multiplier": 1.50,
        "tp2_atr_multiplier": 2.80,
        "duration": "1–15 minutes",
        "description": "Very short-term opportunities."
    },
    "Medium Scalping": {
        "entry": "5m", "confirm": "15m",
        "required_score": 0.72, "min_adx": 18,
        "min_volume": 1.15, "atr_multiplier": 1.55,
        "stop_atr_multiplier": 1.55,
        "tp1_atr_multiplier": 1.70,
        "tp2_atr_multiplier": 3.10,
        "duration": "15–60 minutes",
        "description": "Short-term intraday opportunities."
    },
    "Day Trading": {
        "entry": "15m", "confirm": "1h",
        "required_score": 0.75, "min_adx": 20,
        "min_volume": 1.20, "atr_multiplier": 1.5,
        "stop_atr_multiplier": 1.5,
        "tp1_atr_multiplier": 1.5,
        "tp2_atr_multiplier": 3.0,
        "duration": "1–8 hours",
        "description": "Intraday market movements."
    },
    "Swing Trading": {
        "entry": "4h", "confirm": "1d",
        "required_score": 0.75, "min_adx": 20,
        "min_volume": 1.10, "atr_multiplier": 2.0,
        "stop_atr_multiplier": 2.0,
        "tp1_atr_multiplier": 2.0,
        "tp2_atr_multiplier": 4.0,
        "duration": "Several days",
        "description": "Multi-day market movements."
    }
}


# ============================================================
# DATABASE
# ============================================================

def init_db():
    conn = sqlite3.connect(DB_FILE, timeout=30)
    try:
        conn.execute("PRAGMA busy_timeout = 30000")
        conn.execute("""
            CREATE TABLE IF NOT EXISTS app_settings (
                setting_key TEXT PRIMARY KEY,
                setting_value TEXT
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS signals (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TEXT,
                symbol TEXT,
                market TEXT,
                timeframe TEXT,
                signal TEXT,
                direction TEXT,
                entry REAL,
                tp1 REAL,
                tp2 REAL,
                stop_loss REAL,
                adx REAL,
                quality TEXT,
                confirmed TEXT,
                price REAL,
                confidence REAL,
                rel_volume REAL,
                rsi REAL
            )
        """)

        existing = {
            row[1] for row in
            conn.execute("PRAGMA table_info(signals)").fetchall()
        }

        required = {
            "timestamp": "TEXT",
            "symbol": "TEXT",
            "market": "TEXT",
            "timeframe": "TEXT",
            "signal": "TEXT",
            "direction": "TEXT",
            "entry": "REAL",
            "tp1": "REAL",
            "tp2": "REAL",
            "stop_loss": "REAL",
            "adx": "REAL",
            "quality": "TEXT",
            "confirmed": "TEXT DEFAULT 'NO'",
            "price": "REAL",
            "confidence": "REAL",
            "rel_volume": "REAL",
            "rsi": "REAL"
        }

        for column, column_type in required.items():
            if column not in existing:
                conn.execute(
                    f"ALTER TABLE signals ADD COLUMN "
                    f"{column} {column_type}"
                )

        conn.commit()
    finally:
        conn.close()


def get_app_setting(key, default=None):
    conn = sqlite3.connect(DB_FILE, timeout=30)
    try:
        row = conn.execute(
            "SELECT setting_value FROM app_settings WHERE setting_key = ?",
            (key,)
        ).fetchone()
        return row[0] if row else default
    finally:
        conn.close()


def save_app_setting(key, value):
    conn = sqlite3.connect(DB_FILE, timeout=30)
    try:
        conn.execute(
            """INSERT INTO app_settings (setting_key, setting_value)
               VALUES (?, ?)
               ON CONFLICT(setting_key) DO UPDATE SET
               setting_value = excluded.setting_value""",
            (key, str(value))
        )
        conn.commit()
    finally:
        conn.close()


PERSISTENT_WIDGET_PREFIXES = (
    "spot_", "futures_", "stocks_"
)
PERSISTENT_WIDGET_SUFFIXES = (
    "_selected_symbols", "_indicator_mode", "_strategy",
    "_manual_timeframes", "_entry_tf", "_confirm_tf",
    "_max", "_auto", "_list_name", "_saved_list_choice",
    "_signal_sensitivity"
)
PERSISTENT_EXACT_KEYS = {
    "mm_theme_mode", "mm_table_font_size",
    "mm_alert_visual", "mm_alert_sound", "mm_alert_history_on",
    "mm_alert_entries_only", "mm_refresh_interval"
}


def is_persistent_widget_key(key):
    if (key in PERSISTENT_EXACT_KEYS or key.startswith("mm_table_font_size_")
            or key.startswith("mm_width_")):
        return True
    return (
        key.startswith(PERSISTENT_WIDGET_PREFIXES)
        and key.endswith(PERSISTENT_WIDGET_SUFFIXES)
    )


def load_saved_preferences():
    try:
        raw = get_app_setting("all_widget_preferences", "{}")
        saved = json.loads(raw or "{}")
        if isinstance(saved, dict):
            for key, value in saved.items():
                if (is_persistent_widget_key(key)
                        and key not in st.session_state):
                    st.session_state[key] = value
    except Exception:
        # If preferences are damaged, continue with safe app defaults.
        pass


def save_current_preferences():
    preferences = {}
    for key, value in st.session_state.items():
        if not is_persistent_widget_key(key):
            continue
        if isinstance(value, (str, int, float, bool, list)):
            preferences[key] = value
    try:
        save_app_setting(
            "all_widget_preferences",
            json.dumps(preferences, ensure_ascii=False)
        )
    except Exception:
        pass


def save_signal(r):
    conn = sqlite3.connect(DB_FILE, timeout=30)
    try:
        conn.execute("PRAGMA busy_timeout = 30000")
        conn.execute("""
            INSERT INTO signals (
                timestamp, symbol, market, timeframe,
                signal, direction, entry, tp1, tp2, stop_loss,
                adx, quality, confirmed, price,
                confidence, rel_volume, rsi
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            datetime.now(timezone.utc).isoformat(),
            r["symbol"], r["market"], r["timeframe"],
            r["signal"], r["direction"], r["entry"],
            r["tp1"], r["tp2"], r["stop_loss"],
            r["adx"], r["quality"],
            "YES" if r["confirmed"] else "NO",
            r["price"], r["confidence"],
            r["rel_volume"], r["rsi"]
        ))
        conn.commit()
    finally:
        conn.close()


def get_history():
    conn = sqlite3.connect(DB_FILE, timeout=30)
    try:
        return pd.read_sql_query(
            "SELECT * FROM signals ORDER BY id DESC LIMIT 1000",
            conn
        )
    finally:
        conn.close()



init_db()
load_saved_preferences()


# ============================================================
# FUTURES SIGNAL HISTORY — DATA ONLY, NO PAPER TRADING
# ============================================================

SIGNAL_LAB_DB_FILE = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "money_maker_lab.db"
)


def signal_lab_connect():
    conn = sqlite3.connect(SIGNAL_LAB_DB_FILE, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout = 30000")
    return conn


def init_signal_lab_db():
    """Create/retain only the signal-outcome table; never alter old records."""
    conn = signal_lab_connect()
    try:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS futures_signal_lab (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                created_at TEXT NOT NULL,
                symbol TEXT NOT NULL,
                side TEXT NOT NULL,
                timeframe TEXT NOT NULL,
                strategy TEXT,
                candle_time TEXT NOT NULL,
                entry REAL NOT NULL,
                tp1 REAL,
                tp2 REAL,
                tp2_status TEXT NOT NULL DEFAULT 'PENDING',
                tp2_outcome_at TEXT,
                stop_loss REAL,
                adx REAL,
                rel_volume REAL,
                rsi REAL,
                confidence REAL,
                quality TEXT,
                confirmed INTEGER,
                status TEXT NOT NULL DEFAULT 'PENDING',
                outcome_at TEXT,
                last_eval_candle TEXT,
                outcome_price REAL,
                UNIQUE(symbol, side, timeframe, candle_time, strategy)
            )
        """)
        existing_columns = {row[1] for row in conn.execute("PRAGMA table_info(futures_signal_lab)").fetchall()}
        for column, column_type in {
            "tp2": "REAL",
            "tp2_status": "TEXT NOT NULL DEFAULT 'PENDING'",
            "tp2_outcome_at": "TEXT",
        }.items():
            if column not in existing_columns:
                conn.execute(f"ALTER TABLE futures_signal_lab ADD COLUMN {column} {column_type}")
        # Existing rows predate TP2 tracking; do not mislabel them as TP2 losses.
        conn.execute("UPDATE futures_signal_lab SET tp2_status='NOT_TRACKED' WHERE tp2 IS NULL")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_lab_created ON futures_signal_lab(created_at)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_lab_pending ON futures_signal_lab(status, symbol)")
        conn.commit()
    finally:
        conn.close()


def record_futures_signal(signal):
    if signal.get("market") != "FUTURES" or signal.get("signal") not in ("LONG", "SHORT"):
        return
    conn = signal_lab_connect()
    try:
        conn.execute("""
            INSERT OR IGNORE INTO futures_signal_lab (
                created_at, symbol, side, timeframe, strategy, candle_time,
                entry, tp1, tp2, stop_loss, adx, rel_volume, rsi, confidence,
                quality, confirmed, status, tp2_status, last_eval_candle
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', 'PENDING', ?)
        """, (
            datetime.now(timezone.utc).isoformat(), signal["symbol"],
            signal["signal"], signal["timeframe"], signal.get("strategy", ""),
            signal["candle_time"], signal["entry"], signal.get("tp1"),
            signal.get("tp2"), signal.get("stop_loss"), signal.get("adx"), signal.get("rel_volume"),
            signal.get("rsi"), signal.get("confidence"), signal.get("quality"),
            1 if signal.get("confirmed") else 0, signal["candle_time"]
        ))
        conn.commit()
    finally:
        conn.close()


def evaluate_futures_signal_history(signal, candles):
    """Evaluate all unseen completed candles for prior signals of this symbol/timeframe."""
    if (
        signal.get("market") != "FUTURES"
        or candles is None
        or not isinstance(candles, pd.DataFrame)
        or candles.empty
    ):
        return

    symbol = signal.get("symbol")
    timeframe = signal.get("timeframe")
    if not symbol or not timeframe:
        return

    conn = signal_lab_connect()
    try:
        rows = conn.execute("""
            SELECT * FROM futures_signal_lab
            WHERE symbol=? AND timeframe=?
              AND (status='PENDING' OR tp2_status='PENDING')
            ORDER BY candle_time ASC, id ASC
        """, (symbol, timeframe)).fetchall()

        for raw_row in rows:
            row = dict(raw_row)
            last_eval = str(row.get("last_eval_candle") or row["candle_time"])

            # Only candles strictly after the signal/last evaluated candle.
            later_candles = [
                (str(ts), candle)
                for ts, candle in candles.iterrows()
                if str(ts) > last_eval
            ]
            if not later_candles:
                continue

            side = row["side"]
            tp1 = row["tp1"]
            tp2 = row.get("tp2")
            stop_loss = row["stop_loss"]
            status = row["status"]
            tp2_status = row.get("tp2_status", "PENDING")
            outcome_at = row.get("outcome_at")
            outcome_price = row.get("outcome_price")
            tp2_outcome_at = row.get("tp2_outcome_at")
            last_eval_candle = last_eval

            for candle_time, candle in later_candles:
                high = float(candle["High"])
                low = float(candle["Low"])

                tp1_hit = (
                    tp1 is not None
                    and (high >= float(tp1) if side == "LONG" else low <= float(tp1))
                )
                tp2_hit = (
                    tp2 is not None
                    and (high >= float(tp2) if side == "LONG" else low <= float(tp2))
                )
                sl_hit = (
                    stop_loss is not None
                    and (low <= float(stop_loss) if side == "LONG" else high >= float(stop_loss))
                )

                # TP1 remains a success if price later returns to the stop.
                if status == "PENDING":
                    if tp1_hit and sl_hit:
                        status = "AMBIGUOUS_SL_FIRST"
                        outcome_price = float(stop_loss)
                        outcome_at = candle_time
                    elif sl_hit:
                        status = "STOP_LOSS"
                        outcome_price = float(stop_loss)
                        outcome_at = candle_time
                    elif tp1_hit:
                        status = "TP1"
                        outcome_price = float(tp1)
                        outcome_at = candle_time

                # TP2 is evaluated independently until TP2 or the stop is hit.
                if tp2 is not None and tp2_status == "PENDING":
                    if status in ("STOP_LOSS", "AMBIGUOUS_SL_FIRST"):
                        tp2_status = "STOP_LOSS"
                        tp2_outcome_at = outcome_at or candle_time
                    elif tp2_hit and sl_hit:
                        # OHLC candles cannot establish which level came first.
                        # Conservatively count the ambiguous TP2 candle as SL.
                        tp2_status = "STOP_LOSS"
                        tp2_outcome_at = candle_time
                    elif sl_hit:
                        tp2_status = "STOP_LOSS"
                        tp2_outcome_at = candle_time
                    elif tp2_hit:
                        tp2_status = "TP2"
                        tp2_outcome_at = candle_time

                last_eval_candle = candle_time

                # Stop processing once both independent outcomes are resolved.
                if status != "PENDING" and (
                    tp2 is None or tp2_status != "PENDING"
                ):
                    break

            conn.execute("""
                UPDATE futures_signal_lab
                SET status=?,
                    outcome_at=?,
                    outcome_price=?,
                    tp2_status=?,
                    tp2_outcome_at=?,
                    last_eval_candle=?
                WHERE id=?
            """, (
                status, outcome_at, outcome_price,
                tp2_status, tp2_outcome_at,
                last_eval_candle, row["id"]
            ))

        conn.commit()
    finally:
        conn.close()

init_signal_lab_db()


# ============================================================
# APPEARANCE THEMES
# ============================================================

THEME_PALETTES = {
    "Dark Screen": {
        "page": "#20242B", "panel": "#292F38", "text": "#E8EDF5",
        "muted": "#AAB5C4", "border": "#424B58", "header": "#343D49"
    },
    "Light Screen": {
        "page": "#F3F6FA", "panel": "#FFFFFF", "text": "#172033",
        "muted": "#64748B", "border": "#D7DEE8", "header": "#E8EEF6"
    },
    "Night Blue": {
        "page": "#071321", "panel": "#0D1D30", "text": "#DCEBFA",
        "muted": "#91A9C2", "border": "#24415F", "header": "#142B43"
    },
    "Night Purple": {
        "page": "#171022", "panel": "#241832", "text": "#F0E7FA",
        "muted": "#B9A6CC", "border": "#49345F", "header": "#342247"
    },
    "Forest": {
        "page": "#101C18", "panel": "#1A2A23", "text": "#E1F0E7",
        "muted": "#A3BEAD", "border": "#355342", "header": "#263D31"
    }
}


# ============================================================
# DEFAULT SYMBOLS
# ============================================================

DEFAULTS = {
    "SPOT": [
        "BTC/USDT", "ETH/USDT", "XRP/USDT",
        "SOL/USDT", "DOGE/USDT", "BNB/USDT",
        "ADA/USDT", "LINK/USDT", "AVAX/USDT",
        "DOT/USDT", "LTC/USDT", "TRX/USDT",
        "SUI/USDT", "PEPE/USDT", "NEAR/USDT"
    ],
    "FUTURES": [
        "BTC/USDT", "ETH/USDT", "XRP/USDT",
        "SOL/USDT", "DOGE/USDT", "BNB/USDT",
        "ADA/USDT", "LINK/USDT", "AVAX/USDT",
        "DOT/USDT", "LTC/USDT", "SUI/USDT"
    ],
    "STOCKS": [
        "AAPL", "MSFT", "NVDA", "TSLA",
        "META", "AMZN", "GOOGL", "AMD",
        "PLTR", "MU", "AVGO", "COIN",
        "SOFI", "INTC"
    ]
}


# ============================================================
# SYMBOL SELECTOR
# ============================================================

def normalize_crypto_input_symbol(value):
    """Normalize user-entered coin symbols to BASE/USDT (e.g. XRPUSDT -> XRP/USDT)."""
    symbol = str(value or "").strip().upper().replace(" ", "")
    if not symbol:
        return ""
    if "/" not in symbol:
        if symbol.endswith("USDT") and len(symbol) > 4:
            symbol = symbol[:-4] + "/USDT"
        else:
            symbol = symbol + "/USDT"
    return symbol


def add_custom_symbols(selection_key, input_key, market):
    raw = st.session_state.get(input_key, "")
    entries = [x.strip() for x in raw.replace("\n", ",").split(",") if x.strip()]

    if market == "STOCKS":
        new_symbols = [x.upper().replace(" ", "") for x in entries]
    else:
        new_symbols = [normalize_crypto_input_symbol(x) for x in entries]
        new_symbols = [x for x in new_symbols if x]

    current = st.session_state.get(selection_key, [])
    updated = list(current) if isinstance(current, list) else []
    for symbol in new_symbols:
        if symbol not in updated:
            updated.append(symbol)
    st.session_state[selection_key] = updated

    # A coin added to Spot is automatically added to the Futures watchlist too.
    # Each scanner still resolves and fetches its own independent market:
    # Spot requires a Spot market; Futures requires a USDT-settled perpetual.
    if market == "SPOT" and new_symbols:
        futures_key = "futures_selected_symbols"
        futures_current = st.session_state.get(futures_key, [])
        futures_updated = list(futures_current) if isinstance(futures_current, list) else []
        for symbol in new_symbols:
            if symbol not in futures_updated:
                futures_updated.append(symbol)
        st.session_state[futures_key] = futures_updated

    st.session_state[input_key] = ""


def symbol_selector(market, key_prefix):
    selection_key = key_prefix + "_selected_symbols"
    input_key = key_prefix + "_new_symbols"

    # STOCKS: start with nothing selected so the user can choose
    # one ticker or a small group. Older saved preferences may contain
    # the entire default stock list; clear that old "select everything"
    # state once, without changing SPOT or FUTURES preferences.
    if market == "STOCKS":
        if selection_key not in st.session_state:
            st.session_state[selection_key] = []
        elif (
            isinstance(st.session_state.get(selection_key), list)
            and set(st.session_state[selection_key]) == set(DEFAULTS["STOCKS"])
        ):
            st.session_state[selection_key] = []
    elif selection_key not in st.session_state:
        st.session_state[selection_key] = DEFAULTS[market].copy()

    current_selection = st.session_state.get(selection_key, [])
    if not isinstance(current_selection, list):
        current_selection = []
        st.session_state[selection_key] = current_selection

    options = list(dict.fromkeys(
        DEFAULTS[market] + current_selection
    ))

    selected = st.multiselect(
        "Symbols to scan",
        options=options,
        key=selection_key
    )

    with st.expander("📚 Save / load / delete symbol lists"):
        list_setting_key = f"saved_symbol_lists_{market}"
        try:
            saved_lists = json.loads(get_app_setting(list_setting_key, "{}") or "{}")
            if not isinstance(saved_lists, dict): saved_lists = {}
        except Exception:
            saved_lists = {}
        list_name = st.text_input("Name this symbol list", key=key_prefix + "_list_name", placeholder="e.g. AI Stocks or Main Watchlist")
        if st.button("💾 Save current selection", key=key_prefix + "_save_list", width="stretch"):
            if list_name.strip() and selected:
                saved_lists[list_name.strip()] = list(selected)
                save_app_setting(list_setting_key, json.dumps(saved_lists, ensure_ascii=False))
                st.success(f"Saved '{list_name.strip()}' with {len(selected)} symbols.")
                st.rerun()
            else:
                st.warning("Enter a list name and select at least one symbol.")
        if saved_lists:
            chosen_list = st.selectbox("Saved lists", list(saved_lists.keys()), key=key_prefix + "_saved_list_choice")
            load_col, delete_col = st.columns(2)
            with load_col:
                if st.button("Load list", key=key_prefix + "_load_list", width="stretch"):
                    st.session_state[selection_key] = list(saved_lists.get(chosen_list, []))
                    st.rerun()
            with delete_col:
                if st.button("Delete list", key=key_prefix + "_delete_list", width="stretch"):
                    saved_lists.pop(chosen_list, None)
                    save_app_setting(list_setting_key, json.dumps(saved_lists, ensure_ascii=False))
                    st.rerun()
        else:
            st.caption("No saved lists for this market yet.")

    with st.expander("➕ Add custom symbols"):
        st.text_input(
            "Symbols separated by commas",
            key=input_key,
            placeholder=(
                "BTC/USDT, ETH/USDT or XRPUSDT"
                if market != "STOCKS"
                else "TSLA, NVDA, MSFT"
            )
        )
        if market == "SPOT":
            st.caption("Coins added here are also added to the Futures watchlist and searched as USDT perpetual contracts. Each market is scanned separately.")
        st.button(
            "ADD SYMBOLS",
            key=key_prefix + "_add_symbols",
            width="stretch",
            on_click=add_custom_symbols,
            args=(selection_key, input_key, market)
        )

    st.caption(f"{len(selected)} symbols selected.")
    return selected


# ============================================================
# DISPLAY PREFERENCES
# ============================================================

def indicator_display_settings(key_prefix):
    st.markdown("### 📊 Indicator display")

    mode = st.selectbox(
        "ADX / Relative Volume display",
        [
            "Number + explanation",
            "Number only",
            "Words only",
            "Hidden"
        ],
        index=0,
        key=key_prefix + "_indicator_mode"
    )

    st.caption(
        "Choose whether to see the indicator number, its plain-English "
        "meaning, both, or hide these two indicators."
    )

    return mode


# ============================================================
# STRATEGY SETTINGS
# ============================================================

def strategy_selector(key_prefix):
    st.markdown("### 🎯 Trading Strategy")

    strategy = st.selectbox(
        "Select your trading strategy",
        list(STRATEGIES.keys()),
        key=key_prefix + "_strategy"
    )

    config = STRATEGIES[strategy]

    st.info(
        f"**{strategy}:** {config['description']} "
        f"Estimated duration: {config['duration']}."
    )

    st.caption(
        f"Recommended: Entry {config['entry']} | "
        f"Confirmation {config['confirm']} | "
        f"ADX ≥ {config['min_adx']} | "
        f"Relative Volume ≥ {config['min_volume']}x"
    )

    manual = st.checkbox(
        "Manually change timeframes",
        value=False,
        key=key_prefix + "_manual_timeframes"
    )

    if manual:
        col1, col2 = st.columns(2)
        with col1:
            entry_tf = st.selectbox(
                "Entry timeframe",
                TIMEFRAMES,
                index=TIMEFRAMES.index(config["entry"]),
                key=key_prefix + "_entry_tf"
            )
        with col2:
            confirm_tf = st.selectbox(
                "Confirmation timeframe",
                TIMEFRAMES,
                index=TIMEFRAMES.index(config["confirm"]),
                key=key_prefix + "_confirm_tf"
            )
    else:
        entry_tf = config["entry"]
        confirm_tf = config["confirm"]
        col1, col2 = st.columns(2)
        with col1:
            st.metric("Entry", entry_tf)
        with col2:
            st.metric("Confirmation", confirm_tf)

    if entry_tf == confirm_tf:
        st.warning(
            "Entry and confirmation timeframes are identical."
        )

    return strategy, entry_tf, confirm_tf, config


# ============================================================
# EXCHANGES
# ============================================================

@st.cache_resource
def get_spot_exchange():
    return ccxt.kucoin({
        "enableRateLimit": True,
        "timeout": 30000
    })


@st.cache_resource
def get_futures_exchange():
    return ccxt.kucoinfutures({
        "enableRateLimit": True,
        "timeout": 30000
    })


# Dedicated CCXT client per worker: CCXT exchange instances are not shared
# across threads. Two workers balance scan speed with KuCoin rate limits.
_futures_worker_local = threading.local()

def get_futures_worker_exchange():
    exchange = getattr(_futures_worker_local, "exchange", None)
    if exchange is None:
        exchange = ccxt.kucoinfutures({
            "enableRateLimit": True,
            "timeout": 20000
        })
        exchange.load_markets()
        _futures_worker_local.exchange = exchange
    return exchange


@st.cache_resource
def get_comparison_exchange(exchange_id, market_type):
    """Create a public-data-only CCXT client for exchange comparison."""
    exchange_classes = {
        "KuCoin": ccxt.kucoin,
        "Binance": ccxt.binance,
        "OKX": ccxt.okx,
    }
    if exchange_id not in exchange_classes:
        raise ValueError(f"Unsupported exchange: {exchange_id}")
    options = {"enableRateLimit": True, "timeout": 30000}
    if market_type == "FUTURES":
        if exchange_id == "KuCoin":
            client = ccxt.kucoinfutures(options)
        elif exchange_id == "Binance":
            client = ccxt.binanceusdm(options)
        else:
            options["options"] = {"defaultType": "swap"}
            client = ccxt.okx(options)
    else:
        client = exchange_classes[exchange_id](options)
    return client


def resolve_comparison_symbol(exchange, symbol, market_type):
    """Resolve a base/USDT pair to the correct spot or USDT perpetual market."""
    clean = symbol.upper().replace(" ", "").replace("-", "/")
    if "/" not in clean:
        clean = f"{clean}/USDT"
    base_quote = clean.split(":")[0]
    base, quote = base_quote.split("/", 1)
    if quote != "USDT":
        raise ValueError("V14 comparison currently supports USDT-quoted markets only.")
    if not exchange.markets:
        exchange.load_markets()
    candidates = []
    for market_symbol, market in exchange.markets.items():
        if market.get("base") != base or market.get("quote") != quote:
            continue
        if market_type == "SPOT":
            if market.get("spot"):
                candidates.append((market_symbol, market))
        else:
            is_swap = bool(market.get("swap") or market.get("contract"))
            if is_swap and (not market.get("settle") or market.get("settle") == "USDT"):
                candidates.append((market_symbol, market))
    if not candidates:
        raise ValueError(f"{exchange.id} has no supported {market_type} USDT market for {base}.")
    if market_type == "FUTURES":
        for market_symbol, market in candidates:
            if market.get("swap") and market.get("settle") == "USDT":
                return market_symbol
    return candidates[0][0]


def fetch_exchange_comparison_ohlcv(exchange_name, symbol, market_type, days=15):
    """Fetch and align up to 15 days of 5-minute candles using CCXT pagination."""
    exchange = get_comparison_exchange(exchange_name, market_type)
    exchange.load_markets()
    actual_symbol = resolve_comparison_symbol(exchange, symbol, market_type)
    timeframe = "5m"
    if exchange.timeframes and timeframe not in exchange.timeframes:
        raise ValueError(f"{exchange_name} does not support 5m candles for this market.")

    interval_ms = 5 * 60 * 1000
    now_ms = exchange.milliseconds()
    since = now_ms - int(days * 24 * 60 * 60 * 1000)
    cursor = since
    rows = []
    page_size = 1000
    # OKX and some futures endpoints return smaller pages (often 200–300);
    # 30 pages allow the full 15-day / 4,320-candle window to be collected.
    max_pages = 30
    for _ in range(max_pages):
        batch = exchange.fetch_ohlcv(
            actual_symbol, timeframe=timeframe, since=cursor, limit=page_size
        )
        if not batch:
            break
        batch = sorted(batch, key=lambda x: x[0])
        new_rows = [row for row in batch if row[0] >= since and row[0] < now_ms]
        rows.extend(new_rows)
        last_ts = max(int(row[0]) for row in batch)
        next_cursor = last_ts + interval_ms
        if next_cursor <= cursor or last_ts >= now_ms - interval_ms:
            break
        cursor = next_cursor
        if len(rows) >= days * 24 * 12 + 10:
            break

    if not rows:
        raise ValueError(f"{exchange_name} returned no 5m candles for {actual_symbol}.")
    df = pd.DataFrame(rows, columns=["timestamp", "Open", "High", "Low", "Close", "Volume"])
    df["timestamp"] = pd.to_datetime(df["timestamp"], unit="ms", utc=True)
    df = df.drop_duplicates("timestamp").sort_values("timestamp")
    df = df.set_index("timestamp")
    # Do not include the currently-forming 5-minute candle.
    current_floor = pd.Timestamp(now_ms, unit="ms", tz="UTC").floor("5min")
    df = df[df.index < current_floor]
    df = df.astype(float)
    if len(df) < 80:
        raise ValueError(f"Only {len(df)} completed candles received; at least 80 are required.")
    return actual_symbol, df


def comparison_bias(row):
    checks = [
        row["Close"] > row["EMA21"],
        row["EMA21"] > row["EMA50"],
        row["MACD"] > row["MACD_SIGNAL"],
        row["PLUS_DI"] > row["MINUS_DI"],
        row["Close"] > row["VWAP"],
    ]
    bullish = sum(bool(x) for x in checks)
    bearish = len(checks) - bullish
    if bullish >= 4:
        return "BULLISH"
    if bearish >= 4:
        return "BEARISH"
    return "SIDEWAYS"


def render_exchange_comparison():
    st.subheader("🌐 Exchange Comparison V14 — KuCoin / Binance / OKX")
    st.caption(
        "Compara mercados equivalentes: Spot con Spot o Futures perpetuos USDT con Futures. "
        "El acuerdo entre exchanges es una comprobación adicional, NO una señal de entrada."
    )

    control_cols = st.columns([1.1, 1.1, 1.5, 1.0])
    with control_cols[0]:
        selected_symbol = st.selectbox(
            "Crypto pair", ["BTC/USDT", "ETH/USDT", "XRP/USDT", "SOL/USDT", "DOGE/USDT"],
            key="v14_compare_symbol"
        )
    with control_cols[1]:
        selected_market = st.selectbox(
            "Market type", ["SPOT", "FUTURES"], key="v14_compare_market"
        )
    with control_cols[2]:
        st.metric("Historical window", "15 days")
    with control_cols[3]:
        st.metric("Candle interval", "5 minutes")

    # Results are shown only for the exact symbol/market selection that produced them.
    saved_symbol = st.session_state.get("v14_comparison_symbol")
    saved_market = st.session_state.get("v14_comparison_market")
    has_matching_results = (
        saved_symbol == selected_symbol and saved_market == selected_market
    )
    if not has_matching_results:
        st.info("Select the pair and market type, then run Compare exchanges to load a fresh comparison.")

    if st.button("🔄 Compare exchanges", type="primary", key="v14_run_comparison"):
        results = []
        errors = []
        frames = {}
        with st.spinner("Fetching completed 5-minute candles from all three exchanges..."):
            progress = st.progress(0)
            for index, exchange_name in enumerate(["KuCoin", "Binance", "OKX"]):
                try:
                    actual_symbol, raw_df = fetch_exchange_comparison_ohlcv(
                        exchange_name, selected_symbol, selected_market, days=15
                    )
                    ind = calculate_indicators(raw_df)
                    latest = ind.iloc[-1]
                    first_close = float(ind["Close"].iloc[0])
                    change_pct = ((float(latest["Close"]) / first_close) - 1) * 100 if first_close else np.nan
                    bias = comparison_bias(latest)
                    candle_count = len(ind)
                    coverage_days = (
                        (ind.index[-1] - ind.index[0]).total_seconds() / 86400
                    )
                    age_minutes = max(
                        0.0,
                        (pd.Timestamp.now(tz="UTC") - ind.index[-1]).total_seconds() / 60
                    )
                    expected_candles = 15 * 24 * 12
                    coverage_pct = min(100.0, candle_count / expected_candles * 100)
                    quality = "GOOD" if coverage_pct >= 90 and age_minutes <= 15 else (
                        "PARTIAL" if coverage_pct >= 50 and age_minutes <= 30 else "CHECK DATA"
                    )
                    results.append({
                        "Exchange": exchange_name,
                        "Market": actual_symbol,
                        "Last price": float(latest["Close"]),
                        "15D change %": change_pct,
                        # Raw exchange volume is intentionally not used for cross-exchange ranking:
                        # spot/base and futures/contract volume units may differ.
                        "RSI": float(latest["RSI"]),
                        "ADX": float(latest["ADX"]),
                        "Trend strength": adx_explanation(float(latest["ADX"])),
                        "Rel. volume": float(latest["REL_VOLUME"]) if pd.notna(latest["REL_VOLUME"]) else np.nan,
                        "Volume confirmation": (
                            relative_volume_explanation(float(latest["REL_VOLUME"]))
                            if pd.notna(latest["REL_VOLUME"]) else "UNAVAILABLE"
                        ),
                        "VWAP": float(latest["VWAP"]),
                        "Direction": bias,
                        "Candles": candle_count,
                        "Coverage": f"{coverage_days:.1f} days",
                        "Data quality": quality,
                        "Last candle age": f"{age_minutes:.0f} min",
                        "Latest candle (UTC)": ind.index[-1].strftime("%Y-%m-%d %H:%M"),
                    })
                    frames[exchange_name] = ind
                except Exception as exc:
                    errors.append(f"{exchange_name}: {exc}")
                progress.progress((index + 1) / 3)

        st.session_state["v14_comparison_results"] = results
        st.session_state["v14_comparison_errors"] = errors
        st.session_state["v14_comparison_frames"] = frames
        st.session_state["v14_comparison_symbol"] = selected_symbol
        st.session_state["v14_comparison_market"] = selected_market
        has_matching_results = True

    if not has_matching_results:
        return

    results = st.session_state.get("v14_comparison_results", [])
    errors = st.session_state.get("v14_comparison_errors", [])
    frames = st.session_state.get("v14_comparison_frames", {})

    if results:
        result_df = pd.DataFrame(results)
        directions = [r["Direction"] for r in results]
        counts = pd.Series(directions).value_counts()
        direction_agreement = int(round(counts.iloc[0] / len(directions) * 100))
        prices = [r["Last price"] for r in results if np.isfinite(r["Last price"])]
        price_spread_pct = (
            (max(prices) - min(prices)) / np.mean(prices) * 100
            if len(prices) >= 2 and np.mean(prices) else np.nan
        )

        st.markdown("#### Exchange agreement")
        metric_cols = st.columns(3)
        metric_cols[0].metric("Direction agreement", f"{direction_agreement}%")
        metric_cols[1].metric(
            "Price difference",
            f"{price_spread_pct:.3f}%" if pd.notna(price_spread_pct) else "—"
        )
        metric_cols[2].metric("Exchanges with data", f"{len(results)} / 3")

        if direction_agreement == 100 and len(results) >= 2:
            st.success(f"All available exchanges show {counts.index[0]} direction.")
        elif direction_agreement >= 66 and len(results) >= 2:
            st.warning(f"Partial agreement: {counts.index[0]} on {counts.iloc[0]} of {len(results)} exchanges.")
        else:
            st.warning("Exchanges do not show strong directional agreement.")
        st.caption(
            "Agreement score is the share of available exchanges with the majority direction. "
            "It measures consensus only; it is not a confidence score or a probability of profit."
        )

        st.markdown("#### Exchange results")
        display_df = result_df.copy()
        for col in ["Last price", "VWAP"]:
            display_df[col] = display_df[col].map(
                lambda x: f"{x:,.8f}".rstrip("0").rstrip(".") if pd.notna(x) else "—"
            )
        for col in ["15D change %", "RSI", "ADX", "Rel. volume"]:
            display_df[col] = display_df[col].map(
                lambda x: "—" if pd.isna(x) else f"{x:.2f}"
            )
        st.dataframe(display_df, width="stretch", hide_index=True)

        st.markdown("#### Spot vs Futures context")
        st.caption(
            "Spot and Futures are analyzed separately. Run the comparison once for Spot "
            "and again for Futures to compare their direction and momentum."
        )
        st.markdown("#### Price-return correlation")
        if len(frames) >= 2:
            returns = pd.concat(
                {name: frame["Close"].pct_change() for name, frame in frames.items()},
                axis=1
            ).dropna()
            if len(returns) >= 20:
                st.dataframe(returns.corr().round(3), width="stretch")
                st.caption("Correlation uses aligned 5-minute percentage returns, not raw price levels.")
            else:
                st.info("Not enough overlapping candles to calculate return correlation.")
        else:
            st.info("Correlation requires at least two exchanges with valid data.")

        with st.expander("How to interpret V14 comparison", expanded=False):
            st.markdown("""
- **Direction agreement:** percentage of available exchanges sharing the majority technical direction.
- **Price difference:** percentage gap between the highest and lowest latest prices, relative to their average. Small differences are normal.
- **Trend strength (ADX):** describes trend strength, not whether price is going up or down.
- **Relative Volume:** compares the latest completed candle with the average of the previous 20 completed candles on that same exchange.
- **Volume confirmation:** plain-language interpretation of Relative Volume. It is not proof that price will continue.
- **Data quality:** checks candle coverage and the age of the latest completed candle.
- **Correlation:** compares aligned 5-minute percentage returns. High correlation is historical co-movement, not a prediction.
- **Raw volume totals are omitted from exchange ranking:** exchanges can report spot and derivative volume in different units, so raw totals can be misleading.

A BULLISH direction is not automatically a LONG entry. Use the scanner's signal, confirmation timeframe, ADX, Relative Volume and risk levels together. The comparison does not include fees, spread, slippage, funding, open interest or liquidation estimates. No orders are placed.
""")
    elif errors:
        st.warning("No complete comparison is available. Review the exchange errors below.")

    if errors:
        with st.expander("Exchange data warnings / errors", expanded=True):
            for error in errors:
                st.error(error)



# ============================================================
# SYMBOL RESOLUTION
# ============================================================

def resolve_crypto_symbol(exchange, symbol, market_type):
    """Resolve a BASE/USDT input to Spot or a USDT-settled perpetual only.

    Futures deliberately excludes dated futures, inverse contracts and other
    settlement currencies. This prevents a Spot pair from being mistaken for
    a perpetual contract when a coin has no matching KuCoin Perpetual market.
    """
    requested_symbol = normalize_crypto_input_symbol(symbol)
    base_quote = requested_symbol.split(":")[0]

    if not exchange.markets:
        exchange.load_markets()

    try:
        base, quote = base_quote.split("/", 1)
    except ValueError:
        raise ValueError(f"Invalid symbol '{symbol}'. Use BASE/USDT, e.g. XRP/USDT.")

    if quote != "USDT":
        raise ValueError(
            f"{market_type} scanner currently supports USDT-quoted symbols only: {requested_symbol}."
        )

    matches = []
    for market_symbol, market in exchange.markets.items():
        if market.get("base") != base or market.get("quote") != quote:
            continue
        if market.get("active") is False:
            continue

        if market_type == "SPOT":
            if market.get("spot"):
                matches.append(market_symbol)
        elif market_type == "FUTURES":
            # Only linear USDT-settled perpetual swaps are valid here.
            if (
                market.get("swap") is True
                and market.get("settle") == "USDT"
                and market.get("linear") is not False
            ):
                matches.append(market_symbol)
        else:
            raise ValueError(f"Unsupported crypto market type: {market_type}.")

    if matches:
        # Prefer the canonical USDT perpetual contract when the exchange
        # exposes more than one matching market alias.
        if market_type == "FUTURES":
            for match in matches:
                market = exchange.markets[match]
                if market.get("swap") and market.get("settle") == "USDT":
                    return match
        return matches[0]

    if market_type == "FUTURES":
        raise ValueError(
            f"No KuCoin USDT PERPETUAL contract is available for {requested_symbol}. "
            "The coin may exist in Spot but not in USDT Perpetual Futures. "
            "No Spot price or candles will be substituted."
        )

    raise ValueError(
        f"No matching KuCoin SPOT market found for {requested_symbol}."
    )


# ============================================================
# CRYPTO DATA
# ============================================================

def fetch_crypto_data(symbol, timeframe, market_type, limit=300):
    """Fetch KuCoin OHLCV, normalize candle order, and reject genuinely stale data."""
    try:
        exchange = (
            get_futures_worker_exchange()
            if market_type == "FUTURES"
            else get_spot_exchange()
        )

        if not exchange.markets:
            exchange.load_markets()

        actual_symbol = resolve_crypto_symbol(
            exchange, symbol, market_type
        )

        if exchange.timeframes and timeframe not in exchange.timeframes:
            available = ", ".join(exchange.timeframes.keys())
            return None, (
                f"{market_type} does not list timeframe "
                f"{timeframe}. Available: {available}"
            )

        timeframe_seconds = {
            "1m": 60, "3m": 180, "5m": 300,
            "15m": 900, "30m": 1800, "1h": 3600,
            "2h": 7200, "4h": 14400, "6h": 21600,
            "8h": 28800, "12h": 43200, "1d": 86400,
            "1w": 604800
        }.get(timeframe, 900)
        stale_limit = max(180, timeframe_seconds * 3)
        candles = None
        latest_age = None
        latest_timestamp = None

        # IMPORTANT: Do not assume the exchange response is chronological.
        # Some KuCoin responses/CCXT versions can return candles newest-first.
        # Sorting before checking freshness prevents treating the oldest candle
        # in a valid response as the latest candle (a false STALE DATA error).
        # KuCoin Futures has a practical OHLCV response limit of 200 candles.
        # In this CCXT/API combination, requesting 300 can return an older
        # 200-candle window (roughly 100 minutes behind) instead of the newest
        # candles. Cap Futures requests at 200 so freshness validation checks
        # the current market window. Spot keeps the requested limit unchanged.
        request_limit = int(limit)
        if market_type == "FUTURES":
            request_limit = min(request_limit, 200)
        request_limit = max(80, request_limit)

        for attempt in range(2):
            candles = exchange.fetch_ohlcv(
                actual_symbol,
                timeframe=timeframe,
                limit=request_limit
            )
            if not candles:
                if attempt == 0:
                    continue
                return None, f"KuCoin returned no candles for {actual_symbol}."

            candles = sorted(candles, key=lambda candle: candle[0])
            latest_timestamp = max(int(candle[0]) for candle in candles)
            exchange_now_ms = exchange.milliseconds()
            latest_age = max(0, (exchange_now_ms - latest_timestamp) / 1000)

            if latest_age <= stale_limit:
                break

            if attempt == 0:
                # Refresh metadata once, then retry the same resolved market.
                exchange.load_markets(reload=True)
                actual_symbol = resolve_crypto_symbol(
                    exchange, symbol, market_type
                )

        if latest_age is None or latest_age > stale_limit:
            age_minutes = latest_age / 60 if latest_age is not None else float("inf")
            return None, (
                f"STALE DATA: KuCoin {market_type} returned the newest "
                f"{timeframe} candle for {actual_symbol} as "
                f"{age_minutes:.1f} minutes old after 2 attempts. "
                "No signal generated from stale data."
            )

        df = pd.DataFrame(
            candles,
            columns=[
                "timestamp", "Open", "High",
                "Low", "Close", "Volume"
            ]
        )
        df["timestamp"] = pd.to_datetime(
            df["timestamp"], unit="ms", utc=True
        )
        df = (
            df.drop_duplicates("timestamp")
            .sort_values("timestamp")
            .set_index("timestamp")
        )

        # Exclude the currently forming candle only after feed freshness passes.
        if len(df) > 2:
            df = df.iloc[:-1]

        if len(df) < 80:
            return None, (
                f"Only {len(df)} completed candles received for "
                f"{actual_symbol}. At least 80 are needed."
            )

        df = df.astype(float)
        df.attrs["data_source"] = "KuCoin"
        df.attrs["latest_candle_utc"] = df.index[-1].isoformat()
        df.attrs["data_age_seconds"] = float(latest_age or 0)
        df.attrs["completed_candles"] = int(len(df))
        df.attrs["data_quality"] = "FRESH"
        return df, None

    except Exception as e:
        return None, f"{market_type} error for {symbol}: {str(e)}"


# ============================================================
# STOCK DATA
# ============================================================

def fetch_stock_data(symbol, timeframe, limit=300):
    try:
        interval_map = {
            "1m": "1m", "5m": "5m", "15m": "15m",
            "30m": "30m", "1h": "60m",
            "4h": "60m", "1d": "1d"
        }

        interval = interval_map.get(timeframe, "15m")

        if interval == "1m":
            period = "7d"
        elif interval in ["5m", "15m", "30m", "60m"]:
            period = "60d"
        else:
            period = "2y"

        data = yf.download(
            symbol,
            period=period,
            interval=interval,
            progress=False,
            auto_adjust=True,
            threads=False,
            timeout=15,
            group_by="column"
        )

        if data is None or data.empty:
            return None, "Yahoo Finance returned no stock data."

        if isinstance(data.columns, pd.MultiIndex):
            data.columns = data.columns.get_level_values(0)

        data.columns = [str(c).capitalize() for c in data.columns]

        required = ["Open", "High", "Low", "Close", "Volume"]
        if not all(c in data.columns for c in required):
            return None, "Stock data is missing OHLCV columns."

        data = data[required].copy().dropna()
        data.index = pd.to_datetime(data.index, utc=True)

        if timeframe == "4h":
            data = data.resample("4h").agg({
                "Open": "first",
                "High": "max",
                "Low": "min",
                "Close": "last",
                "Volume": "sum"
            }).dropna()

        data = data.tail(limit).astype(float)

        if len(data) < 80:
            return None, (
                f"Only {len(data)} candles received for {symbol}. "
                "At least 80 are needed."
            )

        data.attrs["data_source"] = "Yahoo Finance"
        data.attrs["latest_candle_utc"] = data.index[-1].isoformat()
        data.attrs["data_age_seconds"] = max(
            0.0, (datetime.now(timezone.utc) - data.index[-1].to_pydatetime()).total_seconds()
        )
        data.attrs["completed_candles"] = int(len(data))
        data.attrs["data_quality"] = "AVAILABLE — CHECK MARKET SESSION"
        return data, None

    except Exception as e:
        message = str(e)
        if "timeout" in message.lower() or "timed out" in message.lower():
            return None, (
                f"Yahoo Finance timeout for {symbol} after 15 seconds. "
                "The scanner will skip this symbol and continue."
            )
        return None, f"Stock data error for {symbol}: {message}"


@st.cache_data(ttl=20, show_spinner=False)
def fetch_cached_stock_data(symbol, timeframe):
    """Short-lived cache for Yahoo Finance stock data."""
    return fetch_stock_data(symbol, timeframe)


def fetch_market_data(symbol, timeframe, market):
    """Never cache crypto candles; use fresh KuCoin data on every scan."""
    if market == "STOCKS":
        return fetch_cached_stock_data(symbol, timeframe)
    return fetch_crypto_data(symbol, timeframe, market)


# ============================================================
# INDICATORS
# ============================================================

def calculate_indicators(df):
    df = df.copy()

    close = df["Close"]
    high = df["High"]
    low = df["Low"]
    volume = df["Volume"]

    for period in [6, 9, 21, 50, 200]:
        df[f"EMA{period}"] = close.ewm(
            span=period, adjust=False
        ).mean()

    # RSI
    delta = close.diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)

    avg_gain = gain.ewm(
        alpha=1 / 14, adjust=False
    ).mean()

    avg_loss = loss.ewm(
        alpha=1 / 14, adjust=False
    ).mean()

    rs = avg_gain / avg_loss.replace(0, np.nan)

    df["RSI"] = (
        100 - 100 / (1 + rs)
    ).fillna(50)

    # MACD
    ema12 = close.ewm(span=12, adjust=False).mean()
    ema26 = close.ewm(span=26, adjust=False).mean()

    df["MACD"] = ema12 - ema26
    df["MACD_SIGNAL"] = df["MACD"].ewm(
        span=9, adjust=False
    ).mean()

    # ATR
    previous_close = close.shift(1)

    tr = pd.concat([
        high - low,
        (high - previous_close).abs(),
        (low - previous_close).abs()
    ], axis=1).max(axis=1)

    df["ATR"] = tr.ewm(
        alpha=1 / 14, adjust=False
    ).mean()

    # ADX
    up_move = high.diff()
    down_move = -low.diff()

    plus_dm = up_move.where(
        (up_move > down_move) & (up_move > 0), 0
    )

    minus_dm = down_move.where(
        (down_move > up_move) & (down_move > 0), 0
    )

    atr_safe = df["ATR"].replace(0, np.nan)

    plus_di = 100 * (
        plus_dm.ewm(alpha=1 / 14, adjust=False).mean()
        / atr_safe
    )

    minus_di = 100 * (
        minus_dm.ewm(alpha=1 / 14, adjust=False).mean()
        / atr_safe
    )

    dx = (
        100 * (plus_di - minus_di).abs()
        / (plus_di + minus_di).replace(0, np.nan)
    )

    df["PLUS_DI"] = plus_di.fillna(0)
    df["MINUS_DI"] = minus_di.fillna(0)

    df["ADX"] = dx.ewm(
        alpha=1 / 14, adjust=False
    ).mean().fillna(0)

    # Relative Volume: current candle versus the PREVIOUS 20 candles.
    # Shift prevents the current candle from inflating its own baseline.
    df["VOL_AVG"] = volume.rolling(20, min_periods=20).mean().shift(1)
    df["REL_VOLUME"] = (
        volume / df["VOL_AVG"].replace(0, np.nan)
    ).replace([np.inf, -np.inf], np.nan)

    # Daily anchored VWAP (UTC day). This avoids comparing price against
    # a VWAP accumulated across an arbitrary 300-candle download window.
    typical = (high + low + close) / 3
    session_key = pd.Index(df.index.date)
    pv = typical * volume
    cumulative_pv = pv.groupby(session_key).cumsum()
    cumulative_volume = volume.groupby(session_key).cumsum()
    df["VWAP"] = cumulative_pv / cumulative_volume.replace(0, np.nan)

    return df.replace([np.inf, -np.inf], np.nan)


# ============================================================
# INTERPRETATION LABELS
# ============================================================

def determine_direction(row, has_200):
    """Classify direction from indicator alignment and trend strength."""
    checks = [
        row["Close"] > row["EMA21"],
        row["EMA21"] > row["EMA50"],
        row["MACD"] > row["MACD_SIGNAL"],
        row["PLUS_DI"] > row["MINUS_DI"],
        row["Close"] > row["VWAP"]
    ]

    if has_200:
        checks.append(row["EMA50"] > row["EMA200"])

    bullish = sum(bool(x) for x in checks)
    bearish = len(checks) - bullish
    alignment = max(bullish, bearish) / max(len(checks), 1)
    adx_value = float(row.get("ADX", 0) or 0)

    # Strong direction requires both broad indicator agreement and ADX trend strength.
    is_strong = alignment >= 0.80 and adx_value >= 25

    if bullish >= math.ceil(len(checks) * 0.67):
        if is_strong:
            return "UP / BULLISH — STRONG BUY BIAS"
        return "UP / BULLISH — BUY BIAS"
    if bearish >= math.ceil(len(checks) * 0.67):
        if is_strong:
            return "DOWN / BEARISH — STRONG SELL BIAS"
        return "DOWN / BEARISH — SELL BIAS"
    return "SIDEWAYS — NO CLEAR DIRECTION"


def determine_market_regime(data, row):
    """Classify market conditions separately from bullish/bearish direction."""
    try:
        adx_value = float(row.get("ADX", np.nan))
        atr_value = float(row.get("ATR", np.nan))
        close_value = float(row.get("Close", np.nan))
        atr_pct = (atr_value / close_value * 100) if close_value else np.nan

        recent = data.tail(50)
        close = recent["Close"].astype(float)
        path = close.diff().abs().sum()
        net_move = abs(float(close.iloc[-1] - close.iloc[0])) if len(close) > 1 else 0
        efficiency = (net_move / path) if path and np.isfinite(path) else 0.0

        atr_series = (data["ATR"] / data["Close"] * 100).dropna().tail(100)
        if len(atr_series) >= 20 and np.isfinite(atr_pct):
            volatility_percentile = float((atr_series <= atr_pct).mean() * 100)
        else:
            volatility_percentile = np.nan

        if np.isfinite(volatility_percentile) and volatility_percentile >= 80:
            regime = "HIGH VOLATILITY"
        elif (np.isfinite(volatility_percentile) and volatility_percentile <= 20
              and adx_value < 20):
            regime = "LOW VOLATILITY"
        elif adx_value >= 25 and efficiency >= 0.30:
            regime = "TRENDING"
        elif adx_value < 18 and efficiency < 0.25:
            regime = "RANGING"
        else:
            regime = "CHOPPY"

        return {
            "market_regime": regime,
            "atr_percent": float(atr_pct) if np.isfinite(atr_pct) else np.nan,
            "volatility_percentile": volatility_percentile,
            "trend_efficiency": float(efficiency),
        }
    except Exception:
        return {
            "market_regime": "UNAVAILABLE",
            "atr_percent": np.nan,
            "volatility_percentile": np.nan,
            "trend_efficiency": np.nan,
        }


def adx_strength(adx):
    if adx >= 40:
        return "VERY STRONG TREND"
    if adx >= 25:
        return "STRONG TREND"
    if adx >= 20:
        return "MODERATE TREND"
    if adx >= 15:
        return "WEAK TREND"
    return "VERY WEAK TREND"


def adx_explanation(adx):
    if adx >= 40:
        return (
            "VERY STRONG TREND — The market has strong trend strength. "
            "Check market direction separately; ADX does not tell you "
            "whether price is moving up or down."
        )
    if adx >= 25:
        return (
            "STRONG TREND — The market has a strong trend. ADX measures "
            "strength, not whether the trend is bullish or bearish."
        )
    if adx >= 20:
        return (
            "MODERATE TREND — A trend is present, but its strength is "
            "not especially high."
        )
    if adx >= 15:
        return (
            "WEAK TREND — Trend strength is limited. Price may struggle "
            "to continue in one direction."
        )
    return (
        "VERY WEAK TREND — The market has little trend strength and "
        "may be moving sideways or choppily."
    )


def relative_volume_label(value):
    if value < 0.50:
        return "VERY LOW ACTIVITY"
    if value < 0.80:
        return "LOW ACTIVITY"
    if value < 1.20:
        return "NORMAL ACTIVITY"
    if value < 2.00:
        return "HIGH ACTIVITY"
    return "VERY HIGH ACTIVITY"


def relative_volume_explanation(value):
    if value < 0.50:
        return (
            "VERY LOW ACTIVITY — Volume is less than half its average. "
            "Trading participation is unusually quiet."
        )
    if value < 0.80:
        return (
            "LOW ACTIVITY — Volume is below its average. Fewer units "
            "are being traded than usual for this comparison."
        )
    if value < 1.20:
        return (
            "NORMAL ACTIVITY — Volume is close to its average level."
        )
    if value < 2.00:
        percent = (value - 1) * 100
        return (
            f"HIGH ACTIVITY — Volume is approximately {percent:.0f}% "
            "above its average. More trading activity is present."
        )
    percent = (value - 1) * 100
    return (
        f"VERY HIGH ACTIVITY — Volume is approximately {percent:.0f}% "
        "above its average. This shows strong participation, but does "
        "not predict whether price will rise or fall."
    )


def rsi_interpretation(value):
    if value < 30:
        return "OVERSOLD — POSSIBLE BUY ZONE", "warning"
    if value < 40:
        return "WEAK / BEARISH", "danger"
    if value < 45:
        return "BEARISH", "danger"
    if value <= 55:
        return "NEUTRAL", "secondary"
    if value <= 60:
        return "BULLISH", "success"
    if value < 70:
        return "BULLISH MOMENTUM", "success"
    return "OVERBOUGHT — POSSIBLE SELL ZONE", "warning"


def rsi_explanation(value):
    """Plain-English RSI meaning, used by the table hover tooltip."""
    if value < 30:
        return (
            "OVERSOLD: RSI is below 30. Recent selling momentum is strong. "
            "A bounce is possible, but oversold does not guarantee a reversal. "
            "Look for price confirmation before considering a LONG."
        )
    if value < 40:
        return (
            "WEAK / BEARISH: RSI is between 30 and 40. Downward momentum "
            "is still dominant, although the market is not yet technically "
            "oversold by the usual RSI-30 level."
        )
    if value < 45:
        return (
            "BEARISH: RSI is between 40 and 45. Momentum leans downward. "
            "Look for price structure and other indicators to confirm."
        )
    if value <= 55:
        return (
            "NEUTRAL: RSI is between 45 and 55. Momentum is relatively balanced; "
            "RSI alone does not show a clear bullish or bearish advantage."
        )
    if value <= 60:
        return (
            "BULLISH: RSI is between 55 and 60. Buying momentum is improving, "
            "but this is not by itself an entry signal."
        )
    if value < 70:
        return (
            "BULLISH MOMENTUM: RSI is between 60 and 70. Buyers have stronger "
            "momentum. Watch for weakening momentum or a move above 70."
        )
    return (
        "OVERBOUGHT: RSI is 70 or higher. Upward momentum is strong, but the "
        "market may be extended. A drop is not guaranteed; wait for price "
        "confirmation rather than automatically taking a SHORT."
    )


def indicator_text(number, label, mode, decimals=1, suffix=""):
    if mode == "Hidden":
        return ""
    if mode == "Number only":
        return f"{number:.{decimals}f}{suffix}"
    if mode == "Words only":
        return label
    return f"{number:.{decimals}f}{suffix} · {label}"


# ============================================================
# TRADE LEVELS
# ============================================================

def calculate_trade_levels(
    signal, entry, atr, stop_atr_multiplier,
    tp1_atr_multiplier=None, tp2_atr_multiplier=None
):
    """Calculate directional ATR levels with independent stop/target distances.

    Initial strategy multipliers are experimental starting values, not
    optimized or guaranteed settings. Position size must account for the
    wider stop-loss distance.
    """
    if (
        signal not in ["LONG", "SHORT"]
        or not np.isfinite(atr)
        or atr <= 0
        or not np.isfinite(stop_atr_multiplier)
        or stop_atr_multiplier <= 0
    ):
        return None, None, None

    tp1_atr_multiplier = (
        stop_atr_multiplier
        if tp1_atr_multiplier is None
        else float(tp1_atr_multiplier)
    )
    tp2_atr_multiplier = (
        stop_atr_multiplier * 2
        if tp2_atr_multiplier is None
        else float(tp2_atr_multiplier)
    )
    if (
        not np.isfinite(tp1_atr_multiplier)
        or not np.isfinite(tp2_atr_multiplier)
        or tp1_atr_multiplier <= 0
        or tp2_atr_multiplier <= tp1_atr_multiplier
    ):
        return None, None, None

    stop_distance = atr * float(stop_atr_multiplier)
    tp1_distance = atr * tp1_atr_multiplier
    tp2_distance = atr * tp2_atr_multiplier

    if signal == "LONG":
        stop_loss = entry - stop_distance
        tp1 = entry + tp1_distance
        tp2 = entry + tp2_distance
    else:
        stop_loss = entry + stop_distance
        tp1 = entry - tp1_distance
        tp2 = entry - tp2_distance

    return float(tp1), float(tp2), float(stop_loss)


# ============================================================
# ANALYSIS ENGINE
# ============================================================

def analyze_market(
    df, df_confirm, symbol, market,
    entry_tf, confirm_tf, strategy, config
):
    if df is None or len(df) < 80:
        return None

    data = calculate_indicators(df).dropna()
    if len(data) < 5:
        return None

    row = data.iloc[-1]
    has_200 = len(data) >= 200

    bull = 0
    bear = 0
    total_conditions = 0

    # EMA
    ema_conditions = [
        row["EMA6"] > row["EMA9"],
        row["EMA9"] > row["EMA21"],
        row["EMA21"] > row["EMA50"]
    ]

    if has_200:
        ema_conditions.append(row["Close"] > row["EMA200"])

    for condition in ema_conditions:
        total_conditions += 1
        if condition:
            bull += 1
        else:
            bear += 1

    # RSI contributes direction only outside the neutral 45-55 band.
    # Extreme RSI is not treated as an automatic reversal signal.
    if row["RSI"] > 55 and row["RSI"] < 70:
        total_conditions += 1
        bull += 1
    elif row["RSI"] < 45 and row["RSI"] > 30:
        total_conditions += 1
        bear += 1

    # MACD
    total_conditions += 1
    if row["MACD"] > row["MACD_SIGNAL"]:
        bull += 1
    else:
        bear += 1

    # VWAP
    total_conditions += 1
    if row["Close"] > row["VWAP"]:
        bull += 1
    else:
        bear += 1

    # ADX directional movement
    if row["ADX"] >= 15:
        total_conditions += 1
        if row["PLUS_DI"] > row["MINUS_DI"]:
            bull += 1
        else:
            bear += 1

    # Relative volume is deliberately NOT a bullish/bearish vote.
    # It measures participation and is applied as a separate confirmation filter.
    direction = determine_direction(row, has_200)
    regime_info = determine_market_regime(data, row)

    max_score = max(bull, bear)
    difference = abs(bull - bear)

    confidence = min(
        100,
        round(max_score / max(1, total_conditions) * 100, 1)
    )

    required_score = math.ceil(
        total_conditions * config["required_score"]
    )

    # V21.4 TEST — anti-chase filter for KuCoin Spot and Futures only.
    # A signal is blocked when price is already extended more than 1.8 ATR
    # from EMA21 in the direction of the proposed entry. Stocks are unchanged.
    entry_extension_atr = np.nan
    extension_filter_pass = True
    if market in ("SPOT", "FUTURES") and np.isfinite(row["ATR"]) and row["ATR"] > 0:
        entry_extension_atr = abs(float(row["Close"]) - float(row["EMA21"])) / float(row["ATR"])

    entry_filters_pass = (
        row["ADX"] >= config["min_adx"]
        and row["REL_VOLUME"] >= config["min_volume"]
        and np.isfinite(row["ATR"])
        and row["ATR"] > 0
    )

    if (
        market in ("SPOT", "FUTURES")
        and np.isfinite(entry_extension_atr)
        and entry_extension_atr > 1.8
    ):
        # Only block a move extended in the direction of the candidate signal.
        if (bull > bear and row["Close"] > row["EMA21"]) or (bear > bull and row["Close"] < row["EMA21"]):
            extension_filter_pass = False

    if (
        entry_filters_pass
        and extension_filter_pass
        and bull >= required_score
        and bull > bear
        and row["RSI"] < 70
        and row["PLUS_DI"] > row["MINUS_DI"]
    ):
        signal = "LONG"
    elif (
        entry_filters_pass
        and extension_filter_pass
        and bear >= required_score
        and bear > bull
        and row["RSI"] > 30
        and row["MINUS_DI"] > row["PLUS_DI"]
    ):
        signal = "SHORT"
    else:
        signal = "WAIT"

    if (
        confidence >= 77
        and row["ADX"] >= config["min_adx"]
        and difference >= 3
    ):
        quality = "HIGH"
    elif (
        confidence >= 66
        and row["ADX"] >= max(15, config["min_adx"] - 3)
        and difference >= 2
    ):
        quality = "MEDIUM"
    else:
        quality = "LOW"

    # Higher timeframe confirmation
    confirm_direction = "N/A"
    confirm_candle_time = "N/A"
    confirm_ok = False
    confirm_adx = np.nan

    if df_confirm is not None and len(df_confirm) >= 80:
        confirm_data = calculate_indicators(df_confirm).dropna()

        if len(confirm_data) >= 5:
            confirm_row = confirm_data.iloc[-1]
            confirm_has_200 = len(confirm_data) >= 200

            confirm_direction = determine_direction(
                confirm_row, confirm_has_200
            )

            confirm_adx = float(confirm_row["ADX"])
            confirm_candle_time = str(confirm_data.index[-1])

            if (
                signal == "LONG"
                and confirm_direction.startswith("UP / BULLISH")
            ):
                confirm_ok = True
            elif (
                signal == "SHORT"
                and confirm_direction.startswith("DOWN / BEARISH")
            ):
                confirm_ok = True

    direction_matches = (
        (signal == "LONG" and direction.startswith("UP / BULLISH"))
        or
        (signal == "SHORT" and direction.startswith("DOWN / BEARISH"))
    )
    if confirm_direction == "N/A":
        multi_timeframe_status = "UNAVAILABLE"
    elif confirm_ok and direction_matches:
        multi_timeframe_status = "ALIGNED"
    elif signal == "WAIT":
        multi_timeframe_status = "NO ENTRY SIGNAL"
    else:
        multi_timeframe_status = "MIXED"

    entry_age = df.attrs.get("data_age_seconds", np.nan)
    data_source = df.attrs.get("data_source", "Unknown")
    data_quality = df.attrs.get("data_quality", "NOT VERIFIED")

    confirmed = (
        signal in ["LONG", "SHORT"]
        and direction_matches
        and confirm_ok
        and quality in ["HIGH", "MEDIUM"]
        and row["ADX"] >= config["min_adx"]
        and row["REL_VOLUME"] >= config["min_volume"]
    )

    entry = float(row["Close"])

    tp1, tp2, stop_loss = calculate_trade_levels(
        signal,
        entry,
        float(row["ATR"]),
        config.get("stop_atr_multiplier", config["atr_multiplier"]),
        config.get("tp1_atr_multiplier"),
        config.get("tp2_atr_multiplier")
    )

    rsi_value = float(row["RSI"])
    rsi_label, rsi_status = rsi_interpretation(rsi_value)

    return {
        "symbol": symbol,
        "market": market,
        "strategy": strategy,
        "timeframe": entry_tf,
        "entry_timeframe": entry_tf,
        "confirm_timeframe": confirm_tf,
        "signal": signal,
        "direction": direction,
        "market_regime": regime_info["market_regime"],
        "atr_percent": regime_info["atr_percent"],
        "volatility_percentile": regime_info["volatility_percentile"],
        "trend_efficiency": regime_info["trend_efficiency"],
        "confirm_direction": confirm_direction,
        "confirm_ok": confirm_ok,
        "multi_timeframe_status": multi_timeframe_status,
        "data_source": data_source,
        "data_quality": data_quality,
        "data_age_seconds": entry_age,
        "completed_candles": int(df.attrs.get("completed_candles", len(df))),
        "entry_filters_pass": bool(entry_filters_pass),
        "extension_filter_pass": bool(extension_filter_pass),
        "entry_extension_atr": (
            float(entry_extension_atr) if np.isfinite(entry_extension_atr) else np.nan
        ),
        "rule_version": "V21.4_TEST",
        "confirmed": confirmed,
        "entry": entry,
        "tp1": tp1,
        "tp2": tp2,
        "stop_loss": stop_loss,
        "adx": float(row["ADX"]),
        "confirm_adx": confirm_adx,
        "adx_strength": adx_strength(float(row["ADX"])),
        "quality": quality,
        "price": entry,
        "confidence": confidence,
        "rel_volume": float(row["REL_VOLUME"]),
        "rel_volume_label": relative_volume_label(
            float(row["REL_VOLUME"])
        ),
        "rsi": rsi_value,
        "rsi_label": rsi_label,
        "rsi_status": rsi_status,
        "atr": float(row["ATR"]),
        "bull_score": bull,
        "bear_score": bear,
        "candle_time": str(data.index[-1]),
        "confirm_candle_time": confirm_candle_time,
        "estimated_duration": config["duration"]
    }


# ============================================================
# RESULT DISPLAY HELPERS
# ============================================================

def format_price(value):
    if value is None or pd.isna(value):
        return "—"
    return f"{value:,.6g}"


def format_market_symbol(symbol, market):
    """Display an explicit Spot/Perpetual label without changing CCXT symbols."""
    raw = str(symbol or "—").strip().upper()
    market_key = str(market or "").strip().upper()
    if market_key == "SPOT":
        return f"{raw} SPOT"
    if market_key == "FUTURES":
        return f"{raw} PERPETUAL"
    return raw


# ============================================================
# MODERN COMPACT RESULTS TABLE
# Traditional signal colours only: green / red / yellow.
# RSI, ADX and Relative Volume remain neutral (no colour fills).
# ============================================================

def direction_cell_style(direction):
    text = str(direction or "").upper()
    if text.startswith("UP / BULLISH"):
        return ("↑↑" if "STRONG" in text else "↑"), "#16A34A"
    if text.startswith("DOWN / BEARISH"):
        return ("↓↓" if "STRONG" in text else "↓"), "#DC2626"
    return "↔↔", "#D4A000"


def indicator_cell_value(number, label, mode, decimals=1, suffix=""):
    if mode == "Hidden":
        return "—"
    if mode == "Number only":
        return f"{number:.{decimals}f}{suffix}"
    if mode == "Words only":
        return html.escape(str(label))
    return (
        f"{number:.{decimals}f}{suffix}"
        f"<span class='mm-sub'>{html.escape(str(label))}</span>"
    )


def risk_reward_tp1(entry, tp1, stop_loss):
    """Return TP1 reward:risk ratio, or a dash when it cannot be calculated."""
    try:
        entry = float(entry)
        tp1 = float(tp1)
        stop_loss = float(stop_loss)
        risk = abs(entry - stop_loss)
        reward = abs(tp1 - entry)
        if risk <= 0 or not all(math.isfinite(x) for x in (entry, tp1, stop_loss)):
            return "—"
        return f"{reward / risk:.2f}:1"
    except (TypeError, ValueError, ZeroDivisionError):
        return "—"


def show_results(results, indicator_mode, market, last_scan, auto_scan, refresh_label, live_prices=None):
    theme_name = st.session_state.get("mm_theme_mode", "Dark")
    palette = THEME_PALETTES.get(theme_name, THEME_PALETTES["Dark Screen"])
    if not results:
        st.info("No scanner results yet.")
        return

    st.markdown("### 📋 Scan Results")
    feed_notes = []
    for item in results:
        source = item.get("data_source", "Unknown")
        age = item.get("data_age_seconds")
        candle_count = item.get("completed_candles")
        if age is not None and pd.notna(age):
            age_text = f"{float(age) / 60:.1f} min old"
        else:
            age_text = "age unavailable"
        feed_notes.append(f"{item.get('symbol')}: {source}, {age_text}, {candle_count} candles")
    if feed_notes:
        st.caption("Data health · " + " | ".join(feed_notes[:8]))
    st.caption(
        "Click the small ☆ to add/remove favourites; favourites move to the top with the same gold highlight. "
        "Click a row to highlight it in blue and focus your reading; click it again to clear focus. "
        "Use ⛶ in the upper-right corner of the table for full screen. "
        "Click SYMBOL, SIGNAL, PRICE / ENTRY, MARKET DIRECTION or CONFIDENCE to sort. "
        "Drag a column edge to resize; widths are saved automatically in this browser."
    )

    # Default widths modeled on the user's preferred screenshot.
    # A new storage key applies these defaults once, then preserves manual resizing.
    default_widths = {
        "★": 26, "SYMBOL": 100, "SIGNAL": 75, "LIVE PRICE": 96, "PRICE / ENTRY": 92,
        "TP1": 72, "TP2": 72, "STOP LOSS": 88,
        "MARKET DIRECTION": 70, "MARKET REGIME": 112,
        "MTF": 92, "CONFIRMED": 70,
        "CONFIDENCE": 78, "TP1 R:R": 72,
        "RSI": 102, "ADX": 96, "REL VOL": 96
    }
    headers = list(default_widths.keys())
    table_market = str(results[0].get("market", "GENERAL")).lower()
    with st.expander("↔️ Column width controls (pixels)"):
        st.caption("You can resize by dragging a column edge in the table, or set exact widths here.")
        width_cols = st.columns(3)
        chosen_widths = {}
        for idx, header in enumerate(headers):
            with width_cols[idx % 3]:
                chosen_widths[header] = st.number_input(
                    header, min_value=42, max_value=360,
                    value=int(st.session_state.get(f"mm_width_{table_market}_{idx}", default_widths[header])),
                    step=5, key=f"mm_width_{table_market}_{idx}"
                )
    widths = [int(chosen_widths[h]) for h in headers]
    min_table_width = sum(widths)
    font_size_key = f"mm_table_font_size_{table_market}"
    with st.expander("⚙️ Table text size", expanded=False):
        font_size = st.slider(
            "Text size",
            min_value=10, max_value=18, step=1,
            key=font_size_key
        )

    table_html = f"""
    <style>
      .mm-table-wrap {{
        position:relative;
        display:block; width:100%; max-width:100%;
        overflow-x:scroll; overflow-y:hidden;
        -webkit-overflow-scrolling:touch;
        overscroll-behavior-x:contain;
        touch-action:pan-x pan-y;
        scrollbar-width:thin;
        scrollbar-color:rgba(100,116,139,.85) rgba(128,138,150,.12);
        border:1px solid {palette["border"]};
        border-radius:12px;
        background:{palette["panel"]};
        color:{palette["text"]};
        outline:none;
      }}
      .mm-table-wrap:focus {{
        outline:2px solid rgba(59,130,246,.75);
        outline-offset:2px;
      }}
      /* The small expand icon is anchored to the upper-right corner of
         the results table itself, aligned with the column-heading row. */
      .mm-results-toolbar {{
        position:absolute; top:3px; right:3px; z-index:10;
        display:flex; justify-content:flex-end; pointer-events:none;
      }}
      .mm-expand-btn {{
        pointer-events:auto; margin:0; width:34px; height:31px;
        border:1px solid {palette["border"]}; border-radius:8px;
        background:{palette["header"]}; color:{palette["text"]};
        font-size:20px; line-height:1; cursor:pointer;
        box-shadow:0 2px 7px rgba(0,0,0,.24);
      }}
      .mm-expand-btn:hover {{
        border-color:#3B82F6;
        background:rgba(59,130,246,.16);
      }}
      .mm-table-wrap:fullscreen {{
        width:100vw !important; height:100vh !important; max-width:none !important;
        overflow:auto !important; border-radius:0 !important; padding:8px;
        background:{palette["page"]} !important;
      }}
      .mm-table-wrap::-webkit-scrollbar {{ height:12px; }}
      .mm-table-wrap::-webkit-scrollbar-track {{
        background:rgba(128,138,150,.12); border-radius:8px;
      }}
      .mm-table-wrap::-webkit-scrollbar-thumb {{
        background:rgba(100,116,139,.85); border-radius:8px;
      }}
      table.mm-results {{
        border-collapse:separate; border-spacing:0;
        width:max-content; min-width:max-content;
        table-layout:fixed; white-space:nowrap;
        font-size:{font_size}px;
      }}
      .mm-results th, .mm-results td {{
        box-sizing:border-box; min-width:0;
      }}
      .mm-results th {{
        position:sticky; top:0; z-index:1;
        background:{palette["header"]};
        color:{palette["text"]}; font-weight:700;
        padding:3px 2px; text-align:center;
        font-size:{max(10, font_size - 2)}px;
        letter-spacing:.3px;
        border-bottom:1px solid {palette["border"]};
        position:relative; user-select:none;
      }}
      .mm-results th .mm-col-resizer {{
        position:absolute; top:0; right:-3px; width:9px; height:100%;
        cursor:col-resize; z-index:5; touch-action:none;
        background:transparent;
      }}
      .mm-results th .mm-col-resizer:hover,
      .mm-results th .mm-col-resizer.mm-resizing {{
        background:rgba(59,130,246,.65);
      }}
      .mm-results td {{
        padding:3px 2px; text-align:center; vertical-align:middle;
        border-bottom:1px solid {palette["border"]};
        font-weight:500; color:inherit; overflow:hidden;
        text-overflow:ellipsis; overflow-wrap:anywhere;
      }}
      .mm-results tbody tr:nth-child(even) {{ background:{palette["header"]}55; }}
      .mm-results tbody tr:hover {{ background:rgba(100,149,237,.09); }}
      .mm-results tbody tr {{ cursor:pointer; transition:opacity .12s ease; }}
      /* Selected-row focus: keep signal-cell colours visible while adding a
         soft blue overlay across every cell in the selected row. */
      .mm-results tbody tr.mm-selected td {{
        box-shadow:inset 0 0 0 9999px rgba(59,130,246,.23),
                   inset 0 2px 0 rgba(59,130,246,.95),
                   inset 0 -2px 0 rgba(59,130,246,.95);
      }}
      .mm-results tbody tr.mm-selected td:first-child {{
        box-shadow:inset 4px 0 0 rgba(59,130,246,1),
                   inset 0 0 0 9999px rgba(59,130,246,.23),
                   inset 0 2px 0 rgba(59,130,246,.95),
                   inset 0 -2px 0 rgba(59,130,246,.95);
      }}
      .mm-results tbody tr.mm-dimmed {{ opacity:.24; }}
      .mm-results tbody tr.mm-selected {{ opacity:1 !important; }}
      .mm-results tbody tr.mm-favourite td {{
        padding-top:3px; padding-bottom:3px;
        font-size:{font_size}px;
        background-color:rgba(245,185,60,.13);
        border-top:1px solid rgba(245,185,60,.72);
        border-bottom:1px solid rgba(245,185,60,.72);
      }}
      .mm-results tbody tr.mm-favourite td:first-child {{
        border-left:3px solid #E5A000;
      }}
      .mm-results tbody tr.mm-favourite.mm-selected td {{
        box-shadow:inset 0 0 0 9999px rgba(59,130,246,.28),
                   inset 0 2px 0 rgba(59,130,246,.95),
                   inset 0 -2px 0 rgba(59,130,246,.95);
      }}
      .mm-fav-btn {{
        border:0; border-radius:5px;
        background:transparent; color:{palette["text"]};
        cursor:pointer; font-size:14px; line-height:1;
        width:20px; height:20px; padding:0;
      }}
      .mm-fav-btn.is-favourite {{
        color:#E5A000; background:rgba(245,185,60,.18);
        font-size:16px;
      }}
      .mm-fav-btn:focus-visible {{ outline:2px solid #3B82F6; outline-offset:2px; }}
      .mm-results tr:last-child td {{ border-bottom:0; }}
      .mm-results td.mm-symbol {{ text-align:left; font-weight:700; }}
      .mm-results td.mm-signal {{
        font-weight:800; font-size:{font_size + 1}px;
        color:#fff !important; border-radius:5px;
      }}
      .mm-results td.mm-direction-cell {{
        font-size:{font_size + 1}px; font-weight:900;
      }}
      .mm-results .mm-direction {{
        display:inline-block; font-size:{font_size + 5}px;
        line-height:.85; font-weight:900;
        -webkit-text-stroke:1.1px currentColor;
      }}
      .mm-results td.mm-confirm-cell {{
        font-size:{font_size}px; font-weight:900;
      }}
      .mm-results .mm-confirm {{
        display:inline-flex; align-items:center; justify-content:center;
        min-width:22px; min-height:19px; border-radius:5px;
        font-size:{font_size + 4}px; line-height:.9; font-weight:900;
        -webkit-text-stroke:1px currentColor;
      }}
      .mm-results .mm-number {{ font-variant-numeric:tabular-nums; }}
      .mm-results .mm-sub {{
        display:block; margin-top:1px; font-size:{max(9, font_size - 3)}px;
        line-height:1.05; font-weight:500; opacity:.82;
        white-space:normal;
      }}
      .mm-results .mm-indicator {{
        font-weight:600; white-space:normal; line-height:1.0;
      }}
      .mm-results .mm-meaning {{
        display:block; margin-top:1px;
        font-size:{max(8, font_size - 5)}px;
        line-height:1.0; font-weight:400; opacity:.86;
        white-space:normal;
      }}
      .mm-results .mm-status {{
        display:inline-block; margin-top:1px; padding:1px 4px;
        border-radius:4px; font-size:{max(8, font_size - 4)}px;
        line-height:1.0; font-weight:800; letter-spacing:.1px;
        white-space:normal;
      }}
    </style>
    <div class="mm-table-wrap" tabindex="0" role="region"
         aria-label="Scan results table. Use left and right arrow keys to scroll horizontally."
         title="Click here, then use the left and right arrow keys. You can also swipe sideways.">
      <div class="mm-results-toolbar"><button class="mm-expand-btn" type="button"
        title="Expand scan results" aria-label="Expand scan results">⛶</button></div>
      <table class="mm-results">
        <colgroup>
    """
    for col_width in widths:
        table_html += f'<col style="width:{col_width}px">'
    table_html += "</colgroup><thead>"
    status_text = "UPDATED" if last_scan else "WAITING FOR FIRST SCAN"
    status_color = "#16A34A" if last_scan else "#D97706"
    last_scan_text = html.escape(last_scan or "Not scanned yet")
    auto_text = (
        f"AUTO SCAN ON · EVERY {html.escape(refresh_label)}"
        if auto_scan else "AUTO SCAN OFF"
    )
    table_html += (
        '<tr class="mm-table-status-row">'
        f'<th colspan="{len(headers)}" style="text-align:left;padding:6px 34px 6px 9px;'
        f'background:{palette["panel"]};border-bottom:1px solid {palette["border"]};">'
        f'<span style="display:inline-flex;align-items:center;gap:6px;flex-wrap:wrap;">'
        f'<span style="display:inline-block;width:8px;height:8px;border-radius:50%;'
        f'background:{status_color};"></span>'
        f'<strong style="color:{status_color};">{status_text}</strong>'
        f'<span style="font-weight:500;opacity:.85;">· Last update: {last_scan_text}</span>'
        f'<span style="font-weight:600;opacity:.9;">· {auto_text}</span>'
        '</span></th></tr><tr>'
    )
    for header in headers:
        table_html += f"<th>{html.escape(header)}</th>"
    table_html += "</tr></thead><tbody>"

    def cell(content, extra_class="", style=""):
        return f'<td class="{extra_class}" style="{style}">{content}</td>'

    for r in results:
        symbol_key = str(r.get("symbol", ""))
        safe_symbol_attr = html.escape(symbol_key, quote=True)
        signal = str(r.get("signal", "WAIT")).upper()
        signal_colors = {
            "LONG": "#168A45",
            "SHORT": "#C62828",
            "WAIT": "#E6A700"
        }
        signal_color = signal_colors.get(signal, "#D6A500")
        arrow, direction_color = direction_cell_style(r.get("direction", ""))
        confirmed = bool(r.get("confirmed", False))
        confirmation_symbol = "✓" if confirmed else "✕"
        confirmation_color = "#16803D" if confirmed else "#C62828"

        rsi_value = float(r.get("rsi", 50) or 50)
        rsi_label = r.get("rsi_label") or rsi_interpretation(rsi_value)[0]
        adx_value = float(r.get("adx", 0) or 0)
        adx_label = r.get("adx_strength") or adx_strength(adx_value)
        rel_volume_value = float(r.get("rel_volume", 0) or 0)
        rel_label = r.get("rel_volume_label") or relative_volume_label(rel_volume_value)

        # Short plain-language meanings stay visible inside the table cells.
        if rsi_value < 30:
            rsi_meaning = "Selling stretched; bounce possible"
        elif rsi_value < 40:
            rsi_meaning = "Weak momentum"
        elif rsi_value < 45:
            rsi_meaning = "Bearish momentum"
        elif rsi_value <= 55:
            rsi_meaning = "Balanced momentum"
        elif rsi_value <= 60:
            rsi_meaning = "Bullish momentum"
        elif rsi_value < 70:
            rsi_meaning = "Strong bullish momentum"
        else:
            rsi_meaning = "Overbought; pullback possible"

        if adx_value < 15:
            adx_meaning = "Little trend; choppy market"
        elif adx_value < 20:
            adx_meaning = "Weak trend"
        elif adx_value < 25:
            adx_meaning = "Moderate trend"
        elif adx_value < 40:
            adx_meaning = "Strong trend"
        else:
            adx_meaning = "Very strong trend"

        if rel_volume_value < 0.50:
            rel_meaning = "Very quiet trading"
        elif rel_volume_value < 0.80:
            rel_meaning = "Below usual activity"
        elif rel_volume_value < 1.20:
            rel_meaning = "Normal activity"
        elif rel_volume_value < 2.00:
            rel_meaning = "Above usual activity"
        else:
            rel_meaning = "Much higher activity"

        # Indicator colours describe the indicator only, not the trade signal.
        if rsi_value < 30:
            rsi_status, rsi_fg, rsi_bg = "OVERSOLD", "#8A5A00", "#FFF0C2"
        elif rsi_value < 40:
            rsi_status, rsi_fg, rsi_bg = "WEAK", "#A52828", "#FCE4E4"
        elif rsi_value <= 55:
            rsi_status, rsi_fg, rsi_bg = "NEUTRAL", "#806000", "#FFF4CC"
        elif rsi_value < 70:
            rsi_status, rsi_fg, rsi_bg = "BULLISH", "#176B38", "#DDF4E5"
        else:
            rsi_status, rsi_fg, rsi_bg = "OVERBOUGHT", "#9B4B08", "#FFE8D2"

        if adx_value < 20:
            adx_status, adx_fg, adx_bg = "WEAK", "#A52828", "#FCE4E4"
        elif adx_value < 25:
            adx_status, adx_fg, adx_bg = "MODERATE", "#806000", "#FFF4CC"
        else:
            adx_status, adx_fg, adx_bg = "STRONG", "#176B38", "#DDF4E5"

        if rel_volume_value < 0.80:
            rel_status, rel_fg, rel_bg = "LOW", "#806000", "#FFF4CC"
        elif rel_volume_value < 1.20:
            rel_status, rel_fg, rel_bg = "NORMAL", "#52606D", "#E9EEF2"
        else:
            rel_status, rel_fg, rel_bg = "HIGH", "#176B38", "#DDF4E5"

        rsi_content = (
            f"<strong>{rsi_value:.1f}</strong>"
            f"<span class='mm-status' style='color:{rsi_fg};background:{rsi_bg}'>"
            f"{rsi_status}</span>"
            f"<span class='mm-meaning'>{html.escape(rsi_meaning)}</span>"
        )
        if indicator_mode == "Hidden":
            adx_content = "—"
            rel_content = "—"
        elif indicator_mode == "Number only":
            adx_content = f"<strong>{adx_value:.1f}</strong>"
            rel_content = f"<strong>{rel_volume_value:.2f}x</strong>"
        elif indicator_mode == "Words only":
            adx_content = (
                f"<span class='mm-status' style='color:{adx_fg};background:{adx_bg}'>"
                f"{adx_status}</span>"
                f"<span class='mm-meaning'>{html.escape(adx_meaning)}</span>"
            )
            rel_content = (
                f"<span class='mm-status' style='color:{rel_fg};background:{rel_bg}'>"
                f"{rel_status}</span>"
                f"<span class='mm-meaning'>{html.escape(rel_meaning)}</span>"
            )
        else:
            adx_content = (
                f"<strong>{adx_value:.1f}</strong>"
                f"<span class='mm-status' style='color:{adx_fg};background:{adx_bg}'>"
                f"{adx_status}</span>"
                f"<span class='mm-meaning'>{html.escape(adx_meaning)}</span>"
            )
            rel_content = (
                f"<strong>{rel_volume_value:.2f}x</strong>"
                f"<span class='mm-status' style='color:{rel_fg};background:{rel_bg}'>"
                f"{rel_status}</span>"
                f"<span class='mm-meaning'>{html.escape(rel_meaning)}</span>"
            )

        table_html += (
            f'<tr data-symbol="{safe_symbol_attr}">'
            f'<td class="mm-favourite-cell">'
            f'<button type="button" class="mm-fav-btn" '
            f'data-symbol="{safe_symbol_attr}" title="Add to favourites" '
            f'aria-label="Add {safe_symbol_attr} to favourites">☆</button></td>'
        )
        display_symbol = format_market_symbol(r.get("symbol", "—"), market)
        table_html += cell(html.escape(display_symbol), "mm-symbol")
        signal_display = html.escape(signal)
        if market == "FUTURES" and signal == "WAIT":
            signal_display = '<span title="WAIT is not an entry signal">WAIT</span>'
        table_html += cell(
            signal_display, "mm-signal",
            f"background:{signal_color};color:#FFFFFF;"
        )
        live_value = None
        if live_prices:
            live_item = live_prices.get(symbol_key)
            if live_item:
                live_value = live_item[0]
        table_html += cell(html.escape(format_price(live_value)), "mm-number")
        table_html += cell(html.escape(format_price(r.get("entry"))), "mm-number")
        table_html += cell(html.escape(format_price(r.get("tp1"))), "mm-number")
        table_html += cell(html.escape(format_price(r.get("tp2"))), "mm-number")
        table_html += cell(html.escape(format_price(r.get("stop_loss"))), "mm-number")
        table_html += cell(
            f'<span class="mm-direction" style="color:{direction_color}">{arrow}</span>',
            "mm-direction-cell",
            f"background:{direction_color}20;"
        )
        regime = str(r.get("market_regime", "UNAVAILABLE"))
        regime_color = (
            "#16A34A" if regime == "TRENDING" else
            "#D4A000" if regime in ("RANGING", "CHOPPY") else
            "#D97706" if regime == "HIGH VOLATILITY" else
            "#64748B"
        )
        table_html += cell(
            f'<span style="color:{regime_color};font-weight:800">{html.escape(regime)}</span>',
            "mm-regime-cell"
        )
        mtf = str(r.get("multi_timeframe_status", "UNAVAILABLE"))
        mtf_color = "#168A45" if mtf == "ALIGNED" else "#D4A000" if mtf in ("MIXED", "NO ENTRY SIGNAL") else "#64748B"
        table_html += cell(
            f'<span style="color:{mtf_color};font-weight:800">{html.escape(mtf)}</span>',
            "mm-mtf-cell"
        )
        table_html += cell(
            f'<span class="mm-confirm" style="color:{confirmation_color}">'
            f'{confirmation_symbol}</span>',
            "mm-confirm-cell",
            f"background:{confirmation_color}18;"
        )
        table_html += cell(
            f"{float(r.get('confidence', 0) or 0):.1f}%", "mm-number"
        )
        table_html += cell(
            risk_reward_tp1(r.get("entry"), r.get("tp1"), r.get("stop_loss")),
            "mm-number"
        )
        table_html += cell(rsi_content, "mm-indicator")
        table_html += cell(adx_content, "mm-indicator")
        table_html += cell(rel_content, "mm-indicator")
        table_html += "</tr>"

    table_html += "</tbody></table></div>"

    # Drag-to-resize column boundaries. Widths are saved in this browser,
    # so they remain after refreshes and app restarts.
    resize_script = """
    <script>
    (() => {
      const table = document.querySelector('.mm-results');
      const wrap = document.querySelector('.mm-table-wrap');
      if (!table || !wrap) return;
      const cols = Array.from(table.querySelectorAll('colgroup col'));
      const headers = Array.from(table.querySelectorAll('thead th'));
      const expandButton = wrap.querySelector('.mm-expand-btn');
      if (expandButton) {
        expandButton.addEventListener('click', async (event) => {
          event.preventDefault();
          event.stopPropagation();
          try {
            if (document.fullscreenElement === wrap) {
              await document.exitFullscreen();
            } else if (wrap.requestFullscreen) {
              await wrap.requestFullscreen();
            }
          } catch (error) {
            expandButton.title = 'Full-screen blocked by browser. Press F11 to expand the browser.';
          }
        });
        document.addEventListener('fullscreenchange', () => {
          const active = document.fullscreenElement === wrap;
          expandButton.textContent = active ? '⤢' : '⛶';
          expandButton.title = active ? 'Exit expanded results (Esc)' : 'Expand scan results';
        });
      }
      const storageKey = 'money_maker_ai_column_widths_v3___MARKET__';
      const minWidth = 42, maxWidth = 360;

      function setWidth(index, width) {
        const w = Math.max(minWidth, Math.min(maxWidth, Math.round(width)));
        cols[index].style.width = w + 'px';
        headers[index].style.width = w + 'px';
        table.style.width = cols.reduce((sum, col) =>
          sum + (parseFloat(col.style.width) || 80), 0) + 'px';
      }
      try {
        const saved = JSON.parse(localStorage.getItem(storageKey) || 'null');
        if (Array.isArray(saved) && saved.length === cols.length) {
          saved.forEach((w, i) => { if (Number.isFinite(w)) setWidth(i, w); });
        }
      } catch (e) {}

      // Click a supported heading to sort rows. Click again to reverse order.
      const sortableColumns = new Set([1, 2, 3, 7, 8, 11]);
      const sortState = {};
      const sortLabels = {
        1: 'SYMBOL', 2: 'SIGNAL', 3: 'PRICE / ENTRY',
        7: 'MARKET DIRECTION', 8: 'MARKET REGIME', 11: 'CONFIDENCE'
      };

      // Favourite symbols are saved in this browser separately for Spot,
      // Futures and Stocks. They always remain above non-favourites.
      const marketKey = '__MARKET__';
      const favouriteStorageKey = 'money_maker_ai_favourites_v1_' + marketKey;
      let favourites = new Set();
      try {
        const savedFavourites = JSON.parse(localStorage.getItem(favouriteStorageKey) || '[]');
        if (Array.isArray(savedFavourites)) favourites = new Set(savedFavourites.map(String));
      } catch (e) {}

      function isFavourite(row) {
        return favourites.has(row.dataset.symbol || '');
      }
      function applyFavouriteState() {
        Array.from(tbody ? tbody.rows : []).forEach(row => {
          const fav = isFavourite(row);
          row.classList.toggle('mm-favourite', fav);
          const button = row.querySelector('.mm-fav-btn');
          if (button) {
            button.classList.toggle('is-favourite', fav);
            button.textContent = fav ? '★' : '☆';
            button.title = fav ? 'Remove from favourites' : 'Add to favourites';
            button.setAttribute('aria-label', (fav ? 'Remove ' : 'Add ') +
              (row.dataset.symbol || 'symbol') + (fav ? ' from' : ' to') + ' favourites');
          }
        });
      }
      function moveFavouritesToTop() {
        if (!tbody) return;
        const rows = Array.from(tbody.rows);
        rows.sort((a, b) => {
          const favDifference = Number(isFavourite(b)) - Number(isFavourite(a));
          return favDifference;
        });
        rows.forEach(row => tbody.appendChild(row));
      }
      function saveFavourites() {
        try { localStorage.setItem(favouriteStorageKey, JSON.stringify(Array.from(favourites))); } catch (e) {}
      }
      const tbody = table.tBodies[0];
      if (tbody) {
        tbody.addEventListener('click', event => {
          const favouriteButton = event.target.closest('.mm-fav-btn');
          if (favouriteButton) {
            event.preventDefault();
            event.stopPropagation();
            const symbol = favouriteButton.dataset.symbol || '';
            if (favourites.has(symbol)) favourites.delete(symbol);
            else favourites.add(symbol);
            saveFavourites();
            applyFavouriteState();
            moveFavouritesToTop();
            return;
          }
        });
        applyFavouriteState();
        moveFavouritesToTop();
      }

      function sortValue(row, index) {
        const cell = row.cells[index];
        if (!cell) return '';
        const raw = cell.innerText.trim();
        if (index === 2) {
          const signalOrder = { 'LONG': 1, 'SHORT': 2, 'WAIT': 3 };
          return signalOrder[raw.toUpperCase()] ?? 99;
        }
        if (index === 3 || index === 9) {
          const numeric = Number(raw.replace(/[$,%x,\\s]/g, ''));
          return Number.isFinite(numeric) ? numeric : -Infinity;
        }
        if (index === 7) {
          const arrow = cell.innerText.trim();
          if (arrow.includes('↑') || arrow.includes('▲')) return 1;
          if (arrow.includes('↓') || arrow.includes('▼')) return 2;
          return 3;
        }
        return raw.toLowerCase();
      }

      // Click a result row to focus it. All other rows dim until the
      // selected row is clicked again; this is local to this market table.
      if (tbody) {
        tbody.addEventListener('click', (event) => {
          if (event.target.closest('.mm-col-resizer, .mm-fav-btn')) return;
          const clickedRow = event.target.closest('tr');
          if (!clickedRow || !tbody.contains(clickedRow)) return;
          const wasSelected = clickedRow.classList.contains('mm-selected');
          Array.from(tbody.rows).forEach((row) => {
            row.classList.remove('mm-selected', 'mm-dimmed');
            row.setAttribute('aria-selected', 'false');
          });
          if (!wasSelected) {
            clickedRow.classList.add('mm-selected');
            clickedRow.setAttribute('aria-selected', 'true');
            Array.from(tbody.rows).forEach((row) => {
              if (row !== clickedRow) row.classList.add('mm-dimmed');
            });
          }
        });
      }

      headers.forEach((th, index) => {
        if (sortableColumns.has(index)) {
          th.style.cursor = 'pointer';
          th.title = 'Click to sort ' + sortLabels[index] + ' (click again to reverse)';
          const indicator = document.createElement('span');
          indicator.className = 'mm-sort-indicator';
          indicator.style.cssText = 'display:inline-block;margin-left:3px;opacity:.8;font-size:10px;';
          indicator.textContent = '↕';
          th.appendChild(indicator);
          th.addEventListener('click', () => {
            const direction = sortState[index] === 'asc' ? 'desc' : 'asc';
            sortState[index] = direction;
            const rows = Array.from(table.tBodies[0].rows);
            rows.sort((a, b) => {
              const favouriteDifference = Number(isFavourite(b)) - Number(isFavourite(a));
              if (favouriteDifference) return favouriteDifference;
              const av = sortValue(a, index), bv = sortValue(b, index);
              let comparison = typeof av === 'number' && typeof bv === 'number'
                ? av - bv : String(av).localeCompare(String(bv), undefined, {numeric:true});
              return direction === 'asc' ? comparison : -comparison;
            });
            rows.forEach(row => table.tBodies[0].appendChild(row));
            headers.forEach((header, headerIndex) => {
              const mark = header.querySelector('.mm-sort-indicator');
              if (mark) mark.textContent = headerIndex === index
                ? (direction === 'asc' ? '↑' : '↓') : '↕';
            });
          });
        }

        const handle = document.createElement('span');
        handle.className = 'mm-col-resizer';
        handle.setAttribute('title', 'Drag to change column width');
        th.appendChild(handle);
        let startX = 0, startWidth = 0, dragging = false;

        handle.addEventListener('click', event => {
          event.preventDefault();
          event.stopPropagation();
        });
        handle.addEventListener('pointerdown', event => {
          event.preventDefault();
          event.stopPropagation();
          dragging = true;
          startX = event.clientX;
          startWidth = cols[index].getBoundingClientRect().width;
          handle.classList.add('mm-resizing');
          handle.setPointerCapture(event.pointerId);
        });
        handle.addEventListener('pointermove', event => {
          if (!dragging) return;
          setWidth(index, startWidth + event.clientX - startX);
        });
        const finish = () => {
          if (!dragging) return;
          dragging = false;
          handle.classList.remove('mm-resizing');
          const widths = cols.map(col => Math.round(col.getBoundingClientRect().width));
          try { localStorage.setItem(storageKey, JSON.stringify(widths)); } catch (e) {}
        };
        handle.addEventListener('pointerup', finish);
        handle.addEventListener('pointercancel', finish);
      });
    })();
    </script>
    """
    resize_script = resize_script.replace("__MARKET__", table_market)
    table_html += resize_script
    # Use the compatible HTML component renderer for this interactive table.
    # The table needs JavaScript for sorting, resizing, and its expand icon.
    table_height = min(1100, max(260, 105 + len(results) * (font_size * 2 + 18)))
    components.html(
        table_html,
        height=table_height,
        scrolling=False
    )

    st.caption(
        "Favourite mode: click ☆ to save a symbol; favourites move to the top and appear larger with a gold highlight. ""The fullscreen control (⛶) stays in the upper-right corner of this table. "
        "Focus mode: click a symbol's row to highlight the full line and dim the others; click it again to show all rows. "
        "LONG = green · SHORT = red · WAIT = yellow. "
        "Market direction uses a large bold arrow; Confirmed uses a large "
        "green check or red X. TP1 R:R compares the possible TP1 reward "
        "with the entry-to-stop risk. RSI, ADX and REL VOL show a soft-colour status label and a short explanation in each table row."
    )

    with st.expander("📘 Individual signal details"):
        for r in results:
            st.markdown(
                f"**{format_market_symbol(r['symbol'], market)} — {r['signal']}**"
            )
            st.write(f"Market direction: {r['direction']}")
            st.write(f"Confirmation direction: {r['confirm_direction']}")
            st.write(f"RSI: {r['rsi']:.2f} — {r['rsi_label']}")
            st.write(f"ADX: {r['adx']:.2f} — {r['adx_strength']}")
            st.write(
                f"Relative Volume: {r['rel_volume']:.2f}x — "
                f"{r['rel_volume_label']}"
            )
            st.write(
                f"Bull score: {r['bull_score']} | "
                f"Bear score: {r['bear_score']}"
            )
            st.write(f"Entry candle: {r['candle_time']}")
            st.write(f"Confirmation candle: {r['confirm_candle_time']}")
            st.write(f"Estimated duration: {r['estimated_duration']}")

            if r["confirmed"]:
                st.success(
                    "Confirmed: entry direction and higher-timeframe "
                    "direction agree and configured filters passed."
                )
            elif r["signal"] == "WAIT":
                st.warning("WAIT: no qualifying entry signal.")
            else:
                st.warning(
                    "Not confirmed: higher timeframe or technical "
                    "filters did not pass."
                )
            st.divider()

# ============================================================
# SCANNER ENGINE
# ============================================================

def _fetch_scanner_pair(symbol, entry_tf, confirm_tf, market):
    """Fetch entry and confirmation candles for one symbol."""
    try:
        entry_data, entry_error = fetch_market_data(symbol, entry_tf, market)
        if entry_error:
            return symbol, None, None, entry_error, None
        if entry_tf == confirm_tf:
            return symbol, entry_data, entry_data, None, None
        confirm_data, confirm_error = fetch_market_data(symbol, confirm_tf, market)
        return symbol, entry_data, confirm_data, None, confirm_error
    except Exception as exc:
        return symbol, None, None, f"{type(exc).__name__}: {exc}", None


def run_one_scanner(
    market, symbols, entry_tf, confirm_tf,
    max_assets, strategy, config
):
    symbols = symbols[:int(max_assets)]
    results = []
    errors = []

    if not symbols:
        return results, ["Select at least one symbol."]

    total = len(symbols)

    # Fetch independent symbols concurrently. Futures uses separate CCXT
    # clients per worker; Spot remains on its original sequential code path.
    # Stocks also benefits from parallel Yahoo Finance requests.
    use_parallel = market in ("FUTURES", "STOCKS") and total > 1
    fetched = {}
    if use_parallel:
        workers = 2 if market == "FUTURES" else min(4, total)
        completed = 0
        with ThreadPoolExecutor(max_workers=workers) as pool:
            pending = {
                pool.submit(_fetch_scanner_pair, symbol, entry_tf, confirm_tf, market): symbol
                for symbol in symbols
            }
            for future in as_completed(pending):
                symbol = pending[future]
                try:
                    fetched[symbol] = future.result()
                except Exception as exc:
                    fetched[symbol] = (symbol, None, None, f"{type(exc).__name__}: {exc}", None)
                completed += 1

    for i, symbol in enumerate(symbols):

        if use_parallel:
            _, entry_data, confirm_data, entry_error, confirm_error = fetched[symbol]
        else:
            try:
                entry_data, entry_error = fetch_market_data(symbol, entry_tf, market)
            except Exception as exc:
                entry_data, entry_error = None, f"Unexpected data-fetch error: {type(exc).__name__}: {exc}"
            if entry_error:
                confirm_data, confirm_error = None, None
            elif entry_tf == confirm_tf:
                confirm_data, confirm_error = entry_data, None
            else:
                try:
                    confirm_data, confirm_error = fetch_market_data(symbol, confirm_tf, market)
                except Exception as exc:
                    confirm_data, confirm_error = None, f"Unexpected confirmation-data error: {type(exc).__name__}: {exc}"

        if entry_error:
            errors.append(f"{symbol} [{entry_tf}]: {entry_error}")
            continue

        if market == "FUTURES" and entry_data is not None and len(entry_data):
            try:
                history_context = {"market": "FUTURES", "symbol": symbol, "timeframe": entry_tf}
                evaluate_futures_signal_history(history_context, entry_data)
            except Exception as lab_error:
                errors.append(f"{symbol}: Futures history evaluation failed: {type(lab_error).__name__}: {lab_error}")

        if confirm_error:
            errors.append(f"{symbol} [{confirm_tf} confirmation]: {confirm_error}")
            continue

        try:
            result = analyze_market(
                entry_data, confirm_data, symbol, market, entry_tf,
                confirm_tf, strategy, config
            )
            if result:
                results.append(result)
                if market == "FUTURES":
                    try:
                        record_futures_signal(result)
                    except Exception as lab_error:
                        errors.append(f"{symbol}: Futures signal recording failed: {type(lab_error).__name__}: {lab_error}")
                try:
                    save_signal(result)
                except Exception as db_error:
                    errors.append(f"{symbol}: Signal analyzed, but history save failed: {type(db_error).__name__}: {db_error}")
            else:
                errors.append(f"{symbol}: Analysis returned no result.")
        except Exception as exc:
            errors.append(f"{symbol}: Analysis error: {type(exc).__name__}: {exc}")
    return results, errors


# ============================================================
# SIGNAL CHANGE ALERTS
# ============================================================

def record_signal_transitions(market, results):
    """Compare this completed scan with the previous scan for this market."""
    previous_key = f"{market.lower()}_previous_signal_map"
    previous = st.session_state.get(previous_key, {})
    current = {str(r.get("symbol")): str(r.get("signal", "WAIT")).upper()
               for r in results}
    transitions = []
    now_text = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    for r in results:
        symbol = str(r.get("symbol"))
        new_signal = current.get(symbol, "WAIT")
        old_signal = previous.get(symbol)
        if old_signal and old_signal != new_signal:
            event = {
                "time": now_text, "market": market, "symbol": symbol,
                "from": old_signal, "to": new_signal,
                "price": r.get("price")
            }
            transitions.append(event)
            log = st.session_state.setdefault("mm_alert_history", [])
            log.insert(0, event)
            del log[500:]
    st.session_state[previous_key] = current
    if transitions:
        st.session_state["mm_latest_transitions"] = transitions
    return transitions


def render_alert_controls():
    st.subheader("🔔 Signal change alerts")
    st.caption("Each alert can be enabled or disabled independently. Alerts are generated when a new scan detects a change from the previous scan.")
    a, b = st.columns(2)
    c, d = st.columns(2)
    with a:
        st.toggle("Visual alert", value=True, key="mm_alert_visual",
                  help="Show an on-screen message when a signal changes.")
    with b:
        st.toggle("Sound alert", value=False, key="mm_alert_sound",
                  help="Play a short beep when a signal changes. Your browser must allow audio.")
    with c:
        st.toggle("Save alert history", value=True, key="mm_alert_history_on",
                  help="Keep a list of signal transitions with time and price.")
    with d:
        st.toggle("Only alert for LONG / SHORT", value=False,
                  key="mm_alert_entries_only",
                  help="Ignore transitions whose new signal is WAIT.")


def show_signal_alerts():
    transitions = st.session_state.get("mm_latest_transitions", [])
    if not transitions:
        return
    shown = []
    for event in transitions:
        if st.session_state.get("mm_alert_entries_only", False) and event["to"] not in ("LONG", "SHORT"):
            continue
        shown.append(event)
    if not shown:
        return
    # V18: large visual transition cards are intentionally disabled.
    if st.session_state.get("mm_alert_sound", False):
        # Short embedded WAV tone; no external service or network request.
        import base64
        import struct
        import math as _math
        rate, duration, frequency = 22050, 0.18, 880
        samples = bytearray()
        for i in range(int(rate * duration)):
            envelope = min(1.0, i / 300) * min(1.0, (rate * duration - i) / 800)
            value = int(9000 * envelope * _math.sin(2 * _math.pi * frequency * i / rate))
            samples.extend(struct.pack("<h", value))
        wav = b"RIFF" + struct.pack("<I", 36 + len(samples)) + b"WAVEfmt " + struct.pack("<IHHIIHH", 16, 1, 1, rate, rate * 2, 2, 16) + b"data" + struct.pack("<I", len(samples)) + samples
        audio = base64.b64encode(wav).decode("ascii")
        st.html(f'<audio autoplay><source src="data:audio/wav;base64,{audio}" type="audio/wav"></audio>')
    # One notification per scan transition; don't replay on unrelated reruns.
    st.session_state["mm_latest_transitions"] = []


# ============================================================
# INDEPENDENT SCANNER PANEL
# ============================================================

# ============================================================
# KUCOIN LIVE TICKERS — WEBSOCKET (prices only; signals stay separate)
# ============================================================
class KuCoinTickerStream:
    """One reconnecting public WebSocket stream per KuCoin market type. Futures uses ticker V1 for last-trade price; ticker V2 is BBO-only."""
    def __init__(self, market_type):
        self.market_type = market_type
        self.lock = threading.Lock()
        self.symbols = []
        self.prices = {}
        self.updated = {}
        self.thread = None
        self.stop_event = threading.Event()
        self.ws = None

    def set_symbols(self, symbols):
        clean = tuple(dict.fromkeys(str(x).strip().upper() for x in symbols if str(x).strip()))
        with self.lock:
            if clean == tuple(self.symbols):
                return
            self.symbols = list(clean)
            # A subscription change requires a clean reconnect.
            ws = self.ws
        if ws is not None:
            try: ws.close()
            except Exception: pass
        if clean and (self.thread is None or not self.thread.is_alive()):
            self.thread = threading.Thread(target=self._run, daemon=True, name=f"kucoin-{self.market_type.lower()}-ticker")
            self.thread.start()

    def snapshot(self):
        with self.lock:
            return {s: (self.prices.get(s), self.updated.get(s)) for s in self.symbols}

    def _market_ids(self, symbols):
        exchange = get_futures_exchange() if self.market_type == "FUTURES" else get_spot_exchange()
        if not exchange.markets: exchange.load_markets()
        output = {}
        for symbol in symbols:
            try:
                resolved = resolve_crypto_symbol(exchange, symbol, self.market_type)
                output[symbol] = exchange.market(resolved).get("id")
            except Exception:
                continue
        return output

    def _run(self):
        while not self.stop_event.is_set():
            with self.lock: symbols = list(self.symbols)
            if not symbols:
                time.sleep(1); continue
            try:
                base = "https://api-futures.kucoin.com" if self.market_type == "FUTURES" else "https://api.kucoin.com"
                payload = requests.post(base + "/api/v1/bullet-public", timeout=10).json()
                data = payload.get("data") or {}
                token = data["token"]
                server = data["instanceServers"][0]
                endpoint = server["endpoint"] + "?token=" + token + "&connectId=" + uuid.uuid4().hex
                ids = self._market_ids(symbols)
                topics = []
                for symbol, market_id in ids.items():
                    if not market_id: continue
                    topic = f"/contractMarket/ticker:{market_id}" if self.market_type == "FUTURES" else f"/market/ticker:{market_id}"
                    topics.append((symbol, topic))
                if not topics:
                    time.sleep(5); continue

                def on_open(ws):
                    for symbol, topic in topics:
                        ws.send(json.dumps({"id": uuid.uuid4().hex, "type": "subscribe", "topic": topic, "privateChannel": False, "response": True}))

                def on_message(ws, raw):
                    try:
                        msg = json.loads(raw)
                        if msg.get("type") != "message": return
                        topic = msg.get("topic", "")
                        symbol = next((sym for sym, t in topics if t == topic), None)
                        data = msg.get("data") or {}
                        price = data.get("price") or data.get("last")
                        if symbol and price is not None:
                            with self.lock:
                                self.prices[symbol] = float(price)
                                self.updated[symbol] = time.time()
                    except Exception:
                        return

                ws = websocket.WebSocketApp(endpoint, on_open=on_open, on_message=on_message)
                with self.lock: self.ws = ws
                ws.run_forever(ping_interval=max(5, int(server.get("pingInterval", 18000) / 1000)), ping_timeout=max(3, int(server.get("pingTimeout", 10000) / 1000)))
            except Exception:
                pass
            finally:
                with self.lock: self.ws = None
            if not self.stop_event.is_set(): time.sleep(2)


@st.cache_resource
def get_kucoin_ticker_stream(market_type):
    return KuCoinTickerStream(market_type)


def show_live_kucoin_prices(market, symbols):
    if market not in ("SPOT", "FUTURES") or not symbols:
        return
    stream = get_kucoin_ticker_stream(market)
    stream.set_symbols(symbols)
    snapshot = stream.snapshot()
    st.markdown("#### ⚡ LIVE KUCOIN PRICES — updates from WebSocket")
    rows = []
    now = time.time()
    for symbol in symbols:
        price, stamp = snapshot.get(symbol, (None, None))
        age = now - stamp if stamp else None
        rows.append({"Symbol": symbol, "Live price (USDT)": price, "Age (sec)": round(age, 1) if age is not None else None, "Feed": ("LIVE" if age is not None and age < 3 else "STALE / CONNECTING")})
    st.dataframe(pd.DataFrame(rows), hide_index=True, width="stretch")
    st.caption("Live prices are from the matching KuCoin Spot or USDT Perpetual WebSocket feed. A stale feed is labeled; LIVE PRICE in the results table is independent of the candle-based PRICE / ENTRY.")


def scanner_panel(market, title, key_prefix):
    st.subheader(title)

    selected_symbols = symbol_selector(market, key_prefix)
    if market in ("SPOT", "FUTURES"):
        show_live_kucoin_prices(market, selected_symbols)

    strategy, entry_tf, confirm_tf, config = strategy_selector(
        key_prefix
    )

    sensitivity = st.selectbox(
        "Signal sensitivity",
        ["Conservative", "Balanced", "Aggressive"],
        index=1,
        key=f"mm_signal_sensitivity_{market.lower()}_{key_prefix}",
        help="Conservative requires stronger confirmation; Aggressive relaxes selected technical thresholds. This changes signal filtering, not market data."
    )
    config = dict(config)
    if sensitivity == "Conservative":
        config["required_score"] = min(0.95, config.get("required_score", 0.70) + 0.05)
        config["min_adx"] = config.get("min_adx", 15) + 2
        config["min_volume"] = config.get("min_volume", 1.0) + 0.15
    elif sensitivity == "Aggressive":
        config["required_score"] = max(0.50, config.get("required_score", 0.70) - 0.05)
        config["min_adx"] = max(10, config.get("min_adx", 15) - 2)
        config["min_volume"] = max(0.50, config.get("min_volume", 1.0) - 0.15)

    indicator_mode = indicator_display_settings(key_prefix)

    col1, col2 = st.columns(2)

    with col1:
        max_assets_key = key_prefix + "_max"
        if max_assets_key not in st.session_state:
            st.session_state[max_assets_key] = 12
        max_assets = st.number_input(
            "Max assets to scan",
            min_value=1,
            max_value=100,
            key=max_assets_key
        )

    with col2:
        auto = st.toggle(
            "Automatic scan",
            value=False,
            key=key_prefix + "_auto"
        )

    st.caption(
        f"Active: {strategy} | Entry: {entry_tf} | "
        f"Confirmation: {confirm_tf} | "
        f"Duration: {config['duration']}"
    )

    clicked = st.button(
        f"🚀 SCAN {market}",
        type="primary",
        width="stretch",
        key=key_prefix + "_button"
    )

    result_key = key_prefix + "_results"
    error_key = key_prefix + "_errors"

    last_scan_epoch = st.session_state.get(key_prefix + "_last_scan_epoch", 0.0)
    scan_future_key = key_prefix + "_scan_future"
    scan_future = st.session_state.get(scan_future_key)

    # Collect completed background work without blocking the live-price rerun.
    if scan_future is not None and scan_future.done():
        try:
            results, errors = scan_future.result()
        except Exception as exc:
            results, errors = [], [f"Background scan failed: {type(exc).__name__}: {exc}"]
        st.session_state[result_key] = results
        st.session_state[error_key] = errors
        record_signal_transitions(market, results)
        if not st.session_state.get("mm_alert_history_on", True):
            st.session_state["mm_alert_history"] = []
        st.session_state[key_prefix + "_last_scan"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        st.session_state[key_prefix + "_last_scan_epoch"] = time.time()
        st.session_state[scan_future_key] = None
        scan_future = None

    scan_due = auto and (time.time() - float(last_scan_epoch) >= 15.0)
    if (clicked or scan_due) and (scan_future is None or scan_future.done()):
        # Scanner runs outside Streamlit's UI thread; live tickers keep repainting.
        st.session_state[scan_future_key] = _SCAN_EXECUTOR.submit(
            run_one_scanner, market, list(selected_symbols), entry_tf,
            confirm_tf, max_assets, strategy, config
        )
        scan_future = st.session_state[scan_future_key]
        st.session_state[key_prefix + "_scan_started_epoch"] = time.time()

    results = st.session_state.get(result_key, [])
    errors = st.session_state.get(error_key, [])
    if scan_future is not None and not scan_future.done():
        st.info("Technical scan running in the background — live prices remain available.")
    show_signal_alerts()

    if results:
        long_count = sum(r["signal"] == "LONG" for r in results)
        short_count = sum(r["signal"] == "SHORT" for r in results)
        wait_count = sum(r["signal"] == "WAIT" for r in results)
        confirmed_count = sum(r["confirmed"] for r in results)

        a, b = st.columns(2)
        c, d = st.columns(2)

        a.metric("🟢 LONG", long_count)
        b.metric("🔴 SHORT", short_count)
        c.metric("🟡 WAIT", wait_count)
        d.metric("✓ CONFIRMED", confirmed_count)

        st.caption(
            "Last scan: "
            + st.session_state.get(
                key_prefix + "_last_scan",
                "Not scanned"
            )
        )

        results = sorted(
            results,
            key=lambda r: (
                r["confirmed"],
                r["confidence"]
            ),
            reverse=True
        )

        last_scan_display = st.session_state.get(
            key_prefix + "_last_scan", ""
        )
        refresh_label = st.session_state.get("mm_refresh_interval", "5 seconds")
        live_snapshot = None
        if market in ("SPOT", "FUTURES"):
            live_snapshot = get_kucoin_ticker_stream(market).snapshot()
        show_results(
            results,
            indicator_mode,
            market,
            last_scan_display,
            auto,
            refresh_label,
            live_snapshot
        )

    elif errors and st.session_state.get(key_prefix + "_last_scan"):
        st.warning(
            f"Scan completed, but no usable signals were produced. "
            f"Review the {len(errors)} issue(s) below. "
            "WAIT/no qualifying setup is different from a data error."
        )
    else:
        st.info(
            f"Select symbols and click SCAN {market}."
        )

    if errors:
        with st.expander(
            f"⚠️ Scan issues / data errors ({len(errors)})",
            expanded=(market in ("FUTURES", "STOCKS"))
        ):
            for error in errors:
                st.warning(error)


# ============================================================
# MAIN SCREEN + SAVED APPEARANCE SETTINGS
# ============================================================

if "mm_theme_mode" not in st.session_state:
    saved_theme = get_app_setting("theme_mode", "Dark Screen")
    # Migrate preferences from earlier V11 builds.
    if saved_theme == "Dark":
        saved_theme = "Dark Screen"
    elif saved_theme == "Light":
        saved_theme = "Light Screen"
    st.session_state.mm_theme_mode = (
        saved_theme if saved_theme in THEME_PALETTES else "Dark Screen"
    )

appearance_col, _ = st.columns([2, 1])
with appearance_col:
    st.selectbox(
        "🎨 Appearance",
        options=list(THEME_PALETTES.keys()),
        key="mm_theme_mode",
        help="Choose Dark Screen for night work or Light Screen for daytime. Night Blue, Night Purple and Forest are also available."
    )

save_app_setting("theme_mode", st.session_state.mm_theme_mode)

active_palette = THEME_PALETTES[st.session_state.mm_theme_mode]
st.markdown(f"""
<style>
.stApp, [data-testid="stAppViewContainer"], [data-testid="stMain"] {{
    background-color:{active_palette["page"]} !important;
    color:{active_palette["text"]} !important;
}}
[data-testid="stHeader"] {{
    background-color:{active_palette["page"]} !important;
}}
[data-testid="stMarkdownContainer"], [data-testid="stWidgetLabel"],
label, p, h1, h2, h3, h4 {{
    color:{active_palette["text"]};
}}
[data-testid="stTabs"] button {{
    color:{active_palette["text"]} !important;
}}
[data-testid="stTextInput"] input,
[data-testid="stNumberInput"] input,
[data-testid="stSelectbox"] div[data-baseweb="select"] > div {{
    background-color:{active_palette["panel"]} !important;
    color:{active_palette["text"]} !important;
    border-color:{active_palette["border"]} !important;
}}
</style>
""", unsafe_allow_html=True)

st.title(APP_TITLE)

st.caption(
    "KuCoin Spot | KuCoin Futures | Stocks | "
    "Fast Scalping | Medium Scalping | Day Trading | Swing Trading"
)

st.info(
    "Choose a strategy, select symbols and scan. "
    "Each market has independent strategy and timeframe settings. "
    "Signal-change alerts are configurable and no orders are placed."
)


# ============================================================
# V12 ALERT SETTINGS
# ============================================================
with st.expander("🔔 ALERT SETTINGS — configure each alert", expanded=False):
    render_alert_controls()


# ============================================================
# AUTOMATIC REFRESH
# ============================================================

any_auto = any(
    st.session_state.get(key, False)
    for key in [
        "spot_auto",
        "futures_auto",
        "stocks_auto"
    ]
)

refresh_options = {
    "3 seconds": 3_000,
    "5 seconds": 5_000,
    "10 seconds": 10_000,
    "15 seconds": 15_000,
}
st.markdown("### ⏱️ AUTO-REFRESH — SPOT / FUTURES / STOCKS")
refresh_col, refresh_note_col = st.columns([1, 2])
with refresh_col:
    refresh_choice = st.selectbox(
        "Refresh interval",
        options=list(refresh_options.keys()),
        index=1,
        key="mm_refresh_interval",
        help="Choose one shared refresh interval for enabled Spot, Futures, and Stocks scans.",
        label_visibility="visible"
    )
with refresh_note_col:
    st.caption(
        f"Live KuCoin prices refresh every second. Technical scans run at a controlled 15-second cadence. "
        f"Stocks use the existing Yahoo Finance data source; selected refresh setting: {refresh_choice}."
    )
if any_auto or st.session_state.get("spot_selected_symbols") or st.session_state.get("futures_selected_symbols"):
    # One-second UI refresh for live prices; scanner work is throttled to 15 seconds.
    st_autorefresh(interval=1000, key="kucoin_live_price_refresh")


# ============================================================
# TABS
# ============================================================

futures_tab, spot_tab, stocks_tab, comparison_tab, history_tab, info_tab = st.tabs([
    "🔴 FUTURES",
    "🟢 SPOT",
    "📈 STOCKS",
    "🌐 EXCHANGE COMPARISON",
    "📜 HISTORY",
    "ℹ️ INFO"
])

with spot_tab:
    scanner_panel(
        "SPOT",
        "KuCoin Spot Scanner",
        "spot"
    )

with futures_tab:
    scanner_panel(
        "FUTURES",
        "KuCoin Futures Scanner",
        "futures"
    )

with comparison_tab:
    render_exchange_comparison()

with stocks_tab:
    scanner_panel(
        "STOCKS",
        "Stocks Scanner",
        "stocks"
    )


# ============================================================
# HISTORY
# ============================================================

with history_tab:
    st.subheader("Signal History")
    with st.expander("🔔 Signal change alert history", expanded=True):
        alert_history = st.session_state.get("mm_alert_history", [])
        if alert_history:
            st.dataframe(pd.DataFrame(alert_history), width="stretch", hide_index=True)
            if st.button("Clear alert history", key="mm_clear_alert_history"):
                st.session_state["mm_alert_history"] = []
                st.rerun()
        else:
            st.info("No signal changes have been recorded yet. A transition is recorded after a later scan changes a symbol from its previous LONG, SHORT or WAIT state.")

    try:
        history = get_history()

        if history.empty:
            st.info("No saved signals yet.")
        else:
            # Performance summaries describe scanner signals, not executed trades.
            h1, h2, h3, h4 = st.columns(4)
            h1.metric("Saved signals", len(history))
            h2.metric("LONG signals", int((history["signal"] == "LONG").sum()))
            h3.metric("SHORT signals", int((history["signal"] == "SHORT").sum()))
            h4.metric("WAIT readings", int((history["signal"] == "WAIT").sum()))
            if {"market", "timeframe", "signal"}.issubset(history.columns):
                st.markdown("**Signal counts by market and timeframe**")
                summary = (history.groupby(["market", "timeframe", "signal"], dropna=False)
                           .size().reset_index(name="Count")
                           .sort_values("Count", ascending=False))
                st.dataframe(summary, width="stretch", hide_index=True)
            st.dataframe(
                history,
                width="stretch",
                hide_index=True
            )

            st.download_button(
                "⬇ Download History CSV",
                history.to_csv(index=False).encode("utf-8"),
                "money_maker_history.csv",
                "text/csv",
                width="stretch"
            )

    except Exception as e:
        st.error(f"Could not load signal history: {e}")

    st.divider()
    st.subheader("Futures Signal Results")
    st.caption("This tracks scanner signals only. No simulated or real orders are placed. TP1/Stop Loss outcomes are evaluated from later completed Futures candles. TP2 tracking applies to new signals recorded after this update; older records are preserved and may not contain TP2 data.")
    try:
        conn = signal_lab_connect()
        try:
            lab_rows = conn.execute(
                "SELECT * FROM futures_signal_lab ORDER BY id DESC LIMIT 1000"
            ).fetchall()
            lab = pd.DataFrame([dict(row) for row in lab_rows])
        finally:
            conn.close()
        if lab.empty:
            st.info("No Futures LONG/SHORT signal results have been recorded yet. The tracker will begin collecting them during Futures scans.")
        else:
            pending = int((lab["status"] == "PENDING").sum())
            resolved = lab[lab["status"].isin(["TP1", "STOP_LOSS", "AMBIGUOUS_SL_FIRST"])]
            wins = int((resolved["status"] == "TP1").sum())
            losses = int(resolved["status"].isin(["STOP_LOSS", "AMBIGUOUS_SL_FIRST"]).sum())
            tp2_wins = int((lab.get("tp2_status", pd.Series(dtype=str)) == "TP2").sum()) if "tp2_status" in lab.columns else 0
            tp2_losses = int((lab.get("tp2_status", pd.Series(dtype=str)) == "STOP_LOSS").sum()) if "tp2_status" in lab.columns else 0
            c1, c2, c3, c4, c5, c6 = st.columns(6)
            c1.metric("Futures signals", len(lab))
            c2.metric("Pending TP1", pending)
            c3.metric("TP1 reached first", wins)
            c4.metric("TP1 Stop Loss / ambiguous", losses)
            c5.metric("TP2 reached", tp2_wins)
            c6.metric("TP2 Stop Loss", tp2_losses)
            if wins + losses:
                st.metric("Resolved TP1 rate", f"{wins / (wins + losses) * 100:.1f}%")
            if "symbol" in lab.columns:
                symbol_summary = lab.groupby("symbol", dropna=False)["status"].agg(
                    Signals="count",
                    TP1=lambda x: int((x == "TP1").sum()),
                    Stop_or_ambiguous=lambda x: int(x.isin(["STOP_LOSS", "AMBIGUOUS_SL_FIRST"]).sum()),
                    Pending=lambda x: int((x == "PENDING").sum())
                ).reset_index()
                st.markdown("**Results by symbol**")
                st.dataframe(symbol_summary, width="stretch", hide_index=True)
            if "timeframe" in lab.columns:
                timeframe_summary = lab.groupby("timeframe", dropna=False)["status"].agg(
                    Signals="count",
                    TP1=lambda x: int((x == "TP1").sum()),
                    Stop_or_ambiguous=lambda x: int(x.isin(["STOP_LOSS", "AMBIGUOUS_SL_FIRST"]).sum()),
                    Pending=lambda x: int((x == "PENDING").sum())
                ).reset_index()
                st.markdown("**Results by timeframe**")
                st.dataframe(timeframe_summary, width="stretch", hide_index=True)
            if "strategy" in lab.columns:
                strategy_summary = lab.groupby("strategy", dropna=False)["status"].agg(
                    Signals="count",
                    TP1=lambda x: int((x == "TP1").sum()),
                    Stop_or_ambiguous=lambda x: int(x.isin(["STOP_LOSS", "AMBIGUOUS_SL_FIRST"]).sum()),
                    Pending=lambda x: int((x == "PENDING").sum())
                ).reset_index()
                st.markdown("**Strategy comparison — Futures signals**")
                st.dataframe(strategy_summary, width="stretch", hide_index=True)
            lab_display = lab.copy()
            lab_display.insert(0, "result", lab_display["status"].map({
                "TP1": "✅ TP1 REACHED FIRST",
                "STOP_LOSS": "❌ STOP LOSS FIRST",
                "AMBIGUOUS_SL_FIRST": "⚠️ BOTH LEVELS IN ONE CANDLE — COUNTED AS SL",
                "PENDING": "⏳ PENDING",
            }).fillna("—"))
            if "tp2_status" in lab_display.columns:
                lab_display["TP2 result"] = lab_display["tp2_status"].map({
                    "TP2": "✅ TP2 REACHED",
                    "STOP_LOSS": "❌ STOP LOSS BEFORE TP2",
                    "PENDING": "⏳ TP2 PENDING",
                }).fillna("—")
            st.dataframe(lab_display, width="stretch", hide_index=True)
            st.download_button(
                "⬇ Download Futures Signal Results CSV",
                lab_display.to_csv(index=False).encode("utf-8"),
                "money_maker_futures_signal_results.csv",
                "text/csv",
                width="stretch"
            )
            st.caption("This is signal-performance tracking, not a record of executed trades or guaranteed future results. If TP1 and Stop Loss appear within the same candle, the result is conservatively counted as Stop Loss first.")
    except Exception as e:
        st.error(f"Could not load Futures signal results: {e}")


# ============================================================
# INFORMATION
# ============================================================

with info_tab:
    st.subheader("How to read MONEY MAKER AI")

    st.markdown("""
### V21.4 TEST — crypto anti-chase filter

For KuCoin Spot and Futures, a LONG or SHORT candidate is blocked when price is
more than 1.8 ATR away from EMA21 in the direction of the proposed entry.
Stocks are unchanged. This is an experimental filter, not a proven improvement;
compare its results with the V21.3 baseline before relying on it.

### 1. Trading strategies

- **Fast Scalping:** 1m entry + 5m confirmation.
- **Medium Scalping:** 5m entry + 15m confirmation.
- **Day Trading:** 15m entry + 1h confirmation.
- **Swing Trading:** 4h entry + 1d confirmation.

Strategy duration is an estimate, not a guaranteed holding period.

### 2. Market direction

- **↑↑ STRONG UP / BULLISH:** Broad bullish indicator alignment plus ADX of at least 25.
- **↑ UP / BULLISH:** Bullish indicator alignment, but strength is not classified as strong.
- **↔↔ SIDEWAYS:** Indicators do not show a clear direction.
- **↓ DOWN / BEARISH:** Bearish indicator alignment, but strength is not classified as strong.
- **↓↓ STRONG DOWN / BEARISH:** Broad bearish indicator alignment plus ADX of at least 25.

Market direction is not an entry signal. A bullish market can still show WAIT.

### 3. Market regime — market conditions

Market Direction tells you whether price is leaning up, down or sideways.
Market Regime describes the conditions around that movement:

- **TRENDING:** ADX and directional efficiency indicate a sustained move.
- **RANGING:** weak trend strength and low directional efficiency.
- **CHOPPY:** irregular movement without a clean sustained trend.
- **HIGH VOLATILITY:** ATR percentage is high relative to its recent history.
- **LOW VOLATILITY:** ATR percentage is unusually low and trend strength is weak.

Regime is a context label, not a LONG/SHORT signal. It is estimated from recent candles,
ADX, ATR and price efficiency; thresholds are heuristic and can misclassify sudden changes.

### 4. Multi-timeframe confirmation

The scanner compares the selected entry timeframe with the strategy's confirmation timeframe
(for example, 1m + 5m for Fast Scalping, or 15m + 1h for Day Trading).
**ALIGNED** means both timeframes support the same direction; **MIXED** means they disagree;
**NO ENTRY SIGNAL** means the entry timeframe currently says WAIT. This is a two-timeframe
confirmation, not a four-timeframe consensus.

### 5. Signals

- **BUY / LONG:** Bullish entry conditions have been detected.
- **SELL / SHORT:** Bearish entry conditions have been detected.
- **WAIT:** No qualifying entry signal.

A BUY bias does not automatically mean there is a confirmed LONG entry.
The signal and market direction are separate pieces of information.

### 6. RSI — Buy and sell context

- **Below 30:** Oversold. A rebound may occur, but it is not a buy signal by itself.
- **30–40:** Weak momentum.
- **40–45:** Bearish area.
- **45–55:** Neutral area.
- **55–60:** Bullish area.
- **60–70:** Stronger bullish momentum.
- **70 or higher:** Overbought. A pullback may occur, but it is not a sell signal by itself.

RSI is a momentum indicator. It does not guarantee a reversal.

### 7. ADX — Trend strength

ADX measures how strong a trend is. It does NOT tell you whether price is
going up or down. Use Market Direction to understand the direction.

- **Below 15 — VERY WEAK TREND:** Little trend strength; conditions may be choppy.
- **15 to below 20 — WEAK TREND:** Limited trend strength.
- **20 to below 25 — MODERATE TREND:** A trend is developing.
- **25 to below 40 — STRONG TREND:** Stronger trend conditions.
- **40 or higher — VERY STRONG TREND:** Very strong trend conditions.

Example: **ADX 28.5 — STRONG TREND** means the trend is strong.
It does not mean the market is bullish; check Market Direction separately.

### 8. Relative Volume — Trading activity

Relative Volume compares the latest completed candle's volume with the
average volume of the previous 20 completed candles (excluding the current candle).

- **Below 0.80x — LOW ACTIVITY:** Volume is below average.
- **0.80x to below 1.20x — NORMAL ACTIVITY:** Volume is close to average.
- **1.20x to below 2.00x — HIGH ACTIVITY:** Volume is above average.
- **2.00x or higher — VERY HIGH ACTIVITY:** Volume is much higher than average.

Examples:
- **1.00x:** Around average volume.
- **1.50x:** Approximately 50% above average.
- **1.65x:** Approximately 65% above average.
- **0.50x:** Approximately half the average volume.

High volume means more trading activity. It does NOT automatically mean
price will rise; check price direction and the other indicators.

### 9. Confidence

A technical score based on the conditions calculated by this scanner.
It is NOT a probability of winning.

### 10. Confirmed

YES requires:
- LONG or SHORT signal.
- Matching entry market direction.
- Matching confirmation timeframe direction.
- MEDIUM or HIGH quality.
- ADX at or above the strategy minimum.
- Relative Volume at or above the strategy minimum.

Confirmation is a technical filter, not a guarantee of profit.

### 11. Trade levels

TP1, TP2 and Stop Loss are estimated using ATR and the selected
strategy multiplier. Actual execution can differ because of spread,
slippage, gaps, liquidity and fees.

### 12. Exchange Comparison V14

The Exchange Comparison tab compares KuCoin, Binance and OKX using 15 days of
completed 5-minute candles. Select one USDT pair and choose Spot or Futures.
Spot and USDT perpetual contracts are never mixed in the same comparison.
V14 adds a directional agreement score, latest-price difference, ADX trend-strength
words, Relative Volume explanation, and candle data-quality checks. Raw exchange
volume totals are not ranked because reported units may differ across exchanges
and contract types. Agreement is not an entry signal or a probability of profit.

### 13. Data limitations

- Yahoo Finance intraday data can be delayed or restricted.
- Some KuCoin Futures contracts may not be available.
- Some timeframes are not supported by every market.
- The scanner uses completed crypto candles and rejects stale KuCoin feeds before generating a result.
- Data Health metadata records the feed source, latest candle timestamp, candle count and reported age when available. Yahoo Finance stock data may be delayed or reflect a closed market session.
- VWAP resets by UTC day for crypto and by UTC date grouping for downloaded stock candles.
- Stocks and crypto have different trading sessions and volume behavior.
- Fees, spread, slippage, funding and liquidation are not modeled.
- Scanner and signal tracking only. No paper trades, demo account, or real orders are placed.
- Futures signal history evaluates TP1 and TP2 touches against later candles. TP1 and TP2 are separate target-touch statistics, not executed trades or realized returns. Older records may not have TP2 values.
""")


# ============================================================
# FOOTER
# ============================================================

st.divider()

st.caption(
    "MONEY MAKER AI V21.4 TEST | Futures + Spot + Stocks Scanner | "
    "No automatic orders | "
    + datetime.now().strftime("%Y-%m-%d %H:%M:%S")
)


# ============================================================
# AUTOMATIC PREFERENCE SAVE
# ============================================================

# Save scanner selections, strategies, timeframes, display choices,
# auto-scan toggles, alert toggles, table widths/text size, appearance,
# wide-layout choice and refresh/sensitivity settings after every rerun.
# The SQLite path is anchored to this script folder so launching Streamlit
# from another working directory still loads the same saved preferences.
save_current_preferences()
