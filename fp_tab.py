"""Streamlit UI for the footprint chart tab."""
import sqlite3
import time
import urllib.error
from datetime import datetime, timedelta
from pathlib import Path

import streamlit as st
import streamlit.components.v1 as components

import core
import footprint as fp

_chart = components.declare_component("footprint_chart", path=str(Path(__file__).parent / "fp_chart"))


@st.cache_resource
def get_recorder():
    return fp.Recorder()


@st.cache_data(ttl=3600, show_spinner=False)
def past_candles(key, token, tf, days, today):  # `today` only refreshes the cache daily
    return fp.fetch_past_candles(key, token, tf, days)


@st.cache_data(ttl=15, show_spinner=False)
def today_candles(key, token, tf):
    return fp.fetch_today_candles(key, token, tf)


def render(token: str):
    stocks = core.load_stocks().drop_duplicates("tradingsymbol")
    keys = dict(zip(stocks["tradingsymbol"], stocks["instrument_key"]))
    rec = get_recorder()

    st.markdown("**1. Recording** (footprint sirf recording ke dauraan banta hai)")
    watch = st.multiselect("Kin stocks ko record karna hai", list(keys), default=["MARUTI"], max_selections=50)
    a, b, _ = st.columns([1, 1, 4])
    if a.button("▶ Start recording", type="primary"):
        if not token:
            st.error("Sidebar me Upstox access token daalo.")
        elif watch:
            rec.start(token, [keys[s] for s in watch])
    if b.button("⏹ Stop"):
        rec.stop()

    st.markdown("**2. Chart**")
    c1, c2, c3, c4, c5 = st.columns(5)
    sym = c1.selectbox("Stock", list(keys), index=list(keys).index("MARUTI"))
    tf = c2.selectbox("Candle (min)", [1, 3, 5, 15], index=2)
    days = c3.slider("History (din)", 1, 28, 5)
    mode = c4.radio("View", ["Footprint", "Candlestick"])
    row_in = c5.number_input("Price row ₹ (0 = auto)", 0.0, 100.0, 0.0, 0.05)
    i1, i2, i3 = st.columns(3)
    ratio = i1.number_input("Imbalance ratio %", 150, 1000, 300, 50) / 100
    stack = i2.number_input("Stacked: lagataar rows", 2, 10, 3)
    min_qty = i3.number_input("Imbalance ke liye min qty", 0, 1000000, 100, 50)
    demo = st.checkbox("Demo data dikhao (nakli data, sirf chart dekhne ke liye)")

    @st.fragment(run_every=3)
    def live():
        if rec.running:
            age = f" • last update {time.time() - rec.last_msg:.0f}s pehle" if rec.last_msg else ""
            st.caption(f"🔴 Recorder: {rec.status} • {len(rec.keys)} stocks{age}")
            if keys[sym] not in rec.keys:
                st.warning(f"{sym} record nahi ho raha. Upar list me add karke Start dabao.")
        else:
            st.caption("Recorder band hai.")
        if rec.error:
            st.error(f"Feed error: {rec.error}")

        key, candles, rows = keys[sym], [], []
        if demo:
            st.warning("DEMO — ye nakli data hai, market ka nahi.")
            candles, rows = fp.demo_data(tf)
        else:
            now = datetime.now(fp.IST)
            if token:
                for load in (lambda: past_candles(key, token, tf, days, now.date()),
                             lambda: today_candles(key, token, tf)):
                    try:
                        candles += load()
                    except urllib.error.HTTPError as e:
                        st.error(f"Upstox candle data nahi mila ({e.code}). Token check karo.")
                    except Exception as e:
                        st.error(f"Candle data error: {e}")
            else:
                st.info("History candles ke liye sidebar me token daalo.")
            since = int((now - timedelta(days=days)).timestamp())
            try:
                rows = fp.load(key, since)
            except sqlite3.Error as e:
                st.error(f"Database error: {e}")
        if not candles and not rows:
            st.info("Abhi dikhane ko data nahi hai.")
            return
        last = candles[-1]["c"] if candles else rows[-1][1]
        row = row_in or fp.auto_row_size(last)
        data = fp.build_candles(candles, rows, tf, row, ratio, stack, min_qty)
        _chart(candles=data, row=row, mode=mode.lower(), height=620,
               chart_id=f"{sym}-{tf}-{mode}-{demo}", key="fp_chart", default=None)
        done = [c for c in data if "delta" in c]
        if done:
            st.caption(f"Single-trade updates: aakhri candle me {done[-1]['exact']}% volume. "
                       "Baaki volume me ek se zyada trades ho sakte hain, isliye buy/sell andaza hai.")

    live()
