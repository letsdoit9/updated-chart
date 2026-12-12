"""Core logic for the scanner app (no Streamlit UI code in here)."""
from __future__ import annotations

import asyncio
import json
import os
from datetime import datetime
from pathlib import Path

import aiohttp
import numpy as np
import pandas as pd
import yfinance as yf

BASE = Path(__file__).parent
IST = "Asia/Kolkata"

# ───────────────────────── Data files ─────────────────────────
def load_stocks() -> pd.DataFrame:
    return pd.read_csv(BASE / "stocks.csv", dtype=str).dropna().reset_index(drop=True)


def load_sector_stocks() -> dict[str, list[str]]:
    return json.loads((BASE / "sector_stocks.json").read_text())


# Sector index map: display name -> (Upstox instrument key, Yahoo ticker or None)
# Edit freely — any index that does not resolve is simply shown as "n/a".
SECTOR_INDICES = {
    "NIFTY 50":      ("NSE_INDEX|Nifty 50",         "^NSEI"),
    "BANK":          ("NSE_INDEX|Nifty Bank",       "^NSEBANK"),
    "FIN SERVICE":   ("NSE_INDEX|Nifty Fin Service", "NIFTY_FIN_SERVICE.NS"),
    "AUTO":          ("NSE_INDEX|Nifty Auto",       "^CNXAUTO"),
    "FMCG":          ("NSE_INDEX|Nifty FMCG",       "^CNXFMCG"),
    "IT":            ("NSE_INDEX|Nifty IT",         "^CNXIT"),
    "PHARMA":        ("NSE_INDEX|Nifty Pharma",     "^CNXPHARMA"),
    "METAL":         ("NSE_INDEX|Nifty Metal",      "^CNXMETAL"),
    "REALTY":        ("NSE_INDEX|Nifty Realty",     "^CNXREALTY"),
    "MEDIA":         ("NSE_INDEX|Nifty Media",      "^CNXMEDIA"),
    "ENERGY":        ("NSE_INDEX|Nifty Energy",     "^CNXENERGY"),
    "OIL & GAS":     ("NSE_INDEX|Nifty Oil & Gas",  None),
    "PSU BANK":      ("NSE_INDEX|Nifty PSU Bank",   "^CNXPSUBANK"),
    "PVT BANK":      ("NSE_INDEX|Nifty Pvt Bank",   None),
    "CONSUMPTION":   ("NSE_INDEX|Nifty Consumption", None),
    "INFRA":         ("NSE_INDEX|Nifty Infra",      "^CNXINFRA"),
    "COMMODITIES":   ("NSE_INDEX|Nifty Commodities", None),
    "CPSE":          ("NSE_INDEX|Nifty CPSE",       None),
}

YF_SYMBOL_FIX = {"M_M": "M&M", "BAJAJ_AUTO": "BAJAJ-AUTO"}


def to_yahoo(sym: str) -> str:
    return YF_SYMBOL_FIX.get(sym, sym.replace("_", "-")) + ".NS"


# ───────────────────────── Sector strength ─────────────────────────
def _status(after10: float, thr: float) -> str:
    return "UP" if after10 > thr else "DOWN" if after10 < -thr else "FLAT"


def _split(df: pd.DataFrame, tickers: list[str]) -> dict[str, pd.DataFrame]:
    """yf.download output -> {ticker: ohlcv}."""
    out = {}
    if df is None or df.empty:
        return out
    if isinstance(df.columns, pd.MultiIndex):
        for t in tickers:
            if t in df.columns.get_level_values(0):
                d = df[t].dropna(how="all")
                if not d.empty:
                    out[t] = d
    elif len(tickers) == 1:
        out[tickers[0]] = df.dropna(how="all")
    return out


def sector_strength_yahoo(threshold: float = 0.15) -> pd.DataFrame:
    """Pine logic: % from 9:15 open → 10:00 (frozen) and → now; after10 = now - frozen."""
    tick = {n: y for n, (_, y) in SECTOR_INDICES.items() if y}
    raw = yf.download(list(tick.values()), period="1d", interval="5m",
                      group_by="ticker", progress=False, auto_adjust=False, threads=True)
    data = _split(raw, list(tick.values()))
    rows = []
    for name in SECTOR_INDICES:
        d = data.get(tick.get(name))
        if d is None or d.empty:
            rows.append({"Sector": name, "9:15→10:00 %": np.nan, "9:15→Now %": np.nan,
                         "After 10 %": np.nan, "Status": "n/a"})
            continue
        d = d.tz_convert(IST) if d.index.tz else d.tz_localize("UTC").tz_convert(IST)
        day_open = float(d["Open"].iloc[0])
        pct = (d["Close"] - day_open) / day_open * 100
        frozen_bar = d.index[(d.index.hour == 9) & (d.index.minute == 55)]
        col1 = float(pct.loc[frozen_bar[0]]) if len(frozen_bar) else float(pct.iloc[-1])
        cur = float(pct.iloc[-1])
        rows.append({"Sector": name, "9:15→10:00 %": col1, "9:15→Now %": cur,
                     "After 10 %": cur - col1, "Status": _status(cur - col1, threshold)})
    return pd.DataFrame(rows)


# --- Upstox V3 websocket (uses MarketDataFeedV3_pb2) ---
async def _authorize_ws(token: str) -> str:
    url = "https://api.upstox.com/v3/feed/market-data-feed/authorize"
    hdr = {"Accept": "application/json", "Authorization": f"Bearer {token}"}
    async with aiohttp.ClientSession() as s:
        async with s.get(url, headers=hdr, timeout=aiohttp.ClientTimeout(total=15)) as r:
            j = await r.json()
            if r.status != 200:
                raise RuntimeError(f"Authorize failed ({r.status}): {str(j)[:150]}")
            return j["data"]["authorized_redirect_uri"]


async def _feed_snapshot(token: str, keys: list[str], wait_s: float = 8.0) -> dict:
    import websockets
    import MarketDataFeedV3_pb2 as pb

    uri = await _authorize_ws(token)
    got: dict[str, dict] = {}
    async with websockets.connect(uri, max_size=None) as ws:
        sub = {"guid": "scanner", "method": "sub",
               "data": {"mode": "full", "instrumentKeys": keys}}
        await ws.send(json.dumps(sub).encode("utf-8"))
        loop = asyncio.get_event_loop()
        end = loop.time() + wait_s
        while loop.time() < end and len(got) < len(keys):
            try:
                msg = await asyncio.wait_for(ws.recv(), timeout=max(0.1, end - loop.time()))
            except asyncio.TimeoutError:
                break
            resp = pb.FeedResponse()
            resp.ParseFromString(msg)
            for k, feed in resp.feeds.items():
                if feed.WhichOneof("FeedUnion") != "fullFeed":
                    continue
                ff = feed.fullFeed
                if ff.WhichOneof("FullFeedUnion") != "indexFF":
                    continue
                ltp, cp = ff.indexFF.ltpc.ltp, ff.indexFF.ltpc.cp
                day_open = next((o.open for o in ff.indexFF.marketOHLC.ohlc
                                 if o.interval == "1d"), 0.0)
                got[k] = {"ltp": ltp, "cp": cp, "open": day_open}
    return got


def sector_strength_upstox(token: str, threshold: float = 0.15) -> pd.DataFrame:
    keys = [k for k, _ in SECTOR_INDICES.values()]
    snap = asyncio.run(_feed_snapshot(token, keys))
    rows = []
    for name, (key, _) in SECTOR_INDICES.items():
        s = snap.get(key)
        if not s or not s["ltp"]:
            rows.append({"Sector": name, "From Open %": np.nan, "vs Prev Close %": np.nan,
                         "LTP": np.nan, "Status": "n/a"})
            continue
        from_open = (s["ltp"] - s["open"]) / s["open"] * 100 if s["open"] else np.nan
        vs_prev = (s["ltp"] - s["cp"]) / s["cp"] * 100 if s["cp"] else np.nan
        rows.append({"Sector": name, "From Open %": from_open, "vs Prev Close %": vs_prev,
                     "LTP": s["ltp"], "Status": _status(from_open, threshold)})
    return pd.DataFrame(rows)


# ───────────────────────── Sector stocks (opening-range) ─────────────────────────
def sector_stock_scan(symbols: list[str], or_candles: int = 3) -> pd.DataFrame:
    """Pine 'stockes_to_watch' logic: change %, VWAP, Titan/Sonic/Momentum, opening-range touch."""
    ymap = {to_yahoo(s): s for s in symbols}
    raw = yf.download(list(ymap), period="5d", interval="5m", group_by="ticker",
                      progress=False, auto_adjust=False, threads=True)
    data = _split(raw, list(ymap))
    rows = []
    for ysym, sym in ymap.items():
        d = data.get(ysym)
        if d is None or len(d) < 10:
            continue
        d = d.tz_convert(IST) if d.index.tz else d.tz_localize("UTC").tz_convert(IST)
        dates = d.index.date
        today = dates[-1]
        t = d[dates == today]
        prev = d[dates < today]
        if t.empty:
            continue
        prev_close = float(prev["Close"].iloc[-1]) if not prev.empty else float(t["Open"].iloc[0])
        close = float(t["Close"].iloc[-1])
        chg = (close - prev_close) / prev_close * 100
        tp = (t["High"] + t["Low"] + t["Close"]) / 3
        vwap = float((tp * t["Volume"]).cumsum().iloc[-1] / max(t["Volume"].sum(), 1))
        vol = d["Volume"].astype(float)
        sma, sd = vol.rolling(20).mean().iloc[-1], vol.rolling(20).std().iloc[-1]
        titan = float((vol.iloc[-1] - sma) / sd) if sd and sd > 0 else 0.0
        roc = float((vol.iloc[-1] / vol.iloc[-6] - 1) * 100) if vol.iloc[-6] else 0.0
        relvol = float(vol.iloc[-1] / sma) if sma else 1.0

        touch, touch_t, or_hi, or_lo = "", "", np.nan, np.nan
        if len(t) >= or_candles:
            or_hi, or_lo = float(t["High"].iloc[:or_candles].max()), float(t["Low"].iloc[:or_candles].min())
            for ts, r in t.iloc[or_candles:].iterrows():
                if r["Low"] <= or_hi <= r["High"]:
                    touch, touch_t = "H", ts.strftime("%H:%M"); break
                if r["Low"] <= or_lo <= r["High"]:
                    touch, touch_t = "L", ts.strftime("%H:%M"); break
        orb = "▲ Above OR" if close > or_hi else "▼ Below OR" if close < or_lo else "• Inside OR"
        rows.append({"Stock": sym, "Price": round(close, 2), "Change %": round(chg, 2),
                     "VWAP": round(vwap, 2), "Vol (L)": round(t["Volume"].sum() / 1e5, 2),
                     "Titan σ": round(titan, 2), "Sonic %": round(roc, 1),
                     "Momentum": round(chg * relvol, 2), "OR High": round(or_hi, 2),
                     "OR Low": round(or_lo, 2), "OR Status": orb,
                     "First Touch": f"{'🟢' if touch == 'H' else '🔴'} {touch_t}" if touch else "",
                     "Bar": t.index[-1].strftime("%H:%M")})
    df = pd.DataFrame(rows)
    return df.sort_values("Change %", ascending=False).reset_index(drop=True) if not df.empty else df


# ───────────────────────── Swing scanner (16 conditions) ─────────────────────────
def _ema(x, n):
    x = np.asarray(x, dtype=float); a = 2 / (n + 1); out = np.empty_like(x); out[0] = x[0]
    for i in range(1, len(x)):
        out[i] = a * x[i] + (1 - a) * out[i - 1]
    return out


def _sma(x, n):
    x = np.asarray(x, dtype=float)
    if len(x) < n:
        return np.full(len(x), x.mean())
    s = np.convolve(x, np.ones(n) / n, mode="valid"); r = np.full(len(x), s[0]); r[n - 1:] = s
    return r


def _rsi(x, n=14):
    x = np.asarray(x, dtype=float)
    if len(x) < n + 1:
        return np.full(len(x), 50.0)
    dlt = np.diff(x); g = np.where(dlt > 0, dlt, 0.0); l = np.where(dlt < 0, -dlt, 0.0)
    ag, al = np.convolve(g, np.ones(n) / n, "valid"), np.convolve(l, np.ones(n) / n, "valid")
    r = np.full(len(x), 50.0); r[n:] = 100 - 100 / (1 + ag / (al + 1e-10))
    return r


def _stochrsi(rsi, n=14):
    out = np.full(len(rsi), 50.0)
    for i in range(n - 1, len(rsi)):
        w = rsi[i - n + 1:i + 1]; lo, hi = w.min(), w.max()
        out[i] = 100 * (rsi[i] - lo) / (hi - lo) if hi != lo else 50.0
    return out


def _atr(h, l, c, n=14):
    tr = np.empty(len(h)); tr[0] = h[0] - l[0]
    for i in range(1, len(h)):
        tr[i] = max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1]))
    return _sma(tr, n)


def indicators(df: pd.DataFrame) -> pd.DataFrame | None:
    if df is None or len(df) < 50:
        return None
    d = df.copy(); c, h, l, v = (d[k].values for k in ("Close", "High", "Low", "Volume"))
    d["EMA5"], d["EMA13"], d["EMA26"], d["EMA12"] = _ema(c, 5), _ema(c, 13), _ema(c, 26), _ema(c, 12)
    d["SMA20"], d["SMA50"], d["SMA100"], d["SMA200"] = _sma(c, 20), _sma(c, 50), _sma(c, 100), _sma(c, 200)
    d["RSI"] = _rsi(c); d["StochRSI"] = _stochrsi(d["RSI"].values); d["ATR"] = _atr(h, l, c)
    d["MACD"] = d["EMA12"] - d["EMA26"]; d["MACD_Signal"] = _ema(d["MACD"].values, 9)
    d["BB_Upper"] = d["SMA20"] + pd.Series(c).rolling(20).std().fillna(0).values * 2
    d["Volume_SMA50"] = _sma(v, 50)
    d["High_200"] = pd.Series(h).rolling(min(200, len(d))).max().values
    d["High_52w"] = pd.Series(h).rolling(min(252, len(d))).max().values
    return d


CONDITION_NAMES = [
    "EMA 5>13>26 & price>EMA5", "Price>SMA50>100>200", "RSI>55", "StochRSI>50",
    "MACD>Signal", "Vol>1L & >Vol SMA50", "Close>Open", "Price≥BB Upper",
    "Price>1.05×High200", "Low>Prev High (gap)", "Price≥0.97×Day High", "Price≥0.95×52w High",
    "ATR/Price<6%", "Vol>2×avg & +2%", "Price>1.01×Prev Close", "Vol>1.5×avg",
]


def check_conditions(p, L, prev, volume) -> np.ndarray:
    f = lambda k, dflt=0.0: float(L[k]) if pd.notna(L[k]) and np.isfinite(L[k]) else dflt
    c = np.zeros(16, dtype=bool)
    e5, e13, e26 = f("EMA5"), f("EMA13"), f("EMA26")
    s50, s100, s200 = f("SMA50"), f("SMA100"), f("SMA200")
    vsma, pc = f("Volume_SMA50"), float(prev["Close"])
    c[0] = p > e5 > e13 > e26 > 0
    c[1] = p > s50 > s100 > s200 > 0
    c[2] = f("RSI", 50) > 55
    c[3] = f("StochRSI", 50) > 50
    c[4] = f("MACD") > f("MACD_Signal")
    c[5] = volume > 100000 and volume > vsma
    c[6] = p > f("Open")
    c[7] = p >= f("BB_Upper", p)
    c[8] = p > 1.05 * f("High_200")
    c[9] = f("Low") > float(prev["High"])
    c[10] = p >= 0.97 * f("High")
    c[11] = p >= 0.95 * f("High_52w")
    c[12] = (f("ATR", 0.5) / p) < 0.06
    c[13] = volume > 2 * vsma and pc > 0 and (p - pc) / pc > 0.02
    c[14] = p > pc * 1.01
    c[15] = volume > vsma * 1.5
    return c


def analyse_stock(args):
    """args = (symbol, price, volume, min_conditions, weights, hist_df) -> dict | None"""
    symbol, price, volume, min_cond, weights, hist = args
    try:
        d = indicators(hist)
        if d is None:
            return None
        L, prev = d.iloc[-1], d.iloc[-2]
        c = check_conditions(price, L, prev, volume)
        n, score = int(c.sum()), float((c * weights).sum())
        if n < min_cond:
            return None
        atr = float(L["ATR"])
        return {"Symbol": symbol, "CMP (₹)": round(price, 2), "Volume": int(volume),
                "ATR (₹)": round(atr, 2), "Target 1 (₹)": round(price + 1.5 * atr, 2),
                "Target 2 (₹)": round(price + 2 * atr, 2), "Stoploss (₹)": round(price - atr, 2),
                "Conditions": f"{n}/16", "Score": round(score, 2),
                "Met": [CONDITION_NAMES[i] for i in np.where(c)[0]]}
    except Exception:
        return None


def fetch_history(symbol: str, period="1y"):
    try:
        h = yf.Ticker(f"{symbol}.NS").history(period=period)
        return None if h.empty else h.tail(300)
    except Exception:
        return None


async def _fetch_batch(session, keys, token, sem):
    url = "https://api.upstox.com/v2/market-quote/quotes"
    hdr = {"Accept": "application/json", "Authorization": f"Bearer {token}"}
    async with sem:
        for attempt in range(3):
            try:
                async with session.get(url, headers=hdr, params={"instrument_key": ",".join(keys)},
                                       timeout=aiohttp.ClientTimeout(total=15)) as r:
                    if r.status == 200:
                        return (await r.json()).get("data", {})
                    if r.status == 429:
                        await asyncio.sleep(0.05 * 2 ** attempt); continue
                    return {}
            except Exception:
                await asyncio.sleep(0.1)
    return {}


async def _all_quotes(keys, token, batch=500, conc=20):
    sem = asyncio.Semaphore(conc)
    chunks = [keys[i:i + batch] for i in range(0, len(keys), batch)]
    async with aiohttp.ClientSession() as s:
        res = await asyncio.gather(*[_fetch_batch(s, c, token, sem) for c in chunks])
    out = {}
    for r in res:
        out.update(r)
    return out


def get_quotes(keys, token, batch=500):
    return asyncio.run(_all_quotes(keys, token, batch))


# ───────────────────────── WhatsApp (Green API) — creds from env / st.secrets only ─────────────────────────
def whatsapp_message(rows: list[dict]) -> str:
    medals = ["🥇", "🥈", "🥉"]
    rows = sorted(rows, key=lambda x: x["Score"], reverse=True)
    out = ["📊 *ELITE SWING SCANNER*", f"🕒 {datetime.now():%d %b %Y | %H:%M}",
           "━━━━━━━━━━━━━━━━━━━━━━", f"🏆 *TOP PICKS ({rows[0]['Conditions']} Conditions)*", ""]
    for i, s in enumerate(rows):
        cmp_, tgt, sl = s["CMP (₹)"], s["Target 1 (₹)"], s["Stoploss (₹)"]
        risk = cmp_ - sl
        out += [f"{medals[i] if i < 3 else '🏅'} *{s['Symbol']}*", f"💰 CMP : ₹{cmp_:.2f}",
                f"🎯 Target : ₹{tgt:.2f} (+{(tgt - cmp_) / cmp_ * 100:.2f}%)",
                f"🛑 Stoploss : ₹{sl:.2f} (-{risk / cmp_ * 100:.2f}%)",
                f"📈 R:R : {round((tgt - cmp_) / risk, 1) if risk > 0 else 0} : 1", ""]
    return "\n".join(out + ["━━━━━━━━━━━━━━━━━━━━━━"])


def send_whatsapp(message: str, instance: str, token: str, chat_ids: list[str]):
    async def one(session, chat):
        url = f"https://api.green-api.com/waInstance{instance}/sendMessage/{token}"
        try:
            async with session.post(url, json={"chatId": chat, "message": message},
                                    timeout=aiohttp.ClientTimeout(total=15)) as r:
                j = await r.json()
                return (r.status == 200 and bool(j.get("idMessage")), chat)
        except Exception as e:
            return (False, f"{chat}: {str(e)[:80]}")

    async def run():
        async with aiohttp.ClientSession() as s:
            return await asyncio.gather(*[one(s, c) for c in chat_ids])
    return asyncio.run(run())


def secret(name: str, default: str = "") -> str:
    """Read from env var first, then Streamlit secrets."""
    if os.getenv(name):
        return os.environ[name]
    try:
        import streamlit as st
        return str(st.secrets.get(name, default))
    except Exception:
        return default
