import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime

import numpy as np
import pandas as pd
import streamlit as st

import core
import fp_tab

st.set_page_config(page_title="NSE Scanner Hub", page_icon="📈", layout="wide")
st.markdown("""<style>
.block-container{padding-top:1.2rem}
.hero{font-size:2rem;font-weight:800;margin-bottom:.2rem}
.sub{color:#8a93a6;margin-bottom:1rem}
div[data-testid="stMetric"]{background:rgba(120,130,150,.10);padding:.7rem 1rem;border-radius:.6rem}
</style>""", unsafe_allow_html=True)


# ───────────── helpers ─────────────
def color_pct(v):
    if pd.isna(v):
        return "color:#78909c"
    return "color:#00e676;font-weight:600" if v > 0 else "color:#ff1744;font-weight:600" if v < 0 else ""


def color_status(v):
    return {"UP": "background:#00e67633;color:#00e676", "DOWN": "background:#ff174433;color:#ff1744",
            "FLAT": "color:#78909c"}.get(v, "color:#78909c")


def style_map(styler, fn, cols):
    return (styler.map if hasattr(styler, "map") else styler.applymap)(fn, subset=cols)


@st.cache_data(ttl=60, show_spinner=False)
def cached_sector_yahoo(thr):
    return core.sector_strength_yahoo(thr)


@st.cache_data(ttl=60, show_spinner=False)
def cached_sector_stocks(symbols: tuple):
    return core.sector_stock_scan(list(symbols))


@st.cache_data(ttl=600, show_spinner=False)
def cached_history(sym):
    return core.fetch_history(sym)


# ───────────── sidebar ─────────────
st.sidebar.header("⚙️ Settings")
token = st.sidebar.text_input("Upstox Access Token", type="password",
                              value=core.secret("UPSTOX_ACCESS_TOKEN"),
                              help="Daily token. Can also be set via UPSTOX_ACCESS_TOKEN in secrets/env.")
st.sidebar.caption("Token sirf Sector (Upstox live) aur Swing Scanner ke liye chahiye. "
                   "Sector Yahoo mode aur Sector Stocks bina token ke chalte hain.")

st.markdown('<div class="hero">📈 NSE Scanner Hub</div>'
            '<div class="sub">Sector strength • Sector stocks (opening range) • Swing scanner</div>',
            unsafe_allow_html=True)

tab1, tab2, tab3, tab4 = st.tabs(["🏭 Sector Strength", "🔎 Sector Stocks", "🚀 Swing Scanner",
                                  "📊 Footprint Chart"])

# Pehle render hota hai taaki neeche ke tabs ka st.stop() ise na roke
with tab4:
    fp_tab.render(token)

# ═══════════════ TAB 1 — Sector strength ═══════════════
with tab1:
    c1, c2, c3 = st.columns([2, 1, 1])
    source = c1.radio("Data source", ["Yahoo 5-min (9:15→10:00 & now, Pine jaisa)",
                                      "Upstox live feed (open→now)"], horizontal=True)
    thr = c2.number_input("Status threshold %", 0.0, 2.0, 0.15, 0.01)
    hide_flat = c3.checkbox("Hide FLAT", value=False)
    auto = st.toggle("Auto refresh (60s)", value=False, key="auto_sector")
    go = st.button("🔄 Refresh sectors", type="primary", key="btn_sector")

    @st.fragment(run_every=60 if auto else None)
    def sector_panel():
        if go or auto:
            try:
                with st.spinner("Sector data la raha hoon…"):
                    if source.startswith("Yahoo"):
                        df = cached_sector_yahoo(thr)
                        rank, cur = "After 10 %", "9:15→Now %"
                    else:
                        if not token:
                            st.error("Upstox mode ke liye access token daalo."); st.stop()
                        df = core.sector_strength_upstox(token, thr)
                        rank, cur = "From Open %", "From Open %"
                nifty = df[df.Sector == "NIFTY 50"]
                if not nifty.empty and pd.notna(nifty[cur].iloc[0]):
                    v = nifty[cur].iloc[0]
                    st.info(f"NIFTY: **{'BULLISH — focus strongest sectors' if v > 0 else 'BEARISH — focus weakest sectors'}** ({v:+.2f}%)")
                sec = df[df.Sector != "NIFTY 50"]
                m1, m2, m3 = st.columns(3)
                m1.metric("▲ UP", int((sec.Status == "UP").sum()))
                m2.metric("▼ DOWN", int((sec.Status == "DOWN").sum()))
                m3.metric("— FLAT", int((sec.Status == "FLAT").sum()))
                if hide_flat:
                    df = df[df.Status != "FLAT"]
                df = df.sort_values(rank, ascending=False, na_position="last").reset_index(drop=True)
                df.index += 1
                pct_cols = [c for c in df.columns if "%" in c]
                sty = df.style.format({c: "{:+.2f}" for c in pct_cols} | ({"LTP": "{:,.2f}"} if "LTP" in df else {}),
                                      na_rep="—")
                sty = style_map(style_map(sty, color_pct, pct_cols), color_status, ["Status"])
                st.dataframe(sty, use_container_width=True, height=min(760, 60 + 36 * len(df)))
                st.caption(f"Updated {datetime.now():%H:%M:%S} • 'n/a' = index ka ticker resolve nahi hua "
                           "(core.SECTOR_INDICES me edit kar sakte ho).")
            except Exception as e:
                st.error(f"Sector fetch failed: {e}")

    sector_panel()

# ═══════════════ TAB 2 — Sector stocks ═══════════════
with tab2:
    sector_map = core.load_sector_stocks()
    c1, c2 = st.columns([2, 1])
    sector = c1.selectbox("Sector", list(sector_map), index=list(sector_map).index("PHARMA"))
    max_n = c2.slider("Max stocks", 5, 15, 12)
    syms = tuple(sector_map[sector][:max_n])
    st.caption("Stocks: " + ", ".join(syms))
    if st.button("🔍 Scan sector stocks", type="primary", key="btn_stocks"):
        with st.spinner("5-min data la raha hoon…"):
            res = cached_sector_stocks(syms)
        if res.empty:
            st.warning("Data nahi mila (market band ho sakta hai ya Yahoo ne block kiya).")
        else:
            a, b, c = st.columns(3)
            a.metric("Gainers", int((res["Change %"] > 0).sum()))
            b.metric("Losers", int((res["Change %"] < 0).sum()))
            c.metric("Top mover", f"{res.iloc[0]['Stock']} {res.iloc[0]['Change %']:+.2f}%")
            sty = style_map(res.style, color_pct, ["Change %", "Momentum", "Titan σ", "Sonic %"])
            st.dataframe(sty, use_container_width=True, hide_index=True)
            st.caption("Titan σ = volume z-score (20 bars) • Sonic % = 5-bar volume ROC • "
                       "Momentum = change% × relative volume • First Touch = opening range (pehli 3 candles) "
                       "ka High/Low pehli baar kab touch hua.")

# ═══════════════ TAB 3 — Swing scanner ═══════════════
with tab3:
    stocks = core.load_stocks()
    up = st.file_uploader("Custom CSV (instrument_key, tradingsymbol) — optional", type="csv")
    if up is not None:
        try:
            custom = pd.read_csv(up, dtype=str).dropna()
            assert {"instrument_key", "tradingsymbol"} <= set(custom.columns)
            assert custom["instrument_key"].str.contains("NSE_EQ|", regex=False).all()
            stocks = custom.reset_index(drop=True)
        except Exception:
            st.error("CSV invalid — columns `instrument_key,tradingsymbol` chahiye "
                     "aur key `NSE_EQ|INE...` format me.")
    st.caption(f"{len(stocks)} stocks loaded")

    a, b, c, d = st.columns(4)
    min_cond = a.slider("Min conditions", 1, 16, 10)
    min_price = b.number_input("Min price ₹", 1.0, value=50.0)
    min_vol = c.number_input("Min volume", 1000, value=50000)
    workers = d.slider("Workers", 4, 32, 16)
    weighted = st.checkbox("Weighted scoring", value=False)
    wa_on = st.checkbox("Send to WhatsApp (Green API)", value=False)
    wa_inst, wa_tok = core.secret("GREEN_API_INSTANCE_ID"), core.secret("GREEN_API_TOKEN")
    wa_chats = [x for x in (core.secret("WHATSAPP_PERSONAL_CHAT_ID"), core.secret("WHATSAPP_GROUP_CHAT_ID")) if x]
    if wa_on and not (wa_inst and wa_tok and wa_chats):
        st.warning("WhatsApp secrets set nahi hain (neeche README/secrets.toml.example dekho).")

    if st.button("🚀 Start scan", type="primary", key="btn_swing"):
        if not token:
            st.error("Sidebar me Upstox access token daalo."); st.stop()
        t0 = time.time()
        keys = stocks["instrument_key"].str.strip().tolist()
        smap = stocks.set_index("instrument_key")["tradingsymbol"].to_dict()
        with st.spinner("Quotes la raha hoon…"):
            quotes = core.get_quotes(keys, token)
        if not quotes:
            st.error("Quotes nahi mile — token check karo."); st.stop()
        cand = []
        for k, q in quotes.items():
            p, v = q.get("last_price", 0), q.get("volume", 0)
            if p >= min_price and v > min_vol:
                cand.append((smap.get(k, q.get("symbol", "")), p, v))
        m1, m2 = st.columns(2)
        m1.metric("Quotes", len(quotes)); m2.metric("After filters", len(cand))
        weights = (np.array([1.2, 1.2, 1, 1, 1.1, 1, .8, 1.3, 1.4, 1.1, .9, 1.3, .8, 1.2, 1, 1])
                   if weighted else np.ones(16))
        prog, txt, found = st.progress(0.0), st.empty(), []

        def work(item):
            sym, p, v = item
            return core.analyse_stock((sym, p, v, min_cond, weights, cached_history(sym)))

        with ThreadPoolExecutor(max_workers=workers) as ex:
            futs = [ex.submit(work, it) for it in cand]
            for i, f in enumerate(as_completed(futs), 1):
                r = f.result()
                if r:
                    found.append(r)
                prog.progress(i / max(len(futs), 1))
                txt.text(f"Processed {i}/{len(futs)} • Found {len(found)}")
        st.session_state["swing"] = (found, time.time() - t0)
        if wa_on and found and wa_inst and wa_tok and wa_chats:
            for ok, info in core.send_whatsapp(core.whatsapp_message(found), wa_inst, wa_tok, wa_chats):
                (st.success if ok else st.warning)(f"WhatsApp {'sent' if ok else 'failed'} → {info}")

    if "swing" in st.session_state:
        found, secs = st.session_state["swing"]
        st.subheader("🏆 Qualifying stocks")
        if not found:
            st.warning("Koi stock qualify nahi hua.")
        else:
            res = pd.DataFrame(found).sort_values("Score", ascending=False).reset_index(drop=True)
            res["Met"] = res["Met"].apply(lambda m: " • ".join(m))
            m1, m2 = st.columns(2)
            m1.metric("Qualified", len(res)); m2.metric("Time", f"{secs:.1f}s")
            st.dataframe(res.drop(columns=["Met"]), use_container_width=True, hide_index=True)
            pick = st.selectbox("Conditions detail", res["Symbol"])
            st.write(res.loc[res.Symbol == pick, "Met"].iloc[0])
            ts = datetime.now().strftime("%Y%m%d_%H%M%S")
            st.download_button("📥 Download CSV", res.drop(columns=["Met"]).to_csv(index=False).encode(),
                               f"scan_{ts}.csv", "text/csv")
