"""Footprint chart logic: Upstox live feed -> buy/sell per price, delta, POC (no UI code here)."""
from __future__ import annotations

import asyncio
import json
import sqlite3
import threading
import time
import urllib.parse
import urllib.request
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

DB_PATH = Path(__file__).parent / "footprint.db"
IST = timezone(timedelta(hours=5, minutes=30))


# ───────────── Trade classification ─────────────
class TradeClassifier:
    """Turns feed snapshots of ONE instrument into (minute, price, side, qty, exact).

    Quantity = increase in vtt (volume traded today), so only executed trades count.
    Order book quantities are never added. Best bid/ask is used only to decide
    who was aggressive:  trade at/above ask = BUY, at/below bid = SELL.
    """

    def __init__(self):
        self.reset()

    def reset(self):
        """Call after a disconnect so missed volume is not dumped on one price."""
        self.vtt = self.bid = self.ask = self.ltp = None
        self.side = "U"

    def update(self, ltp: float, ltt_ms: int, ltq: int, vtt: int, bid: float, ask: float):
        trade = None
        if ltp and self.vtt is not None and vtt > self.vtt and ltt_ms:
            qty = vtt - self.vtt
            t = datetime.fromtimestamp(ltt_ms / 1000, IST)
            if (t.hour, t.minute) < (9, 15):
                side = "U"                      # pre-open auction: no aggressor
            elif self.ask and ltp >= self.ask:  # compare with quote BEFORE the trade
                side = "B"
            elif self.bid and ltp <= self.bid:
                side = "S"
            elif self.ltp and ltp != self.ltp:  # fallback: uptick / downtick
                side = "B" if ltp > self.ltp else "S"
            else:
                side = self.side
            self.side = side
            minute = int(ltt_ms // 60000) * 60
            trade = (minute, round(ltp, 2), side, qty, qty if qty == ltq else 0)
        if vtt > 0:
            self.vtt = vtt
        if ltp:
            self.ltp = ltp
        if bid:
            self.bid = bid
        if ask:
            self.ask = ask
        return trade


def parse_message(resp, classifiers: dict) -> list[tuple]:
    """FeedResponse -> rows (instrument_key, minute, price, buy, sell, unknown, exact)."""
    rows = []
    for key, feed in resp.feeds.items():
        if feed.WhichOneof("FeedUnion") != "fullFeed":
            continue
        ff = feed.fullFeed
        if ff.WhichOneof("FullFeedUnion") != "marketFF":
            continue  # indices have no traded volume
        m = ff.marketFF
        q = m.marketLevel.bidAskQuote
        bid, ask = (q[0].bidP, q[0].askP) if len(q) else (0.0, 0.0)
        trade = classifiers.setdefault(key, TradeClassifier()).update(
            m.ltpc.ltp, m.ltpc.ltt, m.ltpc.ltq, m.vtt, bid, ask)
        if trade:
            minute, price, side, qty, exact = trade
            rows.append((key, minute, price, qty if side == "B" else 0,
                         qty if side == "S" else 0, qty if side == "U" else 0, exact))
    return rows


# ───────────── Storage (1-minute x price) ─────────────
def connect(path=DB_PATH) -> sqlite3.Connection:
    con = sqlite3.connect(path, timeout=10)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("""CREATE TABLE IF NOT EXISTS fp(
        key TEXT, minute INTEGER, price REAL,
        buy INTEGER, sell INTEGER, unknown INTEGER, exact INTEGER,
        PRIMARY KEY(key, minute, price))""")
    return con


def save(con, rows):
    with con:
        con.executemany("""INSERT INTO fp VALUES(?,?,?,?,?,?,?)
            ON CONFLICT(key, minute, price) DO UPDATE SET buy=buy+excluded.buy,
            sell=sell+excluded.sell, unknown=unknown+excluded.unknown,
            exact=exact+excluded.exact""", rows)


def load(key: str, since: int, path=DB_PATH) -> list[tuple]:
    with closing(connect(path)) as con:
        return con.execute("SELECT minute, price, buy, sell, unknown, exact FROM fp "
                           "WHERE key=? AND minute>=? ORDER BY minute", (key, since)).fetchall()


# ───────────── Candles ─────────────
def bucket(ts: int, tf: int) -> int:
    """Start time of the tf-minute candle holding ts. Candles are aligned to 9:15 IST."""
    d = datetime.fromtimestamp(ts, IST)
    start = int(d.replace(hour=9, minute=15, second=0, microsecond=0).timestamp())
    return start + max(0, (ts - start) // (tf * 60)) * tf * 60


def auto_row_size(price: float) -> float:
    for limit, size in ((100, 0.05), (250, 0.1), (500, 0.25), (1000, 0.5),
                        (2500, 1.0), (5000, 2.0), (10000, 5.0)):
        if price < limit:
            return size
    return 10.0


def imbalances(levels: dict, ratio: float, stack: int, min_qty: int):
    """Diagonal and stacked imbalance. levels = {row_index: [sell, buy, unknown]}.

    BUY at a row is compared with SELL one row below, SELL with BUY one row above.
    Rows outside the candle's traded range are not compared.
    Returns ({row_index: (sell_flag, buy_flag)}, [(side, low_index, high_index)]).
    """
    lo, hi = min(levels), max(levels)
    side_qty = lambda i, side: levels[i][side] if i in levels else 0

    def hit(qty, other):
        return qty > 0 and qty >= min_qty and qty >= ratio * other

    flags = {i: (i < hi and hit(v[0], side_qty(i + 1, 1)),
                 i > lo and hit(v[1], side_qty(i - 1, 0))) for i, v in levels.items()}
    stacks = []
    for n, side in enumerate(("S", "B")):
        run = []
        for i in [*sorted(i for i in flags if flags[i][n]), None]:
            if run and i != run[-1] + 1:
                if len(run) >= stack:
                    stacks.append((side, run[0], run[-1]))
                run = []
            run.append(i)
    return flags, stacks


def build_candles(candles: list[dict], rows: list[tuple], tf: int, row: float,
                  ratio: float = 3.0, stack: int = 3, min_qty: int = 100) -> list[dict]:
    """Merge OHLCV candles with recorded footprint rows. Adds cells, delta, CVD, POC, imbalances."""
    out = {c["t"]: dict(c) for c in candles}
    cells: dict[int, dict] = {}
    for minute, price, buy, sell, unk, exact in rows:
        t = bucket(minute, tf)
        c = cells.setdefault(t, {"levels": {}, "exact": 0, "lo": price, "hi": price, "close": price,
                                 "open": price})
        lv = c["levels"].setdefault(int(round(price / row, 6)), [0, 0, 0])
        lv[0] += sell; lv[1] += buy; lv[2] += unk
        c["exact"] += exact
        c["lo"], c["hi"], c["close"] = min(c["lo"], price), max(c["hi"], price), price

    for t, c in cells.items():
        total = sum(sum(v) for v in c["levels"].values())
        k = out.get(t)
        if k is None:  # history API not yet showing this candle
            k = out[t] = {"t": t, "o": c["open"], "h": c["hi"], "l": c["lo"], "c": c["close"], "v": total}
        elif total > k["v"]:  # live candle: API volume lags the feed
            k.update(h=max(k["h"], c["hi"]), l=min(k["l"], c["lo"]), c=c["close"], v=total)
        flags, stacks = imbalances(c["levels"], ratio, stack, min_qty)
        # each level: price, sell, buy, unknown, sell imbalance, buy imbalance
        levels = [[round(i * row, 2), *v, *flags[i]]
                  for i, v in sorted(c["levels"].items(), reverse=True)]
        buy, sell = sum(x[2] for x in levels), sum(x[1] for x in levels)
        k.update(levels=levels, buy=buy, sell=sell, unknown=sum(x[3] for x in levels),
                 total=total, delta=buy - sell,
                 stacks=[[s, round(a * row, 2), round(b * row, 2)] for s, a, b in stacks],
                 poc=max(levels, key=lambda x: x[1] + x[2] + x[3])[0],
                 coverage=min(100, round(100 * total / k["v"])) if k["v"] else 100,
                 exact=round(100 * c["exact"] / total) if total else 0)

    result, cum, day = [], 0, None
    for t in sorted(out):
        k = out[t]
        d = datetime.fromtimestamp(t, IST).date()
        if d != day:
            cum, day = 0, d
        if "delta" in k:
            cum += k["delta"]
            k["cum"] = cum
        k["label"] = datetime.fromtimestamp(t, IST).strftime("%d %b %H:%M")
        result.append(k)
    return result


# ───────────── Upstox candle history ─────────────
def _get_candles(url: str, token: str) -> list[dict]:
    req = urllib.request.Request(url, headers={
        "Accept": "application/json", "Authorization": f"Bearer {token}", "User-Agent": "nse-scanner"})
    with urllib.request.urlopen(req, timeout=15) as r:
        data = json.load(r)["data"]["candles"]
    return [{"t": int(datetime.fromisoformat(x[0]).timestamp()), "o": x[1], "h": x[2],
             "l": x[3], "c": x[4], "v": x[5]} for x in data]


def fetch_past_candles(key: str, token: str, tf: int, days: int) -> list[dict]:
    """Days before today. Upstox allows max 1 month per request for 1-15 minute candles."""
    today = datetime.now(IST).date()
    url = (f"https://api.upstox.com/v3/historical-candle/{urllib.parse.quote(key)}/minutes/{tf}/"
           f"{today - timedelta(days=1)}/{today - timedelta(days=min(days, 28))}")
    return _get_candles(url, token)


def fetch_today_candles(key: str, token: str, tf: int) -> list[dict]:
    url = f"https://api.upstox.com/v3/historical-candle/intraday/{urllib.parse.quote(key)}/minutes/{tf}"
    return _get_candles(url, token)


# ───────────── Live recorder (background thread) ─────────────
class Recorder:
    def __init__(self):
        self._thread = None
        self._stop = threading.Event()
        self.keys: list[str] = []
        self.status, self.error, self.last_msg = "band", "", 0.0

    @property
    def running(self) -> bool:
        return bool(self._thread and self._thread.is_alive())

    def start(self, token: str, keys: list[str]):
        self.stop()
        self._stop = threading.Event()
        self.keys, self.error, self.status = list(keys), "", "connect ho raha hai"
        self._thread = threading.Thread(
            target=lambda: asyncio.run(self._run(token, self._stop)), daemon=True)
        self._thread.start()

    def stop(self):
        self._stop.set()
        if self.running:
            self._thread.join(timeout=10)
        self.status = "band"

    async def _run(self, token: str, stop: threading.Event):
        import websockets
        import core
        import MarketDataFeedV3_pb2 as pb

        classifiers: dict[str, TradeClassifier] = {}
        con = connect()
        delay = 1
        while not stop.is_set():
            try:
                uri = await core._authorize_ws(token)
                async with websockets.connect(uri, max_size=None) as ws:
                    await ws.send(json.dumps({"guid": "footprint", "method": "sub", "data": {
                        "mode": "full", "instrumentKeys": self.keys}}).encode())
                    self.status, self.error, delay = "LIVE", "", 1
                    while not stop.is_set():
                        try:
                            msg = await asyncio.wait_for(ws.recv(), timeout=1)
                        except asyncio.TimeoutError:
                            continue
                        resp = pb.FeedResponse()
                        resp.ParseFromString(msg)
                        rows = parse_message(resp, classifiers)
                        if rows:
                            save(con, rows)
                        self.last_msg = time.time()
            except Exception as e:  # reconnect with backoff
                self.status, self.error = "dobara connect ho raha hai", str(e)[:200]
                for c in classifiers.values():
                    c.reset()
                await asyncio.to_thread(stop.wait, delay)
                delay = min(delay * 2, 30)
        con.close()


# ───────────── Demo data (only to preview the chart) ─────────────
def demo_data(tf: int = 5, n: int = 30):
    import random
    rnd = random.Random(7)
    t0 = int(datetime(2026, 12, 11, 9, 15, tzinfo=IST).timestamp())
    price, candles, rows = 780.0, [], []
    for i in range(n):
        t, o, path = t0 + i * tf * 60, price, []
        drift = rnd.choice((-1, 1))
        for _ in range(40):
            step = rnd.choice((-0.5, 0, 0.5, 0.5 * drift))
            price = round(price + step, 2)
            buy = step > 0 or (step == 0 and rnd.random() > .5)
            q = int(rnd.expovariate(1 / 220)) + 1
            if rnd.random() < .04:          # some trades with no clear side
                rows.append((t, price, 0, 0, q, q // 2))
            else:
                rows.append((t, price, q if buy else 0, 0 if buy else q, 0, q // 2))
            path.append(price)
        candles.append({"t": t, "o": o, "h": max(o, *path), "l": min(o, *path), "c": price,
                        "v": sum(sum(r[2:5]) for r in rows[-40:])})
    return candles, rows
