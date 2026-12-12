"""python test_footprint.py"""
from datetime import datetime

import MarketDataFeedV3_pb2 as pb
import footprint as fp

t = int(datetime(2026, 12, 14, 9, 16, tzinfo=fp.IST).timestamp() * 1000)
cl = {}


def feed(ltp, ltq, vtt, bid, ask, ts=t):
    r = pb.FeedResponse()
    m = r.feeds["K"].fullFeed.marketFF
    m.ltpc.ltp, m.ltpc.ltt, m.ltpc.ltq, m.vtt = ltp, ts, ltq, vtt
    q = m.marketLevel.bidAskQuote.add()
    q.bidP, q.askP, q.bidQ, q.askQ = bid, ask, 99999, 99999
    return fp.parse_message(pb.FeedResponse.FromString(r.SerializeToString()), cl)


assert feed(100, 5, 1000, 99.9, 100.1) == []                 # first snapshot = baseline
assert feed(100.1, 50, 1050, 100, 100.2)[0][3:6] == (50, 0, 0)   # at old ask = buy
assert feed(100.0, 10, 1080, 99.9, 100.1)[0][3:6] == (0, 30, 0)  # at old bid = sell
assert feed(100.0, 10, 1080, 99.8, 100.0) == []              # order book change only
cl["K"].reset()
assert feed(101, 5, 9000, 100.9, 101.1) == []                # after reconnect: no dump

rows = [(t // 1000 // 60 * 60, 100.1, 50, 0, 0, 50), (t // 1000 // 60 * 60, 100.0, 0, 80, 0, 0)]
c = fp.build_candles([], rows, 5, 0.1)[0]
assert (c["delta"], c["cum"], c["poc"], c["buy"], c["sell"]) == (-30, -30, 100.0, 50, 80)
assert datetime.fromtimestamp(c["t"], fp.IST).strftime("%H:%M") == "09:15"

con = fp.connect(":memory:")
fp.save(con, [("K", 60, 1.0, 1, 2, 0, 0)] * 2)
assert con.execute("SELECT buy, sell FROM fp").fetchall() == [(2, 4)]
print("sab tests pass")
