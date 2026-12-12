# NSE Scanner Hub
    pip install -r requirements.txt
    streamlit run app.py
Tabs: Sector Strength • Sector Stocks (opening range) • Swing Scanner (16 conditions).
Secrets: copy `.streamlit/secrets.toml.example` -> `.streamlit/secrets.toml`.

## Footprint Chart tab
1. Sidebar me Upstox token daalo, stocks chuno, **Start recording** dabao (9:15 IST se pehle best).
2. App chalti rehni chahiye. Data `footprint.db` me save hota hai, wahi aapki footprint history banti hai.
3. Purane dino ki candles Upstox se aati hain (max 28 din), unme buy/sell data nahi hota.

Accuracy: volume executed trades (vtt) se aata hai, order book quantity kabhi nahi judti.
Buy/sell side best bid/ask se tay hoti hai. Upstox snapshots bhejta hai, har trade nahi, isliye ye andaza hai.
Recording beech me shuru ya disconnect hui ho to candle par "adhoora %" dikhta hai.
Chart par: BUY, SELL, UNKNOWN, Total Volume (teeno ka jod), Delta, POC, CVD (har din zero se),
Diagonal imbalance (BUY vs ek row neeche ki SELL, SELL vs ek row upar ki BUY, default 300%)
aur Stacked imbalance (default 3 lagataar rows). Imbalance "Price row" setting ke saath badalta hai.
Index (NIFTY) ka volume nahi hota, isliye uska footprint nahi banta.
Streamlit Cloud par `footprint.db` restart par mit sakta hai, apne computer par chalana behtar hai.
