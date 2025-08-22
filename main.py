#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Integrated Market Scanner + Signal Sender
-----------------------------------------
- بخش 1 (کلان بازار): بر اساس EMA50/EMA200، RSI، BB Width، F&G، مارکت‌کپ 24ساعته → خروجی: Bullish / Bearish / Neutral
- بخش 2 (سیگنال‌ها): فقط در جهت خروجی بخش 1 روی تمام نمادهای Futures-USDⓉ بایننس اسکن انجام می‌دهد و سیگنال می‌فرستد.
- اگر Neutral باشد: هیچ پیام/تحلیلی ارسال نمی‌شود.

نیازمندی‌ها (pip):
    pip install aiohttp python-telegram-bot==20.* pandas numpy ta requests

نکته امنیتی:
    متغیرهای TOKEN و CHAT_ID را از محیط بخوانید یا در فایل .env مقدار دهید.
"""

import os
import csv
import time
import json
import asyncio
import warnings
from datetime import datetime, timezone

import requests
import pandas as pd
import numpy as np
import aiohttp
import ta

# تلگرام (async)
from telegram import Bot
from telegram.constants import ParseMode

warnings.filterwarnings("ignore", category=RuntimeWarning)

# =============================================================================
# تنظیمات عمومی
# =============================================================================
# ---- تلگرام
TELEGRAM_TOKEN = os.getenv("TELEGRAM_TOKEN")
CHAT_ID = os.getenv("CHAT_ID")

# اگر بخواهید وضعیت کلان بازار هم ارسال شود (علاوه بر سیگنال‌ها) True کنید
SEND_STATUS_UPDATES = False  # پیش‌فرض False

# ---- زمان‌بندی اجرای چرخه
CYCLE_SLEEP_SECONDS = int(os.getenv("CYCLE_SLEEP_SECONDS", "900"))  # هر 15 دقیقه یکبار

# ---- درخواست‌ها / HTTP
USER_AGENT = "IntegratedMarketBot/1.0 (+https://example.com)"
TIMEOUT = 12
RETRIES = 4
BACKOFF_BASE = 1.5

# ---- پارامترهای کلان بازار
CANDLE_LIMIT = 400
EMA_FAST = 50
EMA_SLOW = 200
RSI_PERIOD = 14

FNG_BULL = 55
FNG_BEAR = 35
MC_24H_UP = 0.5
MC_24H_DOWN = -0.5
RSI_READY_MIN = 50
RSI_READY_MAX = 65
RSI_BEAR_MAX = 45

# ---- بایننس / اسکن نمادها
BINANCE_API_URL = "https://api.binance.com/api/v3"
BINANCE_FUTURES_API_URL = "https://fapi.binance.com/fapi/v1"
KLINE_LIMIT = 600
MIN_KLINES_FOR_ANALYSIS = 100
KLINE_INTERVAL = "1h"

# ---- امتیازدهی و فیلترها
INVEST_TOTAL = 2000
RISK_PER_TRADE = 0.02

SCORE_THRESHOLD_STRONG = 18
SCORE_THRESHOLD_MEDIUM = 12
MIN_ADX = 20
VOL_RATIO_MIN = 1.5
ATR_MAX_RATIO = 0.06

BREAKOUT_LOOKBACK = 50
BREAKOUT_BUFFER = 0.0005

# ---- لاگ‌ها
CSV_FILE = "signals_log.csv"
REASONS_FILE = "reasons_log.csv"
if not os.path.isfile(REASONS_FILE):
    with open(REASONS_FILE, 'w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=["datetime", "symbol", "tf", "score", "level", "reasons"])
        writer.writeheader()

# =============================================================================
# ابزارهای کمکی
# =============================================================================
def save_signal_log(data: dict):
    file_exists = os.path.isfile(CSV_FILE)
    with open(CSV_FILE, 'a', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=data.keys())
        if not file_exists:
            writer.writeheader()
        writer.writerow(data)

def save_reason_log(row: dict):
    with open(REASONS_FILE, 'a', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=["datetime", "symbol", "tf", "score", "level", "reasons"])
        writer.writerow(row)

def http_get_json(url, params=None, headers=None, timeout=TIMEOUT, retries=RETRIES):
    hdrs = {"User-Agent": USER_AGENT}
    if headers:
        hdrs.update(headers)
    backoff = 1.0
    last_err = None
    for _ in range(retries):
        try:
            r = requests.get(url, params=params, headers=hdrs, timeout=timeout)
            if r.status_code == 200:
                return r.json()
            if r.status_code in (429, 502, 503, 504):
                time.sleep(backoff)
                backoff *= BACKOFF_BASE
                continue
            last_err = RuntimeError(f"HTTP {r.status_code}: {r.text[:200]}")
        except requests.RequestException as e:
            last_err = e
        time.sleep(backoff)
        backoff *= BACKOFF_BASE
    raise last_err if last_err else RuntimeError("Unknown HTTP error")

# =============================================================================
# بخش کلان بازار
# =============================================================================
def fetch_global_metrics():
    try:
        data = http_get_json("https://api.coingecko.com/api/v3/global")
        g = data.get("data", {}) if isinstance(data, dict) else {}
        total_cap_usd = float(g.get("total_market_cap", {}).get("usd", 0.0))
        btc_dominance = float(g.get("market_cap_percentage", {}).get("btc", 0.0))
        mc_change_24h = g.get("market_cap_change_percentage_24h_usd", None)
        mc_change_24h = float(mc_change_24h) if mc_change_24h is not None else None
        return {
            "source": "coingecko",
            "total_market_cap_usd": total_cap_usd,
            "btc_dominance": btc_dominance,
            "mc_change_24h_pct": mc_change_24h,
        }
    except Exception:
        try:
            data = http_get_json("https://api.coinpaprika.com/v1/global")
            total_cap_usd = float(data.get("market_cap_usd", 0.0))
            btc_dominance = float(data.get("btc_dominance", 0.0))
            return {
                "source": "coinpaprika",
                "total_market_cap_usd": total_cap_usd,
                "btc_dominance": btc_dominance,
                "mc_change_24h_pct": None,
            }
        except Exception as e:
            raise RuntimeError(f"ناتوان در دریافت متریک‌های کلان بازار: {e}")

def fetch_fear_greed():
    try:
        data = http_get_json("https://api.alternative.me/fng/", params={"limit": 2, "format": "json"})
        items = data.get("data", []) if isinstance(data, dict) else []
        if not items:
            raise RuntimeError("پاسخ FNG خالی است.")
        cur = items[0]
        cur_val = int(cur.get("value", 0))
        cur_class = cur.get("value_classification", "Unknown")
        prev_val = int(items[1].get("value", cur_val)) if len(items) > 1 else cur_val
        delta = cur_val - prev_val
        return {"value": cur_val, "class": cur_class, "delta": delta}
    except Exception:
        return {"value": 50, "class": "Neutral", "delta": 0, "fallback": True}

def fetch_btc_klines_4h(limit=CANDLE_LIMIT):
    try:
        data = http_get_json("https://api.binance.com/api/v3/klines",
                             params={"symbol": "BTCUSDT", "interval": "4h", "limit": limit})
        if isinstance(data, list) and len(data) > 50:
            df = pd.DataFrame(data, columns=[
                "open_time","open","high","low","close","volume",
                "close_time","qav","not","tbbav","tbqav","ignore"
            ])
            df["time"] = pd.to_datetime(df["open_time"], unit="ms", utc=True)
            df["close"] = df["close"].astype(float)
            return df[["time","close"]].reset_index(drop=True)
    except Exception:
        pass
    raise RuntimeError("ناتوان در دریافت کندل‌های BTC")

def ema(series: pd.Series, span: int) -> pd.Series:
    return series.ewm(span=span, adjust=False).mean()

def rsi(series: pd.Series, period: int = 14) -> pd.Series:
    delta = series.diff()
    up = delta.clip(lower=0.0)
    down = -delta.clip(upper=0.0)
    roll_up = up.ewm(alpha=1/period, adjust=False).mean()
    roll_down = down.ewm(alpha=1/period, adjust=False).mean()
    rs = roll_up / roll_down.replace(0, np.nan)
    rsi_vals = 100 - (100 / (1 + rs))
    return rsi_vals.fillna(50.0)

def bb_width(series: pd.Series, window: int = 20) -> pd.Series:
    m = series.rolling(window).mean()
    sd = series.rolling(window).std()
    upper = m + 2 * sd
    lower = m - 2 * sd
    width = (upper - lower) / m.replace(0, np.nan)
    return width.bfill().fillna(0.0)

def classify_market(global_metrics, fng, btc_df):
    close = btc_df["close"]
    ema_fast_now = ema(close, EMA_FAST).iloc[-1]
    ema_slow_now = ema(close, EMA_SLOW).iloc[-1]
    rsi_val = rsi(close, RSI_PERIOD).iloc[-1]
    width = bb_width(close, 20).iloc[-1]

    score = 0
    reasons = []

    # EMA trend
    if ema_fast_now > ema_slow_now:
        score += 2
        reasons.append("EMA50 بالای EMA200 (روند مثبت)")
    else:
        score -= 2
        reasons.append("EMA50 زیر EMA200 (روند منفی)")

    # RSI
    if RSI_READY_MIN <= rsi_val <= RSI_READY_MAX:
        score += 2
        reasons.append(f"RSI={rsi_val:.1f} آماده حرکت")
    elif rsi_val < RSI_BEAR_MAX:
        score -= 2
        reasons.append(f"RSI={rsi_val:.1f} ضعیف")
    else:
        reasons.append(f"RSI={rsi_val:.1f} خنثی")

    # BB width squeeze
    if width <= 0.08 and ema_fast_now >= ema_slow_now:
        score += 1
        reasons.append(f"فشردگی نوسان BB={width:.3f}")

    # Fear & Greed
    fng_val = fng["value"]
    fng_delta = fng["delta"]
    if fng_val >= FNG_BULL or fng_delta >= 5:
        score += 2
        reasons.append(f"F&G={fng_val} مثبت")
    elif fng_val <= FNG_BEAR or fng_delta <= -5:
        score -= 2
        reasons.append(f"F&G={fng_val} منفی")
    else:
        reasons.append(f"F&G={fng_val} خنثی")

    # Market cap 24h
    mc_24h = global_metrics.get("mc_change_24h_pct")
    if mc_24h is not None:
        if mc_24h >= MC_24H_UP:
            score += 1
            reasons.append(f"مارکت کپ 24ساعته {mc_24h:.2f}% ↑")
        elif mc_24h <= MC_24H_DOWN:
            score -= 1
            reasons.append(f"مارکت کپ 24ساعته {mc_24h:.2f}% ↓")

    # Final label
    if score >= 3:
        label = "📈 آماده جهش"    # Bullish
    elif score <= -3:
        label = "📉 نزولی"       # Bearish
    else:
        label = "⚖️ خنثی"        # Neutral

    return {
        "label": label,
        "score": score,
        "rsi": rsi_val,
        "ema_fast": ema_fast_now,
        "ema_slow": ema_slow_now,
        "bb_width": width,
        "fng": fng,
        "global": global_metrics,
        "reasons": reasons
    }

# =============================================================================
# تلگرام (ارسال پیام) — ساخت lazy
# =============================================================================
_bot = None
def get_bot():
    global _bot
    if _bot is None:
        if not TELEGRAM_TOKEN or not CHAT_ID:
            raise RuntimeError("TELEGRAM_TOKEN و CHAT_ID تنظیم نشده‌اند. آنها را در env یا فایل .env قرار دهید.")
        _bot = Bot(token=TELEGRAM_TOKEN)
    return _bot

async def send_telegram_html(text: str):
    try:
        bot = get_bot()
        await bot.send_message(chat_id=CHAT_ID, text=text, parse_mode=ParseMode.HTML)
    except Exception as e:
        print(f"❌ خطا در ارسال تلگرام: {e}")

# =============================================================================
# بخش تحلیل نمادها — اصلاح‌شده برای جهت اجباری
# =============================================================================
async def get_binance_futures_symbols(session: aiohttp.ClientSession):
    url = BINANCE_FUTURES_API_URL + "/exchangeInfo"
    try:
        async with session.get(url, timeout=20) as resp:
            data = await resp.json()
            symbols = [s["symbol"] for s in data.get("symbols", [])
                       if s.get("status") == "TRADING" and str(s.get("symbol", "")).endswith("USDT")]
            print(f"تعداد نمادهای فیوچرز USDT: {len(symbols)}")
            return symbols
    except Exception as e:
        print(f"خطا در دریافت نمادها: {e}")
        return []

async def get_klines(session: aiohttp.ClientSession, symbol, interval=KLINE_INTERVAL, limit=KLINE_LIMIT):
    url = BINANCE_API_URL + "/klines"
    params = {'symbol': symbol, 'interval': interval, 'limit': limit}
    try:
        async with session.get(url, params=params, timeout=25) as resp:
            data = await resp.json()
            df = pd.DataFrame(data, columns=[
                'open_time','open','high','low','close','volume',
                'close_time','qav','not','tbbav','tbqav','ignore'
            ])
            df['open_time'] = pd.to_datetime(df['open_time'], unit='ms')
            df[['open','high','low','close','volume']] = df[['open','high','low','close','volume']].astype(float)
            df = df.dropna().reset_index(drop=True)
            return df
    except Exception as e:
        print(f"خطا در دریافت کندل {symbol}: {e}")
        return None

def safe_fill(s: pd.Series):
    return s.fillna(method='ffill').fillna(method='bfill').fillna(0)

def supertrend_indicator(df: pd.DataFrame, period=10, multiplier=3) -> bool:
    try:
        high = df['high']; low = df['low']; close = df['close']
        atr = ta.volatility.AverageTrueRange(high, low, close, window=period).average_true_range().fillna(0)
        hl2 = (high + low) / 2
        upper = hl2 + multiplier * atr
        lower = hl2 - multiplier * atr
        trend = [True]
        for i in range(1, len(df)):
            if close.iloc[i] > upper.iloc[i-1]:
                trend.append(True)
            elif close.iloc[i] < lower.iloc[i-1]:
                trend.append(False)
            else:
                trend.append(trend[i-1])
        return bool(trend[-1])
    except:
        return False

def compute_indicators(df: pd.DataFrame):
    close = df['close']; high = df['high']; low = df['low']; vol = df['volume']
    out = {}
    out['ema20'] = safe_fill(ta.trend.EMAIndicator(close, window=20).ema_indicator())
    out['ema50'] = safe_fill(ta.trend.EMAIndicator(close, window=50).ema_indicator())
    out['ema200'] = safe_fill(ta.trend.EMAIndicator(close, window=200).ema_indicator())
    out['rsi'] = safe_fill(ta.momentum.RSIIndicator(close, window=14).rsi())
    try:
        out['stoch_rsi_k'] = safe_fill(ta.momentum.StochRSIIndicator(close).stochrsi_k())
    except:
        out['stoch_rsi_k'] = pd.Series([0]*len(close))
    macd = ta.trend.MACD(close)
    out['macd'] = safe_fill(macd.macd())
    out['macd_signal'] = safe_fill(macd.macd_signal())
    out['macd_hist'] = out['macd'] - out['macd_signal']
    try:
        adx_obj = ta.trend.ADXIndicator(high, low, close, window=14)
        out['adx'] = safe_fill(adx_obj.adx())
    except:
        out['adx'] = pd.Series([0]*len(close))
    try:
        out['obv'] = safe_fill(ta.volume.OnBalanceVolumeIndicator(close, vol).on_balance_volume())
    except:
        out['obv'] = pd.Series([0]*len(close))
    try:
        bb = ta.volatility.BollingerBands(close, window=20, window_dev=2)
        out['bb_high'] = safe_fill(bb.bollinger_hband())
        out['bb_low']  = safe_fill(bb.bollinger_lband())
    except:
        out['bb_high'] = out['bb_low'] = pd.Series([0]*len(close))
    try:
        out['atr'] = safe_fill(ta.volatility.AverageTrueRange(high, low, close, window=14).average_true_range())
    except:
        out['atr'] = pd.Series([0]*len(close))
    out['supertrend'] = supertrend_indicator(df)
    return out

def score_signals_strict_v2(ind: dict, df: pd.DataFrame, long: bool = True):
    score = 0; reasons = []
    price = df['close'].iloc[-1]
    ema20 = ind['ema20'].iloc[-1]; ema50 = ind['ema50'].iloc[-1]; ema200 = ind['ema200'].iloc[-1]
    macd_hist = ind['macd_hist'].iloc[-1]; adx = ind['adx'].iloc[-1]; rsi = ind['rsi'].iloc[-1]
    atr = ind['atr'].iloc[-1]; vol = df['volume'].iloc[-1]
    avg_vol = df['volume'].rolling(20).mean().iloc[-1] if len(df) >= 20 else vol

    # EMA structure
    if long:
        if ema20 > ema50 > ema200: score += 5; reasons.append("EMA strong (20>50>200)")
        elif ema20 > ema50:        score += 3; reasons.append("EMA 20>50")
        elif ema50 > ema200:       score += 2; reasons.append("EMA 50>200")
        else: reasons.append("EMA bearish")
    else:
        if ema20 < ema50 < ema200: score += 5; reasons.append("EMA strong (20<50<200)")
        elif ema20 < ema50:        score += 3; reasons.append("EMA 20<50")
        elif ema50 < ema200:       score += 2; reasons.append("EMA 50<200")
        else: reasons.append("EMA bullish")

    # MACD histogram bias
    if long and macd_hist > 0.001:               score += 4; reasons.append(f"MACD hist positive ({macd_hist:.4f})")
    elif (not long) and macd_hist < -0.001:      score += 4; reasons.append(f"MACD hist negative ({macd_hist:.4f})")
    else: reasons.append(f"MACD hist not favorable ({macd_hist:.4f})")

    # ADX
    if adx >= MIN_ADX: score += 3; reasons.append(f"ADX strong ({adx:.1f})")
    else: reasons.append(f"ADX weak ({adx:.1f})")

    # SuperTrend
    if ind['supertrend']:
        if long:    score += 3; reasons.append("SuperTrend up")
        else:       reasons.append("SuperTrend up (bad for short)")
    else:
        if not long: score += 3; reasons.append("SuperTrend down")
        else:        reasons.append("SuperTrend down (bad for long)")

    # RSI window
    if long and 40 <= rsi <= 65:        score += 2; reasons.append(f"RSI optimal ({rsi:.1f})")
    elif (not long) and 35 <= rsi <= 60: score += 2; reasons.append(f"RSI optimal ({rsi:.1f})")
    else:                                reasons.append(f"RSI out of range ({rsi:.1f})")

    # Volume spike
    if avg_vol > 0 and vol >= VOL_RATIO_MIN * avg_vol:
        score += 2; reasons.append(f"Volume spike ({vol:.1f}>=x{VOL_RATIO_MIN} avg)")
    else:
        reasons.append(f"Volume low ({vol:.1f})")

    # ATR ratio sanity
    if price > 0:
        atr_ratio = atr / price
        if atr_ratio <= ATR_MAX_RATIO: score += 1; reasons.append(f"ATR ratio ok ({atr_ratio:.3f})")
        else:                          reasons.append(f"ATR ratio high ({atr_ratio:.3f})")

    return score, reasons

async def send_signal_telegram(symbol, price, side, market_label, total_score, level, tf=KLINE_INTERVAL):
    direction = "📈 لانگ" if side == 'LONG' else "📉 شورت"
    mult = 1.035 if side == 'LONG' else 0.965
    tp2 = 1.07  if side == 'LONG' else 0.93
    tp3 = 1.11  if side == 'LONG' else 0.89
    sl  = 0.95  if side == 'LONG' else 1.05
    invest = INVEST_TOTAL * RISK_PER_TRADE
    risk_text = "🟢 Strong" if level == "strong" else "🟡 Medium" if level == "medium" else "🔴 Weak"

    msg = (
        f"<b>💎 ارز:</b> {symbol}\n"
        f"<b>{direction}</b> | بازار: {market_label} | سطح: {risk_text} | امتیاز: {total_score}\n\n"
        f"💵 سرمایه پیشنهادی: {invest:.0f} دلار\n"
        f"📍 ورود: MARKET / {price:.6f}\n\n"
        f"🎯 اهداف:\n"
        f"  • {price * mult:.6f}\n"
        f"  • {price * tp2:.6f}\n"
        f"  • {price * tp3:.6f}\n\n"
        f"🛑 استاپ: {price * sl:.6f}\n"
        f"⏰ تایم‌فریم ورود: {tf}\n"
        f"🕓 زمان: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
    )
    await send_telegram_html(msg)

async def analyze_symbol(session: aiohttp.ClientSession, symbol: str, forced_side: str):
    """
    forced_side ∈ {\"LONG\",\"SHORT\"} — جهت مجاز از سمت بازار کلان
    """
    df = await get_klines(session, symbol)
    if df is None or len(df) < MIN_KLINES_FOR_ANALYSIS:
        return

    ind = compute_indicators(df)
    score_long, reasons_long   = score_signals_strict_v2(ind, df, long=True)
    score_short, reasons_short = score_signals_strict_v2(ind, df, long=False)

    if forced_side == "LONG":
        total_score = score_long
        side = "LONG"
        reasons = reasons_long
    else:
        total_score = score_short
        side = "SHORT"
        reasons = reasons_short

    # آستانه
    if total_score < SCORE_THRESHOLD_STRONG:
        save_reason_log({
            "datetime": datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
            "symbol": symbol, "tf": KLINE_INTERVAL, "score": total_score,
            "level": "weak", "reasons": "; ".join(reasons)
        })
        return

    price = df['close'].iloc[-1]
    await send_signal_telegram(symbol, price, side, "FUTURES", total_score, "strong")
    save_signal_log({
        "datetime": datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        "symbol": symbol, "tf": KLINE_INTERVAL, "score": total_score, "level": "strong"
    })

async def scan_symbols_once(forced_side: str):
    """
    یک پاس اسکن روی تمام نمادهای فیوچرز USDT در جهت اجباری.
    """
    async with aiohttp.ClientSession() as session:
        symbols = await get_binance_futures_symbols(session)
        print(f"🚀 شروع تحلیل روی {len(symbols)} نماد در جهت {forced_side} ...")

        # گروه‌بندی برای جلوگیری از فشار روی API
        BATCH = 10
        tasks_all = [analyze_symbol(session, s, forced_side) for s in symbols]
        for i in range(0, len(tasks_all), BATCH):
            batch = tasks_all[i:i+BATCH]
            await asyncio.gather(*batch)
            await asyncio.sleep(5)

        print("✅ اسکن پاس جاری به اتمام رسید.")

# =============================================================================
# حلقه‌ی اصلی یکپارچه
# =============================================================================
def build_market_status_message(result: dict) -> str:
    msg = f"""
📊 وضعیت بازار کریپتو:
زمان: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')}
نتیجه: {result['label']}  (امتیاز: {result['score']})

💰 مارکت کپ: ${result['global']['total_market_cap_usd']:,.0f}
📈 دامیننس BTC: {result['global']['btc_dominance']:.2f}%
🌡️ Fear & Greed: {result['fng']['value']} ({result['fng']['class']}) Δ={result['fng']['delta']:+d}
⚖️ RSI(4h,BTC): {result['rsi']:.1f}
📊 EMA50/EMA200: {result['ema_fast']:.2f} / {result['ema_slow']:.2f}
🔹 BB Width: {result['bb_width']:.3f}

دلایل:
"""
    for r in result["reasons"]:
        msg += f"• {r}\n"
    return msg.strip()

def decide_forced_side(label: str):
    """
    بر اساس خروجی کلان بازار، جهت اجباری را تعیین می‌کند.
    """
    if label == "📈 آماده جهش":
        return "LONG"
    elif label == "📉 نزولی":
        return "SHORT"
    else:
        return None  # Neutral

def main():
    if not TELEGRAM_TOKEN or not CHAT_ID:
        print("⚠️ لطفاً TELEGRAM_TOKEN و CHAT_ID را در env تنظیم کنید (یا فایل .env را لود کنید).")
        return

    while True:
        try:
            # 1) ارزیابی بازار کلان
            global_metrics = fetch_global_metrics()
            fng = fetch_fear_greed()
            btc_df = fetch_btc_klines_4h()
            result = classify_market(global_metrics, fng, btc_df)

            forced_side = decide_forced_side(result["label"])

            # در صورت تمایل، وضعیت کلان را هم بفرستید
            if SEND_STATUS_UPDATES:
                status_msg = build_market_status_message(result)
                try:
                    asyncio.run(send_telegram_html(status_msg))
                except RuntimeError:
                    # در برخی محیط‌ها، رویداد قبلاً فعال است؛ یک رویداد جدید ایجاد می‌کنیم
                    loop = asyncio.new_event_loop()
                    loop.run_until_complete(send_telegram_html(status_msg))
                    loop.close()

            # 2) اگر خنثی بود → هیچ کاری انجام نشود
            if forced_side is None:
                print("⚖️ بازار خنثی است؛ اسکن نمادها انجام نمی‌شود. در اجرای بعدی تلاش می‌کنیم.")
            else:
                print(f"📌 جهت مجاز: {forced_side} — شروع اسکن نمادها ...")
                # یک پاس اسکن در جهت اجباری
                try:
                    asyncio.run(scan_symbols_once(forced_side))
                except RuntimeError:
                    loop = asyncio.new_event_loop()
                    loop.run_until_complete(scan_symbols_once(forced_side))
                    loop.close()

        except Exception as e:
            print("❌ خطا در چرخه‌ی اصلی:", str(e))

        # 3) انتظار تا چرخه‌ی بعدی
        print(f"⏳ استراحت {CYCLE_SLEEP_SECONDS//60} دقیقه‌ای تا چرخه‌ی بعد ...")
        time.sleep(CYCLE_SLEEP_SECONDS)

# =============================================================================
# اجرای برنامه
# =============================================================================
if __name__ == "__main__":
    try:
        # اگر از فایل .env استفاده می‌کنید، اینجا لودش کنید (اختیاری)
        # from dotenv import load_dotenv; load_dotenv()
        main()
    except KeyboardInterrupt:
        print("⛔️ برنامه متوقف شد توسط کاربر")
