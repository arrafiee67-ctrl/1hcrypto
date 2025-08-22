# Integrated Market Scanner + Signal Sender (Python)

این ریپو آماده‌ی دیپلوی روی **Railway** یا هر VPS لینوکسی است.

## فایل‌ها
- `main.py` — اسکریپت اصلی (با خواندن توکن‌ها از env)
- `requirements.txt` — لیست پکیج‌ها
- `Procfile` — برای اجرای worker در Railway/Heroku
- `runtime.txt` — ورژن پایتون (اختیاری)
- `.env.example` — الگوی متغیرهای محیطی

## راه‌اندازی محلی
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# تنظیم متغیرها
cp .env.example .env
export $(grep -v '^#' .env | xargs)

python3 main.py
```

## دیپلوی روی Railway
1. پروژه را در GitHub قرار دهید.
2. در Railway: New Project → Deploy from GitHub.
3. در **Variables** مقدارهای زیر را بگذارید:
   - `TELEGRAM_TOKEN`
   - `CHAT_ID`
   - (اختیاری) `CYCLE_SLEEP_SECONDS`

Railway به صورت خودکار `worker: python3 main.py` را اجرا می‌کند.

## نکات
- توکن‌ها را هرگز داخل کد hardcode نکنید.
- لاگ‌های سیگنال در `signals_log.csv` و دلایل در `reasons_log.csv` ذخیره می‌شوند.
- اگر از فایل `.env` استفاده می‌کنید، می‌توانید در ابتدای `main.py` ماژول `python-dotenv` را لود کنید (کامنت شده).
