import os
import io
import re
import json
import time
import random
import struct
import asyncio
import httpx
import gpsoauth
import speech_recognition as sr
from pydub import AudioSegment
from html import escape
from datetime import datetime, timedelta, timezone
from pymongo import MongoClient
from playwright.async_api import async_playwright
from aiogram import Bot, Dispatcher, F
from aiogram.types import (
    Message, CallbackQuery, BufferedInputFile,
    InlineKeyboardMarkup, InlineKeyboardButton,
    ReplyKeyboardMarkup, KeyboardButton, BotCommand,
    LabeledPrice, PreCheckoutQuery, InputMediaPhoto
)
from aiogram.filters import Command, CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup

# ================= استيراد الألعاب من games_seed.py =================
try:
    import games_seed
    LOCAL_GAMES = (
        getattr(games_seed, "LOCAL_GAMES", None)
        or getattr(games_seed, "GAMES_SEED", None)
        or []
    )
except Exception as e:
    print(f"⚠️ لم يتم العثور على games_seed.py: {e}")
    LOCAL_GAMES = []

BOT_TOKEN = os.getenv("BOT_TOKEN", "8873188414:AAHqOjU4wR10lkRbxqHKqvvTP0UBFE99cBA")
ADMIN_ID = int(os.getenv("ADMIN_ID", "8161121769"))
MONGO_URI = os.getenv("MONGO_URI", "mongodb+srv://Amer:ameramer201006@cluster0.ofliply.mongodb.net/?appName=Cluster0&authSource=admin")

# ================= قاعدة بيانات آمنة (MongoDB أو JSON محلي) =================
class LocalJSONCollection:
    def __init__(self, name):
        self.name = name
        self.file = f"local_db_{name}.json"
        self.data = {}
        if os.path.exists(self.file):
            try:
                with open(self.file, "r", encoding="utf-8") as f:
                    self.data = json.load(f)
            except Exception:
                self.data = {}

    def _save(self):
        try:
            with open(self.file, "w", encoding="utf-8") as f:
                json.dump(self.data, f, ensure_ascii=False, default=str)
        except Exception:
            pass

    def _match(self, doc, filt):
        for k, v in (filt or {}).items():
            if k == "$or":
                if not any(self._match(doc, sub) for sub in v):
                    return False
            elif isinstance(v, dict):
                if "$gt" in v and not (doc.get(k, 0) > v["$gt"]): return False
                if "$lte" in v and not (doc.get(k, 0) <= v["$lte"]): return False
                if "$in" in v and doc.get(k) not in v["$in"]: return False
            elif doc.get(k) != v:
                return False
        return True

    def find(self, filt=None):
        return LocalCursor([dict(v) for v in self.data.values() if self._match(v, filt)])

    def find_one(self, filt=None):
        for v in self.data.values():
            if self._match(v, filt):
                return dict(v)
        return None

    def insert_one(self, doc):
        doc = dict(doc)
        doc.setdefault("_id", str(time.time_ns()))
        self.data[str(doc["_id"])] = doc
        self._save()
        return doc

    def insert_many(self, docs):
        for d in docs:
            self.insert_one(d)

    def update_one(self, filt, update, upsert=False):
        target = None
        for k, v in self.data.items():
            if self._match(v, filt):
                target = k
                break
        if target is None:
            if not upsert:
                return
            new_doc = dict(filt)
            new_doc.setdefault("_id", str(time.time_ns()))
            for k, v in (filt or {}).items():
                if isinstance(v, dict) and "$in" in v:
                    new_doc[k] = list(v["$in"])
            if "$set" in update:
                new_doc.update(update["$set"])
            if "$inc" in update:
                for ik, iv in update["$inc"].items():
                    new_doc[ik] = new_doc.get(ik, 0) + iv
            self.data[str(new_doc["_id"])] = new_doc
            self._save()
            return
        doc = self.data[target]
        if "$set" in update:
            doc.update(update["$set"])
        if "$inc" in update:
            for ik, iv in update["$inc"].items():
                doc[ik] = doc.get(ik, 0) + iv
        self._save()

    def delete_one(self, filt):
        for k, v in list(self.data.items()):
            if self._match(v, filt):
                del self.data[k]
                self._save()
                class R: deleted_count = 1
                return R()
        class R: deleted_count = 0
        return R()

    def delete_many(self, filt):
        for k, v in list(self.data.items()):
            if self._match(v, filt):
                del self.data[k]
        self._save()

    def count_documents(self, filt=None):
        return len([1 for v in self.data.values() if self._match(v, filt)])

class LocalCursor:
    def __init__(self, items):
        self.items = items
    def sort(self, key, direction=-1):
        reverse = (direction == -1)
        self.items.sort(
            key=lambda x: x.get(key, 0) if not isinstance(x.get(key), str) else 0,
            reverse=reverse
        )
        return self
    def limit(self, n):
        self.items = self.items[:n]
        return self
    def __iter__(self):
        return iter(self.items)

try:
    mongo_client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=4000)
    mongo_client.admin.command("ping")
    db = mongo_client["quest_cloud_bot"]
    users_coll = db["users"]
    accounts_coll = db["accounts"]
    settings_coll = db["settings"]
    promo_coll = db["promo_codes"]
    games_coll = db["games"]
    errors_coll = db["error_logs"]
    sub_admins_coll = db["sub_admins"]
    sponsor_channels_coll = db["sponsor_channels"]
    print("✅ تم الاتصال بـ MongoDB بنجاح.")
except Exception as e:
    print(f"⚠️ فشل الاتصال بـ MongoDB ({e}) — تم التبديل إلى قاعدة بيانات JSON محلية آمنة.")
    users_coll = LocalJSONCollection("users")
    accounts_coll = LocalJSONCollection("accounts")
    settings_coll = LocalJSONCollection("settings")
    promo_coll = LocalJSONCollection("promo_codes")
    games_coll = LocalJSONCollection("games")
    errors_coll = LocalJSONCollection("error_logs")
    sub_admins_coll = LocalJSONCollection("sub_admins")
    sponsor_channels_coll = LocalJSONCollection("sponsor_channels")

# ================= تحميل وحفظ حالة الألعاب المحلية =================
GAMES_STATE_FILE = "local_games_state.json"
GAMES_STORE = []

def init_games_store():
    global GAMES_STORE
    # إذا كان games_seed فارغاً، جرّب قراءة mham.txt أو games_coll
    base_games = list(LOCAL_GAMES) if LOCAL_GAMES else []
    if not base_games:
        try:
            mham_path = "mham.txt"
            if os.path.exists(mham_path):
                with open(mham_path, "r", encoding="utf-8") as f:
                    content = f.read()
                blocks = re.split(r"===\s*(.+?)\s*===", content)
                import ast
                for i in range(1, len(blocks), 2):
                    header = blocks[i].strip()
                    body = blocks[i + 1] if i + 1 < len(blocks) else ""
                    m = re.match(r"(.+?)\s*\(([^)]+)\)", header)
                    if not m:
                        continue
                    name, box_id = m.group(1).strip(), m.group(2).strip()
                    all_m = re.search(r"all:\s*(\[.*?\])\s*\nactive:", body, re.S)
                    act_m = re.search(r"active:\s*(\[.*?\])\s*$", body.strip(), re.S)
                    all_list = ast.literal_eval(all_m.group(1)) if all_m else []
                    act_list = ast.literal_eval(act_m.group(1)) if act_m else []
                    base_games.append({
                        "box_id": box_id,
                        "name": name,
                        "package": "",
                        "sig": "",
                        "all": all_list,
                        "active": act_list
                    })
        except Exception:
            pass
    if not base_games:
        try:
            base_games = list(games_coll.find({}))
        except Exception:
            base_games = []
    # دمج أي تعديلات محفوظة محلياً
    if os.path.exists(GAMES_STATE_FILE):
        try:
            with open(GAMES_STATE_FILE, "r", encoding="utf-8") as f:
                saved = json.load(f)
            saved_map = {g["box_id"]: g for g in saved if isinstance(g, dict) and "box_id" in g}
            for g in base_games:
                if g.get("box_id") in saved_map:
                    g["active"] = saved_map[g["box_id"]].get("active", g.get("active", []))
                    if saved_map[g["box_id"]].get("all"):
                        g["all"] = saved_map[g["box_id"]]["all"]
                    if saved_map[g["box_id"]].get("package"):
                        g["package"] = saved_map[g["box_id"]]["package"]
                    if saved_map[g["box_id"]].get("sig"):
                        g["sig"] = saved_map[g["box_id"]]["sig"]
        except Exception:
            pass
    GAMES_STORE = base_games

def save_games_state():
    try:
        with open(GAMES_STATE_FILE, "w", encoding="utf-8") as f:
            json.dump(GAMES_STORE, f, ensure_ascii=False, indent=2)
    except Exception:
        pass

def get_all_games():
    if not GAMES_STORE:
        init_games_store()
    return GAMES_STORE

def get_game_by_id(box_id):
    for g in get_all_games():
        if str(g.get("box_id")) == str(box_id):
            return g
    return None

init_games_store()

bot = Bot(token=BOT_TOKEN)
dp = Dispatcher()

# --- إدارة الطابور الآمنة عبر Semaphore ---
_queue_semaphore: asyncio.Semaphore | None = None
_queue_limit_cached: int | None = None
active_logins = 0
_queue_lock = asyncio.Lock()

_audio_http_client = httpx.AsyncClient(
    timeout=10.0,
    follow_redirects=True,
    verify=False,
    headers={
        "User-Agent": "Mozilla/5.0 (Linux; Android 14; Pixel 8 Pro) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.6367.82 Mobile Safari/537.36",
        "Accept": "*/*",
        "Accept-Language": "en-US,en;q=0.9"
    }
)
_recognizer = sr.Recognizer()


def is_main_admin(user_id: int) -> bool:
    return user_id == ADMIN_ID


def is_limited_admin(user_id: int) -> bool:
    if user_id == ADMIN_ID:
        return False
    return sub_admins_coll.find_one({"user_id": user_id}) is not None


def is_any_admin(user_id: int) -> bool:
    return is_main_admin(user_id) or is_limited_admin(user_id)


def add_limited_admin(user_id: int):
    sub_admins_coll.update_one(
        {"user_id": user_id},
        {"$set": {"user_id": user_id, "added_at": time.time()}},
        upsert=True
    )


def remove_limited_admin(user_id: int) -> bool:
    res = sub_admins_coll.delete_one({"user_id": user_id})
    return res.deleted_count > 0


# --- إدارة قنوات الرعاية المؤقتة مع حذف تلقائي عند انتهاء الوقت ---
def parse_duration_to_seconds(duration_str: str) -> int | None:
    s = duration_str.strip().lower()
    m = re.fullmatch(r"(\d+)\s*([a-z\u0600-\u06FF]*)", s)
    if not m:
        return None
    val = int(m.group(1))
    unit = m.group(2)
    if val <= 0:
        return None
    if unit in ("", "s", "sec", "ث", "ثانية"):
        return val
    if unit in ("m", "min", "mins", "د", "دقيقة", "دقائق"):
        return val * 60
    if unit in ("h", "hr", "hrs", "hour", "hours", "س", "ساعة", "ساعات"):
        return val * 3600
    if unit in ("d", "day", "days", "ي", "يوم", "أيام"):
        return val * 86400
    return None


def format_remaining_time(expires_at: float) -> str:
    rem = max(0, int(expires_at - time.time()))
    if rem <= 0:
        return "منتهية"
    days, rem = divmod(rem, 86400)
    hours, rem = divmod(rem, 3600)
    minutes, _ = divmod(rem, 60)
    parts = []
    if days > 0:
        parts.append(f"{days}ي")
    if hours > 0:
        parts.append(f"{hours}س")
    if minutes > 0 or not parts:
        parts.append(f"{minutes}د")
    return " ".join(parts)


def normalize_channel_username(raw: str) -> str:
    ch = raw.strip()
    if ch.startswith("https://t.me/"):
        ch = "@" + ch.replace("https://t.me/", "").split("/")[0].lstrip("@")
    elif ch.startswith("http://t.me/"):
        ch = "@" + ch.replace("http://t.me/", "").split("/")[0].lstrip("@")
    elif not ch.startswith("@") and not ch.lstrip("-").isdigit():
        ch = "@" + ch
    return ch


def cleanup_expired_sponsors() -> list[dict]:
    now = time.time()
    expired_docs = list(sponsor_channels_coll.find({"expires_at": {"$lte": now}}))
    if expired_docs:
        ids = [d["_id"] for d in expired_docs]
        sponsor_channels_coll.delete_many({"_id": {"$in": ids}})
    return expired_docs


def get_active_sponsor_channels() -> list[dict]:
    cleanup_expired_sponsors()
    return list(sponsor_channels_coll.find({"expires_at": {"$gt": time.time()}}).sort("created_at", -1))


def add_timed_sponsor_channel(channel_raw: str, duration_seconds: int, reward: int, added_by: int, title: str = "") -> dict:
    channel = normalize_channel_username(channel_raw)
    now = time.time()
    expires_at = now + duration_seconds
    clean_title = title.strip() if title.strip() else channel.replace("@", "")
    doc = {
        "channel": channel,
        "title": clean_title,
        "reward": max(1, int(reward)),
        "added_by": added_by,
        "created_at": now,
        "duration_seconds": duration_seconds,
        "expires_at": expires_at
    }
    sponsor_channels_coll.update_one({"channel": channel}, {"$set": doc}, upsert=True)
    return doc


def delete_sponsor_channel(channel_raw: str) -> bool:
    channel = normalize_channel_username(channel_raw)
    res = sponsor_channels_coll.delete_one({"channel": channel})
    return res.deleted_count > 0


async def sponsor_auto_delete_loop():
    while True:
        try:
            expired = cleanup_expired_sponsors()
            for exp in expired:
                try:
                    await bot.send_message(
                        ADMIN_ID,
                        f"🗑️ <b>تم حذف قناة رعاية تلقائياً لانتهاء مدتها:</b>\n"
                        f"📢 القناة: <code>{escape(exp.get('channel', ''))}</code>\n"
                        f"👤 أضافها: <code>{exp.get('added_by')}</code>",
                        parse_mode="HTML"
                    )
                except Exception:
                    pass
        except Exception:
            pass
        await asyncio.sleep(30)


def get_max_concurrent() -> int:
    doc = settings_coll.find_one({"_id": "queue_settings"})
    val = doc["max"] if doc and isinstance(doc.get("max"), int) else 3
    return max(1, min(val, 20))


def set_max_concurrent(val: int):
    global _queue_semaphore, _queue_limit_cached
    val = max(1, min(int(val), 20))
    settings_coll.update_one({"_id": "queue_settings"}, {"$set": {"max": val}}, upsert=True)
    _queue_limit_cached = val
    _queue_semaphore = asyncio.Semaphore(val)


async def _get_semaphore() -> asyncio.Semaphore:
    global _queue_semaphore, _queue_limit_cached
    desired = get_max_concurrent()
    if _queue_semaphore is None or _queue_limit_cached != desired:
        _queue_limit_cached = desired
        _queue_semaphore = asyncio.Semaphore(desired)
    return _queue_semaphore


async def run_in_queue(coro, timeout_sec: float = 150.0, on_waiting=None):
    global active_logins
    sem = await _get_semaphore()
    if sem.locked() and callable(on_waiting):
        try:
            await on_waiting()
        except Exception:
            pass

    async with sem:
        async with _queue_lock:
            active_logins += 1
        try:
            return await asyncio.wait_for(coro, timeout=timeout_sec)
        except asyncio.TimeoutError:
            return {
                "status": "error",
                "message": "انتهت المهلة الزمنية للعملية بسبب بطء استجابة خوادم جوجل. يرجى المحاولة مرة أخرى."
            }
        finally:
            async with _queue_lock:
                active_logins = max(0, active_logins - 1)


async def log_error_screenshot(page, user_id: int, email: str, stage: str, reason: str):
    try:
        now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        cur_url = page.url if page else "N/A"
        caption = (
            f"⚠️ <b>تقرير خطأ سحابي (مخفي عن المستخدم)</b>\n\n"
            f"<blockquote>"
            f"👤 <b>المستخدم:</b> <code>{user_id}</code>\n"
            f"📧 <b>الحساب:</b> <code>{escape(email)}</code>\n"
            f"📍 <b>المرحلة:</b> <b>{escape(stage)}</b>\n"
            f"✖️ <b>السبب:</b> <b>{escape(reason)}</b>\n"
            f"🕒 <b>الوقت:</b> <code>{now_str}</code>"
            f"</blockquote>\n"
            f"🔗 <code>{escape(cur_url[:90])}</code>"
        )
        file_id = None
        if page:
            png_bytes = await page.screenshot(full_page=True)
            photo_file = BufferedInputFile(png_bytes, filename=f"err_{user_id}_{int(time.time())}.png")
            sent = await bot.send_photo(ADMIN_ID, photo=photo_file, caption=caption, parse_mode="HTML")
            if sent and sent.photo:
                file_id = sent.photo[-1].file_id
        else:
            await bot.send_message(ADMIN_ID, caption, parse_mode="HTML")

        if file_id:
            errors_coll.insert_one({
                "user_id": user_id,
                "email": email,
                "stage": stage,
                "reason": reason,
                "url": cur_url[:120],
                "time": now_str,
                "file_id": file_id,
                "ts": time.time()
            })
    except Exception as e:
        print(f"Error logging screenshot: {e}")


def get_user(user_id: int):
    if user_id == ADMIN_ID:
        return {"user_id": user_id, "tokens": 999999, "email": "admin@system", "lang": "ar", "rewarded_channels": [], "first_box_free": False, "invites": 0, "last_daily": 0}
    user = users_coll.find_one({"user_id": user_id})
    if not user:
        user = {"user_id": user_id, "tokens": 2, "last_daily": 0, "lang": "ar", "rewarded_channels": [], "first_box_free": True, "invites": 0}
        users_coll.insert_one(user)
    if "rewarded_channels" not in user:
        users_coll.update_one({"user_id": user_id}, {"$set": {"rewarded_channels": []}})
        user["rewarded_channels"] = []
    if "first_box_free" not in user:
        users_coll.update_one({"user_id": user_id}, {"$set": {"first_box_free": False}})
        user["first_box_free"] = False
    if "invites" not in user:
        users_coll.update_one({"user_id": user_id}, {"$set": {"invites": 0}})
        user["invites"] = 0
    return user


def deduct_tokens(user_id: int, amount: int = 3):
    if user_id == ADMIN_ID:
        return
    users_coll.update_one({"user_id": user_id}, {"$inc": {"tokens": -amount}})


def save_acc(user_id, email, token, extra_data=None):
    update_fields = {"token": token, "updated_at": time.time()}
    if extra_data and isinstance(extra_data, dict):
        update_fields.update(extra_data)
    accounts_coll.update_one({"user_id": user_id, "email": email}, {"$set": update_fields}, upsert=True)


def get_accs(user_id):
    docs = accounts_coll.find({"user_id": user_id})
    return [(doc["email"], doc["token"]) for doc in docs if "email" in doc and "token" in doc]


def get_acc_doc(user_id, email):
    return accounts_coll.find_one({"user_id": user_id, "email": email}) or {}


def get_chans():
    doc = settings_coll.find_one({"_id": "channels"}) or {"mandatory": [], "sponsor": []}
    return doc.get("mandatory", []), doc.get("sponsor", [])


def save_chan(ctype, ch, add=True):
    m, s = get_chans()
    l = m if ctype == "man" else s
    ch_norm = normalize_channel_username(ch)
    if add and ch_norm not in l:
        l.append(ch_norm)
    elif not add and ch_norm in l:
        l.remove(ch_norm)
    settings_coll.update_one({"_id": "channels"}, {"$set": {"mandatory": m, "sponsor": s}}, upsert=True)


def inc_stat(stat_type: str):
    settings_coll.update_one({"_id": "bot_stats"}, {"$inc": {stat_type: 1, "total_syncs": 1}}, upsert=True)


async def check_subscription(user_id: int) -> list:
    if is_any_admin(user_id):
        return []
    mandatory, _ = get_chans()
    missing = []
    for ch in mandatory:
        try:
            member = await bot.get_chat_member(chat_id=ch, user_id=user_id)
            if member.status not in ["member", "administrator", "creator"]:
                missing.append(ch)
        except Exception:
            missing.append(ch)
    return missing


def get_sub_kb(missing_channels: list, lang="ar") -> InlineKeyboardMarkup:
    buttons = []
    for ch in missing_channels:
        name = ch.replace("@", "")
        buttons.append([InlineKeyboardButton(text=f"📢 قناة {name}", url=f"https://t.me/{name}", style="primary")])
    buttons.append([InlineKeyboardButton(text="✔️ Verify Subscription" if lang == "en" else "✔️ تحقق من الاشتراك", callback_data="check_sub", style="success")])
    return InlineKeyboardMarkup(inline_keyboard=buttons)


def mask_email(email: str) -> str:
    try:
        local, domain = email.split("@")
        if len(local) > 3:
            return f"{local[:2]}***{local[-1]}@{domain}"
        return f"{local[0]}***@{domain}"
    except Exception:
        return email


def get_time_until_friday():
    now = datetime.now(timezone.utc)
    days_ahead = 4 - now.weekday()
    if days_ahead <= 0:
        days_ahead += 7
    next_friday = (now + timedelta(days_ahead)).replace(hour=0, minute=0, second=0, microsecond=0)
    diff = next_friday - now
    days = diff.days
    hours, remainder = divmod(diff.seconds, 3600)
    minutes, _ = divmod(remainder, 60)
    return f"{days} أيام • {hours:02d} ساعة • {minutes:02d} دقيقة"


async def solve_audio_challenge(audio_url: str, user_id: int, cookies_list: list = None):
    audio_bytes = None
    headers = {}
    if cookies_list:
        cookie_str = "; ".join([f"{c['name']}={c['value']}" for c in cookies_list if 'name' in c and 'value' in c])
        if cookie_str:
            headers["Cookie"] = cookie_str

    for _ in range(2):
        try:
            resp = await _audio_http_client.get(audio_url, headers=headers)
            if resp.status_code == 200 and resp.content and len(resp.content) > 500:
                audio_bytes = resp.content
                break
        except Exception:
            await asyncio.sleep(0.2)

    if not audio_bytes:
        return None

    def process_in_ram():
        try:
            sound = None
            for fmt in ("mp3", "wav", None):
                try:
                    bio = io.BytesIO(audio_bytes)
                    sound = AudioSegment.from_file(bio, format=fmt) if fmt else AudioSegment.from_file(bio)
                    break
                except Exception:
                    continue
            if sound is None:
                return None
            sound = sound.set_frame_rate(16000).set_channels(1)
            wav_io = io.BytesIO()
            sound.export(wav_io, format="wav")
            wav_io.seek(0)
            with sr.AudioFile(wav_io) as source:
                audio_data = _recognizer.record(source)
            return _recognizer.recognize_google(audio_data, language="en-US")
        except Exception:
            return None

    return await asyncio.to_thread(process_in_ram)


async def handle_classic_google_captcha_if_present(page, context, user_id: int) -> bool:
    try:
        cap_input_sel = 'input[name="ca"], input#ca, input[aria-label*="hear or see" i], input[aria-label*="characters you see" i]'
        cap_img_sel = 'img#captchaimg, img[src*="Captcha"], img[alt*="CAPTCHA" i]'

        has_cap = await page.locator(cap_input_sel).first.is_visible() or await page.locator(cap_img_sel).first.is_visible()
        if not has_cap:
            return False

        captured_audio_urls = []

        def _on_resp(resp):
            u = resp.url
            ct = resp.headers.get("content-type", "").lower()
            if ("audio" in ct or "captcha" in u.lower() or "sound" in u.lower()) and resp.status == 200:
                if not u.endswith((".png", ".jpg", ".gif", ".js", ".css")) and u not in captured_audio_urls:
                    captured_audio_urls.append(u)

        page.on("response", _on_resp)
        try:
            for _ in range(2):
                await page.evaluate("""() => {
                    const audioBtns = document.querySelectorAll(
                        '[aria-label*="audio" i], [aria-label*="listen" i], [title*="audio" i], [title*="listen" i], button[jsname="yl8Zkc"], div[jsname="yl8Zkc"], a[href*="audio" i]'
                    );
                    for (const b of audioBtns) {
                        if (b.offsetParent !== null) { b.click(); return true; }
                    }
                    return false;
                }""")
                await asyncio.sleep(0.8)

                audio_url = await page.evaluate("""() => {
                    const aud = document.querySelector('audio[src], audio source[src]');
                    if (aud && aud.src) return aud.src;
                    const links = document.querySelectorAll('a[href*="Captcha"], a[href*="audio"]');
                    for (const a of links) {
                        if (a.href) return a.href;
                    }
                    return null;
                }""") or (captured_audio_urls[-1] if captured_audio_urls else None)

                if audio_url:
                    if audio_url.startswith("/"):
                        audio_url = "https://accounts.google.com" + audio_url
                    cookies = await context.cookies()
                    ans = await solve_audio_challenge(audio_url, user_id, cookies)
                    clean_ans = re.sub(r'[^a-zA-Z0-9]', '', ans or "")
                    if clean_ans:
                        inp = page.locator(cap_input_sel).first
                        await inp.click()
                        await inp.fill(clean_ans)
                        await page.keyboard.press("Enter")
                        await asyncio.sleep(1.3)
                        if not await page.locator(cap_input_sel).first.is_visible():
                            return True
        finally:
            try:
                page.remove_listener("response", _on_resp)
            except Exception:
                pass
        return False
    except Exception:
        return False


async def handle_recaptcha_if_present(page, user_id: int) -> bool:
    try:
        anchor_iframe_el = page.locator("iframe[src*='recaptcha/api2/anchor'], iframe[src*='recaptcha/enterprise/anchor'], iframe[title*='reCAPTCHA']").first
        bframe_iframe_el = page.locator("iframe[src*='recaptcha/api2/bframe'], iframe[src*='recaptcha/enterprise/bframe'], iframe[title*='challenge']").first

        anchor_vis = await anchor_iframe_el.is_visible()
        bframe_vis = await bframe_iframe_el.is_visible()
        if not anchor_vis and not bframe_vis:
            return False

        anchor_frame = page.frame_locator("iframe[src*='recaptcha/api2/anchor'], iframe[src*='recaptcha/enterprise/anchor'], iframe[title*='reCAPTCHA']").first
        checkbox = anchor_frame.locator("#recaptcha-anchor")

        if anchor_vis and not bframe_vis:
            try:
                box = await anchor_iframe_el.bounding_box()
                if box and box["width"] > 0:
                    await page.mouse.click(box["x"] + 28, box["y"] + (box["height"] / 2))
                else:
                    await checkbox.click(timeout=2000, force=True)
            except Exception:
                try:
                    await checkbox.evaluate("node => node.click()")
                except Exception:
                    pass

        challenge_frame = page.frame_locator("iframe[src*='bframe'], iframe[title*='challenge']").first
        audio_btn = challenge_frame.locator("#recaptcha-audio-button")
        is_checked = "false"

        for _ in range(12):
            await asyncio.sleep(0.2)
            try:
                if (await checkbox.get_attribute("aria-checked")) == "true":
                    is_checked = "true"
                    break
                if await bframe_iframe_el.is_visible() or await audio_btn.is_visible():
                    break
            except Exception:
                pass

        if is_checked != "true":
            try:
                if await audio_btn.is_visible(timeout=1500):
                    await audio_btn.click(timeout=2000, force=True)
            except Exception:
                pass

            last_solved_url = ""
            for _ in range(3):
                audio_url = None
                for _ in range(15):
                    await asyncio.sleep(0.2)
                    try:
                        if (await checkbox.get_attribute("aria-checked")) == "true":
                            is_checked = "true"
                            break
                    except Exception:
                        pass
                    for sel, attr in [("#audio-source", "src"), (".rc-audiochallenge-tdownload-link", "href")]:
                        el = challenge_frame.locator(sel)
                        if await el.count() > 0:
                            cand = await el.get_attribute(attr)
                            if cand and cand != last_solved_url:
                                audio_url = cand
                                break
                    if audio_url:
                        break

                if is_checked == "true":
                    break
                if not audio_url:
                    continue

                text_answer = await solve_audio_challenge(audio_url, user_id)
                if text_answer:
                    last_solved_url = audio_url
                    await challenge_frame.locator("#audio-response").fill(text_answer)
                    await challenge_frame.locator("#recaptcha-verify-button").click(timeout=2000, force=True)
                    await asyncio.sleep(1.0)
                    try:
                        if (await checkbox.get_attribute("aria-checked")) == "true" or not await bframe_iframe_el.is_visible():
                            is_checked = "true"
                            break
                    except Exception:
                        pass

        if is_checked == "true":
            await page.evaluate("""() => {
                document.querySelectorAll('iframe[src*="bframe"]').forEach(el => {
                    let p = el.parentElement;
                    while (p && p !== document.body) { p.style.pointerEvents = 'none'; p = p.parentElement; }
                });
                const b = document.querySelector('#identifierNext button, #identifierNext, #passwordNext button, #passwordNext');
                if (b) b.click();
            }""")
            await asyncio.sleep(0.9)
            return True
        return False
    except Exception:
        return False


def _encode_varint(val: int) -> bytes:
    out = bytearray()
    while val > 0x7F:
        out.append((val & 0x7F) | 0x80)
        val >>= 7
    out.append(val & 0x7F)
    return bytes(out)


def _pb_field_varint(field_num: int, val: int) -> bytes:
    return _encode_varint((field_num << 3) | 0) + _encode_varint(val)


def _pb_field_bytes(field_num: int, data: bytes) -> bytes:
    if isinstance(data, str):
        data = data.encode("utf-8")
    return _encode_varint((field_num << 3) | 2) + _encode_varint(len(data)) + data


def _decode_varint(data: bytes, pos: int):
    result = 0
    shift = 0
    while pos < len(data):
        b = data[pos]
        pos += 1
        result |= (b & 0x7F) << shift
        if not (b & 0x80):
            return result, pos
        shift += 7
        if shift > 64:
            raise ValueError("Varint too long")
    return result, pos


def parse_protobuf_fields(data: bytes) -> dict:
    pos = 0
    fields = {}
    while pos < len(data):
        try:
            tag, pos = _decode_varint(data, pos)
            field_num = tag >> 3
            wire_type = tag & 0x07
            if field_num == 0 or field_num > 500000:
                break
            if wire_type == 0:
                val, pos = _decode_varint(data, pos)
            elif wire_type == 1:
                if pos + 8 > len(data):
                    break
                val = struct.unpack("<Q", data[pos:pos + 8])[0]
                pos += 8
            elif wire_type == 2:
                length, pos = _decode_varint(data, pos)
                if length < 0 or pos + length > len(data):
                    break
                val = data[pos:pos + length]
                pos += length
            elif wire_type == 5:
                if pos + 4 > len(data):
                    break
                val = struct.unpack("<I", data[pos:pos + 4])[0]
                pos += 4
            else:
                break
            fields.setdefault(field_num, []).append(val)
        except Exception:
            break
    return fields


def extract_clean_proto_strings(data: bytes, out_list: list = None, out_ints: list = None):
    if out_list is None:
        out_list = []
    if out_ints is None:
        out_ints = []
    pos = 0
    n = len(data)
    while pos < n:
        try:
            tag, next_pos = _decode_varint(data, pos)
            field_num = tag >> 3
            wire_type = tag & 0x07
            if field_num <= 0 or field_num > 100000:
                pos += 1
                continue
            pos = next_pos
            if wire_type == 0:
                val, pos = _decode_varint(data, pos)
                if 0 <= val <= 1000000:
                    out_ints.append((field_num, val))
            elif wire_type == 1:
                pos += 8
            elif wire_type == 2:
                length, pos = _decode_varint(data, pos)
                if length < 0 or pos + length > n:
                    break
                chunk = data[pos:pos + length]
                pos += length
                if length > 0:
                    try:
                        decoded = chunk.decode("utf-8")
                        if all(c.isprintable() or c in "\n\r\t" for c in decoded):
                            s_clean = decoded.strip()
                            if len(s_clean) >= 2 and s_clean not in out_list:
                                out_list.append(s_clean)
                    except Exception:
                        pass
                    extract_clean_proto_strings(chunk, out_list, out_ints)
            elif wire_type == 5:
                pos += 4
            else:
                break
        except Exception:
            pos += 1
    return out_list, out_ints


def extract_all_raw_ascii(data: bytes) -> list:
    matches = re.findall(rb'[A-Za-z0-9_\-\?\&\=\.\/\%\:\+\s\!]{3,}', data)
    res = []
    for m in matches:
        try:
            s = m.decode('ascii', errors='ignore').strip()
            if len(s) >= 3 and s not in res:
                res.append(s)
        except Exception:
            pass
    return res


def extract_binary_tokens(data: bytes, out_bytes: list = None) -> list:
    if out_bytes is None:
        out_bytes = []
    pos = 0
    n = len(data)
    while pos < n:
        try:
            tag, next_pos = _decode_varint(data, pos)
            fn = tag >> 3
            wt = tag & 0x07
            if fn <= 0 or fn > 50000:
                pos += 1
                continue
            pos = next_pos
            if wt == 0:
                _, pos = _decode_varint(data, pos)
            elif wt == 1:
                pos += 8
            elif wt == 2:
                length, pos = _decode_varint(data, pos)
                if length < 0 or pos + length > n:
                    break
                chunk = data[pos:pos + length]
                pos += length
                if 12 <= length <= 512:
                    try:
                        chunk.decode("utf-8")
                    except Exception:
                        if chunk not in out_bytes:
                            out_bytes.append(chunk)
                extract_binary_tokens(chunk, out_bytes)
            elif wt == 5:
                pos += 4
            else:
                break
        except Exception:
            pos += 1
    return out_bytes


def extract_quest_claim_actions(data: bytes, actions: list = None, cluster_urls: list = None, bin_toks: list = None, quest_ids: list = None):
    if actions is None:
        actions = []
    if cluster_urls is None:
        cluster_urls = []
    if bin_toks is None:
        bin_toks = []
    if quest_ids is None:
        quest_ids = []

    strs, _ = extract_clean_proto_strings(data)
    raw_a = extract_all_raw_ascii(data)
    combined = strs + raw_a
    joined_lower = " | ".join(combined).lower()

    is_exact_claim_node = any(k in joined_lower for k in [
        "claim your reward", "claim reward", "your reward is ready", "you did it", "play points quest", "start this quest", "gossip harbor"
    ])

    for s in combined:
        s_clean = s.strip().rstrip("*'\",!")
        if "gstatic.com" in s_clean or "googleusercontent.com" in s_clean or s_clean.endswith((".png", ".jpg", ".webp", ".svg")):
            continue

        for qid in re.findall(r'(?<!\d)(\d{17,20})(?!\d)', s_clean):
            if qid not in quest_ids:
                if is_exact_claim_node:
                    quest_ids.insert(0, qid)
                else:
                    quest_ids.append(qid)

        for m in re.findall(r'([A-Za-z0-9_\-]+(?:\/|\?)[A-Za-z0-9_\-\?\&\=\.\/\%\+\:]+)', s_clean):
            m_cl = m.strip().lstrip("&(\n\r\t ").rstrip("*'\",!")
            if len(m_cl) < 6 or m_cl.startswith(("http:", "https:", "android.")):
                continue
            low_m = m_cl.lower()
            if any(bad in low_m for bad in ["reviewquestions", "c=1&", "cat=book", "details?doc=", "inline_details"]):
                continue
            if "streamnode" in low_m:
                if m_cl not in cluster_urls:
                    cluster_urls.insert(0, m_cl)
            elif any(w in low_m for w in ["claim", "rewardpackage", "openreward", "campaigndetails", "loyalty", "perk", "promotion", "acquire", "redeem", "quest"]):
                if m_cl not in actions:
                    actions.append(m_cl)
            elif any(w in low_m for w in ["getcluster", "getstream", "gethomestream"]) and "c=1" not in low_m and m_cl not in cluster_urls:
                cluster_urls.append(m_cl)

    return actions, cluster_urls, bin_toks, quest_ids


def build_android_checkin_proto(email: str = None, security_token: int = 0) -> bytes:
    build_proto = (
        _pb_field_bytes(1, "google/komodo/komodo:15/AP3A.241005.015/12366759:user/release-keys") +
        _pb_field_bytes(2, "komodo") + _pb_field_bytes(3, "AP3A.241005.015") +
        _pb_field_bytes(5, "caiman") + _pb_field_bytes(6, "am-android-google") +
        _pb_field_varint(7, int(time.time()) - random.randint(200000, 900000)) +
        _pb_field_varint(8, 244315000) + _pb_field_bytes(9, "komodo") +
        _pb_field_varint(10, 35) + _pb_field_bytes(11, "Pixel 9 Pro") +
        _pb_field_bytes(12, "Google") + _pb_field_bytes(13, "komodo")
    )
    checkin_inner = (
        _pb_field_bytes(1, build_proto) + _pb_field_varint(2, 0) +
        _pb_field_bytes(6, "310260") + _pb_field_bytes(7, "310260") +
        _pb_field_bytes(8, "mobile") + _pb_field_varint(12, 3)
    )
    rand_android_id = f"{random.getrandbits(64):016x}"
    req = (
        _pb_field_varint(2, 0) + _pb_field_bytes(4, checkin_inner) +
        _pb_field_bytes(6, "en_US") + _pb_field_bytes(11, rand_android_id) +
        _pb_field_bytes(12, "America/New_York") + _pb_field_varint(14, 3)
    )
    if security_token:
        req += _pb_field_varint(13, security_token)
    if email:
        req += _pb_field_bytes(15, f"[{email}]")
    return req


async def perform_google_checkin(client: httpx.AsyncClient, email: str, debug_log: list) -> tuple:
    try:
        proto_payload = build_android_checkin_proto(email=email)
        headers = {
            "Content-Type": "application/x-protobuffer",
            "User-Agent": "Android-Checkin/2.0 (komodo AP3A.241005.015); gzip",
            "Accept-Encoding": "gzip"
        }
        resp = await client.post("https://android.clients.google.com/checkin", content=proto_payload, headers=headers)
        if resp.status_code == 200:
            fields = parse_protobuf_fields(resp.content)
            gsf_int = fields.get(7, [None])[0] or fields.get(8, [None])[0]
            consistency_tok = ""
            if 12 in fields and isinstance(fields[12][0], bytes):
                consistency_tok = fields[12][0].decode('utf-8', errors='ignore')
            if gsf_int:
                return hex(gsf_int)[2:], consistency_tok
    except Exception as e:
        debug_log.append(f"[CHECKIN-ERR] {str(e)[:30]}")
    return None, ""


# --- حالات المحادثة (FSM) ---
class QuestFlow(StatesGroup):
    waiting_for_email = State()
    waiting_for_password = State()


class BoxRequestFlow(StatesGroup):
    waiting_for_photo = State()


class AdminFlow(StatesGroup):
    waiting_for_add_man = State()
    waiting_for_del_man = State()
    waiting_for_add_spo = State()
    waiting_for_del_spo = State()
    waiting_for_charge = State()
    waiting_for_promo_creation = State()
    waiting_for_add_game = State()
    waiting_for_del_game = State()
    waiting_for_add_sub_admin = State()
    waiting_for_del_sub_admin = State()
    waiting_for_sub_add_sponsor = State()
    waiting_for_sub_del_sponsor = State()


class UserPromoFlow(StatesGroup):
    waiting_for_promo_code = State()


def get_main_reply_kb(lang="ar") -> ReplyKeyboardMarkup:
    if lang == "en":
        return ReplyKeyboardMarkup(
            keyboard=[
                [KeyboardButton(text="🎮 Select Box"), KeyboardButton(text="🖤 Weekly Reward")],
                [KeyboardButton(text="🌑 Balance & Top-up"), KeyboardButton(text="🎱 Rewards & Tasks")],
                [KeyboardButton(text="🏴 Leaderboard"), KeyboardButton(text="🔌 Support")],
                [KeyboardButton(text="⚙️ Change Language")]
            ],
            resize_keyboard=True
        )
    return ReplyKeyboardMarkup(
        keyboard=[
            [KeyboardButton(text="🎮 اختيار صندوق"), KeyboardButton(text="🖤 الجائزة الأسبوعية")],
            [KeyboardButton(text="🌑 الرصيد والشحن"), KeyboardButton(text="🎱 المكافآت والمهام")],
            [KeyboardButton(text="🏴 قائمة المتصدرين"), KeyboardButton(text="🔌 الدعم الفني")],
            [KeyboardButton(text="⚙️ تغيير اللغة")]
        ],
        resize_keyboard=True
    )


def get_boxes_keyboard(lang="ar") -> InlineKeyboardMarkup:
    games = get_all_games()
    buttons = []
    for i in range(0, len(games), 2):
        row = [InlineKeyboardButton(text=f"🎯 {games[i]['name']}", callback_data=f"box:{games[i]['box_id']}")]
        if i + 1 < len(games):
            row.append(InlineKeyboardButton(text=f"🎯 {games[i + 1]['name']}", callback_data=f"box:{games[i + 1]['box_id']}"))
        buttons.append(row)

    buttons.append([
        InlineKeyboardButton(text="➕ Request New Box" if lang == "en" else "➕ طلب صندوق جديد", callback_data="req_box", style="primary"),
        InlineKeyboardButton(text="✖️ Cancel" if lang == "en" else "✖️ إلغاء", callback_data="cancel", style="danger")
    ])
    return InlineKeyboardMarkup(inline_keyboard=buttons)


def get_cancel_kb(lang="ar") -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="✖️ Cancel Operation" if lang == "en" else "✖️ إلغاء العملية", callback_data="cancel", style="danger")]])


def get_profit_menu_kb(lang="ar") -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🎁 Claim Daily Reward (+1 🔘)" if lang == "en" else "🎁 استلام مكافأة اليوم (+1 🔘)", callback_data="earn_daily", style="success")],
        [InlineKeyboardButton(text="👥 Invite Friends" if lang == "en" else "👥 دعوة الأصدقاء", callback_data="earn_invite", style="primary")],
        [InlineKeyboardButton(text="📢 Sponsor Channels" if lang == "en" else "📢 قنوات الرعاية", callback_data="earn_sponsors", style="primary")],
        [InlineKeyboardButton(text="🎟️ Enter Promo Code" if lang == "en" else "🎟️ إدخال كود الهدية (Promo Code)", callback_data="earn_promo", style="primary")],
        [InlineKeyboardButton(text="⭐ Top-up with Telegram Stars" if lang == "en" else "⭐ شحن الرصيد بنجوم تيليجرام", callback_data="earn_stars", style="success")],
        [InlineKeyboardButton(text="🔙 Back to Main Menu" if lang == "en" else "🔙 العودة للقائمة الرئيسية", callback_data="earn_back", style="danger")]
    ])


# --- محرك جلسة FDFE السريع ---
async def prepare_fdfe_session(client: httpx.AsyncClient, email: str, token: str, user_id: int, debug_log: list = None):
    if debug_log is None:
        debug_log = []
    acc_doc = get_acc_doc(user_id, email)
    gsf_id = acc_doc.get("gsf_id")
    consistency_tok = acc_doc.get("consistency_tok", "")
    device_cfg_tok = acc_doc.get("device_cfg_tok", "")
    master_token = token

    if not gsf_id or gsf_id == "38918a453d071993":
        gsf_id, consistency_tok = await perform_google_checkin(client, email, debug_log)
        if not gsf_id:
            gsf_id = "38918a453d071993"
        else:
            save_acc(user_id, email, master_token, {"gsf_id": gsf_id, "consistency_tok": consistency_tok})

    if not master_token.startswith("aas_et/"):
        for aid in [gsf_id, "38918a453d071993"]:
            try:
                m_res = await asyncio.to_thread(gpsoauth.exchange_token, email, token, aid)
                new_t = m_res.get("Token") if isinstance(m_res, dict) else None
                if new_t and new_t.startswith("aas_et/"):
                    master_token = new_t
                    save_acc(user_id, email, master_token)
                    break
            except Exception:
                pass

    market_tok = None
    for aid in [gsf_id, "38918a453d071993"]:
        try:
            res_market = await asyncio.to_thread(
                gpsoauth.perform_oauth, email, master_token, aid,
                service="androidmarket", app="com.android.vending", client_sig="38918a453d071993"
            )
            market_tok = res_market.get("Auth") if isinstance(res_market, dict) else None
            if market_tok:
                break
        except Exception:
            pass

    if not market_tok:
        return None, gsf_id, master_token

    fdfe_headers = {
        "Authorization": f"GoogleLogin auth={market_tok}",
        "User-Agent": "Android-Finsky/43.2.18-31 [0] [PR] 685564429 (api=3,versionCode=84321800,sdk=35,device=komodo,hardware=komodo,product=komodo,platformVersionRelease=15,model=Pixel%209%20Pro,buildId=AP3A.241005.015,isWideScreen=0,supportedAbis=arm64-v8a;armeabi-v7a;armeabi)",
        "X-DFE-Device-Id": gsf_id,
        "X-DFE-Client-Id": "am-android-google",
        "X-DFE-Network-Type": "4",
        "X-DFE-MCCMNC": "310260",
        "Accept-Language": "en-US",
    }
    if consistency_tok:
        fdfe_headers["X-DFE-Device-Checkin-Consistency-Token"] = consistency_tok
    if device_cfg_tok:
        fdfe_headers["X-DFE-Device-Config-Token"] = device_cfg_tok

    return fdfe_headers, gsf_id, master_token


async def scan_and_activate_quests(email: str, token: str, user_id: int, shared_client: httpx.AsyncClient = None, shared_headers: dict = None) -> dict:
    try:
        async def _run_fast_scan(client, fdfe_headers):
            stream_endpoints = [
                "https://android.clients.google.com/fdfe/loyaltyHome",
                "https://android.clients.google.com/fdfe/membership/getLoyaltyPerksStream",
                "https://android.clients.google.com/fdfe/homeV2?c=3"
            ]
            resps = await asyncio.gather(*[client.get(ep, headers=fdfe_headers) for ep in stream_endpoints], return_exceptions=True)

            candidate_paths = []
            campaign_ids = []
            binary_tokens = []

            for r_st in resps:
                if isinstance(r_st, Exception) or r_st.status_code != 200:
                    continue
                p_strs, _ = extract_clean_proto_strings(r_st.content)
                r_ascii = extract_all_raw_ascii(r_st.content)
                extract_binary_tokens(r_st.content, binary_tokens)
                for s in p_strs + r_ascii:
                    for m_path in re.findall(
                        r'((?:membership\/|campaigndetails|loyalty|quest|promotion|activate|optIn|enroll|acquire)[A-Za-z0-9_\-\?\&\=\.\/\%\+\:]+)',
                        s
                    ):
                        cl_p = m_path.strip().lstrip("&(\n\r\t ").rstrip("*'\",!")
                        if "reviewquestions" in cl_p.lower():
                            continue
                        if ("?" in cl_p or "/" in cl_p) and "gstatic" not in cl_p and cl_p not in candidate_paths:
                            candidate_paths.append(cl_p)
                    for cid in re.findall(r'\b(\d{18,20})\b', s):
                        if cid not in campaign_ids:
                            campaign_ids.append(cid)

            all_act_targets = candidate_paths[:4] + [
                f"membership/optInQuest?campaignId={cid}" for cid in campaign_ids[:2]
            ] + [
                f"membership/activatePromotion?promotionId={cid}" for cid in campaign_ids[:2]
            ]

            async def _trigger_act(act_p):
                act_url = f"https://android.clients.google.com/fdfe/{act_p.lstrip('/')}"
                try:
                    h_post = dict(fdfe_headers)
                    h_post["Content-Type"] = "application/x-protobuf"
                    payload = _pb_field_varint(1, 1)
                    if binary_tokens:
                        payload += _pb_field_bytes(2, binary_tokens[0])
                    r_act = await client.post(act_url, headers=h_post, content=payload)
                    if r_act.status_code in [400, 404, 405]:
                        await client.get(act_url, headers=fdfe_headers)
                except Exception:
                    pass

            if all_act_targets:
                await asyncio.gather(*[_trigger_act(p) for p in all_act_targets[:6]], return_exceptions=True)
            return {"status": "ok"}

        if shared_client and shared_headers:
            return await _run_fast_scan(shared_client, shared_headers)

        async with httpx.AsyncClient(timeout=8.0, follow_redirects=True) as client:
            fdfe_headers, _, _ = await prepare_fdfe_session(client, email, token, user_id)
            if not fdfe_headers:
                return {"status": "session_invalid"}
            return await _run_fast_scan(client, fdfe_headers)
    except Exception:
        return {"status": "error"}


async def process_server_quest_claim(email: str, token: str, user_id: int, shared_client: httpx.AsyncClient = None, shared_headers: dict = None) -> dict:
    debug_log = []
    try:
        async def _execute_fast_claim(client: httpx.AsyncClient, fdfe_headers: dict):
            initial_balance_num = None
            balance_str = "0 نقطة"
            rank_str = "فضي (Silver 🥈)"
            points_earned = "+0 نقطة"
            claimed_now = False
            all_strings = []

            init_urls = [
                "https://android.clients.google.com/fdfe/membership/getPointsHistory",
                "https://android.clients.google.com/fdfe/membership/getMembershipTiers",
                "https://android.clients.google.com/fdfe/membership/getLoyaltyPerksStream",
                "https://android.clients.google.com/fdfe/loyaltyHome",
            ]
            init_resps = await asyncio.gather(*[client.get(u, headers=fdfe_headers) for u in init_urls], return_exceptions=True)

            if not isinstance(init_resps[0], Exception) and init_resps[0].status_code == 200:
                h_strs, _ = extract_clean_proto_strings(init_resps[0].content)
                all_strings.extend(h_strs)
                tot_m = re.search(r'Total available:\s*(\d{1,6})\s*points', " | ".join(h_strs), re.IGNORECASE)
                if tot_m:
                    initial_balance_num = int(tot_m.group(1))
                    balance_str = f"{initial_balance_num} نقطة"

            if not isinstance(init_resps[1], Exception) and init_resps[1].status_code == 200:
                t_strs, _ = extract_clean_proto_strings(init_resps[1].content)
                all_strings.extend(t_strs)

            rank_map = {
                "bronze": "برونزي (Bronze 🥉)",
                "silver": "فضي (Silver 🥈)",
                "gold": "ذهبي (Gold 🥇)",
                "platinum": "بلاتيني (Platinum 💎)",
                "diamond": "ماسي (Diamond 💠)"
            }
            for pat in [
                r"You(?:'re|\s+are|\s+unlocked)\s+(Bronze|Silver|Gold|Platinum|Diamond)",
                r"\b(Bronze|Silver|Gold|Platinum|Diamond)\s+benefits\b",
                r"\b(Bronze|Silver|Gold|Platinum|Diamond)\s+Prize\b"
            ]:
                m_rk = re.search(pat, " | ".join(all_strings), re.IGNORECASE)
                if m_rk:
                    rank_str = rank_map.get(m_rk.group(1).lower(), "فضي (Silver 🥈)")
                    break

            quest_actions, cluster_urls, action_tokens, quest_ids, pkg_keys_found = [], [], [], [], []
            for r_ep in init_resps[2:]:
                if not isinstance(r_ep, Exception) and r_ep.status_code == 200 and len(r_ep.content) > 20:
                    extract_quest_claim_actions(r_ep.content, quest_actions, cluster_urls, action_tokens, quest_ids)

            visited_clusters = set()
            for _ in range(2):
                prioritized = sorted(
                    [u for u in (cluster_urls + quest_actions) if u not in visited_clusters],
                    key=lambda x: (0 if "streamnode" in x.lower() else 1)
                )
                batch = prioritized[:8]
                if not batch:
                    break
                visited_clusters.update(batch)
                sub_resps = await asyncio.gather(
                    *[client.get(f"https://android.clients.google.com/fdfe/{sub_p.lstrip('/')}", headers=fdfe_headers) for sub_p in batch],
                    return_exceptions=True
                )
                for r_sub in sub_resps:
                    if not isinstance(r_sub, Exception) and r_sub.status_code == 200 and len(r_sub.content) > 20:
                        extract_quest_claim_actions(r_sub.content, quest_actions, cluster_urls, action_tokens, quest_ids)
                        p_s2, _ = extract_clean_proto_strings(r_sub.content)
                        r_a2 = extract_all_raw_ascii(r_sub.content)
                        for item in p_s2 + r_a2:
                            for pk in re.findall(r'packageKey=([A-Za-z0-9_\-\+\%]+)', item):
                                if "WEEKLY_REWARD" not in pk and pk not in pkg_keys_found:
                                    pkg_keys_found.insert(0, pk)

            claim_candidates = [
                qa for qa in quest_actions
                if "WEEKLY_REWARD" not in qa and not qa.lower().startswith(("gethomestream", "getstream", "getcluster", "reviewquestions"))
            ]
            for pk in pkg_keys_found[:4]:
                claim_candidates.extend([
                    f"membership/openRewardPackage?packageKey={pk}&source=LOYALTY_HOME",
                    f"membership/claimRewardPackage?packageKey={pk}&source=LOYALTY_HOME",
                ])
            for qid in quest_ids[:4]:
                claim_candidates.extend([
                    f"membership/openRewardPackage?packageKey={qid}&source=LOYALTY_HOME",
                    f"membership/claimRewardPackage?campaignId={qid}&source=LOYALTY_HOME",
                ])

            payload = _pb_field_varint(1, 1)
            limit_reached_device = False

            async def _fire_claim(cand_path):
                nonlocal limit_reached_device
                c_url = cand_path if cand_path.startswith("http") else f"https://android.clients.google.com/fdfe/{cand_path.lstrip('/')}"
                h_post = dict(fdfe_headers)
                h_post["Content-Type"] = "application/x-protobuf"
                try:
                    r_cl = await client.post(c_url, headers=h_post, content=payload)
                    if r_cl.status_code in [400, 404, 405]:
                        r_cl = await client.get(c_url, headers=fdfe_headers)
                    if r_cl.status_code == 200 and len(r_cl.content) > 15:
                        cl_strs, _ = extract_clean_proto_strings(r_cl.content)
                        joined_cl = " ".join(cl_strs).lower()
                        if "limit reached on this device" in joined_cl or "claim limit" in joined_cl:
                            limit_reached_device = True
                except Exception:
                    pass

            unique_cands = list(dict.fromkeys(claim_candidates))[:10]
            if unique_cands:
                await asyncio.gather(*[_fire_claim(c) for c in unique_cands], return_exceptions=True)

            try:
                r_hist2 = await client.get("https://android.clients.google.com/fdfe/membership/getPointsHistory", headers=fdfe_headers)
                if r_hist2.status_code == 200:
                    h2_strs, _ = extract_clean_proto_strings(r_hist2.content)
                    tot2_m = re.search(r'Total available:\s*(\d{1,6})\s*points', " | ".join(h2_strs), re.IGNORECASE)
                    if tot2_m:
                        new_bal_num = int(tot2_m.group(1))
                        balance_str = f"{new_bal_num} نقطة"
                        if initial_balance_num is not None and new_bal_num > initial_balance_num:
                            points_earned = f"+{new_bal_num - initial_balance_num} نقطة"
                            claimed_now = True
            except Exception:
                pass

            if claimed_now:
                status_line = "تم سحب نقاط الصندوق وإضافتها للحساب بنجاح! 🎉"
            elif limit_reached_device:
                status_line = "تم بلوغ الحد الأقصى لاستلام هذه المكافأة على هذا الجهاز"
            else:
                status_line = "جميع مهام الصندوق مكتملة — جاهز للاستلام داخل المتجر"

            msg_formatted = (
                f"<blockquote>"
                f"📧 <b>الحساب:</b> <code>{escape(email)}</code>\n"
                f"🎁 <b>النقاط المستلمة الآن:</b> <b>{points_earned}</b>\n"
                f"⭐ <b>الرتبة والرصيد الفعلي:</b> <b>{rank_str} • {balance_str}</b>\n"
                f"📌 <b>الحالة:</b> <b>{status_line}</b>"
                f"</blockquote>"
            )
            return {
                "status": "success" if claimed_now else "ready_in_store",
                "claimed_now": claimed_now,
                "points_earned": points_earned,
                "balance": balance_str,
                "rank": rank_str,
                "msg": msg_formatted,
                "debug": "\n".join(debug_log[:10])
            }

        if shared_client and shared_headers:
            return await _execute_fast_claim(shared_client, shared_headers)

        async with httpx.AsyncClient(timeout=9.0, follow_redirects=True) as client:
            fdfe_headers, _, _ = await prepare_fdfe_session(client, email, token, user_id, debug_log)
            if not fdfe_headers:
                return {"status": "error", "msg": "✖️ انتهت صلاحية الجلسة، يرجى إعادة تسجيل الدخول."}
            return await _execute_fast_claim(client, fdfe_headers)
    except Exception as e:
        return {"status": "error", "msg": f"✖️ تعذر الاتصال بالسيرفر: <code>{escape(str(e)[:60])}</code>"}


async def process_weekly_reward(email: str, token: str, user_id: int) -> dict:
    debug_log = []
    if not email or not token:
        return {"status": "error", "msg": "بيانات الحساب أو الجلسة غير مكتملة."}

    account_info = {
        "points_earned": "+0 نقطة",
        "rank": "فضي (Silver 🥈)",
        "balance": "0 نقطة",
        "claim_status": "الجائزة مستلمة لهذا الأسبوع",
        "claimed_now": False
    }

    try:
        async with httpx.AsyncClient(timeout=12.0, follow_redirects=True) as client:
            fdfe_headers, _, _ = await prepare_fdfe_session(client, email, token, user_id, debug_log)
            if not fdfe_headers:
                return {"status": "session_invalid", "msg": "انتهت صلاحية التوكن، يرجى إعادة تسجيل الدخول."}

            initial_balance_num = None
            all_strings = []

            r_hist, r_tiers, r_p = await asyncio.gather(
                client.get("https://android.clients.google.com/fdfe/membership/getPointsHistory", headers=fdfe_headers),
                client.get("https://android.clients.google.com/fdfe/membership/getMembershipTiers", headers=fdfe_headers),
                client.get("https://android.clients.google.com/fdfe/membership/getLoyaltyPerksStream", headers=fdfe_headers),
                return_exceptions=True
            )

            if not isinstance(r_hist, Exception) and r_hist.status_code == 200:
                h_strs, _ = extract_clean_proto_strings(r_hist.content)
                all_strings.extend(h_strs)
                tot_m = re.search(r'Total available:\s*(\d{1,6})\s*points', " | ".join(h_strs), re.IGNORECASE)
                if tot_m:
                    initial_balance_num = int(tot_m.group(1))
                    account_info["balance"] = f"{initial_balance_num} نقطة"

            if not isinstance(r_tiers, Exception) and r_tiers.status_code == 200:
                t_strs, _ = extract_clean_proto_strings(r_tiers.content)
                all_strings.extend(t_strs)

            rank_map = {
                "bronze": "برونزي (Bronze 🥉)",
                "silver": "فضي (Silver 🥈)",
                "gold": "ذهبي (Gold 🥇)",
                "platinum": "بلاتيني (Platinum 💎)",
                "diamond": "ماسي (Diamond 💠)"
            }
            for pat in [
                r"You(?:'re|\s+are|\s+unlocked)\s+(Bronze|Silver|Gold|Platinum|Diamond)",
                r"\b(Bronze|Silver|Gold|Platinum|Diamond)\s+benefits\b",
                r"\b(Bronze|Silver|Gold|Platinum|Diamond)\s+Prize\b"
            ]:
                m_rk = re.search(pat, " | ".join(all_strings), re.IGNORECASE)
                if m_rk:
                    account_info["rank"] = rank_map.get(m_rk.group(1).lower(), "فضي (Silver 🥈)")
                    break

            reward_package_urls = [
                "membership/rewardPackage?packageKey=WEEKLY_REWARD_PROB_3&source=LOYALTY_HOME",
                "membership/rewardPackage?packageKey=WEEKLY_REWARD_PROB_2&source=LOYALTY_HOME",
                "membership/rewardPackage?packageKey=WEEKLY_REWARD_PROB_4&source=LOYALTY_HOME",
            ]
            if not isinstance(r_p, Exception) and r_p.status_code == 200:
                p_strs, _ = extract_clean_proto_strings(r_p.content)
                raw_ascii = extract_all_raw_ascii(r_p.content)
                for s in p_strs + raw_ascii:
                    for m_rp in re.findall(r'(membership/rewardPackage\?[A-Za-z0-9_\-\=\&\%]+)', s):
                        if m_rp not in reward_package_urls:
                            reward_package_urls.insert(0, m_rp)

            for rp_path in reward_package_urls[:3]:
                try:
                    r_pkg = await client.get(f"https://android.clients.google.com/fdfe/{rp_path}", headers=fdfe_headers)
                    if r_pkg.status_code == 200 and len(r_pkg.content) > 40:
                        pk_m = re.search(r'packageKey=([A-Za-z0-9_]+)', rp_path)
                        pk_val = pk_m.group(1) if pk_m else "WEEKLY_REWARD_PROB_3"
                        open_url = f"https://android.clients.google.com/fdfe/membership/openRewardPackage?packageKey={pk_val}&source=LOYALTY_HOME"
                        h_post = dict(fdfe_headers)
                        h_post["Content-Type"] = "application/x-protobuf"
                        r_cl = await client.post(open_url, headers=h_post, content=_pb_field_bytes(1, pk_val) + _pb_field_bytes(2, "LOYALTY_HOME"))
                        if r_cl.status_code in [400, 404, 405]:
                            await client.get(open_url, headers=fdfe_headers)
                except Exception:
                    pass

            try:
                r_hist2 = await client.get("https://android.clients.google.com/fdfe/membership/getPointsHistory", headers=fdfe_headers)
                if r_hist2.status_code == 200:
                    h2_strs, _ = extract_clean_proto_strings(r_hist2.content)
                    tot2_m = re.search(r'Total available:\s*(\d{1,6})\s*points', " | ".join(h2_strs), re.IGNORECASE)
                    if tot2_m:
                        new_bal_num = int(tot2_m.group(1))
                        account_info["balance"] = f"{new_bal_num} نقطة"
                        if initial_balance_num is not None and new_bal_num > initial_balance_num:
                            account_info["points_earned"] = f"+{new_bal_num - initial_balance_num} نقطة"
                            account_info["claim_status"] = "تم استلام الجائزة الأسبوعية بنجاح! 🎉"
                            account_info["claimed_now"] = True
            except Exception:
                pass

            if not account_info["claimed_now"] and "Bronze" in account_info["rank"]:
                account_info["claim_status"] = "الحساب برتبة Bronze (الجائزة الأسبوعية لرتب Silver فما فوق)"

        return {"status": "session_valid", "info": account_info}
    except Exception as exc:
        return {"status": "error", "msg": f"تعذر إكمال الفحص: {str(exc)[:60]}"}


# --- قوائم الجائزة الأسبوعية والمزامنة ---
async def send_weekly_reward_menu(user_id: int, message_to_edit: Message = None, message_to_answer: Message = None):
    user = get_user(user_id)
    lang = user.get("lang", "ar")
    accs = get_accs(user_id)
    time_left = get_time_until_friday()

    kb_list = [[InlineKeyboardButton(text=f"✨ {e}", callback_data=f"weekly:{e}")] for e, _ in accs]
    btn_new_acc = "➕ Add New Account" if lang == "en" else "➕ إدخال حساب جديد"
    kb_list.append([InlineKeyboardButton(text=btn_new_acc, callback_data="weekly_new_acc", style="primary")])
    kb_list.append([InlineKeyboardButton(text="✖️ Cancel" if lang == "en" else "✖️ إلغاء", callback_data="cancel", style="danger")])
    kb = InlineKeyboardMarkup(inline_keyboard=kb_list)

    if lang == "en":
        txt = (
            f"🎁 <b>Weekly Reward • Google Play Points</b>\n\n"
            f"<blockquote>🛡️ <b>Secure Server Sync:</b>\n"
            f"Claim weekly rewards for Silver, Gold, Platinum, and Diamond tiers directly.\n\n"
            f"🌑 <b>Cost:</b> 2 Tokens <i>(Deducted only when points are won)</i>\n"
            f"🌑 <b>Current Balance:</b> {user['tokens']} Tokens\n"
            f"⏳ <b>Next Reset:</b> {time_left}</blockquote>\n\n"
            f"✨ <b>Select an account or add a new one:</b>"
        )
    else:
        txt = (
            f"🎁 <b>الجائزة الأسبوعية • Google Play Points</b>\n\n"
            f"<blockquote>🛡️ <b>اتصال سحابي آمن:</b>\n"
            f"سحب الجائزة الأسبوعية لرتب Silver و Gold و Platinum و Diamond مباشرة.\n\n"
            f"🌑 <b>التكلفة:</b> 2 توكن <i>(تُخصم فقط عند الفوز بالنقاط)</i>\n"
            f"🌑 <b>رصيدك الحالي:</b> {user['tokens']} توكن\n"
            f"⏳ <b>التجديد القادم:</b> {time_left}</blockquote>\n\n"
            f"✨ <b>اختر حسابك المحفوظ أو قم بإضافة حساب جديد:</b>"
        )

    if message_to_edit:
        try:
            await message_to_edit.edit_text(txt, reply_markup=kb, parse_mode="HTML")
        except Exception:
            pass
    elif message_to_answer:
        await message_to_answer.answer(txt, reply_markup=kb, parse_mode="HTML")


@dp.message(F.text.in_(["🖤 الجائزة الأسبوعية", "🖤 Weekly Reward"]))
async def weekly_reward_menu(message: Message, state: FSMContext):
    if await check_subscription(message.from_user.id):
        return
    await send_weekly_reward_menu(message.from_user.id, message_to_answer=message)


@dp.callback_query(F.data == "weekly_back")
async def weekly_back_btn(call: CallbackQuery, state: FSMContext):
    await send_weekly_reward_menu(call.from_user.id, message_to_edit=call.message)


@dp.callback_query(F.data == "weekly_new_acc")
async def weekly_new_acc_handler(call: CallbackQuery, state: FSMContext):
    user = get_user(call.from_user.id)
    lang = user.get("lang", "ar")
    await state.set_state(QuestFlow.waiting_for_email)
    await state.update_data(is_weekly=True)
    txt = "📥 <b>أرسل البريد الإلكتروني للحساب:</b>" if lang == "ar" else "📥 <b>Send the email for the new account:</b>"
    await call.message.edit_text(txt, reply_markup=get_cancel_kb(lang), parse_mode="HTML")


async def finish_weekly_reward(email: str, token: str, user_id: int, msg: Message, lang: str):
    res = await process_weekly_reward(email, token, user_id)
    safe_email = escape(email)
    time_left = get_time_until_friday()

    if res["status"] == "session_valid":
        info = res["info"]
        if info.get("claimed_now"):
            title_header = "🎉 <b>تم استلام الجائزة الأسبوعية بنجاح!</b>" if lang == "ar" else "🎉 <b>Reward Claimed Successfully!</b>"
            fee_text = "2 توكن (تم خصمها بنجاح)" if lang == "ar" else "2 Tokens (Deducted)"
            deduct_tokens(user_id, 2)
        else:
            title_header = "✅ <b>تم فحص الجائزة الأسبوعية!</b>" if lang == "ar" else "✅ <b>Weekly reward checked!</b>"
            fee_text = "0 توكن (لم يتم خصم أي رصيد)" if lang == "ar" else "0 Tokens (No deduction)"

        txt = (
            f"{title_header}\n\n"
            f"<blockquote>"
            f"📧 الحساب: <code>{safe_email}</code>\n"
            f"🎁 قيمة الجائزة المستلمة: {info['points_earned']}\n"
            f"⭐ الرتبة والرصيد الحالي: {info['rank']} • {info['balance']}\n"
            f"📌 الحالة: {info['claim_status']}\n"
            f"🌑 الرسوم: {fee_text}\n"
            f"</blockquote>\n\n"
            f"⏳ <b>العداد التنازلي للجائزة القادمة:</b>\n"
            f"<blockquote>"
            f"⏰ المتبقي: {time_left}\n"
            f"📅 موعد التجديد: كل يوم جمعة (12:00 AM UTC)\n"
            f"</blockquote>"
        )
        kb = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="🟢 فتح Google Play", url="https://play.google.com/store/points", style="success")],
            [InlineKeyboardButton(text="🔄 سحب لحساب آخر", callback_data="weekly_back", style="primary")],
            [InlineKeyboardButton(text="🔙 القائمة الرئيسية", callback_data="cancel", style="danger")]
        ])
        try:
            await msg.edit_text(txt, reply_markup=kb, parse_mode="HTML")
        except Exception:
            pass
    else:
        err_reason = escape(res.get("msg", "تعذر إكمال فحص الجائزة الأسبوعية."))
        try:
            await msg.edit_text(
                f"✖️ <b>تعذر فحص الجائزة الأسبوعية:</b>\n<code>{err_reason}</code>\n\n"
                f"💡 <i>جرّب إعادة تسجيل الدخول للحساب ثم المحاولة مرة أخرى.</i>",
                reply_markup=get_cancel_kb(lang),
                parse_mode="HTML"
            )
        except Exception:
            pass
        try:
            await bot.send_message(
                ADMIN_ID,
                f"⚠️ <b>خطأ فحص الجائزة الأسبوعية</b>\n"
                f"👤 المستخدم: <code>{user_id}</code>\n"
                f"📧 الحساب: <code>{safe_email}</code>\n"
                f"✖️ السبب: <code>{err_reason}</code>",
                parse_mode="HTML"
            )
        except Exception:
            pass


@dp.callback_query(F.data.startswith("weekly:"))
async def claim_weekly_btn(call: CallbackQuery):
    user = get_user(call.from_user.id)
    lang = user.get("lang", "ar")
    email = call.data.split(":", 1)[1]
    accs = get_accs(call.from_user.id)
    token = next((t for e, t in accs if e == email), None)

    if not token:
        await call.answer("✖️ الجلسة غير صالحة، يرجى إضافة الحساب مجدداً." if lang == "ar" else "✖️ Invalid session.", show_alert=True)
        return

    try:
        msg_text = "⌛ <b>Connecting securely to Google servers...</b>" if lang == "en" else "⌛ <b>جاري الاتصال بخوادم جوجل لفحص وسحب الجائزة...</b>"
        await call.message.edit_text(msg_text, parse_mode="HTML")
    except Exception:
        pass

    await run_in_queue(
        finish_weekly_reward(email, token, call.from_user.id, call.message, lang),
        timeout_sec=60.0
    )


def format_sync_message(box_name: str, masked_mail: str, step: int, lang="ar") -> str:
    s1 = "⌛" if step == 1 else ("✔️" if step > 1 else "🔘")
    s2 = "⌛" if step == 2 else ("✔️" if step > 2 else "🔘")
    s3 = "⌛" if step == 3 else ("✔️" if step > 3 else "🔘")
    if lang == "en":
        return (
            f"🏴 <b>Cloud Sync Portal | {box_name}</b> 🔌\n\n"
            f"<blockquote>"
            f"🖤 <b>Account:</b> <code>{masked_mail}</code>\n"
            f"{s1} <b>① Connecting & activating Quest on Google Play...</b>\n"
            f"{s2} <b>② Authenticating and extracting API session...</b>\n"
            f"{s3} <b>③ Completing tasks & claiming Quest points...</b> ⚙️\n"
            f"</blockquote>\n\n"
            f"🛡️ <b>Operation is fully encrypted and secure...</b>"
        )
    return (
        f"🏴 <b>بوابة المزامنة السحابية | {box_name}</b> 🔌\n\n"
        f"<blockquote>"
        f"🖤 <b>الحساب:</b> <code>{masked_mail}</code>\n"
        f"{s1} <b>① جاري الاتصال وتفعيل الصندوق في Google Play...</b>\n"
        f"{s2} <b>② جاري توثيق الحساب واستخراج جلسة API...</b>\n"
        f"{s3} <b>③ جاري إتمام المهام واستلام نقاط الصندوق...</b> ⚙️\n"
        f"</blockquote>\n\n"
        f"🛡️ <b>العملية مشفرة وتتم عبر بروتوكولات آمنة...</b>"
    )


async def generate_leaderboard_text(user_id: int, lang: str):
    top_users = list(users_coll.find({"invites": {"$gt": 0}}).sort("invites", -1).limit(10))
    current_user = users_coll.find_one({"user_id": user_id}) or {}
    my_invites = current_user.get("invites", 0)
    my_rank = users_coll.count_documents({"invites": {"$gt": my_invites}}) + 1

    medals = ["🥇", "🥈", "🥉", "❹", "❺", "❻", "❼", "❽", "❾", "❿"]
    lb_text = ""
    tenth_invites = 0

    for i, u in enumerate(top_users):
        if i == 9:
            tenth_invites = u.get("invites", 0)
        name = f"@{u.get('username')}" if u.get('username') else u.get('first_name', "مجهول")
        lb_text += f"{medals[i]} {name}\n └ {u.get('invites', 0)} 👤\n\n"

    if not lb_text:
        lb_text = "لا يوجد متصدرين بعد." if lang == "ar" else "No leaders yet."

    gap_text = ""
    if my_rank > 10:
        gap = max(1, (tenth_invites - my_invites) + 1)
        gap_text = f"🚀 تفصلك {gap} للدخول في قائمة الـ Top 10.\n" if lang == "ar" else f"🚀 You need {gap} more to enter the Top 10.\n"

    if lang == "en":
        return f"🏆 <b>Leaderboard • Top 10</b>\n\n<blockquote>🎁 Reward System: Earn +2 🌚 for every friend you invite!</blockquote>\n\n<blockquote>{lb_text.strip()}</blockquote>\n\n📈 <b>Your Account Stats:</b>\n<blockquote>🎯 Current Rank: #{my_rank}\n👥 Total Referrals: {my_invites}\n{gap_text.strip()}</blockquote>"
    return f"<b>لوحة المتصدرين • Top 10 🏆</b>\n\n<blockquote>🎁 نظام المكافآت: اكسب +2 🌑 عن كل صديق تدعوه للبوت!</blockquote>\n\n<blockquote>{lb_text.strip()}</blockquote>\n\n📈 <b>إحصائيات حسابك:</b>\n<blockquote>🎯 المركز الحالي: #{my_rank}\n👥 إجمالي إحالاتك: {my_invites}\n{gap_text.strip()}</blockquote>"


def get_leaderboard_kb(lang: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🎁 Invite Friends & Earn Tokens 🔗" if lang == "en" else "🎁 دعوة الأصدقاء واكسب توكنات 🔗", callback_data="earn_invite", style="success")],
        [
            InlineKeyboardButton(text="🔄 Refresh" if lang == "en" else "🔄 تحديث", callback_data="refresh_lb", style="primary"),
            InlineKeyboardButton(text="🔙 Main Menu" if lang == "en" else "🔙 القائمة الرئيسية", callback_data="earn_back", style="danger")
        ]
    ])


# --- لوحة تحكم الأدمن الرئيسي والأدمن المحدود ---
def get_main_admin_kb():
    err_count = errors_coll.count_documents({})
    sub_count = sub_admins_coll.count_documents({})
    sp_count = len(get_active_sponsor_channels())
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="🛡️ إضافة قناة إجبارية", callback_data="adm_add_man", style="success"),
            InlineKeyboardButton(text="🗑️ حذف قناة إجبارية", callback_data="adm_del_man", style="danger")
        ],
        [
            InlineKeyboardButton(text=f"💎 قنوات الرعاية المؤقتة ({sp_count})", callback_data="adm_sponsors_menu", style="primary"),
            InlineKeyboardButton(text="🗑️ حذف قناة رعاية", callback_data="adm_del_spo", style="danger")
        ],
        [InlineKeyboardButton(text="🎮 إدارة إنجازات الألعاب", callback_data="adm_games", style="primary")],
        [
            InlineKeyboardButton(text="📦 إضافة لعبة جديدة", callback_data="adm_add_game", style="success"),
            InlineKeyboardButton(text="❌ حذف لعبة", callback_data="adm_del_game", style="danger")
        ],
        [
            InlineKeyboardButton(text="💰 شحن رصيد مستخدم", callback_data="admin_charge_user", style="success"),
            InlineKeyboardButton(text="🎟️ إنشاء أكواد هدايا", callback_data="admin_create_promo", style="primary")
        ],
        [
            InlineKeyboardButton(text=f"👤 إضافة أدمن محدود ({sub_count})", callback_data="adm_add_sub", style="success"),
            InlineKeyboardButton(text="🚫 حذف أدمن محدود", callback_data="adm_del_sub", style="danger")
        ],
        [
            InlineKeyboardButton(text="📈 الإحصائيات الشاملة", callback_data="adm_stats", style="primary"),
            InlineKeyboardButton(text="🚦 نظام الطابور", callback_data="adm_queue", style="primary")
        ],
        [InlineKeyboardButton(text=f"📸 سجل صور الأخطاء ({err_count})", callback_data="adm_err_logs:0", style="danger")]
    ])


def get_limited_admin_kb():
    sp_count = len(get_active_sponsor_channels())
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="👥 عدد مستخدمي البوت", callback_data="subadm_users_count", style="primary"),
            InlineKeyboardButton(text="🎟️ إنشاء كود برومو", callback_data="subadm_create_promo", style="success")
        ],
        [
            InlineKeyboardButton(text=f"📢 إضافة قناة رعاية مؤقتة ({sp_count})", callback_data="subadm_add_sponsor", style="success"),
            InlineKeyboardButton(text="🗑️ حذف قناة رعاية", callback_data="subadm_del_sponsor", style="danger")
        ],
        [InlineKeyboardButton(text="📋 عرض قنوات الرعاية النشطة", callback_data="subadm_list_sponsors", style="primary")]
    ])


async def show_admin_panel(target, user_id: int = None):
    uid = user_id or (target.from_user.id if hasattr(target, "from_user") else None)
    active_sp = get_active_sponsor_channels()

    if uid and is_limited_admin(uid):
        users_count = users_coll.count_documents({})
        sp_lines = "\n".join(
            [f"• <code>{escape(c['channel'])}</code> (+{c['reward']} 🌑 | ينتهي خلال: <b>{format_remaining_time(c['expires_at'])}</b>)" for c in active_sp]
        ) if active_sp else "لا توجد قنوات رعاية نشطة حالياً."
        text = (
            f"🛡️ <b>لوحة تحكم الأدمن المحدود</b>\n\n"
            f"👥 <b>عدد مستخدمي البوت الحالي:</b> <code>{users_count}</code>\n"
            f"📢 <b>قنوات الرعاية النشطة ({len(active_sp)}):</b>\n{sp_lines}\n\n"
            f"<b>الصلاحيات المتاحة لك:</b>\n"
            f"• معرفة عدد مستخدمي البوت\n"
            f"• إنشاء أكواد برومو\n"
            f"• إضافة وحذف قنوات رعاية بمدة محددة (تُحذف تلقائياً عند انتهاء الوقت)"
        )
        kb = get_limited_admin_kb()
        if isinstance(target, Message):
            await target.answer(text, reply_markup=kb, parse_mode="HTML")
        elif isinstance(target, CallbackQuery):
            try:
                await target.message.edit_text(text, reply_markup=kb, parse_mode="HTML")
            except Exception:
                await target.message.answer(text, reply_markup=kb, parse_mode="HTML")
        return

    users_count = users_coll.count_documents({})
    accs_count = accounts_coll.count_documents({})
    sub_count = sub_admins_coll.count_documents({})
    m, _ = get_chans()
    tm = "\n".join(m) if m else "لا يوجد ✖️"
    ts = "\n".join(
        [f"• <code>{escape(c['channel'])}</code> (+{c['reward']} 🌑 | المتبقي: <b>{format_remaining_time(c['expires_at'])}</b>)" for c in active_sp]
    ) if active_sp else "لا يوجد ✖️"
    text = (
        f"⚙️ <b>لوحة تحكم الإدارة (Admin Panel)</b>\n\n"
        f"◾ <b>إجمالي المستخدمين: {users_count}</b>\n"
        f"🗃️ <b>الجلسات المحفوظة: {accs_count}</b>\n"
        f"👤 <b>الأدمن المحدودون: {sub_count}</b>\n\n"
        f"🏴 <b>القنوات الإجبارية (لتشغيل البوت):</b>\n{tm}\n\n"
        f"📢 <b>قنوات الرعاية المؤقتة (تُحذف تلقائياً):</b>\n{ts}\n\n"
        f"<b>اختر الإجراء المطلوب من القائمة أدناه:</b>"
    )

    if isinstance(target, Message):
        await target.answer(text, reply_markup=get_main_admin_kb(), parse_mode="HTML")
    elif isinstance(target, CallbackQuery):
        if target.message.photo:
            try:
                await target.message.delete()
            except Exception:
                pass
            await target.message.answer(text, reply_markup=get_main_admin_kb(), parse_mode="HTML")
        else:
            await target.message.edit_text(text, reply_markup=get_main_admin_kb(), parse_mode="HTML")


@dp.message(Command("admin"))
async def admin_panel_cmd(message: Message, state: FSMContext):
    if not is_any_admin(message.from_user.id):
        return
    await state.clear()
    await show_admin_panel(message, user_id=message.from_user.id)


@dp.callback_query(F.data == "admin_home")
async def admin_home_cb(call: CallbackQuery, state: FSMContext):
    if not is_any_admin(call.from_user.id):
        return
    await state.clear()
    await show_admin_panel(call, user_id=call.from_user.id)


# --- أزرار الأدمن المحدود وإدارة قنوات الرعاية المؤقتة ---
@dp.callback_query(F.data == "subadm_users_count")
async def subadm_users_count_cb(call: CallbackQuery):
    if not is_any_admin(call.from_user.id):
        return
    users_count = users_coll.count_documents({})
    await call.answer(f"👥 إجمالي مستخدمي البوت: {users_count}", show_alert=True)


@dp.callback_query(F.data == "subadm_create_promo")
async def subadm_create_promo_cb(call: CallbackQuery, state: FSMContext):
    if not is_any_admin(call.from_user.id):
        return
    await state.set_state(AdminFlow.waiting_for_promo_creation)
    await call.message.edit_text(
        "🎟️ <b>أرسل الكود، القيمة، والعدد (الكود القيمة العدد):</b>\nمثال: <code>FREE5 5 100</code>",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="🔙 رجوع", callback_data="admin_home", style="danger")]]),
        parse_mode="HTML"
    )


@dp.callback_query(F.data.in_(["subadm_add_sponsor", "adm_sponsors_menu"]))
async def subadm_add_sponsor_cb(call: CallbackQuery, state: FSMContext):
    if not is_any_admin(call.from_user.id):
        return
    await state.set_state(AdminFlow.waiting_for_sub_add_sponsor)
    await call.message.edit_text(
        "📢 <b>إضافة قناة رعاية بمدة محددة (تُحذف تلقائياً عند انتهاء الوقت):</b>\n\n"
        "أرسل البيانات بالصيغة التالية:\n"
        "<code>@ChannelUsername|المدة|المكافأة|الاسم_الاختياري</code>\n\n"
        "<b>أمثلة للمدة:</b>\n"
        "• <code>30m</code> أو <code>30د</code> = 30 دقيقة\n"
        "• <code>12h</code> أو <code>12س</code> = 12 ساعة\n"
        "• <code>3d</code> أو <code>3ي</code> = 3 أيام\n\n"
        "<b>مثال كامل:</b>\n"
        "<code>@PlayPointsDeals|24h|2|Play Points Deals</code>",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="🔙 رجوع", callback_data="admin_home", style="danger")]]),
        parse_mode="HTML"
    )


@dp.message(AdminFlow.waiting_for_sub_add_sponsor)
async def subadm_add_sponsor_process(message: Message, state: FSMContext):
    if not is_any_admin(message.from_user.id):
        return
    raw_lines = [ln.strip() for ln in (message.text or "").strip().splitlines() if ln.strip()]
    added_docs = []
    errors = []

    for line in raw_lines:
        parts = [p.strip() for p in line.split("|")]
        if len(parts) < 2:
            errors.append(f"صيغة غير مكتملة في: <code>{escape(line)}</code>")
            continue
        ch_raw = parts[0]
        dur_sec = parse_duration_to_seconds(parts[1])
        if not dur_sec:
            errors.append(f"مدة غير صالحة في: <code>{escape(line)}</code> (استخدم مثل 30m أو 12h أو 3d)")
            continue
        reward = 2
        if len(parts) >= 3 and parts[2].isdigit() and int(parts[2]) > 0:
            reward = int(parts[2])
        title = parts[3] if len(parts) >= 4 else ""
        doc = add_timed_sponsor_channel(ch_raw, dur_sec, reward, message.from_user.id, title=title)
        added_docs.append(doc)

    await state.clear()
    if added_docs:
        summary = "\n".join(
            [
                f"• <code>{escape(d['channel'])}</code> | مكافأة: <b>+{d['reward']} 🌑</b> | مدة الحذف التلقائي: <b>{format_remaining_time(d['expires_at'])}</b>"
                for d in added_docs
            ]
        )
        await message.answer(
            f"✅ <b>تمت إضافة قناة الرعاية المؤقتة وسيتم حذفها تلقائياً عند انتهاء الوقت:</b>\n\n{summary}",
            parse_mode="HTML"
        )
    if errors:
        await message.answer("⚠️ <b>تنبيهات:</b>\n" + "\n".join(errors), parse_mode="HTML")

    await show_admin_panel(message, user_id=message.from_user.id)


@dp.callback_query(F.data.in_(["subadm_del_sponsor", "adm_del_spo"]))
async def subadm_del_sponsor_cb(call: CallbackQuery, state: FSMContext):
    if not is_any_admin(call.from_user.id):
        return
    active = get_active_sponsor_channels()
    if not active:
        await call.answer("✖️ لا توجد قنوات رعاية نشطة حالياً.", show_alert=True)
        return
    btns = []
    for c in active:
        btns.append([
            InlineKeyboardButton(
                text=f"🗑️ {c['channel']} ({format_remaining_time(c['expires_at'])})",
                callback_data=f"del_sp_now:{c['channel']}",
                style="danger"
            )
        ])
    btns.append([InlineKeyboardButton(text="🔙 رجوع", callback_data="admin_home", style="primary")])
    await call.message.edit_text(
        "🗑️ <b>اختر قناة الرعاية المراد حذفها فوراً:</b>",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=btns),
        parse_mode="HTML"
    )


@dp.callback_query(F.data.startswith("del_sp_now:"))
async def del_sp_now_cb(call: CallbackQuery):
    if not is_any_admin(call.from_user.id):
        return
    ch_name = call.data.split(":", 1)[1]
    deleted = delete_sponsor_channel(ch_name)
    if deleted:
        await call.answer(f"✔️ تم حذف {ch_name}", show_alert=True)
    else:
        await call.answer("✖️ القناة غير موجودة بالفعل.", show_alert=True)
    await show_admin_panel(call, user_id=call.from_user.id)


@dp.callback_query(F.data == "subadm_list_sponsors")
async def subadm_list_sponsors_cb(call: CallbackQuery):
    if not is_any_admin(call.from_user.id):
        return
    active = get_active_sponsor_channels()
    if not active:
        await call.answer("لا توجد قنوات رعاية نشطة حالياً.", show_alert=True)
        return
    lines = "\n".join(
        [f"📢 <code>{escape(c['channel'])}</code> — <b>+{c['reward']} 🌑</b> — يحذف بعد: <b>{format_remaining_time(c['expires_at'])}</b>" for c in active]
    )
    await call.message.edit_text(
        f"📋 <b>قنوات الرعاية المؤقتة النشطة:</b>\n\n{lines}",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="🔙 رجوع", callback_data="admin_home", style="danger")]]),
        parse_mode="HTML"
    )


# --- إضافة وحذف الأدمن المحدود (للأدمن الرئيسي فقط) ---
@dp.callback_query(F.data == "adm_add_sub")
async def adm_add_sub_cb(call: CallbackQuery, state: FSMContext):
    if not is_main_admin(call.from_user.id):
        await call.answer("✖️ هذا الإجراء مخصص للأدمن الرئيسي فقط.", show_alert=True)
        return
    await state.set_state(AdminFlow.waiting_for_add_sub_admin)
    await call.message.edit_text(
        "👤 <b>أرسل آيدي (ID) المستخدم المراد إضافته كأدمن محدود:</b>\n"
        "<i>صلاحياته: معرفة عدد المستخدمين + إنشاء أكواد برومو + إضافة/حذف قنوات رعاية مؤقتة.</i>",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="🔙 رجوع", callback_data="admin_home", style="danger")]]),
        parse_mode="HTML"
    )


@dp.message(AdminFlow.waiting_for_add_sub_admin)
async def adm_add_sub_process(message: Message, state: FSMContext):
    if not is_main_admin(message.from_user.id):
        return
    raw = (message.text or "").strip()
    if not raw.isdigit():
        await message.answer("✖️ <b>يرجى إرسال رقم آيدي صحيح (أرقام فقط).</b>", parse_mode="HTML")
        return
    sub_id = int(raw)
    if sub_id == ADMIN_ID:
        await message.answer("✖️ <b>هذا هو آيدي الأدمن الرئيسي بالفعل.</b>", parse_mode="HTML")
        await state.clear()
        return
    add_limited_admin(sub_id)
    await state.clear()
    await message.answer(
        f"✅ <b>تمت إضافة الأدمن المحدود بنجاح!</b>\n"
        f"🆔 الآيدي: <code>{sub_id}</code>\n"
        f"🔐 الصلاحيات: <b>عدد المستخدمين + أكواد برومو + قنوات رعاية مؤقتة</b>.",
        parse_mode="HTML"
    )
    await show_admin_panel(message, user_id=message.from_user.id)


@dp.callback_query(F.data == "adm_del_sub")
async def adm_del_sub_cb(call: CallbackQuery, state: FSMContext):
    if not is_main_admin(call.from_user.id):
        await call.answer("✖️ هذا الإجراء مخصص للأدمن الرئيسي فقط.", show_alert=True)
        return
    subs = list(sub_admins_coll.find({}))
    subs_txt = "\n".join([f"• <code>{s['user_id']}</code>" for s in subs]) if subs else "لا يوجد أدمن محدودون حالياً."
    await state.set_state(AdminFlow.waiting_for_del_sub_admin)
    await call.message.edit_text(
        f"🚫 <b>أرسل آيدي الأدمن المحدود المراد إزالته:</b>\n\n{subs_txt}",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="🔙 رجوع", callback_data="admin_home", style="danger")]]),
        parse_mode="HTML"
    )


@dp.message(AdminFlow.waiting_for_del_sub_admin)
async def adm_del_sub_process(message: Message, state: FSMContext):
    if not is_main_admin(message.from_user.id):
        return
    raw = (message.text or "").strip()
    if not raw.isdigit():
        await message.answer("✖️ <b>يرجى إرسال رقم آيدي صحيح.</b>", parse_mode="HTML")
        return
    removed = remove_limited_admin(int(raw))
    await state.clear()
    if removed:
        await message.answer(f"✅ <b>تمت إزالة الأدمن المحدود</b> <code>{raw}</code>.", parse_mode="HTML")
    else:
        await message.answer(f"✖️ <b>لم يتم العثور على أدمن محدود بهذا الآيدي:</b> <code>{raw}</code>", parse_mode="HTML")
    await show_admin_panel(message, user_id=message.from_user.id)


@dp.callback_query(F.data.startswith("adm_err_logs:"))
async def adm_err_logs_cb(call: CallbackQuery):
    if not is_main_admin(call.from_user.id):
        return
    idx = int(call.data.split(":")[1])
    logs = list(errors_coll.find({}).sort("ts", -1).limit(50))
    total = len(logs)

    if total == 0:
        await call.answer("✔️ لا توجد أي صور أخطاء مسجلة حالياً!", show_alert=True)
        return

    idx = max(0, min(idx, total - 1))
    item = logs[idx]
    caption = (
        f"📸 <b>سجل صور الأخطاء ({idx + 1} من {total})</b>\n\n"
        f"<blockquote>"
        f"👤 <b>المستخدم:</b> <code>{item.get('user_id')}</code>\n"
        f"📧 <b>الحساب:</b> <code>{escape(str(item.get('email', '')))}</code>\n"
        f"📍 <b>المرحلة:</b> <b>{escape(str(item.get('stage', '')))}</b>\n"
        f"✖️ <b>السبب:</b> <b>{escape(str(item.get('reason', '')))}</b>\n"
        f"🕒 <b>الوقت:</b> <code>{item.get('time', '')}</code>"
        f"</blockquote>\n"
        f"🔗 <code>{escape(str(item.get('url', '')))}</code>"
    )

    nav_row = []
    if idx > 0:
        nav_row.append(InlineKeyboardButton(text="➡️ أحدث", callback_data=f"adm_err_logs:{idx - 1}", style="primary"))
    if idx + 1 < total:
        nav_row.append(InlineKeyboardButton(text="⬅️ أقدم", callback_data=f"adm_err_logs:{idx + 1}", style="primary"))

    kb_rows = []
    if nav_row:
        kb_rows.append(nav_row)
    kb_rows.append([InlineKeyboardButton(text="🗑️ مسح جميع صور الأخطاء", callback_data="adm_clear_errs", style="danger")])
    kb_rows.append([InlineKeyboardButton(text="🔙 رجوع للوحة الأدمن", callback_data="admin_home", style="primary")])
    kb = InlineKeyboardMarkup(inline_keyboard=kb_rows)

    try:
        if call.message.photo:
            await call.message.edit_media(
                media=InputMediaPhoto(media=item["file_id"], caption=caption, parse_mode="HTML"),
                reply_markup=kb
            )
        else:
            await call.message.delete()
            await call.message.answer_photo(photo=item["file_id"], caption=caption, reply_markup=kb, parse_mode="HTML")
    except Exception as e:
        await call.answer(f"تعذر عرض الصورة: {e}", show_alert=True)


@dp.callback_query(F.data == "adm_clear_errs")
async def adm_clear_errs_cb(call: CallbackQuery, state: FSMContext):
    if not is_main_admin(call.from_user.id):
        return
    errors_coll.delete_many({})
    await call.answer("✔️ تم مسح سجل صور الأخطاء بالكامل!", show_alert=True)
    await show_admin_panel(call, user_id=call.from_user.id)


async def refresh_queue_menu(message_or_call):
    mx = get_max_concurrent()
    status = f"🔴 مشغول ({active_logins}/{mx})" if active_logins >= mx else f"🟢 متاح ({active_logins}/{mx})"
    t = (
        f"🚦 <b>التحكم في الطابور السحابي:</b>\n\n"
        f"الحالة: {status}\n"
        f"الحد الأقصى للمزامنة في نفس الوقت: {mx}\n\n"
        f"يمكنك تحديد عدد الأشخاص الذين يمكنهم العمل في نفس الوقت:"
    )
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="➕ زيادة العدد", callback_data="adm_q_up", style="success"),
            InlineKeyboardButton(text="➖ تقليل العدد", callback_data="adm_q_down", style="danger")
        ],
        [InlineKeyboardButton(text="🔙 رجوع", callback_data="admin_home", style="primary")]
    ])
    if isinstance(message_or_call, CallbackQuery):
        await message_or_call.message.edit_text(t, reply_markup=kb, parse_mode="HTML")
    else:
        await message_or_call.edit_text(t, reply_markup=kb, parse_mode="HTML")


@dp.callback_query(F.data.startswith("adm_"))
async def adm_cbs(call: CallbackQuery, state: FSMContext):
    if not is_main_admin(call.from_user.id):
        return
    d = call.data
    if d == "adm_add_man":
        await state.set_state(AdminFlow.waiting_for_add_man)
        await call.message.edit_text("➕ <b>أرسل الآن معرف القناة الإجبارية للإضافة (مثال: @CloudXChannel):</b>", parse_mode="HTML")
    elif d == "adm_del_man":
        await state.set_state(AdminFlow.waiting_for_del_man)
        await call.message.edit_text("✖️ <b>أرسل معرف القناة الإجبارية المراد إزالتها:</b>", parse_mode="HTML")
    elif d == "adm_add_game":
        await state.set_state(AdminFlow.waiting_for_add_game)
        await call.message.edit_text("➕ <b>أرسل بيانات اللعبة بالشكل التالي:</b>\n\n<code>ID|Name|Package|Sig</code>", parse_mode="HTML")
    elif d == "adm_del_game":
        await state.set_state(AdminFlow.waiting_for_del_game)
        games = get_all_games()
        g_list = "\n".join([f"◾ <b>{g['name']}</b> ➡️ ID: <code>{g['box_id']}</code>" for g in games]) if games else "لا توجد ألعاب حالياً."
        await call.message.edit_text(f"✖️ <b>أرسل ID اللعبة المراد حذفها:</b>\n\nالألعاب المتوفرة:\n{g_list}", parse_mode="HTML")
    elif d == "adm_games":
        games = get_all_games()
        btns = [[InlineKeyboardButton(text=f"⚙️ {g['name']}", callback_data=f"mg_game:{g['box_id']}", style="primary")] for g in games]
        btns.append([InlineKeyboardButton(text="🔙 رجوع", callback_data="admin_home", style="danger")])
        await call.message.edit_text("🎮 <b>اختر اللعبة لإدارة إنجازاتها:</b>", reply_markup=InlineKeyboardMarkup(inline_keyboard=btns), parse_mode="HTML")
    elif d == "adm_stats":
        s = settings_coll.find_one({"_id": "bot_stats"}) or {"success_syncs": 0, "failed_syncs": 0, "total_syncs": 0}
        total, succ, fail = s.get("total_syncs", 0), s.get("success_syncs", 0), s.get("failed_syncs", 0)
        rate = round((succ / total * 100), 1) if total > 0 else 0
        t = (
            f"📊 <b>إحصائيات البوت:</b>\n\n"
            f"👥 إجمالي المستخدمين: {users_coll.count_documents({})}\n"
            f"🗃️ الجلسات المحفوظة: {accounts_coll.count_documents({})}\n"
            f"📢 قنوات الرعاية النشطة: {len(get_active_sponsor_channels())}\n\n"
            f"🔄 إجمالي عمليات المزامنة: {total}\n"
            f"✔️ عمليات ناجحة: {succ}\n"
            f"✖️ عمليات فاشلة: {fail}\n"
            f"📈 <b>نسبة النجاح: {rate}%</b>"
        )
        await call.message.edit_text(t, reply_markup=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="🔙 رجوع", callback_data="admin_home", style="danger")]]), parse_mode="HTML")
    elif d == "adm_queue":
        await refresh_queue_menu(call)


@dp.callback_query(F.data.in_(["adm_q_up", "adm_q_down"]))
async def adm_q_adjust(call: CallbackQuery):
    if not is_main_admin(call.from_user.id):
        return
    mx = get_max_concurrent()
    if call.data == "adm_q_up":
        set_max_concurrent(mx + 1)
    elif call.data == "adm_q_down" and mx > 1:
        set_max_concurrent(mx - 1)
    await refresh_queue_menu(call)


@dp.callback_query(F.data.startswith("mg_"))
async def manage_game_cbs(call: CallbackQuery):
    if not is_main_admin(call.from_user.id):
        return
    parts = call.data.split(":")
    action, bid = parts[0], parts[1]
    g = get_game_by_id(bid) or {}
    act_t = g.get("active", [])

    if action == "mg_game":
        if not g.get("all", []):
            await call.answer("اللعبة ليس بها إنجازات! قم بتسجيل الدخول بها مرة واحدة ليقوم البوت بسحبها تلقائياً.", show_alert=True)
            return
        btns = []
        for t in g["all"]:
            is_act = t["id"] in act_t
            st = "✅" if is_act else "❌"
            btns.append([InlineKeyboardButton(text=f"{st} {t['title'][:30]}", callback_data=f"mg_tog:{bid}:{t['id']}", style="success" if is_act else "danger")])
        btns.append([InlineKeyboardButton(text="🔙 رجوع", callback_data="adm_games", style="primary")])
        await call.message.edit_text(f"🎮 <b>إنجازات اللعبة: {g['name']}</b>\nاضغط على الإنجاز لتفعيله أو إيقافه.", reply_markup=InlineKeyboardMarkup(inline_keyboard=btns), parse_mode="HTML")

    elif action == "mg_tog":
        aid = parts[2]
        if aid in act_t:
            act_t.remove(aid)
        else:
            act_t.append(aid)
        g["active"] = act_t
        save_games_state()
        btns = []
        for t in g.get("all", []):
            is_act = t["id"] in act_t
            st = "✅" if is_act else "❌"
            btns.append([InlineKeyboardButton(text=f"{st} {t['title'][:30]}", callback_data=f"mg_tog:{bid}:{t['id']}", style="success" if is_act else "danger")])
        btns.append([InlineKeyboardButton(text="🔙 رجوع", callback_data="adm_games", style="primary")])
        try:
            await call.message.edit_reply_markup(reply_markup=InlineKeyboardMarkup(inline_keyboard=btns))
        except Exception:
            pass


@dp.message(AdminFlow.waiting_for_add_game)
async def adm_add_game_p(msg: Message, state: FSMContext):
    if not is_main_admin(msg.from_user.id):
        return
    try:
        b_id, name, pkg, sig = (msg.text or "").strip().split("|")
        clean_sig = sig.replace(":", "").replace(" ", "").lower().strip()
        new_game = {"box_id": b_id.strip(), "name": name.strip(), "package": pkg.strip(), "sig": clean_sig, "all": [], "active": []}
        GAMES_STORE.append(new_game)
        save_games_state()
        await msg.answer(f"✔️ <b>تمت إضافة اللعبة {name.strip()} بنجاح!</b>", parse_mode="HTML")
    except Exception:
        await msg.answer("✖️ صيغة خاطئة! استخدم: ID|Name|Package|Sig")
    await state.clear()
    await show_admin_panel(msg, user_id=msg.from_user.id)


@dp.message(AdminFlow.waiting_for_del_game)
async def adm_del_game_p(msg: Message, state: FSMContext):
    if not is_main_admin(msg.from_user.id):
        return
    b_id = (msg.text or "").strip()
    global GAMES_STORE
    before = len(GAMES_STORE)
    GAMES_STORE = [g for g in GAMES_STORE if str(g.get("box_id")) != str(b_id)]
    if len(GAMES_STORE) < before:
        save_games_state()
        await msg.answer(f"✔️ <b>تم حذف اللعبة ({b_id}) بنجاح!</b>", parse_mode="HTML")
    else:
        await msg.answer(f"✖️ <b>لم يتم العثور على لعبة بهذا المعرف: {b_id}</b>", parse_mode="HTML")
    await state.clear()
    await show_admin_panel(msg, user_id=msg.from_user.id)


@dp.message(AdminFlow.waiting_for_add_man)
async def adm_add_man_p(msg: Message, state: FSMContext):
    if not is_main_admin(msg.from_user.id):
        return
    save_chan("man", (msg.text or "").strip())
    await msg.answer("✔️ تمت الإضافة.")
    await state.clear()
    await show_admin_panel(msg, user_id=msg.from_user.id)


@dp.message(AdminFlow.waiting_for_del_man)
async def adm_del_man_p(msg: Message, state: FSMContext):
    if not is_main_admin(msg.from_user.id):
        return
    save_chan("man", (msg.text or "").strip(), False)
    await msg.answer("✔️ تم الحذف.")
    await state.clear()
    await show_admin_panel(msg, user_id=msg.from_user.id)


@dp.callback_query(F.data == "admin_charge_user")
async def admin_charge_btn(call: CallbackQuery, state: FSMContext):
    if not is_main_admin(call.from_user.id):
        return
    await state.set_state(AdminFlow.waiting_for_charge)
    await call.message.edit_text("💳 <b>أرسل معرف المستخدم والمبلغ بهذا الشكل (المعرف المبلغ):</b>", parse_mode="HTML")


@dp.message(AdminFlow.waiting_for_charge)
async def admin_process_charge(message: Message, state: FSMContext):
    if not is_main_admin(message.from_user.id):
        return
    try:
        parts = (message.text or "").split()
        uid, amount = int(parts[0]), int(parts[1])
        users_coll.update_one({"user_id": uid}, {"$inc": {"tokens": amount}}, upsert=True)
        await message.answer(f"✔️ <b>تم شحن {amount} توكن للمستخدم {uid} بنجاح!</b>", parse_mode="HTML")
    except Exception:
        await message.answer("✖️ <b>صيغة خاطئة! أرسل (المعرف المبلغ).</b>", parse_mode="HTML")
    await state.clear()
    await show_admin_panel(message, user_id=message.from_user.id)


@dp.callback_query(F.data == "admin_create_promo")
async def admin_create_promo_btn(call: CallbackQuery, state: FSMContext):
    if not is_any_admin(call.from_user.id):
        return
    await state.set_state(AdminFlow.waiting_for_promo_creation)
    await call.message.edit_text("🎟️ <b>أرسل الكود، القيمة، والعدد (الكود القيمة العدد):</b>\nمثال: <code>FREE5 5 100</code>", parse_mode="HTML")


@dp.message(AdminFlow.waiting_for_promo_creation)
async def admin_process_promo_creation(message: Message, state: FSMContext):
    if not is_any_admin(message.from_user.id):
        return
    try:
        parts = (message.text or "").split()
        code, amount = parts[0].strip(), int(parts[1])
        uses = int(parts[2]) if len(parts) > 2 else 1
        promo_coll.update_one({"code": code}, {"$set": {"amount": amount, "uses": uses, "used_by": []}}, upsert=True)
        await message.answer(
            f"✔️ <b>تم إنشاء كود الهدية!</b>\n"
            f"🎟️ الكود: <code>{escape(code)}</code>\n"
            f"💳 القيمة: <b>{amount} توكن</b>\n"
            f"👥 العدد: <b>{uses}</b>",
            parse_mode="HTML"
        )
    except Exception:
        await message.answer("✖️ <b>صيغة خاطئة! أرسل (الكود القيمة العدد).</b>", parse_mode="HTML")
    await state.clear()
    await show_admin_panel(message, user_id=message.from_user.id)


# --- طلب صندوق جديد ---
@dp.callback_query(F.data == "req_box")
async def request_box_cb(call: CallbackQuery, state: FSMContext):
    user = get_user(call.from_user.id)
    lang = user.get("lang", "ar")
    await state.set_state(BoxRequestFlow.waiting_for_photo)
    txt = "📸 Please send a clear photo showing the **tasks required in the box and the game name**:" if lang == "en" else "📸 يرجى إرسال صورة واضحة توضح **المهام المطلوبة في الصندوق واسم اللعبة**:"
    kb = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="✖️ Cancel" if lang == "en" else "✖️ إلغاء", callback_data="cancel", style="danger")]])
    await call.message.edit_text(txt, reply_markup=kb, parse_mode="HTML")


@dp.message(BoxRequestFlow.waiting_for_photo, F.photo)
async def process_box_photo(message: Message, state: FSMContext):
    user = get_user(message.from_user.id)
    lang = user.get("lang", "ar")
    photo_id = message.photo[-1].file_id
    uname = f"@{message.from_user.username}" if message.from_user.username else message.from_user.first_name
    caption = f"📥 <b>طلب صندوق جديد (يحتوي على المهام)!</b>\n👤 من: {uname} (<code>{message.from_user.id}</code>)"
    try:
        await bot.send_photo(ADMIN_ID, photo_id, caption=caption, parse_mode="HTML")
        txt = "✔️ Request sent to admin successfully! It will be reviewed soon." if lang == "en" else "✔️ تم إرسال طلبك للإدارة بنجاح! سيتم مراجعته وإضافة اللعبة قريباً."
        await message.answer(txt, parse_mode="HTML")
    except Exception:
        await message.answer("✖️ Error sending request." if lang == "en" else "✖️ حدث خطأ أثناء إرسال الطلب.", parse_mode="HTML")
    await state.clear()


@dp.message(BoxRequestFlow.waiting_for_photo)
async def process_box_invalid_photo(message: Message, state: FSMContext):
    user = get_user(message.from_user.id)
    lang = user.get("lang", "ar")
    await message.answer("✖️ Please send a **photo**." if lang == "en" else "✖️ الرجاء إرسال **صورة** فقط توضح المهام واسم اللعبة.", parse_mode="HTML")


# --- تسجيل الدخول الشامل والمحسّن ---
async def fill_and_submit_password(page, pwd_selector: str, password: str):
    pwd_el = page.locator(pwd_selector).first
    await pwd_el.wait_for(state="visible", timeout=10000)
    await pwd_el.click(force=True)
    await pwd_el.fill(password)
    await asyncio.sleep(0.15)
    val = await pwd_el.input_value()
    if val != password:
        await page.evaluate("""(pwd) => {
            const el = document.querySelector('input[type="password"], input[name="Passwd"], #password input');
            if (el) {
                el.focus();
                el.value = pwd;
                el.dispatchEvent(new Event('input', { bubbles: true }));
                el.dispatchEvent(new Event('change', { bubbles: true }));
            }
        }""", password)
    await asyncio.sleep(0.2)
    await page.keyboard.press("Enter")
    await asyncio.sleep(0.25)
    try:
        await page.evaluate("""() => {
            const btn = document.querySelector('#passwordNext button, #passwordNext, button[jsname="LgbsSe"]');
            if (btn) btn.click();
        }""")
    except Exception:
        pass


async def google_android_cloud_login(email: str, password: str, on_2fa_prompt, user_id: int, require_web_cookies: bool = False):
    if not require_web_cookies:
        try:
            direct_res = await asyncio.to_thread(gpsoauth.perform_master_login, email, password, "38918a453d071993")
            if isinstance(direct_res, dict) and direct_res.get("Token"):
                tok_direct = direct_res["Token"]
                save_acc(user_id, email, tok_direct)
                return {"status": "success", "oauth_token": tok_direct}
        except Exception:
            pass

    android_ua = "Mozilla/5.0 (Linux; Android 14; Pixel 8 Pro Build/UQ1A.231205.015; wv) AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/124.0.6367.82 Mobile Safari/537.36"
    pw_ctx = None
    browser = None
    context = None
    page = None
    try:
        pw_ctx = await async_playwright().start()
        browser = await pw_ctx.chromium.launch(
            headless=True,
            args=[
                "--disable-blink-features=AutomationControlled",
                "--no-sandbox",
                "--disable-dev-shm-usage",
                "--lang=en-US"
            ]
        )
        context = await browser.new_context(
            user_agent=android_ua,
            viewport={"width": 412, "height": 915},
            locale="en-US",
            timezone_id="America/New_York",
            extra_http_headers={
                "Accept-Language": "en-US,en;q=0.9",
                "Sec-CH-UA": '"Not-A.Brand";v="99", "Chromium";v="124", "Android WebView";v="124"',
                "Sec-CH-UA-Mobile": "?1",
                "Sec-CH-UA-Platform": '"Android"'
            }
        )
        page = await context.new_page()
        page.set_default_timeout(20000)

        await page.add_init_script("""
            Object.defineProperty(navigator, 'webdriver', {get: () => undefined});
            Object.defineProperty(navigator, 'platform', {get: () => 'Linux armv8l'});
            Object.defineProperty(navigator, 'language', {get: () => 'en-US'});
            Object.defineProperty(navigator, 'languages', {get: () => ['en-US', 'en']});
        """)

        captured_token = {"val": None}

        def _intercept_response(response):
            try:
                sc = response.headers.get("set-cookie", "")
                if "oauth_token=" in sc:
                    m = re.search(r'oauth_token=([^;\s]+)', sc)
                    if m and len(m.group(1)) > 10:
                        captured_token["val"] = m.group(1)
            except Exception:
                pass

        page.on("response", _intercept_response)

        await page.goto(
            "https://accounts.google.com/EmbeddedSetup?hl=en&gl=us&source=android&packagename=com.mergegames.gossipharbor",
            wait_until="domcontentloaded",
            timeout=25000
        )

        email_el = page.locator('input[type="email"], input[id="identifierId"]').first
        await email_el.wait_for(state="visible", timeout=20000)
        await email_el.click()
        await email_el.fill(email)
        await asyncio.sleep(0.2)
        await page.keyboard.press("Enter")
        try:
            await page.evaluate("""() => {
                const btn = document.querySelector('#identifierNext button, #identifierNext');
                if (btn) btn.click();
            }""")
        except Exception:
            pass

        pwd_visible = False
        skip_pwd_step = False
        pwd_selector = 'input[type="password"], input[name="Passwd"], #password input'

        for step_i in range(60):
            await asyncio.sleep(0.25)

            if captured_token["val"]:
                skip_pwd_step = True
                pwd_visible = True
                break

            if await page.locator(pwd_selector).first.is_visible():
                pwd_visible = True
                break

            cur_url = page.url
            body_txt = ""
            try:
                body_txt = await page.inner_text("body")
            except Exception:
                pass

            if any(k in body_txt for k in ["Couldn't find your Google Account", "Enter a valid email", "لم يتم العثور على حسابك"]):
                await log_error_screenshot(page, user_id, email, "مرحلة البريد الإلكتروني", "الإيميل غير موجود في جوجل")
                return {"status": "error", "message": "البريد الإلكتروني غير مسجل في جوجل أو مكتوب بشكل خاطئ."}

            if "challenge/selection" in cur_url or "Choose how you want to sign in" in body_txt:
                await page.evaluate("""() => {
                    const pwdOpt = document.querySelector('[data-challengetype="1"], [data-challengetype="12"], [data-challengetype="39"]');
                    if (pwdOpt) { pwdOpt.click(); return true; }
                    const items = document.querySelectorAll('li div[role="link"]');
                    for (const el of items) {
                        const t = (el.innerText || '').toLowerCase();
                        if (t.includes('password') || t.includes('كلمة المرور') || t.includes('tap yes')) {
                            el.click(); return true;
                        }
                    }
                    return false;
                }""")
                await asyncio.sleep(0.9)
                continue

            if any(k in cur_url for k in ["challenge/dp", "challenge/az"]) or any(k in body_txt for k in ["Tap Yes", "Match the number"]):
                pwd_visible = True
                skip_pwd_step = True
                break

            if "Type the text you hear or see" in body_txt or await page.locator('input[name="ca"], img#captchaimg').first.is_visible():
                if await handle_classic_google_captcha_if_present(page, context, user_id):
                    if await page.locator(pwd_selector).first.is_visible():
                        pwd_visible = True
                        break
                continue

            if await page.locator("iframe[src*='recaptcha']").first.is_visible() or "Confirm you're not a robot" in body_txt:
                if await handle_recaptcha_if_present(page, user_id):
                    if await page.locator(pwd_selector).first.is_visible():
                        pwd_visible = True
                        break
                continue

            if step_i in (12, 25, 40) and ("identifier" in cur_url or "EmbeddedSetup" in cur_url):
                try:
                    await page.evaluate("""() => {
                        const b = document.querySelector('#identifierNext button, #identifierNext, button[jsname="LgbsSe"]');
                        if (b) b.click();
                    }""")
                except Exception:
                    pass

        if not pwd_visible:
            await log_error_screenshot(page, user_id, email, "مرحلة ما بعد الإيميل", "لم يظهر حقل كلمة المرور أو توقف التحقق")
            return {"status": "error", "message": "تعذر الانتقال إلى حقل كلمة المرور. قد يتطلب الحساب تحققاً إضافياً أو تأكيداً من الهاتف."}

        if not skip_pwd_step:
            await fill_and_submit_password(page, pwd_selector, password)
            await asyncio.sleep(1.3)

        notified_2fa = False
        last_sent_num = None
        last_sent_phone = "جهازك"
        pwd_retry_count = 0

        for _ in range(220):
            await asyncio.sleep(0.25)

            if captured_token["val"]:
                break

            try:
                all_cookies = await context.cookies(["https://accounts.google.com", "https://google.com", "https://www.google.com"])
                tok_c = next((c["value"] for c in all_cookies if c["name"] == "oauth_token"), None)
                if tok_c:
                    captured_token["val"] = tok_c
                    break
            except Exception:
                pass

            cur_url = page.url
            body_txt = ""
            try:
                body_txt = await page.inner_text("body")
            except Exception:
                pass

            if any(k in body_txt for k in ["Wrong password", "كلمة المرور غير صحيحة", "Incorrect password"]):
                await log_error_screenshot(page, user_id, email, "مرحلة كلمة المرور", "كلمة المرور المدخلة خاطئة")
                return {"status": "wrong_password", "message": "كلمة المرور غير صحيحة."}

            if await page.locator(pwd_selector).first.is_visible():
                if ("Enter a password" in body_txt or "challenge/pwd" in cur_url) and pwd_retry_count < 2:
                    cur_val = await page.locator(pwd_selector).first.input_value()
                    if not cur_val:
                        pwd_retry_count += 1
                        await fill_and_submit_password(page, pwd_selector, password)
                        await asyncio.sleep(1.2)
                        continue

            if "Type the text you hear or see" in body_txt or await page.locator('input[name="ca"], img#captchaimg').first.is_visible():
                await handle_classic_google_captcha_if_present(page, context, user_id)
                if await page.locator(pwd_selector).first.is_visible():
                    await fill_and_submit_password(page, pwd_selector, password)
                continue

            if await page.locator("iframe[src*='recaptcha']").first.is_visible():
                await handle_recaptcha_if_present(page, user_id)
                if await page.locator(pwd_selector).first.is_visible():
                    await fill_and_submit_password(page, pwd_selector, password)
                continue

            if any(k in cur_url for k in ["challenge/dp", "challenge/az", "challenge/tp"]) or any(k in body_txt for k in ["Tap Yes", "Match the number", "Check your", "tap the number"]):
                dom_num = None
                try:
                    # البحث عن رقم التحقق المكون من رقمين أو ثلاثة في عناصر جوجل
                    for sel in [
                        "samp", "[data-challenge-number]",
                        "div[jsname='bN97Pc']", "span[jsname='bN97Pc']",
                        "strong", "b", "div[role='heading']"
                    ]:
                        els = await page.query_selector_all(sel)
                        for el in els:
                            t_n = (await el.inner_text()).strip()
                            if re.fullmatch(r"\d{2,3}", t_n):
                                dom_num = t_n
                                break
                        if dom_num:
                            break
                except Exception:
                    pass

                if not dom_num:
                    # البحث في نص الصفحة عن جملة تحتوي على رقم التحقق
                    m_num = re.search(r'(?:tap|press|select|choose|enter|match|رقم|اضغط|اختر)\D{0,20}\b(\d{2,3})\b', body_txt, re.IGNORECASE)
                    if m_num:
                        dom_num = m_num.group(1)
                    else:
                        m_b = re.search(r'\b(\d{2})\b', body_txt)
                        if m_b:
                            dom_num = m_b.group(1)

                match_num = dom_num if dom_num else "Yes"
                phone_name = last_sent_phone
                for pat in [r'on your ([^\n\r\.]+)', r'Check your ([^\n\r\.]+)']:
                    pm = re.search(pat, body_txt, re.IGNORECASE)
                    if pm and 2 <= len(pm.group(1).strip()) <= 45:
                        phone_name = pm.group(1).strip()
                        break

                if not notified_2fa or (last_sent_num == "Yes" and match_num != "Yes"):
                    await on_2fa_prompt(phone_name, match_num)
                    notified_2fa = True
                    last_sent_num = match_num
                    last_sent_phone = phone_name
                continue

            try:
                await page.evaluate("""() => {
                    if (document.querySelector('input[type="password"], input[type="email"], input[name="ca"]')) return false;
                    window.scrollTo(0, document.body.scrollHeight);
                    const direct = ['#signinconsentNext', 'div[jsname="OQ2Y6"]', 'div[jsname="uRHG6"]', '#next'];
                    for (const sel of direct) {
                        const el = document.querySelector(sel);
                        if (el) { el.click(); return true; }
                    }
                    const els = document.querySelectorAll('button, div[role="button"], span, a');
                    for (const el of els) {
                        const t = (el.innerText || el.textContent || '').trim().toLowerCase();
                        if (['agree', 'أوافق', 'accept', 'more', 'المزيد', 'continue', 'متابعة', 'i agree', 'skip', 'not now', 'تخطي', 'ليس الآن', 'try another way', 'cancel'].includes(t)) {
                            el.click();
                            return true;
                        }
                    }
                    return false;
                }""")
            except Exception:
                pass

        all_cookies = await context.cookies(["https://accounts.google.com", "https://google.com", "https://www.google.com"])
        token_val = captured_token["val"] or next((c["value"] for c in all_cookies if c["name"] == "oauth_token"), None)
        if token_val:
            save_acc(user_id, email, token_val, {"cookies": all_cookies})
            return {"status": "success", "oauth_token": token_val}

        await log_error_screenshot(page, user_id, email, "استخراج الجلسة النهائية", "لم يتم استخراج oauth_token بعد انتهاء المهلة")
        return {
            "status": "failed",
            "message": "لم يتم إكمال تسجيل الدخول خلال الوقت المحدد. تأكد من الموافقة على الإشعار في هاتفك ثم أعد المحاولة."
        }
    except Exception as e:
        await log_error_screenshot(page, user_id, email, "استثناء برمجي في المتصفح", str(e)[:80])
        return {"status": "error", "message": f"حدث خطأ أثناء الاتصال بخوادم جوجل: {str(e)[:90]}"}
    finally:
        for closer in [
            page.close() if page else None,
            context.close() if context else None,
            browser.close() if browser else None,
            pw_ctx.stop() if pw_ctx else None,
        ]:
            if closer is not None:
                try:
                    await closer
                except Exception:
                    pass


# --- مصادقة الألعاب ومزامنة الإنجازات ---
async def request_gms_game_oauth(client: httpx.AsyncClient, email: str, master_token: str, android_id: str, service: str, app_pkg: str, app_sig: str):
    payload = {
        "accountType": "HOSTED_OR_GOOGLE",
        "Email": email,
        "has_permission": "1",
        "EncryptedPasswd": master_token,
        "service": service,
        "source": "android",
        "androidId": android_id,
        "app": app_pkg,
        "client_sig": app_sig,
        "callerPkg": "com.google.android.gms",
        "callerSig": "38918a453d071993",
        "device_country": "us",
        "operatorCountry": "us",
        "lang": "en",
        "sdk_version": "34",
        "google_play_services_version": "241915000",
        "system_partition": "1",
    }
    headers = {
        "User-Agent": "GoogleAuth/1.4 (husky UQ1A.231205.015); gzip",
        "Content-Type": "application/x-www-form-urlencoded"
    }
    try:
        resp = await client.post("https://android.clients.google.com/auth", data=payload, headers=headers)
        if resp.status_code == 200:
            for line in resp.text.splitlines():
                if line.startswith("Auth="):
                    return line.split("=", 1)[1].strip()
    except Exception:
        pass
    return None


async def unlock_box_with_real_token(user_id: int, email: str, master_token: str, gsf_id: str, package_name: str, game_sig: str, box_id: str, client: httpx.AsyncClient):
    clean_sig = (game_sig or "").replace(":", "").replace(" ", "").lower().strip()
    clean_pkg = (package_name or "").strip()

    t_game, t_lite, t_fp = await asyncio.gather(
        request_gms_game_oauth(client, email, master_token, gsf_id, "oauth2:https://www.googleapis.com/auth/games", clean_pkg, clean_sig),
        request_gms_game_oauth(client, email, master_token, gsf_id, "oauth2:https://www.googleapis.com/auth/games_lite", clean_pkg, clean_sig),
        request_gms_game_oauth(client, email, master_token, gsf_id, "oauth2:https://www.googleapis.com/auth/games.firstparty https://www.googleapis.com/auth/games", "com.google.android.play.games", "38918a453d071993"),
        return_exceptions=True
    )

    access_token = None
    active_pkg = clean_pkg
    active_sig = clean_sig

    if isinstance(t_game, str) and t_game:
        access_token = t_game
    elif isinstance(t_lite, str) and t_lite:
        access_token = t_lite
    elif isinstance(t_fp, str) and t_fp:
        access_token = t_fp
        active_pkg = "com.google.android.play.games"
        active_sig = "38918a453d071993"

    if not access_token:
        for sc, app_p, sig_p in [
            ("oauth2:https://www.googleapis.com/auth/games", clean_pkg, clean_sig),
            ("oauth2:https://www.googleapis.com/auth/games.firstparty", "com.google.android.play.games", "38918a453d071993"),
            ("androidmarket", "com.android.vending", "38918a453d071993"),
        ]:
            tok = await request_gms_game_oauth(client, email, master_token, gsf_id, sc, app_p, sig_p)
            if tok:
                access_token = tok
                active_pkg = app_p
                active_sig = sig_p
                break

    if not access_token:
        return {"status": "error", "msg": "✖️ فشل استخراج توكن Google Play Games."}

    # جلب بيانات اللاعب
    api_headers = {
        "Authorization": f"Bearer {access_token}",
        "Accept": "application/json",
        "User-Agent": "Android-Games/2024 (Pixel 9 Pro; Android 15)"
    }

    player_id = None
    try:
        r_me = await client.get("https://games.googleapis.com/games/v1/players/me", headers=api_headers)
        if r_me.status_code == 200:
            player_id = r_me.json().get("playerId")
    except Exception:
        pass

    game = get_game_by_id(box_id) or {}
    active_ids = game.get("active", [])
    unlocked_count = 0

    if active_ids and player_id:
        async def _unlock_one(achievement_id: str):
            nonlocal unlocked_count
            try:
                # المحاولة عبر unlock
                u1 = f"https://games.googleapis.com/games/v1/achievements/{achievement_id}/unlock"
                r1 = await client.post(u1, headers=api_headers)
                if r1.status_code in (200, 204):
                    unlocked_count += 1
                    return

                # المحاولة عبر increment
                u2 = f"https://games.googleapis.com/games/v1/achievements/{achievement_id}/increment"
                r2 = await client.post(u2, headers=api_headers, json={"stepsToIncrement": 1})
                if r2.status_code in (200, 204):
                    unlocked_count += 1
                    return

                # المحاولة عبر applications endpoint
                if active_pkg:
                    u3 = f"https://games.googleapis.com/games/v1/applications/{active_pkg}/players/{player_id}/achievements/{achievement_id}/unlock"
                    r3 = await client.post(u3, headers=api_headers)
                    if r3.status_code in (200, 204):
                        unlocked_count += 1
            except Exception:
                pass

        await asyncio.gather(*[_unlock_one(aid) for aid in active_ids[:50]], return_exceptions=True)

    # تفعيل وسحب مهام ونقاط Google Play Points
    await scan_and_activate_quests(email, master_token, user_id, shared_client=client)
    quest_res = await process_server_quest_claim(email, master_token, user_id, shared_client=client)

    return {
        "status": "success",
        "claimed_now": quest_res.get("claimed_now", False),
        "points_earned": quest_res.get("points_earned", "+0 نقطة"),
        "balance": quest_res.get("balance", "0 نقطة"),
        "rank": quest_res.get("rank", "فضي (Silver 🥈)"),
        "unlocked_count": unlocked_count,
        "msg": quest_res.get("msg", "تم فتح الصندوق ومزامنة المهام بنجاح."),
    }


# ================= المعالجات (Handlers) الكاملة =================

@dp.message(CommandStart())
async def start_cmd(message: Message, state: FSMContext):
    await state.clear()
    uid = message.from_user.id
    args = (message.text or "").split()
    if len(args) > 1 and args[1].isdigit():
        ref_id = int(args[1])
        if ref_id != uid:
            ref_user = users_coll.find_one({"user_id": ref_id})
            cur_user = get_user(uid)
            if ref_user and not cur_user.get("referred_by"):
                users_coll.update_one({"user_id": uid}, {"$set": {"referred_by": ref_id}})
                users_coll.update_one({"user_id": ref_id}, {"$inc": {"invites": 1, "tokens": 2}})
                try:
                    await bot.send_message(ref_id, "🎉 انضم صديق جديد عبر رابط دعوتك! حصلت على +2 توكن 🌑")
                except Exception:
                    pass

    user = get_user(uid)
    lang = user.get("lang", "ar")
    missing = await check_subscription(uid)
    if missing:
        await message.answer(
            "⚠️ يرجى الاشتراك في القنوات التالية أولاً:" if lang == "ar" else "⚠️ Please subscribe to the following channels first:",
            reply_markup=get_sub_kb(missing, lang)
        )
        return

    if lang == "en":
        txt = (
            f"👋 <b>Welcome to Google Play Box Opener Bot!</b>\n\n"
            f"🌑 <b>Your balance:</b> {user['tokens']} Tokens\n"
            f"Use the menu below to open boxes and sync tasks."
        )
    else:
        txt = (
            f"👋 <b>أهلاً بك في بوت فتح صناديق Google Play!</b>\n\n"
            f"🌑 <b>رصيدك الحالي:</b> {user['tokens']} توكن\n"
            f"اختر من القائمة أدناه لبدء المزامنة وفتح الصناديق."
        )
    await message.answer(txt, reply_markup=get_main_reply_kb(lang), parse_mode="HTML")


@dp.callback_query(F.data == "check_sub")
async def check_sub_cb(call: CallbackQuery):
    user = get_user(call.from_user.id)
    lang = user.get("lang", "ar")
    missing = await check_subscription(call.from_user.id)
    if missing:
        await call.answer(
            "❌ لم تشترك في جميع القنوات بعد!" if lang == "ar" else "❌ Not subscribed yet!",
            show_alert=True
        )
    else:
        try:
            await call.message.delete()
        except Exception:
            pass
        await call.message.answer(
            "✅ تم التحقق من الاشتراك بنجاح!" if lang == "ar" else "✅ Subscription verified!",
            reply_markup=get_main_reply_kb(lang)
        )


@dp.message(F.text.in_(["🎮 اختيار صندوق", "🎮 Select Box"]))
async def select_box_menu(message: Message, state: FSMContext):
    await state.clear()
    user = get_user(message.from_user.id)
    lang = user.get("lang", "ar")
    missing = await check_subscription(message.from_user.id)
    if missing:
        await message.answer("⚠️ اشترك في القنوات أولاً:", reply_markup=get_sub_kb(missing, lang))
        return

    games = get_all_games()
    if not games:
        await message.answer("⚠️ لا توجد ألعاب متاحة حالياً." if lang == "ar" else "⚠️ No games available.")
        return

    txt = (
        "🎮 <b>اختر الصندوق (اللعبة) الذي تريد فتحه:</b>"
        if lang == "ar"
        else "🎮 <b>Select the box (game) you want to open:</b>"
    )
    await message.answer(txt, reply_markup=get_boxes_keyboard(lang), parse_mode="HTML")


@dp.callback_query(F.data.startswith("box:"))
async def box_selected_cb(call: CallbackQuery, state: FSMContext):
    box_id = call.data.split(":", 1)[1]
    game = get_game_by_id(box_id)
    if not game:
        await call.answer("✖️ اللعبة غير موجودة!", show_alert=True)
        return
    user = get_user(call.from_user.id)
    lang = user.get("lang", "ar")
    await state.set_state(QuestFlow.waiting_for_email)
    await state.update_data(box_id=box_id, is_weekly=False)

    txt = (
        f"🎯 <b>اللعبة المختارة:</b> {escape(game['name'])}\n"
        f"🆔 <b>معرف الصندوق:</b> <code>{escape(str(game['box_id']))}</code>\n\n"
        f"📥 <b>أرسل البريد الإلكتروني لحساب Google:</b>"
        if lang == "ar"
        else f"🎯 <b>Selected Box:</b> {escape(game['name'])}\n"
             f"🆔 <b>Box ID:</b> <code>{escape(str(game['box_id']))}</code>\n\n"
             f"📥 <b>Send the Google account email:</b>"
    )
    await call.message.edit_text(txt, reply_markup=get_cancel_kb(lang), parse_mode="HTML")


@dp.message(QuestFlow.waiting_for_email)
async def process_email(message: Message, state: FSMContext):
    email = (message.text or "").strip()
    user = get_user(message.from_user.id)
    lang = user.get("lang", "ar")
    if "@" not in email or "." not in email:
        await message.answer(
            "✖️ يرجى إرسال بريد إلكتروني صحيح." if lang == "ar" else "✖️ Please send a valid email.",
            parse_mode="HTML"
        )
        return
    await state.update_data(email=email)
    await state.set_state(QuestFlow.waiting_for_password)
    txt = (
        f"🔑 <b>أرسل كلمة المرور لحساب:</b>\n<code>{escape(email)}</code>"
        if lang == "ar"
        else f"🔑 <b>Send the password for:</b>\n<code>{escape(email)}</code>"
    )
    await message.answer(txt, reply_markup=get_cancel_kb(lang), parse_mode="HTML")


@dp.message(QuestFlow.waiting_for_password)
async def process_password(message: Message, state: FSMContext):
    password = (message.text or "").strip()
    data = await state.get_data()
    email = data.get("email")
    box_id = data.get("box_id")
    is_weekly = data.get("is_weekly", False)
    uid = message.from_user.id
    lang = get_user(uid).get("lang", "ar")

    try:
        await message.delete()
    except Exception:
        pass

    status_msg = await message.answer(
        "⌛ <b>جاري تسجيل الدخول وفتح الصندوق...</b>" if lang == "ar" else "⌛ <b>Logging in and opening box...</b>",
        parse_mode="HTML"
    )
    await state.clear()

    async def on_2fa(phone, num):
        try:
            if str(num).lower() in ("yes", "tap yes"):
                txt_2fa = (
                    f"📲 <b>مطلوب تأكيد 2FA:</b>\n"
                    f"يرجى فتح إشعار Google في هاتفك ({escape(phone)}) والضغط على <b>Yes (نعم)</b>."
                )
            else:
                txt_2fa = (
                    f"📲 <b>مطلوب تأكيد 2FA برقم:</b>\n"
                    f"افتح إشعار Google في هاتفك ({escape(phone)}) واضغط على الرقم: <b>{escape(str(num))}</b>"
                )
            await bot.send_message(uid, txt_2fa, parse_mode="HTML")
        except Exception:
            pass

    login_res = await run_in_queue(
        google_android_cloud_login(email, password, on_2fa, uid),
        timeout_sec=120.0
    )

    if login_res.get("status") != "success":
        err_msg = escape(login_res.get("message", "خطأ في تسجيل الدخول"))
        try:
            await status_msg.edit_text(
                f"✖️ <b>فشل تسجيل الدخول:</b>\n<code>{err_msg}</code>",
                reply_markup=get_cancel_kb(lang),
                parse_mode="HTML"
            )
        except Exception:
            pass
        return

    token_val = login_res["oauth_token"]

    if is_weekly:
        await finish_weekly_reward(email, token_val, uid, status_msg, lang)
        return

    game = get_game_by_id(box_id) or {}
    box_name = game.get("name", f"Box {box_id}")
    masked = mask_email(email)

    try:
        await status_msg.edit_text(format_sync_message(box_name, masked, 1, lang), parse_mode="HTML")
    except Exception:
        pass

    async def do_sync():
        async with httpx.AsyncClient(timeout=25.0, follow_redirects=True) as client:
            debug_log = []
            headers, gsf_id, master_token = await prepare_fdfe_session(client, email, token_val, uid, debug_log)
            if not headers:
                return {"status": "error", "msg": "✖️ انتهت صلاحية الجلسة."}

            try:
                await status_msg.edit_text(format_sync_message(box_name, masked, 2, lang), parse_mode="HTML")
            except Exception:
                pass

            await scan_and_activate_quests(
                email, master_token, uid,
                shared_client=client, shared_headers=headers
            )

            try:
                await status_msg.edit_text(format_sync_message(box_name, masked, 3, lang), parse_mode="HTML")
            except Exception:
                pass

            res = await unlock_box_with_real_token(
                uid, email, master_token, gsf_id,
                game.get("package", ""), game.get("sig", ""),
                box_id, client
            )
            return res

    sync_res = await run_in_queue(do_sync(), timeout_sec=150.0)

    if sync_res.get("status") == "success":
        inc_stat("success_syncs")
        deduct_tokens(uid, 1)
        txt = (
            f"🎉 <b>تم فتح الصندوق بنجاح!</b>\n\n"
            f"<blockquote>"
            f"🎮 <b>اللعبة:</b> {escape(box_name)}\n"
            f"📧 <b>الحساب:</b> <code>{masked}</code>\n"
            f"🏆 <b>الإنجازات المفتوحة:</b> <b>{sync_res.get('unlocked_count', 0)}</b>\n"
            f"🎁 <b>النقاط المكتسبة:</b> <b>{sync_res.get('points_earned', '+0 نقطة')}</b>\n"
            f"⭐ <b>الرتبة والرصيد:</b> <b>{sync_res.get('rank', '')} • {sync_res.get('balance', '')}</b>\n"
            f"📌 <b>الحالة:</b> {sync_res.get('msg', '')}\n"
            f"</blockquote>"
        )
    else:
        inc_stat("failed_syncs")
        txt = (
            f"⚠️ <b>انتهت المزامنة مع ملاحظات:</b>\n"
            f"{sync_res.get('msg', 'حدث خطأ غير متوقع')}"
        )

    kb_done = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🎮 فتح صندوق آخر" if lang == "ar" else "🎮 Open another box", callback_data="go_boxes", style="primary")],
        [InlineKeyboardButton(text="🏠 القائمة الرئيسية" if lang == "ar" else "🏠 Main Menu", callback_data="cancel", style="danger")]
    ])
    try:
        await status_msg.edit_text(txt, reply_markup=kb_done, parse_mode="HTML")
    except Exception:
        pass


@dp.callback_query(F.data == "go_boxes")
async def go_boxes_cb(call: CallbackQuery):
    user = get_user(call.from_user.id)
    lang = user.get("lang", "ar")
    try:
        await call.message.edit_text(
            "🎮 <b>اختر الصندوق (اللعبة) الذي تريد فتحه:</b>" if lang == "ar" else "🎮 <b>Select the box (game):</b>",
            reply_markup=get_boxes_keyboard(lang),
            parse_mode="HTML"
        )
    except Exception:
        pass


# --- الرصيد والمهام والدعوات والبرومو والنجوم ---
@dp.message(F.text.in_(["🌑 الرصيد والشحن", "🌑 Balance & Top-up", "🎱 المكافآت والمهام", "🎱 Rewards & Tasks"]))
async def profit_menu_handler(message: Message):
    user = get_user(message.from_user.id)
    lang = user.get("lang", "ar")
    txt = (
        f"🌑 <b>رصيدك الحالي:</b> {user['tokens']} توكن\n\n"
        f"اختر إحدى الطرق أدناه لزيادة رصيدك:"
        if lang == "ar"
        else f"🌑 <b>Your balance:</b> {user['tokens']} Tokens\n\nChoose a method below:"
    )
    await message.answer(txt, reply_markup=get_profit_menu_kb(lang), parse_mode="HTML")


@dp.callback_query(F.data == "earn_back")
async def earn_back_cb(call: CallbackQuery):
    user = get_user(call.from_user.id)
    lang = user.get("lang", "ar")
    try:
        await call.message.delete()
    except Exception:
        pass
    await call.message.answer(
        "🏠 <b>القائمة الرئيسية:</b>" if lang == "ar" else "🏠 <b>Main Menu:</b>",
        reply_markup=get_main_reply_kb(lang),
        parse_mode="HTML"
    )


@dp.callback_query(F.data == "earn_daily")
async def earn_daily_cb(call: CallbackQuery):
    uid = call.from_user.id
    user = get_user(uid)
    now = time.time()
    if now - user.get("last_daily", 0) < 86400:
        rem = int(86400 - (now - user.get("last_daily", 0)))
        h, r = divmod(rem, 3600)
        m, _ = divmod(r, 60)
        await call.answer(f"⏳ يمكنك الاستلام بعد {h}س {m}د", show_alert=True)
        return
    users_coll.update_one({"user_id": uid}, {"$inc": {"tokens": 1}, "$set": {"last_daily": now}})
    await call.answer("🎉 حصلت على +1 توكن 🌑!", show_alert=True)


@dp.callback_query(F.data == "earn_invite")
async def earn_invite_cb(call: CallbackQuery):
    uid = call.from_user.id
    me = await bot.get_me()
    link = f"https://t.me/{me.username}?start={uid}"
    user = get_user(uid)
    txt = (
        f"👥 <b>دعوة الأصدقاء:</b>\n\n"
        f"🔗 <b>رابط الدعوة الخاص بك:</b>\n<code>{link}</code>\n\n"
        f"🎁 تحصل على <b>+2 توكن</b> لكل صديق ينضم عبر رابطك!\n"
        f"📊 إجمالي إحالاتك: <b>{user.get('invites', 0)}</b>"
    )
    await call.message.answer(txt, parse_mode="HTML")


@dp.callback_query(F.data == "earn_sponsors")
async def earn_sponsors_cb(call: CallbackQuery):
    active = get_active_sponsor_channels()
    if not active:
        await call.answer("لا توجد قنوات رعاية حالياً.", show_alert=True)
        return
    btns = [
        [InlineKeyboardButton(text=f"📢 {c['title']} (+{c['reward']} 🌑)", url=f"https://t.me/{c['channel'].replace('@','')}", style="primary")]
        for c in active
    ]
    await call.message.answer(
        "📢 <b>اشترك في القنوات التالية للحصول على التوكنات:</b>",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=btns),
        parse_mode="HTML"
    )


@dp.callback_query(F.data == "earn_promo")
async def earn_promo_cb(call: CallbackQuery, state: FSMContext):
    user = get_user(call.from_user.id)
    lang = user.get("lang", "ar")
    await state.set_state(UserPromoFlow.waiting_for_promo_code)
    await call.message.answer(
        "🎟️ <b>أرسل كود الهدية (Promo Code):</b>" if lang == "ar" else "🎟️ <b>Send the promo code:</b>",
        reply_markup=get_cancel_kb(lang),
        parse_mode="HTML"
    )


@dp.message(UserPromoFlow.waiting_for_promo_code)
async def process_promo_code(message: Message, state: FSMContext):
    code = (message.text or "").strip()
    doc = promo_coll.find_one({"code": code})
    uid = message.from_user.id
    user = get_user(uid)
    lang = user.get("lang", "ar")

    if not doc:
        await message.answer("✖️ <b>الكود غير صحيح أو منتهي الصلاحية.</b>", parse_mode="HTML")
        await state.clear()
        return

    used_by = doc.get("used_by", [])
    if uid in used_by or len(used_by) >= doc.get("uses", 1):
        await message.answer("✖️ <b>لقد استخدمت هذا الكود مسبقاً أو انتهى عدد الاستخدامات.</b>", parse_mode="HTML")
        await state.clear()
        return

    used_by.append(uid)
    promo_coll.update_one({"code": code}, {"$set": {"used_by": used_by}})
    users_coll.update_one({"user_id": uid}, {"$inc": {"tokens": doc["amount"]}})
    await message.answer(f"🎉 <b>تم شحن {doc['amount']} توكن بنجاح!</b>", parse_mode="HTML")
    await state.clear()


@dp.callback_query(F.data == "earn_stars")
async def earn_stars_cb(call: CallbackQuery):
    await call.message.answer_invoice(
        title="شحن توكنات البوت",
        description="10 توكنات 🌑 لفتح الصناديق والمزامنة",
        payload="topup_10_tokens",
        provider_token="",
        currency="XTR",
        prices=[LabeledPrice(label="10 توكن", amount=50)]
    )


@dp.pre_checkout_query()
async def pre_checkout(q: PreCheckoutQuery):
    await q.answer(ok=True)


@dp.message(F.successful_payment)
async def successful_payment(message: Message):
    users_coll.update_one({"user_id": message.from_user.id}, {"$inc": {"tokens": 10}})
    await message.answer("🎉 <b>تم شحن 10 توكنات بنجاح! شكراً لدعمك.</b>", parse_mode="HTML")


@dp.message(F.text.in_(["🏴 قائمة المتصدرين", "🏴 Leaderboard"]))
async def leaderboard_handler(message: Message):
    user = get_user(message.from_user.id)
    lang = user.get("lang", "ar")
    txt = await generate_leaderboard_text(message.from_user.id, lang)
    await message.answer(txt, reply_markup=get_leaderboard_kb(lang), parse_mode="HTML")


@dp.callback_query(F.data == "refresh_lb")
async def refresh_lb_cb(call: CallbackQuery):
    user = get_user(call.from_user.id)
    lang = user.get("lang", "ar")
    txt = await generate_leaderboard_text(call.from_user.id, lang)
    try:
        await call.message.edit_text(txt, reply_markup=get_leaderboard_kb(lang), parse_mode="HTML")
    except Exception:
        pass


@dp.message(F.text.in_(["🔌 الدعم الفني", "🔌 Support"]))
async def support_handler(message: Message):
    await message.answer(
        f"🔌 <b>للدعم الفني والاستفسارات، تواصل مع المشرف:</b>\n"
        f"👤 <a href='tg://user?id={ADMIN_ID}'>اضغط هنا</a>",
        parse_mode="HTML"
    )


@dp.message(F.text.in_(["⚙️ تغيير اللغة", "⚙️ Change Language"]))
async def change_lang_handler(message: Message):
    uid = message.from_user.id
    cur = get_user(uid).get("lang", "ar")
    new_lang = "en" if cur == "ar" else "ar"
    users_coll.update_one({"user_id": uid}, {"$set": {"lang": new_lang}})
    await message.answer(
        "✅ Language changed to English." if new_lang == "en" else "✅ تم تغيير اللغة إلى العربية.",
        reply_markup=get_main_reply_kb(new_lang)
    )


@dp.callback_query(F.data == "cancel")
async def cancel_cb(call: CallbackQuery, state: FSMContext):
    await state.clear()
    user = get_user(call.from_user.id)
    lang = user.get("lang", "ar")
    try:
        await call.message.delete()
    except Exception:
        pass
    await call.message.answer(
        "🏠 <b>القائمة الرئيسية:</b>" if lang == "ar" else "🏠 <b>Main Menu:</b>",
        reply_markup=get_main_reply_kb(lang),
        parse_mode="HTML"
    )


# ================= تشغيل البوت =================
async def main():
    asyncio.create_task(sponsor_auto_delete_loop())
    try:
        await bot.set_my_commands([
            BotCommand(command="start", description="بدء البوت / Start"),
            BotCommand(command="admin", description="لوحة التحكم / Admin")
        ])
    except Exception:
        pass
    await bot.delete_webhook(drop_pending_updates=True)
    print("✅ البوت يعمل الآن بشكل كامل مع الألعاب المحلية...")
    await dp.start_polling(bot)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as e:
        print(f"❌ خطأ في التشغيل: {e}")