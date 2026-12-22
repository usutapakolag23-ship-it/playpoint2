import os
import io
import re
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

# استيراد الألعاب المحلية من ملف games_seed.py الموجود في مجلدك
from games_seed import LOCAL_GAMES

BOT_TOKEN = os.getenv("BOT_TOKEN", "8873188414:AAHqOjU4wR10lkRbxqHKqvvTP0UBFE99cBA")
ADMIN_ID = int(os.getenv("ADMIN_ID", "8161121769"))
MONGO_URI = os.getenv("MONGO_URI", "mongodb+srv://Amer:ameramer201006@cluster0.ofliply.mongodb.net/?appName=Cluster0&authSource=admin")

# ================= نظام قاعدة بيانات محلي احتياطي (JSON) =================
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
        for d in docs: self.insert_one(d)

    def update_one(self, filt, update, upsert=False):
        target = None
        for k, v in self.data.items():
            if self._match(v, filt):
                target = k
                break
        if target is None:
            if not upsert: return
            new_doc = dict(filt)
            new_doc.setdefault("_id", str(time.time_ns()))
            for k, v in (filt or {}).items():
                if isinstance(v, dict) and "$in" in v:
                    new_doc[k] = list(v["$in"])
            if "$set" in update: new_doc.update(update["$set"])
            if "$inc" in update:
                for ik, iv in update["$inc"].items():
                    new_doc[ik] = new_doc.get(ik, 0) + iv
            self.data[str(new_doc["_id"])] = new_doc
            self._save()
            return
        doc = self.data[target]
        if "$set" in update: doc.update(update["$set"])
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
        self.items.sort(key=lambda x: x.get(key, 0) if not isinstance(x.get(key), str) else 0, reverse=reverse)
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
    errors_coll = db["error_logs"]
    sub_admins_coll = db["sub_admins"]
    sponsor_channels_coll = db["sponsor_channels"]
    print("✅ تم الاتصال بـ MongoDB بنجاح.")
except Exception as e:
    print(f"⚠️ فشل الاتصال بـ MongoDB ({e}) — تم التبديل إلى قاعدة بيانات JSON محلية.")
    users_coll = LocalJSONCollection("users")
    accounts_coll = LocalJSONCollection("accounts")
    settings_coll = LocalJSONCollection("settings")
    promo_coll = LocalJSONCollection("promo_codes")
    errors_coll = LocalJSONCollection("error_logs")
    sub_admins_coll = LocalJSONCollection("sub_admins")
    sponsor_channels_coll = LocalJSONCollection("sponsor_channels")

def get_local_games():
    return LOCAL_GAMES if LOCAL_GAMES else []

def get_game_by_id(box_id):
    for g in get_local_games():
        if g.get("box_id") == box_id:
            return g
    return {}

bot = Bot(token=BOT_TOKEN)
dp = Dispatcher()

_queue_semaphore = None
_queue_limit_cached = None
active_logins = 0
_queue_lock = asyncio.Lock()

_audio_http_client = httpx.AsyncClient(
    timeout=10.0, follow_redirects=True, verify=False,
    headers={
        "User-Agent": "Mozilla/5.0 (Linux; Android 14; Pixel 8 Pro) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.6367.82 Mobile Safari/537.36",
        "Accept": "*/*", "Accept-Language": "en-US,en;q=0.9"
    }
)
_recognizer = sr.Recognizer()

def is_main_admin(uid): return uid == ADMIN_ID
def is_limited_admin(uid): return False if uid == ADMIN_ID else (sub_admins_coll.find_one({"user_id": uid}) is not None)
def is_any_admin(uid): return is_main_admin(uid) or is_limited_admin(uid)
def add_limited_admin(uid): sub_admins_coll.update_one({"user_id": uid}, {"$set": {"user_id": uid, "added_at": time.time()}}, upsert=True)
def remove_limited_admin(uid): return sub_admins_coll.delete_one({"user_id": uid}).deleted_count > 0

def parse_duration_to_seconds(s):
    s = s.strip().lower()
    m = re.fullmatch(r"(\d+)\s*([a-z\u0600-\u06FF]*)", s)
    if not m: return None
    val, unit = int(m.group(1)), m.group(2)
    if val <= 0: return None
    if unit in ("", "s", "sec", "ث", "ثانية"): return val
    if unit in ("m", "min", "mins", "د", "دقيقة", "دقائق"): return val * 60
    if unit in ("h", "hr", "hrs", "hour", "hours", "س", "ساعة", "ساعات"): return val * 3600
    if unit in ("d", "day", "days", "ي", "يوم", "أيام"): return val * 86400
    return None

def format_remaining_time(exp):
    rem = max(0, int(exp - time.time()))
    if rem <= 0: return "منتهية"
    d, rem = divmod(rem, 86400)
    h, rem = divmod(rem, 3600)
    m, _ = divmod(rem, 60)
    p = []
    if d: p.append(f"{d}ي")
    if h: p.append(f"{h}س")
    if m or not p: p.append(f"{m}د")
    return " ".join(p)

def normalize_channel_username(raw):
    ch = raw.strip()
    if ch.startswith("https://t.me/"): ch = "@" + ch.replace("https://t.me/", "").split("/")[0].lstrip("@")
    elif ch.startswith("http://t.me/"): ch = "@" + ch.replace("http://t.me/", "").split("/")[0].lstrip("@")
    elif not ch.startswith("@") and not ch.lstrip("-").isdigit(): ch = "@" + ch
    return ch

def cleanup_expired_sponsors():
    now = time.time()
    expired = list(sponsor_channels_coll.find({"expires_at": {"$lte": now}}))
    if expired:
        ids = [d["_id"] for d in expired]
        sponsor_channels_coll.delete_many({"_id": {"$in": ids}})
    return expired

def get_active_sponsor_channels():
    cleanup_expired_sponsors()
    return list(sponsor_channels_coll.find({"expires_at": {"$gt": time.time()}}).sort("created_at", -1))

def add_timed_sponsor_channel(channel_raw, duration_seconds, reward, added_by, title=""):
    ch = normalize_channel_username(channel_raw)
    now = time.time()
    doc = {
        "channel": ch, "title": title.strip() if title.strip() else ch.replace("@", ""),
        "reward": max(1, int(reward)), "added_by": added_by, "created_at": now,
        "duration_seconds": duration_seconds, "expires_at": now + duration_seconds
    }
    sponsor_channels_coll.update_one({"channel": ch}, {"$set": doc}, upsert=True)
    return doc

def delete_sponsor_channel(channel_raw):
    return sponsor_channels_coll.delete_one({"channel": normalize_channel_username(channel_raw)}).deleted_count > 0

async def sponsor_auto_delete_loop():
    while True:
        try:
            for exp in cleanup_expired_sponsors():
                try:
                    await bot.send_message(ADMIN_ID, f"🗑️ تم حذف قناة رعاية تلقائياً:\n📢 <code>{escape(exp.get('channel',''))}</code>", parse_mode="HTML")
                except Exception: pass
        except Exception: pass
        await asyncio.sleep(30)

def get_max_concurrent():
    doc = settings_coll.find_one({"_id": "queue_settings"})
    val = doc["max"] if doc and isinstance(doc.get("max"), int) else 3
    return max(1, min(val, 20))

def set_max_concurrent(val):
    global _queue_semaphore, _queue_limit_cached
    val = max(1, min(int(val), 20))
    settings_coll.update_one({"_id": "queue_settings"}, {"$set": {"max": val}}, upsert=True)
    _queue_limit_cached = val
    _queue_semaphore = asyncio.Semaphore(val)

async def _get_semaphore():
    global _queue_semaphore, _queue_limit_cached
    desired = get_max_concurrent()
    if _queue_semaphore is None or _queue_limit_cached != desired:
        _queue_limit_cached = desired
        _queue_semaphore = asyncio.Semaphore(desired)
    return _queue_semaphore

async def run_in_queue(coro, timeout_sec=150.0, on_waiting=None):
    global active_logins
    sem = await _get_semaphore()
    if sem.locked() and callable(on_waiting):
        try: await on_waiting()
        except Exception: pass
    async with sem:
        async with _queue_lock: active_logins += 1
        try:
            return await asyncio.wait_for(coro, timeout=timeout_sec)
        except asyncio.TimeoutError:
            return {"status": "error", "message": "انتهت المهلة الزمنية للعملية."}
        finally:
            async with _queue_lock: active_logins = max(0, active_logins - 1)

async def log_error_screenshot(page, user_id, email, stage, reason):
    try:
        now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        cur_url = page.url if page else "N/A"
        caption = (
            f"⚠️ <b>تقرير خطأ:</b>\n👤 <code>{user_id}</code>\n📧 <code>{escape(email)}</code>\n"
            f"📍 <b>{escape(stage)}</b>\n✖️ <b>{escape(reason)}</b>\n🕒 <code>{now_str}</code>\n🔗 <code>{escape(cur_url[:90])}</code>"
        )
        file_id = None
        if page:
            png = await page.screenshot(full_page=True)
            sent = await bot.send_photo(ADMIN_ID, photo=BufferedInputFile(png, filename=f"err_{user_id}.png"), caption=caption, parse_mode="HTML")
            if sent and sent.photo: file_id = sent.photo[-1].file_id
        else:
            await bot.send_message(ADMIN_ID, caption, parse_mode="HTML")
        if file_id:
            errors_coll.insert_one({"user_id": user_id, "email": email, "stage": stage, "reason": reason, "url": cur_url[:120], "time": now_str, "file_id": file_id, "ts": time.time()})
    except Exception as e:
        print(f"Error log screenshot: {e}")

def get_user(user_id):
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

def deduct_tokens(user_id, amount=3):
    if user_id == ADMIN_ID: return
    users_coll.update_one({"user_id": user_id}, {"$inc": {"tokens": -amount}})

def save_acc(user_id, email, token, extra_data=None):
    fields = {"token": token, "updated_at": time.time()}
    if extra_data and isinstance(extra_data, dict): fields.update(extra_data)
    accounts_coll.update_one({"user_id": user_id, "email": email}, {"$set": fields}, upsert=True)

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
    if add and ch_norm not in l: l.append(ch_norm)
    elif not add and ch_norm in l: l.remove(ch_norm)
    settings_coll.update_one({"_id": "channels"}, {"$set": {"mandatory": m, "sponsor": s}}, upsert=True)

def inc_stat(stat_type):
    settings_coll.update_one({"_id": "bot_stats"}, {"$inc": {stat_type: 1, "total_syncs": 1}}, upsert=True)

async def check_subscription(user_id):
    if is_any_admin(user_id): return []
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

def get_sub_kb(missing_channels, lang="ar"):
    buttons = [[InlineKeyboardButton(text=f"📢 قناة {ch.replace('@','')}", url=f"https://t.me/{ch.replace('@','')}", style="primary")] for ch in missing_channels]
    buttons.append([InlineKeyboardButton(text="✔️ Verify Subscription" if lang == "en" else "✔️ تحقق من الاشتراك", callback_data="check_sub", style="success")])
    return InlineKeyboardMarkup(inline_keyboard=buttons)

def mask_email(email):
    try:
        local, domain = email.split("@")
        return f"{local[:2]}***{local[-1]}@{domain}" if len(local) > 3 else f"{local[0]}***@{domain}"
    except Exception: return email

def get_time_until_friday():
    now = datetime.now(timezone.utc)
    days_ahead = 4 - now.weekday()
    if days_ahead <= 0: days_ahead += 7
    nf = (now + timedelta(days_ahead)).replace(hour=0, minute=0, second=0, microsecond=0)
    diff = nf - now
    h, rem = divmod(diff.seconds, 3600)
    m, _ = divmod(rem, 60)
    return f"{diff.days} أيام • {h:02d} ساعة • {m:02d} دقيقة"

# ================= الكابتشا والـ Protobuf =================
async def solve_audio_challenge(audio_url, user_id, cookies_list=None):
    audio_bytes = None
    headers = {}
    if cookies_list:
        cs = "; ".join([f"{c['name']}={c['value']}" for c in cookies_list if 'name' in c and 'value' in c])
        if cs: headers["Cookie"] = cs
    for _ in range(2):
        try:
            resp = await _audio_http_client.get(audio_url, headers=headers)
            if resp.status_code == 200 and resp.content and len(resp.content) > 500:
                audio_bytes = resp.content
                break
        except Exception:
            await asyncio.sleep(0.2)
    if not audio_bytes: return None
    def process_in_ram():
        try:
            sound = None
            for fmt in ("mp3", "wav", None):
                try:
                    bio = io.BytesIO(audio_bytes)
                    sound = AudioSegment.from_file(bio, format=fmt) if fmt else AudioSegment.from_file(bio)
                    break
                except Exception: continue
            if sound is None: return None
            sound = sound.set_frame_rate(16000).set_channels(1)
            wav_io = io.BytesIO()
            sound.export(wav_io, format="wav")
            wav_io.seek(0)
            with sr.AudioFile(wav_io) as src:
                data = _recognizer.record(src)
            return _recognizer.recognize_google(data, language="en-US")
        except Exception: return None
    return await asyncio.to_thread(process_in_ram)

async def handle_classic_google_captcha_if_present(page, context, user_id):
    try:
        inp_sel = 'input[name="ca"], input#ca'
        img_sel = 'img#captchaimg'
        if not (await page.locator(inp_sel).first.is_visible() or await page.locator(img_sel).first.is_visible()): return False
        urls = []
        def _on_resp(resp):
            if resp.status == 200 and ("audio" in resp.headers.get("content-type","").lower() or "captcha" in resp.url.lower()):
                if resp.url not in urls: urls.append(resp.url)
        page.on("response", _on_resp)
        try:
            for _ in range(2):
                await page.evaluate("""() => {
                    for (const b of document.querySelectorAll('[aria-label*="audio" i], [title*="audio" i], button[jsname="yl8Zkc"]')) {
                        if (b.offsetParent !== null) { b.click(); return; }
                    }
                }""")
                await asyncio.sleep(0.8)
                aurl = await page.evaluate("""() => {
                    const a = document.querySelector('audio[src], audio source[src]');
                    return a ? a.src : null;
                }""") or (urls[-1] if urls else None)
                if aurl:
                    if aurl.startswith("/"): aurl = "https://accounts.google.com" + aurl
                    ans = await solve_audio_challenge(aurl, user_id, await context.cookies())
                    clean = re.sub(r'[^a-zA-Z0-9]', '', ans or "")
                    if clean:
                        inp = page.locator(inp_sel).first
                        await inp.click(); await inp.fill(clean)
                        await page.keyboard.press("Enter")
                        await asyncio.sleep(1.3)
                        if not await page.locator(inp_sel).first.is_visible(): return True
        finally:
            try: page.remove_listener("response", _on_resp)
            except Exception: pass
        return False
    except Exception: return False

async def handle_recaptcha_if_present(page, user_id):
    try:
        anchor = page.locator("iframe[src*='recaptcha/api2/anchor'], iframe[title*='reCAPTCHA']").first
        bframe = page.locator("iframe[src*='bframe'], iframe[title*='challenge']").first
        if not (await anchor.is_visible() or await bframe.is_visible()): return False
        aframe = page.frame_locator("iframe[src*='anchor']").first
        cb = aframe.locator("#recaptcha-anchor")
        if await anchor.is_visible() and not await bframe.is_visible():
            try:
                box = await anchor.bounding_box()
                await page.mouse.click(box["x"]+28, box["y"]+box["height"]/2)
            except Exception:
                try: await cb.evaluate("n => n.click()")
                except Exception: pass
        cframe = page.frame_locator("iframe[src*='bframe']").first
        audio_btn = cframe.locator("#recaptcha-audio-button")
        checked = "false"
        for _ in range(10):
            await asyncio.sleep(0.2)
            try:
                if (await cb.get_attribute("aria-checked")) == "true":
                    checked = "true"; break
                if await bframe.is_visible(): break
            except Exception: pass
        if checked != "true":
            try:
                if await audio_btn.is_visible(timeout=1500): await audio_btn.click(timeout=2000, force=True)
            except Exception: pass
            for _ in range(3):
                aurl = None
                for _ in range(12):
                    await asyncio.sleep(0.2)
                    try:
                        if (await cb.get_attribute("aria-checked")) == "true": checked = "true"; break
                    except Exception: pass
                    for sel, attr in [("#audio-source", "src"), (".rc-audiochallenge-tdownload-link", "href")]:
                        el = cframe.locator(sel)
                        if await el.count() > 0:
                            aurl = await el.get_attribute(attr)
                            if aurl: break
                    if aurl: break
                if checked == "true": break
                if not aurl: continue
                ans = await solve_audio_challenge(aurl, user_id)
                if ans:
                    await cframe.locator("#audio-response").fill(ans)
                    await cframe.locator("#recaptcha-verify-button").click(timeout=2000, force=True)
                    await asyncio.sleep(1.0)
                    try:
                        if (await cb.get_attribute("aria-checked")) == "true" or not await bframe.is_visible():
                            checked = "true"; break
                    except Exception: pass
        if checked == "true":
            await asyncio.sleep(0.8)
            return True
        return False
    except Exception: return False

def _encode_varint(val):
    out = bytearray()
    while val > 0x7F:
        out.append((val & 0x7F) | 0x80); val >>= 7
    out.append(val & 0x7F)
    return bytes(out)

def _pb_field_varint(fn, val): return _encode_varint((fn << 3) | 0) + _encode_varint(val)
def _pb_field_bytes(fn, data):
    if isinstance(data, str): data = data.encode("utf-8")
    return _encode_varint((fn << 3) | 2) + _encode_varint(len(data)) + data

def _decode_varint(data, pos):
    res, shift = 0, 0
    while pos < len(data):
        b = data[pos]; pos += 1
        res |= (b & 0x7F) << shift
        if not (b & 0x80): return res, pos
        shift += 7
        if shift > 64: raise ValueError("Varint too long")
    return res, pos

def parse_protobuf_fields(data):
    pos, fields = 0, {}
    while pos < len(data):
        try:
            tag, pos = _decode_varint(data, pos)
            fn, wt = tag >> 3, tag & 0x07
            if fn == 0 or fn > 500000: break
            if wt == 0: val, pos = _decode_varint(data, pos)
            elif wt == 1: val = struct.unpack("<Q", data[pos:pos+8])[0]; pos += 8
            elif wt == 2:
                ln, pos = _decode_varint(data, pos)
                if ln < 0 or pos + ln > len(data): break
                val = data[pos:pos+ln]; pos += ln
            elif wt == 5: val = struct.unpack("<I", data[pos:pos+4])[0]; pos += 4
            else: break
            fields.setdefault(fn, []).append(val)
        except Exception: break
    return fields

def extract_clean_proto_strings(data, out_list=None, out_ints=None):
    if out_list is None: out_list = []
    if out_ints is None: out_ints = []
    pos, n = 0, len(data)
    while pos < n:
        try:
            tag, next_pos = _decode_varint(data, pos)
            fn, wt = tag >> 3, tag & 0x07
            if fn <= 0 or fn > 100000: pos += 1; continue
            pos = next_pos
            if wt == 0:
                val, pos = _decode_varint(data, pos)
                if 0 <= val <= 1000000: out_ints.append((fn, val))
            elif wt == 1: pos += 8
            elif wt == 2:
                ln, pos = _decode_varint(data, pos)
                if ln < 0 or pos + ln > n: break
                chunk = data[pos:pos+ln]; pos += ln
                if ln > 0:
                    try:
                        dec = chunk.decode("utf-8")
                        if all(c.isprintable() or c in "\n\r\t" for c in dec):
                            sc = dec.strip()
                            if len(sc) >= 2 and sc not in out_list: out_list.append(sc)
                    except Exception: pass
                    extract_clean_proto_strings(chunk, out_list, out_ints)
            elif wt == 5: pos += 4
            else: break
        except Exception: pos += 1
    return out_list, out_ints

def extract_all_raw_ascii(data):
    res = []
    for m in re.findall(rb'[A-Za-z0-9_\-\?\&\=\.\/\%\:\+\s\!]{3,}', data):
        try:
            s = m.decode('ascii', errors='ignore').strip()
            if len(s) >= 3 and s not in res: res.append(s)
        except Exception: pass
    return res

def extract_binary_tokens(data, out_bytes=None):
    if out_bytes is None: out_bytes = []
    pos, n = 0, len(data)
    while pos < n:
        try:
            tag, next_pos = _decode_varint(data, pos)
            fn, wt = tag >> 3, tag & 0x07
            if fn <= 0 or fn > 50000: pos += 1; continue
            pos = next_pos
            if wt == 0: _, pos = _decode_varint(data, pos)
            elif wt == 1: pos += 8
            elif wt == 2:
                ln, pos = _decode_varint(data, pos)
                if ln < 0 or pos + ln > n: break
                chunk = data[pos:pos+ln]; pos += ln
                if 12 <= ln <= 512:
                    try: chunk.decode("utf-8")
                    except Exception:
                        if chunk not in out_bytes: out_bytes.append(chunk)
                extract_binary_tokens(chunk, out_bytes)
            elif wt == 5: pos += 4
            else: break
        except Exception: pos += 1
    return out_bytes

def extract_quest_claim_actions(data, actions=None, cluster_urls=None, bin_toks=None, quest_ids=None):
    if actions is None: actions = []
    if cluster_urls is None: cluster_urls = []
    if bin_toks is None: bin_toks = []
    if quest_ids is None: quest_ids = []
    strs, _ = extract_clean_proto_strings(data)
    combined = strs + extract_all_raw_ascii(data)
    for s in combined:
        s_clean = s.strip().rstrip("*'\",!")
        if "gstatic.com" in s_clean or s_clean.endswith((".png",".jpg",".webp",".svg")): continue
        for qid in re.findall(r'(?<!\d)(\d{17,20})(?!\d)', s_clean):
            if qid not in quest_ids: quest_ids.append(qid)
        for m in re.findall(r'([A-Za-z0-9_\-]+(?:\/|\?)[A-Za-z0-9_\-\?\&\=\.\/\%\+\:]+)', s_clean):
            m_cl = m.strip().lstrip("&(\n\r\t ").rstrip("*'\",!")
            if len(m_cl) < 6 or m_cl.startswith(("http:","https:","android.")): continue
            low = m_cl.lower()
            if any(b in low for b in ["reviewquestions","c=1&","cat=book","details?doc=","inline_details"]): continue
            if "streamnode" in low and m_cl not in cluster_urls: cluster_urls.insert(0, m_cl)
            elif any(w in low for w in ["claim","rewardpackage","openreward","campaigndetails","loyalty","perk","promotion","acquire","redeem","quest"]):
                if m_cl not in actions: actions.append(m_cl)
    return actions, cluster_urls, bin_toks, quest_ids

def build_android_checkin_proto(email=None, security_token=0):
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
    req = (
        _pb_field_varint(2, 0) + _pb_field_bytes(4, checkin_inner) +
        _pb_field_bytes(6, "en_US") + _pb_field_bytes(11, f"{random.getrandbits(64):016x}") +
        _pb_field_bytes(12, "America/New_York") + _pb_field_varint(14, 3)
    )
    if security_token: req += _pb_field_varint(13, security_token)
    if email: req += _pb_field_bytes(15, f"[{email}]")
    return req

async def perform_google_checkin(client, email, debug_log):
    try:
        resp = await client.post(
            "https://android.clients.google.com/checkin",
            content=build_android_checkin_proto(email=email),
            headers={"Content-Type": "application/x-protobuffer", "User-Agent": "Android-Checkin/2.0 (komodo AP3A.241005.015); gzip"}
        )
        if resp.status_code == 200:
            fields = parse_protobuf_fields(resp.content)
            gsf = fields.get(7, [None])[0] or fields.get(8, [None])[0]
            ctok = fields[12][0].decode("utf-8", errors="ignore") if 12 in fields and isinstance(fields[12][0], bytes) else ""
            if gsf: return hex(gsf)[2:], ctok
    except Exception as e:
        debug_log.append(f"[CHECKIN-ERR] {str(e)[:30]}")
    return None, ""

# ================= حالات FSM =================
class QuestFlow(StatesGroup):
    waiting_for_email = State()
    waiting_for_password = State()

class BoxRequestFlow(StatesGroup):
    waiting_for_photo = State()

class AdminFlow(StatesGroup):
    waiting_for_add_man = State()
    waiting_for_del_man = State()
    waiting_for_charge = State()
    waiting_for_promo_creation = State()
    waiting_for_add_sub_admin = State()
    waiting_for_del_sub_admin = State()
    waiting_for_sub_add_sponsor = State()

class UserPromoFlow(StatesGroup):
    waiting_for_promo_code = State()

# ================= الكيبوردات =================
def get_main_reply_kb(lang="ar"):
    if lang == "en":
        return ReplyKeyboardMarkup(keyboard=[
            [KeyboardButton(text="🎮 Select Box"), KeyboardButton(text="🖤 Weekly Reward")],
            [KeyboardButton(text="🌑 Balance & Top-up"), KeyboardButton(text="🎱 Rewards & Tasks")],
            [KeyboardButton(text="🏴 Leaderboard"), KeyboardButton(text="🔌 Support")],
            [KeyboardButton(text="⚙️ Change Language")]
        ], resize_keyboard=True)
    return ReplyKeyboardMarkup(keyboard=[
        [KeyboardButton(text="🎮 اختيار صندوق"), KeyboardButton(text="🖤 الجائزة الأسبوعية")],
        [KeyboardButton(text="🌑 الرصيد والشحن"), KeyboardButton(text="🎱 المكافآت والمهام")],
        [KeyboardButton(text="🏴 قائمة المتصدرين"), KeyboardButton(text="🔌 الدعم الفني")],
        [KeyboardButton(text="⚙️ تغيير اللغة")]
    ], resize_keyboard=True)

def get_boxes_keyboard(lang="ar"):
    games = get_local_games()
    buttons = []
    for i in range(0, len(games), 2):
        row = [InlineKeyboardButton(text=f"🎯 {games[i]['name']}", callback_data=f"box:{games[i]['box_id']}")]
        if i + 1 < len(games):
            row.append(InlineKeyboardButton(text=f"🎯 {games[i+1]['name']}", callback_data=f"box:{games[i+1]['box_id']}"))
        buttons.append(row)
    buttons.append([
        InlineKeyboardButton(text="➕ Request New Box" if lang == "en" else "➕ طلب صندوق جديد", callback_data="req_box", style="primary"),
        InlineKeyboardButton(text="✖️ Cancel" if lang == "en" else "✖️ إلغاء", callback_data="cancel", style="danger")
    ])
    return InlineKeyboardMarkup(inline_keyboard=buttons)

def get_cancel_kb(lang="ar"):
    return InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="✖️ Cancel Operation" if lang == "en" else "✖️ إلغاء العملية", callback_data="cancel", style="danger")]])

def get_profit_menu_kb(lang="ar"):
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🎁 Claim Daily Reward (+1)" if lang == "en" else "🎁 استلام مكافأة اليوم (+1 🌑)", callback_data="earn_daily", style="success")],
        [InlineKeyboardButton(text="👥 Invite Friends" if lang == "en" else "👥 دعوة الأصدقاء", callback_data="earn_invite", style="primary")],
        [InlineKeyboardButton(text="📢 Sponsor Channels" if lang == "en" else "📢 قنوات الرعاية", callback_data="earn_sponsors", style="primary")],
        [InlineKeyboardButton(text="🎟️ Promo Code" if lang == "en" else "🎟️ إدخال كود الهدية (Promo Code)", callback_data="earn_promo", style="primary")],
        [InlineKeyboardButton(text="⭐ Top-up with Stars" if lang == "en" else "⭐ شحن الرصيد بنجوم تيليجرام", callback_data="earn_stars", style="success")],
        [InlineKeyboardButton(text="🔙 Back" if lang == "en" else "🔙 العودة للقائمة الرئيسية", callback_data="earn_back", style="danger")]
    ])

# ================= جلسة FDFE والمزامنة =================
async def prepare_fdfe_session(client, email, token, user_id, debug_log=None):
    if debug_log is None: debug_log = []
    acc_doc = get_acc_doc(user_id, email)
    gsf_id = acc_doc.get("gsf_id")
    consistency_tok = acc_doc.get("consistency_tok", "")
    device_cfg_tok = acc_doc.get("device_cfg_tok", "")
    master_token = token

    if not gsf_id or gsf_id == "38918a453d071993":
        gsf_id, consistency_tok = await perform_google_checkin(client, email, debug_log)
        if not gsf_id: gsf_id = "38918a453d071993"
        else: save_acc(user_id, email, master_token, {"gsf_id": gsf_id, "consistency_tok": consistency_tok})

    if not master_token.startswith("aas_et/"):
        for aid in [gsf_id, "38918a453d071993"]:
            try:
                m_res = await asyncio.to_thread(gpsoauth.exchange_token, email, token, aid)
                new_t = m_res.get("Token") if isinstance(m_res, dict) else None
                if new_t and new_t.startswith("aas_et/"):
                    master_token = new_t
                    save_acc(user_id, email, master_token)
                    break
            except Exception: pass

    market_tok = None
    for aid in [gsf_id, "38918a453d071993"]:
        try:
            res_m = await asyncio.to_thread(gpsoauth.perform_oauth, email, master_token, aid, service="androidmarket", app="com.android.vending", client_sig="38918a453d071993")
            market_tok = res_m.get("Auth") if isinstance(res_m, dict) else None
            if market_tok: break
        except Exception: pass
    if not market_tok: return None, gsf_id, master_token

    headers = {
        "Authorization": f"GoogleLogin auth={market_tok}",
        "User-Agent": "Android-Finsky/43.2.18-31 [0] [PR] 685564429 (api=3,versionCode=84321800,sdk=35,device=komodo,hardware=komodo,product=komodo,platformVersionRelease=15,model=Pixel%209%20Pro,buildId=AP3A.241005.015,isWideScreen=0,supportedAbis=arm64-v8a;armeabi-v7a;armeabi)",
        "X-DFE-Device-Id": gsf_id, "X-DFE-Client-Id": "am-android-google",
        "X-DFE-Network-Type": "4", "X-DFE-MCCMNC": "310260", "Accept-Language": "en-US",
    }
    if consistency_tok: headers["X-DFE-Device-Checkin-Consistency-Token"] = consistency_tok
    if device_cfg_tok: headers["X-DFE-Device-Config-Token"] = device_cfg_tok
    return headers, gsf_id, master_token

async def scan_and_activate_quests(email, token, user_id, shared_client=None, shared_headers=None):
    try:
        async def _run(client, headers):
            eps = [
                "https://android.clients.google.com/fdfe/loyaltyHome",
                "https://android.clients.google.com/fdfe/membership/getLoyaltyPerksStream",
                "https://android.clients.google.com/fdfe/homeV2?c=3"
            ]
            resps = await asyncio.gather(*[client.get(ep, headers=headers) for ep in eps], return_exceptions=True)
            paths, cids, btoks = [], [], []
            for r in resps:
                if isinstance(r, Exception) or r.status_code != 200: continue
                strs, _ = extract_clean_proto_strings(r.content)
                extract_binary_tokens(r.content, btoks)
                for s in strs + extract_all_raw_ascii(r.content):
                    for p in re.findall(r'((?:membership\/|campaigndetails|loyalty|quest|promotion|activate|optIn|enroll|acquire)[A-Za-z0-9_\-\?\&\=\.\/\%\+\:]+)', s):
                        p = p.strip().lstrip("&(\n\r\t ").rstrip("*'\",!")
                        if "reviewquestions" not in p.lower() and p not in paths: paths.append(p)
                    for cid in re.findall(r'\b(\d{18,20})\b', s):
                        if cid not in cids: cids.append(cid)
            targets = paths[:4] + [f"membership/optInQuest?campaignId={c}" for c in cids[:2]] + [f"membership/activatePromotion?promotionId={c}" for c in cids[:2]]
            async def _act(p):
                try:
                    url = f"https://android.clients.google.com/fdfe/{p.lstrip('/')}"
                    h = dict(headers); h["Content-Type"] = "application/x-protobuf"
                    payload = _pb_field_varint(1, 1) + (_pb_field_bytes(2, btoks[0]) if btoks else b"")
                    r = await client.post(url, headers=h, content=payload)
                    if r.status_code in (400, 404, 405): await client.get(url, headers=headers)
                except Exception: pass
            if targets: await asyncio.gather(*[_act(p) for p in targets[:6]], return_exceptions=True)
            return {"status": "ok"}
        if shared_client and shared_headers: return await _run(shared_client, shared_headers)
        async with httpx.AsyncClient(timeout=8.0, follow_redirects=True) as client:
            headers, _, _ = await prepare_fdfe_session(client, email, token, user_id)
            if not headers: return {"status": "session_invalid"}
            return await _run(client, headers)
    except Exception: return {"status": "error"}

async def process_server_quest_claim(email, token, user_id, shared_client=None, shared_headers=None):
    debug_log = []
    try:
        async def _exec(client, headers):
            init_bal, bal_str, rank_str, pts, claimed = None, "0 نقطة", "فضي (Silver 🥈)", "+0 نقطة", False
            all_strs = []
            init_urls = [
                "https://android.clients.google.com/fdfe/membership/getPointsHistory",
                "https://android.clients.google.com/fdfe/membership/getMembershipTiers",
                "https://android.clients.google.com/fdfe/membership/getLoyaltyPerksStream",
                "https://android.clients.google.com/fdfe/loyaltyHome",
            ]
            resps = await asyncio.gather(*[client.get(u, headers=headers) for u in init_urls], return_exceptions=True)
            if not isinstance(resps[0], Exception) and resps[0].status_code == 200:
                hs, _ = extract_clean_proto_strings(resps[0].content)
                all_strs.extend(hs)
                tm = re.search(r'Total available:\s*(\d{1,6})\s*points', " | ".join(hs), re.I)
                if tm: init_bal = int(tm.group(1)); bal_str = f"{init_bal} نقطة"
            if not isinstance(resps[1], Exception) and resps[1].status_code == 200:
                ts, _ = extract_clean_proto_strings(resps[1].content); all_strs.extend(ts)
            rmap = {"bronze":"برونزي (Bronze 🥉)","silver":"فضي (Silver 🥈)","gold":"ذهبي (Gold 🥇)","platinum":"بلاتيني (Platinum 💎)","diamond":"ماسي (Diamond 💠)"}
            for pat in [r"You(?:'re|\s+are|\s+unlocked)\s+(Bronze|Silver|Gold|Platinum|Diamond)", r"\b(Bronze|Silver|Gold|Platinum|Diamond)\s+benefits\b", r"\b(Bronze|Silver|Gold|Platinum|Diamond)\s+Prize\b"]:
                mk = re.search(pat, " | ".join(all_strs), re.I)
                if mk: rank_str = rmap.get(mk.group(1).lower(), rank_str); break
            actions, clusters, atoks, qids, pkgs = [], [], [], [], []
            for r in resps[2:]:
                if not isinstance(r, Exception) and r.status_code == 200 and len(r.content) > 20:
                    extract_quest_claim_actions(r.content, actions, clusters, atoks, qids)
            for _ in range(2):
                batch = [u for u in dict.fromkeys(clusters + actions)][:8]
                if not batch: break
                subs = await asyncio.gather(*[client.get(f"https://android.clients.google.com/fdfe/{p.lstrip('/')}", headers=headers) for p in batch], return_exceptions=True)
                for rs in subs:
                    if not isinstance(rs, Exception) and rs.status_code == 200:
                        extract_quest_claim_actions(rs.content, actions, clusters, atoks, qids)
                        for item in extract_clean_proto_strings(rs.content)[0] + extract_all_raw_ascii(rs.content):
                            for pk in re.findall(r'packageKey=([A-Za-z0-9_\-\+\%]+)', item):
                                if "WEEKLY_REWARD" not in pk and pk not in pkgs: pkgs.insert(0, pk)
            cands = [a for a in actions if "WEEKLY_REWARD" not in a and not a.lower().startswith(("gethomestream","getstream","getcluster","reviewquestions"))]
            for pk in pkgs[:4]:
                cands.extend([f"membership/openRewardPackage?packageKey={pk}&source=LOYALTY_HOME", f"membership/claimRewardPackage?packageKey={pk}&source=LOYALTY_HOME"])
            for qid in qids[:4]:
                cands.extend([f"membership/openRewardPackage?packageKey={qid}&source=LOYALTY_HOME", f"membership/claimRewardPackage?campaignId={qid}&source=LOYALTY_HOME"])
            payload = _pb_field_varint(1, 1)
            lim = False
            async def _fire(cp):
                nonlocal lim
                url = cp if cp.startswith("http") else f"https://android.clients.google.com/fdfe/{cp.lstrip('/')}"
                h = dict(headers); h["Content-Type"] = "application/x-protobuf"
                try:
                    rc = await client.post(url, headers=h, content=payload)
                    if rc.status_code in (400,404,405): rc = await client.get(url, headers=headers)
                    if rc.status_code == 200:
                        js = " ".join(extract_clean_proto_strings(rc.content)[0]).lower()
                        if "limit reached on this device" in js or "claim limit" in js: lim = True
                except Exception: pass
            if cands: await asyncio.gather(*[_fire(c) for c in list(dict.fromkeys(cands))[:10]], return_exceptions=True)
            try:
                rh2 = await client.get("https://android.clients.google.com/fdfe/membership/getPointsHistory", headers=headers)
                if rh2.status_code == 200:
                    tm2 = re.search(r'Total available:\s*(\d{1,6})\s*points', " | ".join(extract_clean_proto_strings(rh2.content)[0]), re.I)
                    if tm2:
                        nb = int(tm2.group(1)); bal_str = f"{nb} نقطة"
                        if init_bal is not None and nb > init_bal:
                            pts = f"+{nb - init_bal} نقطة"; claimed = True
            except Exception: pass
            st = "تم سحب نقاط الصندوق وإضافتها للحساب بنجاح! 🎉" if claimed else ("تم بلوغ الحد الأقصى لاستلام هذه المكافأة على هذا الجهاز" if lim else "جميع مهام الصندوق مكتملة — جاهز للاستلام داخل المتجر")
            msg = f"<blockquote>📧 <b>الحساب:</b> <code>{escape(email)}</code>\n🎁 <b>النقاط المستلمة الآن:</b> <b>{pts}</b>\n⭐ <b>الرتبة والرصيد:</b> <b>{rank_str} • {bal_str}</b>\n📌 <b>الحالة:</b> <b>{st}</b></blockquote>"
            return {"status": "success" if claimed else "ready_in_store", "claimed_now": claimed, "points_earned": pts, "balance": bal_str, "rank": rank_str, "msg": msg, "debug": "\n".join(debug_log[:10])}
        if shared_client and shared_headers: return await _exec(shared_client, shared_headers)
        async with httpx.AsyncClient(timeout=9.0, follow_redirects=True) as client:
            headers, _, _ = await prepare_fdfe_session(client, email, token, user_id, debug_log)
            if not headers: return {"status": "error", "msg": "✖️ انتهت صلاحية الجلسة، يرجى إعادة تسجيل الدخول."}
            return await _exec(client, headers)
    except Exception as e:
        return {"status": "error", "msg": f"✖️ تعذر الاتصال بالسيرفر: {escape(str(e)[:60])}"}

async def process_weekly_reward(email, token, user_id):
    debug_log = []
    if not email or not token: return {"status": "error", "msg": "بيانات الحساب غير مكتملة."}
    info = {"points_earned": "+0 نقطة", "rank": "فضي (Silver 🥈)", "balance": "0 نقطة", "claim_status": "الجائزة مستلمة لهذا الأسبوع", "claimed_now": False}
    try:
        async with httpx.AsyncClient(timeout=12.0, follow_redirects=True) as client:
            headers, _, _ = await prepare_fdfe_session(client, email, token, user_id, debug_log)
            if not headers: return {"status": "session_invalid", "msg": "انتهت صلاحية التوكن."}
            init_bal, all_strs = None, []
            rh, rt, rp = await asyncio.gather(
                client.get("https://android.clients.google.com/fdfe/membership/getPointsHistory", headers=headers),
                client.get("https://android.clients.google.com/fdfe/membership/getMembershipTiers", headers=headers),
                client.get("https://android.clients.google.com/fdfe/membership/getLoyaltyPerksStream", headers=headers),
                return_exceptions=True
            )
            if not isinstance(rh, Exception) and rh.status_code == 200:
                hs, _ = extract_clean_proto_strings(rh.content); all_strs.extend(hs)
                tm = re.search(r'Total available:\s*(\d{1,6})\s*points', " | ".join(hs), re.I)
                if tm: init_bal = int(tm.group(1)); info["balance"] = f"{init_bal} نقطة"
            if not isinstance(rt, Exception) and rt.status_code == 200:
                all_strs.extend(extract_clean_proto_strings(rt.content)[0])
            rmap = {"bronze":"برونزي (Bronze 🥉)","silver":"فضي (Silver 🥈)","gold":"ذهبي (Gold 🥇)","platinum":"بلاتيني (Platinum 💎)","diamond":"ماسي (Diamond 💠)"}
            for pat in [r"You(?:'re|\s+are|\s+unlocked)\s+(Bronze|Silver|Gold|Platinum|Diamond)", r"\b(Bronze|Silver|Gold|Platinum|Diamond)\s+benefits\b", r"\b(Bronze|Silver|Gold|Platinum|Diamond)\s+Prize\b"]:
                mk = re.search(pat, " | ".join(all_strs), re.I)
                if mk: info["rank"] = rmap.get(mk.group(1).lower(), info["rank"]); break
            urls = [
                "membership/rewardPackage?packageKey=WEEKLY_REWARD_PROB_3&source=LOYALTY_HOME",
                "membership/rewardPackage?packageKey=WEEKLY_REWARD_PROB_2&source=LOYALTY_HOME",
                "membership/rewardPackage?packageKey=WEEKLY_REWARD_PROB_4&source=LOYALTY_HOME"
            ]
            if not isinstance(rp, Exception) and rp.status_code == 200:
                for s in extract_clean_proto_strings(rp.content)[0] + extract_all_raw_ascii(rp.content):
                    for mrp in re.findall(r'(membership/rewardPackage\?[A-Za-z0-9_\-\=\&\%]+)', s):
                        if mrp not in urls: urls.insert(0, mrp)
            for rp_path in urls[:3]:
                try:
                    rpkg = await client.get(f"https://android.clients.google.com/fdfe/{rp_path}", headers=headers)
                    if rpkg.status_code == 200 and len(rpkg.content) > 40:
                        pm = re.search(r'packageKey=([A-Za-z0-9_]+)', rp_path)
                        pkv = pm.group(1) if pm else "WEEKLY_REWARD_PROB_3"
                        ourl = f"https://android.clients.google.com/fdfe/membership/openRewardPackage?packageKey={pkv}&source=LOYALTY_HOME"
                        h = dict(headers); h["Content-Type"] = "application/x-protobuf"
                        rc = await client.post(ourl, headers=h, content=_pb_field_bytes(1, pkv) + _pb_field_bytes(2, "LOYALTY_HOME"))
                        if rc.status_code in (400,404,405): await client.get(ourl, headers=headers)
                except Exception: pass
            try:
                rh2 = await client.get("https://android.clients.google.com/fdfe/membership/getPointsHistory", headers=headers)
                if rh2.status_code == 200:
                    tm2 = re.search(r'Total available:\s*(\d{1,6})\s*points', " | ".join(extract_clean_proto_strings(rh2.content)[0]), re.I)
                    if tm2:
                        nb = int(tm2.group(1)); info["balance"] = f"{nb} نقطة"
                        if init_bal is not None and nb > init_bal:
                            info["points_earned"] = f"+{nb - init_bal} نقطة"
                            info["claim_status"] = "تم استلام الجائزة الأسبوعية بنجاح! 🎉"
                            info["claimed_now"] = True
            except Exception: pass
            if not info["claimed_now"] and "Bronze" in info["rank"]:
                info["claim_status"] = "الحساب برتبة Bronze (الجائزة الأسبوعية لرتب Silver فما فوق)"
        return {"status": "session_valid", "info": info}
    except Exception as exc:
        return {"status": "error", "msg": f"تعذر إكمال الفحص: {str(exc)[:60]}"}

# ================= قوائم الجائزة والمتصدرين والأدمن =================
async def send_weekly_reward_menu(user_id, message_to_edit=None, message_to_answer=None):
    user = get_user(user_id); lang = user.get("lang", "ar"); accs = get_accs(user_id); time_left = get_time_until_friday()
    kb_list = [[InlineKeyboardButton(text=f"✨ {e}", callback_data=f"weekly:{e}")] for e, _ in accs]
    kb_list.append([InlineKeyboardButton(text="➕ Add New Account" if lang=="en" else "➕ إدخال حساب جديد", callback_data="weekly_new_acc", style="primary")])
    kb_list.append([InlineKeyboardButton(text="✖️ Cancel" if lang=="en" else "✖️ إلغاء", callback_data="cancel", style="danger")])
    kb = InlineKeyboardMarkup(inline_keyboard=kb_list)
    if lang == "en":
        txt = f"🎁 <b>Weekly Reward • Google Play Points</b>\n\n<blockquote>Cost: 2 Tokens\nBalance: {user['tokens']} Tokens\nNext Reset: {time_left}</blockquote>\n\nSelect account:"
    else:
        txt = f"🎁 <b>الجائزة الأسبوعية • Google Play Points</b>\n\n<blockquote>🌑 التكلفة: 2 توكن\n🌑 رصيدك: {user['tokens']} توكن\n⏳ التجديد القادم: {time_left}</blockquote>\n\n✨ اختر حسابك:"
    if message_to_edit:
        try: await message_to_edit.edit_text(txt, reply_markup=kb, parse_mode="HTML")
        except Exception: pass
    elif message_to_answer:
        await message_to_answer.answer(txt, reply_markup=kb, parse_mode="HTML")

async def finish_weekly_reward(email, token, user_id, msg, lang):
    res = await process_weekly_reward(email, token, user_id)
    se = escape(email); tl = get_time_until_friday()
    if res["status"] == "session_valid":
        info = res["info"]
        if info.get("claimed_now"): deduct_tokens(user_id, 2); fee = "2 توكن (تم خصمها)"
        else: fee = "0 توكن"
        txt = f"✅ <b>نتيجة فحص الجائزة الأسبوعية:</b>\n\n<blockquote>📧 الحساب: <code>{se}</code>\n🎁 النقاط: {info['points_earned']}\n⭐ الرتبة: {info['rank']} • {info['balance']}\n📌 الحالة: {info['claim_status']}\n🌑 الرسوم: {fee}</blockquote>\n\n⏳ التجديد: {tl}"
        kb = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="🟢 فتح Google Play", url="https://play.google.com/store/points", style="success")],[InlineKeyboardButton(text="🔄 سحب لحساب آخر", callback_data="weekly_back", style="primary")],[InlineKeyboardButton(text="🔙 القائمة الرئيسية", callback_data="cancel", style="danger")]])
        try: await msg.edit_text(txt, reply_markup=kb, parse_mode="HTML")
        except Exception: pass
    else:
        er = escape(res.get("msg", "خطأ"))
        try: await msg.edit_text(f"✖️ <b>تعذر فحص الجائزة:</b>\n<code>{er}</code>", reply_markup=get_cancel_kb(lang), parse_mode="HTML")
        except Exception: pass

def format_sync_message(box_name, masked_mail, step, lang="ar"):
    s1 = "⌛" if step == 1 else ("✔️" if step > 1 else "🔘")
    s2 = "⌛" if step == 2 else ("✔️" if step > 2 else "🔘")
    s3 = "⌛" if step == 3 else ("✔️" if step > 3 else "🔘")
    if lang == "en":
        return f"🏴 <b>Cloud Sync | {box_name}</b>\n\n<blockquote>🖤 <b>{masked_mail}</b>\n{s1} ① Connecting...\n{s2} ② Authenticating...\n{s3} ③ Completing tasks...</blockquote>"
    return f"🏴 <b>بوابة المزامنة | {box_name}</b>\n\n<blockquote>🖤 <b>{masked_mail}</b>\n{s1} ① جاري الاتصال وتفعيل الصندوق...\n{s2} ② جاري توثيق الجلسة...\n{s3} ③ جاري إتمام المهام واستلام النقاط...</blockquote>"

async def generate_leaderboard_text(user_id, lang):
    top = list(users_coll.find({"invites": {"$gt": 0}}).sort("invites", -1).limit(10))
    cur = users_coll.find_one({"user_id": user_id}) or {}
    my_inv = cur.get("invites", 0)
    my_rank = users_coll.count_documents({"invites": {"$gt": my_inv}}) + 1
    medals = ["🥇","🥈","🥉","❹","❺","❻","❼","❽","❾","❿"]
    lb = ""
    for i, u in enumerate(top):
        nm = f"@{u.get('username')}" if u.get('username') else u.get('first_name', "مجهول")
        lb += f"{medals[i]} {nm}\n └ {u.get('invites', 0)} 👤\n\n"
    if not lb: lb = "لا يوجد متصدرين بعد."
    return f"<b>لوحة المتصدرين 🏆</b>\n\n<blockquote>{lb.strip()}</blockquote>\n\n📈 <b>إحصائياتك:</b>\n<blockquote>🎯 المركز: #{my_rank}\n👥 الإحالات: {my_inv}</blockquote>"

def get_leaderboard_kb(lang):
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🎁 دعوة الأصدقاء" if lang=="ar" else "🎁 Invite Friends", callback_data="earn_invite", style="success")],
        [InlineKeyboardButton(text="🔄 تحديث" if lang=="ar" else "🔄 Refresh", callback_data="refresh_lb", style="primary"),
         InlineKeyboardButton(text="🔙 رجوع" if lang=="ar" else "🔙 Menu", callback_data="earn_back", style="danger")]
    ])

def get_main_admin_kb():
    err_c = errors_coll.count_documents({}); sub_c = sub_admins_coll.count_documents({}); sp_c = len(get_active_sponsor_channels())
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🛡️ إضافة قناة إجبارية", callback_data="adm_add_man", style="success"), InlineKeyboardButton(text="🗑️ حذف قناة إجبارية", callback_data="adm_del_man", style="danger")],
        [InlineKeyboardButton(text=f"💎 قنوات الرعاية ({sp_c})", callback_data="adm_sponsors_menu", style="primary"), InlineKeyboardButton(text="🗑️ حذف قناة رعاية", callback_data="adm_del_spo", style="danger")],
        [InlineKeyboardButton(text="🎮 إدارة الألعاب", callback_data="adm_games", style="primary")],
        [InlineKeyboardButton(text="💰 شحن رصيد", callback_data="admin_charge_user", style="success"), InlineKeyboardButton(text="🎟️ إنشاء برومو", callback_data="admin_create_promo", style="primary")],
        [InlineKeyboardButton(text=f"👤 أدمن محدود ({sub_c})", callback_data="adm_add_sub", style="success"), InlineKeyboardButton(text="🚫 حذف أدمن محدود", callback_data="adm_del_sub", style="danger")],
        [InlineKeyboardButton(text="📈 الإحصائيات", callback_data="adm_stats", style="primary"), InlineKeyboardButton(text="🚦 الطابور", callback_data="adm_queue", style="primary")],
        [InlineKeyboardButton(text=f"📸 صور الأخطاء ({err_c})", callback_data="adm_err_logs:0", style="danger")]
    ])

def get_limited_admin_kb():
    sp_c = len(get_active_sponsor_channels())
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="👥 عدد المستخدمين", callback_data="subadm_users_count", style="primary"), InlineKeyboardButton(text="🎟️ إنشاء برومو", callback_data="subadm_create_promo", style="success")],
        [InlineKeyboardButton(text=f"📢 إضافة قناة رعاية ({sp_c})", callback_data="subadm_add_sponsor", style="success"), InlineKeyboardButton(text="🗑️ حذف قناة رعاية", callback_data="subadm_del_sponsor", style="danger")],
        [InlineKeyboardButton(text="📋 عرض قنوات الرعاية", callback_data="subadm_list_sponsors", style="primary")]
    ])

async def show_admin_panel(target, user_id=None):
    uid = user_id or (target.from_user.id if hasattr(target, "from_user") else None)
    active_sp = get_active_sponsor_channels()
    if uid and is_limited_admin(uid):
        uc = users_coll.count_documents({})
        sp_lines = "\n".join([f"• <code>{escape(c['channel'])}</code> (+{c['reward']} 🌑 | {format_remaining_time(c['expires_at'])})" for c in active_sp]) or "لا يوجد"
        txt = f"🛡️ <b>لوحة الأدمن المحدود</b>\n👥 المستخدمون: <code>{uc}</code>\n📢 قنوات الرعاية:\n{sp_lines}"
        kb = get_limited_admin_kb()
    else:
        uc, ac, sc = users_coll.count_documents({}), accounts_coll.count_documents({}), sub_admins_coll.count_documents({})
        m, _ = get_chans(); tm = "\n".join(m) or "لا يوجد ✖️"
        ts = "\n".join([f"• <code>{escape(c['channel'])}</code> (+{c['reward']} 🌑 | {format_remaining_time(c['expires_at'])})" for c in active_sp]) or "لا يوجد ✖️"
        txt = f"⚙️ <b>لوحة الإدارة</b>\n◾ المستخدمون: {uc}\n🗃️ الجلسات: {ac}\n👤 الأدمن المحدود: {sc}\n\n🏴 الإجبارية:\n{tm}\n\n📢 الرعاية:\n{ts}"
        kb = get_main_admin_kb()
    if isinstance(target, Message): await target.answer(txt, reply_markup=kb, parse_mode="HTML")
    elif isinstance(target, CallbackQuery):
        try: await target.message.edit_text(txt, reply_markup=kb, parse_mode="HTML")
        except Exception: await target.message.answer(txt, reply_markup=kb, parse_mode="HTML")

# ================= تسجيل الدخول ومصادقة الألعاب =================
async def fill_and_submit_password(page, pwd_selector, password):
    pwd_el = page.locator(pwd_selector).first
    await pwd_el.wait_for(state="visible", timeout=10000)
    await pwd_el.click(force=True)
    await pwd_el.fill(password)
    await asyncio.sleep(0.2)
    await page.keyboard.press("Enter")
    await asyncio.sleep(0.25)
    try:
        await page.evaluate("""() => {
            const btn = document.querySelector('#passwordNext button, #passwordNext, button[jsname="LgbsSe"]');
            if (btn) btn.click();
        }""")
    except Exception: pass

async def google_android_cloud_login(email, password, on_2fa_prompt, user_id, require_web_cookies=False):
    if not require_web_cookies:
        try:
            direct = await asyncio.to_thread(gpsoauth.perform_master_login, email, password, "38918a453d071993")
            if isinstance(direct, dict) and direct.get("Token"):
                save_acc(user_id, email, direct["Token"])
                return {"status": "success", "oauth_token": direct["Token"]}
        except Exception: pass
    android_ua = "Mozilla/5.0 (Linux; Android 14; Pixel 8 Pro Build/UQ1A.231205.015; wv) AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/124.0.6367.82 Mobile Safari/537.36"
    pw_ctx = browser = context = page = None
    try:
        pw_ctx = await async_playwright().start()
        browser = await pw_ctx.chromium.launch(headless=True, args=["--disable-blink-features=AutomationControlled","--no-sandbox","--disable-dev-shm-usage","--lang=en-US"])
        context = await browser.new_context(user_agent=android_ua, viewport={"width":412,"height":915}, locale="en-US", timezone_id="America/New_York")
        page = await context.new_page()
        page.set_default_timeout(20000)
        await page.add_init_script("Object.defineProperty(navigator, 'webdriver', {get: () => undefined});")
        cap = {"val": None}
        def _on_r(resp):
            sc = resp.headers.get("set-cookie", "")
            if "oauth_token=" in sc:
                m = re.search(r'oauth_token=([^;\s]+)', sc)
                if m and len(m.group(1)) > 10: cap["val"] = m.group(1)
        page.on("response", _on_r)
        await page.goto("https://accounts.google.com/EmbeddedSetup?hl=en&gl=us&source=android&packagename=com.mergegames.gossipharbor", wait_until="domcontentloaded", timeout=25000)
        email_el = page.locator('input[type="email"], input[id="identifierId"]').first
        await email_el.wait_for(state="visible", timeout=20000)
        await email_el.click(); await email_el.fill(email)
        await asyncio.sleep(0.2); await page.keyboard.press("Enter")
        pwd_sel = 'input[type="password"], input[name="Passwd"], #password input'
        pwd_vis, skip_pwd = False, False
        for _ in range(50):
            await asyncio.sleep(0.25)
            if cap["val"]: skip_pwd = pwd_vis = True; break
            if await page.locator(pwd_sel).first.is_visible(): pwd_vis = True; break
            url = page.url
            body = ""
            try: body = await page.inner_text("body")
            except Exception: pass
            if "challenge/selection" in url or "Choose how you want to sign in" in body:
                await page.evaluate("""() => { const p = document.querySelector('[data-challengetype="1"]'); if (p) p.click(); }""")
                await asyncio.sleep(0.8); continue
            if any(k in url for k in ["challenge/dp","challenge/az"]) or "Tap Yes" in body: pwd_vis = skip_pwd = True; break
            if await page.locator("iframe[src*='recaptcha']").first.is_visible():
                await handle_recaptcha_if_present(page, user_id)
                if await page.locator(pwd_sel).first.is_visible(): pwd_vis = True; break
        if not pwd_vis:
            await log_error_screenshot(page, user_id, email, "ما بعد الإيميل", "لم يظهر حقل كلمة المرور")
            return {"status": "error", "message": "تعذر الوصول لحقل كلمة المرور."}
        if not skip_pwd:
            await fill_and_submit_password(page, pwd_sel, password)
            await asyncio.sleep(1.3)
        notified = False
        for _ in range(180):
            await asyncio.sleep(0.25)
            if cap["val"]: break
            try:
                cks = await context.cookies(["https://accounts.google.com","https://google.com"])
                tk = next((c["value"] for c in cks if c["name"]=="oauth_token"), None)
                if tk: cap["val"] = tk; break
            except Exception: pass
            body = ""
            try: body = await page.inner_text("body")
            except Exception: pass
            if any(k in body for k in ["Wrong password","كلمة المرور غير صحيحة"]):
                return {"status": "wrong_password", "message": "كلمة المرور غير صحيحة."}
            if not notified and ("Tap Yes" in body or "Match the number" in body or "Check your" in body):
                await on_2fa_prompt("جهازك", "Yes"); notified = True
            try:
                await page.evaluate("""() => {
                    for (const t of ['agree','أوافق','continue','متابعة','i agree','next','التالي']) {
                        for (const el of document.querySelectorAll('button, div[role="button"], span')) {
                            if ((el.innerText||'').trim().toLowerCase() === t) { el.click(); return; }
                        }
                    }
                }""")
            except Exception: pass
        if cap["val"]:
            save_acc(user_id, email, cap["val"], {"cookies": await context.cookies()})
            return {"status": "success", "oauth_token": cap["val"]}
        return {"status": "failed", "message": "لم يتم استخراج الجلسة خلال الوقت المحدد."}
    except Exception as e:
        return {"status": "error", "message": f"خطأ: {str(e)[:90]}"}
    finally:
        for c in [page.close() if page else None, context.close() if context else None, browser.close() if browser else None, pw_ctx.stop() if pw_ctx else None]:
            if c:
                try: await c
                except Exception: pass

async def request_gms_game_oauth(client, email, master_token, android_id, service, app_pkg, app_sig):
    payload = {
        "accountType": "HOSTED_OR_GOOGLE", "Email": email, "has_permission": "1",
        "EncryptedPasswd": master_token, "service": service, "source": "android",
        "androidId": android_id, "app": app_pkg, "client_sig": app_sig,
        "callerPkg": "com.google.android.gms", "callerSig": "38918a453d071993",
        "device_country": "us", "operatorCountry": "us", "lang": "en",
        "sdk_version": "34", "google_play_services_version": "241915000", "system_partition": "1"
    }
    try:
        resp = await client.post("https://android.clients.google.com/auth", data=payload, headers={"User-Agent": "GoogleAuth/1.4 (husky UQ1A.231205.015); gzip", "Content-Type": "application/x-www-form-urlencoded"})
        if resp.status_code == 200:
            for line in resp.text.splitlines():
                if line.startswith("Auth="): return line.split("=", 1)[1].strip()
    except Exception: pass
    return None

async def unlock_box_with_real_token(user_id, email, master_token, gsf_id, package_name, game_sig, box_id, client):
    clean_sig = (game_sig or "").replace(":", "").replace(" ", "").lower().strip()
    clean_pkg = (package_name or "").strip()
    t1, t2, t3 = await asyncio.gather(
        request_gms_game_oauth(client, email, master_token, gsf_id, "oauth2:https://www.googleapis.com/auth/games", clean_pkg, clean_sig),
        request_gms_game_oauth(client, email, master_token, gsf_id, "oauth2:https://www.googleapis.com/auth/games_lite", clean_pkg, clean_sig),
        request_gms_game_oauth(client, email, master_token, gsf_id, "oauth2:https://www.googleapis.com/auth/games.firstparty https://www.googleapis.com/auth/games", "com.google.android.play.games", "38918a453d071993"),
        return_exceptions=True
    )
    access_token = None
    if isinstance(t1, str) and t1: access_token = t1
    elif isinstance(t2, str) and t2: access_token = t2
    elif isinstance(t3, str) and t3: access_token = t3
    if not access_token:
        return {"status": "error", "msg": "✖️ فشل استخراج توكن Google Play Games."}

    game = get_game_by_id(box_id)
    active_ids = game.get("active", []) if game else []
    api_headers = {"Authorization": f"Bearer {access_token}", "Accept": "application/json"}
    unlocked_count = 0

    player_id = None
    try:
        rp = await client.get("https://games.googleapis.com/games/v1/players/me", headers=api_headers)
        if rp.status_code == 200: player_id = rp.json().get("playerId")
    except Exception: pass

    if player_id and active_ids:
        async def _unlock(aid):
            nonlocal unlocked_count
            try:
                url = f"https://games.googleapis.com/games/v1/achievements/{aid}/unlock"
                r = await client.post(url, headers=api_headers)
                if r.status_code in (200, 204):
                    unlocked_count += 1
                else:
                    url_inc = f"https://games.googleapis.com/games/v1/achievements/{aid}/increment"
                    r2 = await client.post(url_inc, headers=api_headers, json={"stepsToIncrement": 1})
                    if r2.status_code in (200, 204): unlocked_count += 1
            except Exception: pass
        await asyncio.gather(*[_unlock(aid) for aid in active_ids[:40]], return_exceptions=True)

    await scan_and_activate_quests(email, master_token, user_id, shared_client=client)
    quest_res = await process_server_quest_claim(email, master_token, user_id, shared_client=client)
    quest_msg = quest_res.get("msg", "تم فحص مهام جوجل بلاي بنجاح.")
    return {
        "status": "success",
        "claimed_now": quest_res.get("claimed_now", False),
        "points_earned": quest_res.get("points_earned", "+0 نقطة"),
        "balance": quest_res.get("balance", "0 نقطة"),
        "rank": quest_res.get("rank", "فضي (Silver 🥈)"),
        "unlocked_count": unlocked_count,
        "msg": quest_msg
    }

# ================= الهاندلرز الأساسية =================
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
                try: await bot.send_message(ref_id, "🎉 انضم صديق جديد عبر رابط دعوتك! حصلت على +2 توكن 🌑")
                except Exception: pass

    missing = await check_subscription(uid)
    user = get_user(uid)
    lang = user.get("lang", "ar")
    if missing:
        await message.answer("⚠️ يرجى الاشتراك في القنوات التالية أولاً:", reply_markup=get_sub_kb(missing, lang))
        return
    welcome = (
        f"👋 <b>أهلاً بك في بوت فتح صناديق Google Play!</b>\n\n"
        f"🌑 <b>رصيدك الحالي:</b> {user['tokens']} توكن\n"
        f"اختر من القائمة أدناه لبدء المزامنة وفتح الصناديق."
    )
    await message.answer(welcome, reply_markup=get_main_reply_kb(lang), parse_mode="HTML")

@dp.callback_query(F.data == "check_sub")
async def check_sub_cb(call: CallbackQuery):
    missing = await check_subscription(call.from_user.id)
    if missing:
        await call.answer("❌ لم تشترك في جميع القنوات بعد!", show_alert=True)
    else:
        user = get_user(call.from_user.id)
        await call.message.delete()
        await call.message.answer("✅ تم التحقق من الاشتراك بنجاح!", reply_markup=get_main_reply_kb(user.get("lang","ar")))

@dp.message(F.text.in_(["🎮 اختيار صندوق", "🎮 Select Box"]))
async def select_box_menu(message: Message, state: FSMContext):
    await state.clear()
    user = get_user(message.from_user.id)
    missing = await check_subscription(message.from_user.id)
    if missing:
        await message.answer("⚠️ اشترك في القنوات أولاً:", reply_markup=get_sub_kb(missing, user.get("lang","ar")))
        return
    await message.answer("🎮 <b>اختر الصندوق (اللعبة) الذي تريد فتحه:</b>", reply_markup=get_boxes_keyboard(user.get("lang","ar")), parse_mode="HTML")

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
    txt = f"🎯 <b>اللعبة المختارة:</b> {escape(game['name'])}\n\n📥 <b>أرسل البريد الإلكتروني لحساب Google:</b>"
    await call.message.edit_text(txt, reply_markup=get_cancel_kb(lang), parse_mode="HTML")

@dp.message(F.text.in_(["🖤 الجائزة الأسبوعية", "🖤 Weekly Reward"]))
async def weekly_reward_menu(message: Message, state: FSMContext):
    user = get_user(message.from_user.id)
    missing = await check_subscription(message.from_user.id)
    if missing:
        await message.answer("⚠️ اشترك في القنوات أولاً:", reply_markup=get_sub_kb(missing, user.get("lang","ar")))
        return
    await send_weekly_reward_menu(message.from_user.id, message_to_answer=message)

@dp.callback_query(F.data == "weekly_new_acc")
async def weekly_new_acc_cb(call: CallbackQuery, state: FSMContext):
    user = get_user(call.from_user.id)
    await state.set_state(QuestFlow.waiting_for_email)
    await state.update_data(is_weekly=True)
    await call.message.edit_text("📥 <b>أرسل البريد الإلكتروني للحساب:</b>", reply_markup=get_cancel_kb(user.get("lang","ar")), parse_mode="HTML")

@dp.callback_query(F.data == "weekly_back")
async def weekly_back_cb(call: CallbackQuery):
    await send_weekly_reward_menu(call.from_user.id, message_to_edit=call.message)

@dp.callback_query(F.data.startswith("weekly:"))
async def claim_weekly_cb(call: CallbackQuery):
    user = get_user(call.from_user.id); lang = user.get("lang","ar")
    email = call.data.split(":", 1)[1]
    token = next((t for e, t in get_accs(call.from_user.id) if e == email), None)
    if not token:
        await call.answer("✖️ الجلسة غير صالحة.", show_alert=True); return
    try: await call.message.edit_text("⌛ <b>جاري الاتصال بخوادم جوجل...</b>", parse_mode="HTML")
    except Exception: pass
    await run_in_queue(finish_weekly_reward(email, token, call.from_user.id, call.message, lang), timeout_sec=60.0)

@dp.message(QuestFlow.waiting_for_email)
async def process_email(message: Message, state: FSMContext):
    email = (message.text or "").strip()
    if "@" not in email or "." not in email:
        await message.answer("✖️ يرجى إرسال بريد إلكتروني صحيح.")
        return
    lang = get_user(message.from_user.id).get("lang", "ar")
    await state.update_data(email=email)
    await state.set_state(QuestFlow.waiting_for_password)
    await message.answer(
        f"🔑 <b>أرسل كلمة المرور لحساب:</b>\n<code>{escape(email)}</code>",
        reply_markup=get_cancel_kb(lang), parse_mode="HTML"
    )

@dp.message(QuestFlow.waiting_for_password)
async def process_password(message: Message, state: FSMContext):
    password = (message.text or "").strip()
    data = await state.get_data()
    email = data.get("email")
    box_id = data.get("box_id")
    is_weekly = data.get("is_weekly", False)
    uid = message.from_user.id
    lang = get_user(uid).get("lang", "ar")

    try: await message.delete()
    except Exception: pass
    status_msg = await message.answer("⌛ <b>جاري تسجيل الدخول وفتح الصندوق...</b>", parse_mode="HTML")
    await state.clear()

    async def on_2fa(phone, num):
        try:
            await bot.send_message(uid, f"📲 <b>مطلوب تأكيد 2FA:</b>\nيرجى الموافقة على الإشعار في هاتفك ({phone}) برقم <b>{num}</b>", parse_mode="HTML")
        except Exception: pass

    login_res = await run_in_queue(google_android_cloud_login(email, password, on_2fa, uid), timeout_sec=120.0)
    if login_res.get("status") != "success":
        await status_msg.edit_text(f"✖️ <b>فشل تسجيل الدخول:</b> {escape(login_res.get('message','خطأ'))}", parse_mode="HTML")
        return

    token_val = login_res["oauth_token"]

    if is_weekly:
        await finish_weekly_reward(email, token_val, uid, status_msg, lang)
        return

    game = get_game_by_id(box_id) or {}
    box_name = game.get("name", box_id or "Box")
    masked = mask_email(email)
    try: await status_msg.edit_text(format_sync_message(box_name, masked, 1, lang), parse_mode="HTML")
    except Exception: pass

    async def do_sync():
        async with httpx.AsyncClient(timeout=25.0, follow_redirects=True) as client:
            debug_log = []
            headers, gsf_id, master_token = await prepare_fdfe_session(client, email, token_val, uid, debug_log)
            if not headers:
                return {"status": "error", "msg": "✖️ انتهت صلاحية الجلسة."}
            try: await status_msg.edit_text(format_sync_message(box_name, masked, 2, lang), parse_mode="HTML")
            except Exception: pass
            await scan_and_activate_quests(email, master_token, uid, shared_client=client, shared_headers=headers)
            try: await status_msg.edit_text(format_sync_message(box_name, masked, 3, lang), parse_mode="HTML")
            except Exception: pass
            res = await unlock_box_with_real_token(uid, email, master_token, gsf_id, game.get("package",""), game.get("sig",""), box_id, client)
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
            f"🏆 <b>الإنجازات المفتوحة:</b> {sync_res.get('unlocked_count', 0)}\n"
            f"🎁 <b>النقاط المكتسبة:</b> {sync_res.get('points_earned', '+0')}\n"
            f"⭐ <b>الرصيد:</b> {sync_res.get('balance', '0')}\n"
            f"</blockquote>"
        )
    else:
        inc_stat("failed_syncs")
        txt = f"⚠️ <b>اكتملت المزامنة مع ملاحظات:</b>\n{sync_res.get('msg', '')}"
    try: await status_msg.edit_text(txt, parse_mode="HTML")
    except Exception: pass

# ================= قوائم الرصيد والمهام والمتصدرين =================
@dp.message(F.text.in_(["🌑 الرصيد والشحن", "🌑 Balance & Top-up", "🎱 المكافآت والمهام", "🎱 Rewards & Tasks"]))
async def profit_menu_handler(message: Message):
    user = get_user(message.from_user.id); lang = user.get("lang", "ar")
    txt = f"🌑 <b>رصيدك الحالي:</b> {user['tokens']} توكن\n\nاختر إحدى الطرق أدناه لزيادة رصيدك:"
    await message.answer(txt, reply_markup=get_profit_menu_kb(lang), parse_mode="HTML")

@dp.callback_query(F.data == "earn_back")
async def earn_back_cb(call: CallbackQuery):
    user = get_user(call.from_user.id); lang = user.get("lang","ar")
    await call.message.delete()
    await call.message.answer("🏠 <b>القائمة الرئيسية:</b>", reply_markup=get_main_reply_kb(lang), parse_mode="HTML")

@dp.callback_query(F.data == "earn_daily")
async def earn_daily_cb(call: CallbackQuery):
    uid = call.from_user.id
    user = get_user(uid)
    now = time.time()
    if now - user.get("last_daily", 0) < 86400:
        rem = int(86400 - (now - user.get("last_daily", 0)))
        h, r = divmod(rem, 3600); m, _ = divmod(r, 60)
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
    txt = f"👥 <b>دعوة الأصدقاء:</b>\n\n🔗 <b>رابط الدعوة الخاص بك:</b>\n<code>{link}</code>\n\n🎁 تحصل على <b>+2 توكن</b> لكل صديق ينضم عبر رابطك!\n📊 إجمالي إحالاتك: <b>{user.get('invites', 0)}</b>"
    await call.message.answer(txt, parse_mode="HTML")

@dp.callback_query(F.data == "earn_sponsors")
async def earn_sponsors_cb(call: CallbackQuery):
    active = get_active_sponsor_channels()
    if not active:
        await call.answer("لا توجد قنوات رعاية حالياً.", show_alert=True); return
    btns = [[InlineKeyboardButton(text=f"📢 {c['title']} (+{c['reward']} 🌑)", url=f"https://t.me/{c['channel'].replace('@','')}", style="primary")] for c in active]
    await call.message.answer("📢 <b>اشترك في القنوات التالية للحصول على التوكنات:</b>", reply_markup=InlineKeyboardMarkup(inline_keyboard=btns), parse_mode="HTML")

@dp.callback_query(F.data == "earn_promo")
async def earn_promo_cb(call: CallbackQuery, state: FSMContext):
    await state.set_state(UserPromoFlow.waiting_for_promo_code)
    await call.message.answer("🎟️ <b>أرسل كود الهدية (Promo Code):</b>", parse_mode="HTML")

@dp.message(UserPromoFlow.waiting_for_promo_code)
async def process_promo_code(message: Message, state: FSMContext):
    code = (message.text or "").strip()
    doc = promo_coll.find_one({"code": code})
    uid = message.from_user.id
    if not doc:
        await message.answer("✖️ <b>الكود غير صحيح أو منتهي الصلاحية.</b>", parse_mode="HTML")
        await state.clear(); return
    used_by = doc.get("used_by", [])
    if uid in used_by or len(used_by) >= doc.get("uses", 1):
        await message.answer("✖️ <b>لقد استخدمت هذا الكود مسبقاً أو انتهى عدد الاستخدامات.</b>", parse_mode="HTML")
        await state.clear(); return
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
    user = get_user(message.from_user.id); lang = user.get("lang", "ar")
    txt = await generate_leaderboard_text(message.from_user.id, lang)
    await message.answer(txt, reply_markup=get_leaderboard_kb(lang), parse_mode="HTML")

@dp.callback_query(F.data == "refresh_lb")
async def refresh_lb_cb(call: CallbackQuery):
    user = get_user(call.from_user.id); lang = user.get("lang", "ar")
    txt = await generate_leaderboard_text(call.from_user.id, lang)
    try: await call.message.edit_text(txt, reply_markup=get_leaderboard_kb(lang), parse_mode="HTML")
    except Exception: pass

@dp.message(F.text.in_(["🔌 الدعم الفني", "🔌 Support"]))
async def support_handler(message: Message):
    await message.answer(f"🔌 <b>للدعم الفني والاستفسارات، تواصل مع المشرف:</b>\n👤 <a href='tg://user?id={ADMIN_ID}'>اضغط هنا</a>", parse_mode="HTML")

@dp.message(F.text.in_(["⚙️ تغيير اللغة", "⚙️ Change Language"]))
async def change_lang_handler(message: Message):
    uid = message.from_user.id
    cur = get_user(uid).get("lang", "ar")
    new_lang = "en" if cur == "ar" else "ar"
    users_coll.update_one({"user_id": uid}, {"$set": {"lang": new_lang}})
    await message.answer("✅ Language changed to English." if new_lang == "en" else "✅ تم تغيير اللغة إلى العربية.", reply_markup=get_main_reply_kb(new_lang))

@dp.callback_query(F.data == "cancel")
async def cancel_cb(call: CallbackQuery, state: FSMContext):
    await state.clear()
    user = get_user(call.from_user.id)
    try: await call.message.delete()
    except Exception: pass
    await call.message.answer("🏠 <b>القائمة الرئيسية:</b>", reply_markup=get_main_reply_kb(user.get("lang","ar")), parse_mode="HTML")

# ================= طلب صندوق جديد =================
@dp.callback_query(F.data == "req_box")
async def req_box_cb(call: CallbackQuery, state: FSMContext):
    await state.set_state(BoxRequestFlow.waiting_for_photo)
    await call.message.edit_text("📸 <b>أرسل صورة واضحة توضح المهام المطلوبة واسم اللعبة:</b>", reply_markup=get_cancel_kb(), parse_mode="HTML")

@dp.message(BoxRequestFlow.waiting_for_photo, F.photo)
async def req_box_photo(message: Message, state: FSMContext):
    await bot.send_photo(ADMIN_ID, message.photo[-1].file_id, caption=f"📥 طلب صندوق جديد من: <code>{message.from_user.id}</code>", parse_mode="HTML")
    await message.answer("✅ <b>تم إرسال طلبك للإدارة بنجاح!</b>", parse_mode="HTML")
    await state.clear()

# ================= لوحة الأدمن =================
@dp.message(Command("admin"))
async def admin_cmd(message: Message, state: FSMContext):
    if not is_any_admin(message.from_user.id): return
    await state.clear()
    await show_admin_panel(message, user_id=message.from_user.id)

@dp.callback_query(F.data == "admin_home")
async def admin_home_cb(call: CallbackQuery, state: FSMContext):
    if not is_any_admin(call.from_user.id): return
    await state.clear()
    await show_admin_panel(call, user_id=call.from_user.id)

@dp.callback_query(F.data == "subadm_users_count")
async def subadm_users_cnt(call: CallbackQuery):
    if not is_any_admin(call.from_user.id): return
    await call.answer(f"👥 عدد المستخدمين: {users_coll.count_documents({})}", show_alert=True)

@dp.callback_query(F.data.in_(["admin_create_promo", "subadm_create_promo"]))
async def create_promo_cb(call: CallbackQuery, state: FSMContext):
    if not is_any_admin(call.from_user.id): return
    await state.set_state(AdminFlow.waiting_for_promo_creation)
    await call.message.edit_text("🎟️ <b>أرسل الكود، القيمة، العدد:</b>\nمثال: <code>FREE5 5 100</code>", parse_mode="HTML")

@dp.message(AdminFlow.waiting_for_promo_creation)
async def process_promo_create(msg: Message, state: FSMContext):
    if not is_any_admin(msg.from_user.id): return
    try:
        p = msg.text.split(); code, amt, uses = p[0], int(p[1]), int(p[2]) if len(p)>2 else 1
        promo_coll.update_one({"code": code}, {"$set": {"amount": amt, "uses": uses, "used_by": []}}, upsert=True)
        await msg.answer(f"✅ تم إنشاء كود <code>{escape(code)}</code> بقيمة {amt} توكن.")
    except Exception: await msg.answer("✖️ صيغة خاطئة.")
    await state.clear(); await show_admin_panel(msg, user_id=msg.from_user.id)

@dp.callback_query(F.data == "admin_charge_user")
async def charge_user_cb(call: CallbackQuery, state: FSMContext):
    if not is_main_admin(call.from_user.id): return
    await state.set_state(AdminFlow.waiting_for_charge)
    await call.message.edit_text("💳 <b>أرسل الآيدي والمبلغ (المعرف المبلغ):</b>", parse_mode="HTML")

@dp.message(AdminFlow.waiting_for_charge)
async def process_charge(msg: Message, state: FSMContext):
    if not is_main_admin(msg.from_user.id): return
    try:
        p = msg.text.split(); uid, amt = int(p[0]), int(p[1])
        users_coll.update_one({"user_id": uid}, {"$inc": {"tokens": amt}}, upsert=True)
        await msg.answer(f"✅ تم شحن {amt} توكن للمستخدم <code>{uid}</code>.")
    except Exception: await msg.answer("✖️ صيغة خاطئة.")
    await state.clear(); await show_admin_panel(msg, user_id=msg.from_user.id)

@dp.callback_query(F.data.in_(["subadm_add_sponsor", "adm_sponsors_menu"]))
async def add_sponsor_cb(call: CallbackQuery, state: FSMContext):
    if not is_any_admin(call.from_user.id): return
    await state.set_state(AdminFlow.waiting_for_sub_add_sponsor)
    await call.message.edit_text("📢 <b>أرسل: @Channel|المدة|المكافأة|الاسم</b>\nمثال: <code>@MyChan|24h|2|قناتي</code>", parse_mode="HTML")

@dp.message(AdminFlow.waiting_for_sub_add_sponsor)
async def process_add_sponsor(msg: Message, state: FSMContext):
    if not is_any_admin(msg.from_user.id): return
    try:
        parts = [x.strip() for x in msg.text.split("|")]
        dur = parse_duration_to_seconds(parts[1])
        if not dur: raise ValueError()
        rew = int(parts[2]) if len(parts)>2 and parts[2].isdigit() else 2
        title = parts[3] if len(parts)>3 else ""
        doc = add_timed_sponsor_channel(parts[0], dur, rew, msg.from_user.id, title)
        await msg.answer(f"✅ تمت إضافة <code>{escape(doc['channel'])}</code> لمدة {format_remaining_time(doc['expires_at'])}.")
    except Exception: await msg.answer("✖️ صيغة خاطئة.")
    await state.clear(); await show_admin_panel(msg, user_id=msg.from_user.id)

@dp.callback_query(F.data.in_(["subadm_del_sponsor", "adm_del_spo"]))
async def del_sponsor_cb(call: CallbackQuery):
    if not is_any_admin(call.from_user.id): return
    active = get_active_sponsor_channels()
    if not active: await call.answer("لا توجد قنوات رعاية.", show_alert=True); return
    btns = [[InlineKeyboardButton(text=f"🗑️ {c['channel']}", callback_data=f"del_sp_now:{c['channel']}", style="danger")] for c in active]
    await call.message.edit_text("اختر قناة للحذف:", reply_markup=InlineKeyboardMarkup(inline_keyboard=btns))

@dp.callback_query(F.data.startswith("del_sp_now:"))
async def del_sp_now(call: CallbackQuery):
    if not is_any_admin(call.from_user.id): return
    delete_sponsor_channel(call.data.split(":",1)[1])
    await call.answer("✔️ تم الحذف")
    await show_admin_panel(call, user_id=call.from_user.id)

@dp.callback_query(F.data == "subadm_list_sponsors")
async def list_sponsors_cb(call: CallbackQuery):
    if not is_any_admin(call.from_user.id): return
    active = get_active_sponsor_channels()
    lines = "\n".join([f"📢 <code>{escape(c['channel'])}</code> (+{c['reward']} 🌑 | {format_remaining_time(c['expires_at'])})" for c in active]) or "لا يوجد"
    await call.message.edit_text(lines, parse_mode="HTML")

@dp.callback_query(F.data == "adm_add_man")
async def add_man_cb(call: CallbackQuery, state: FSMContext):
    if not is_main_admin(call.from_user.id): return
    await state.set_state(AdminFlow.waiting_for_add_man)
    await call.message.edit_text("➕ أرسل معرف القناة الإجبارية (مثال: @Channel):")

@dp.message(AdminFlow.waiting_for_add_man)
async def process_add_man(msg: Message, state: FSMContext):
    if not is_main_admin(msg.from_user.id): return
    save_chan("man", msg.text.strip())
    await msg.answer("✔️ تمت الإضافة."); await state.clear(); await show_admin_panel(msg, user_id=msg.from_user.id)

@dp.callback_query(F.data == "adm_del_man")
async def del_man_cb(call: CallbackQuery, state: FSMContext):
    if not is_main_admin(call.from_user.id): return
    await state.set_state(AdminFlow.waiting_for_del_man)
    await call.message.edit_text("✖️ أرسل معرف القناة الإجبارية للحذف:")

@dp.message(AdminFlow.waiting_for_del_man)
async def process_del_man(msg: Message, state: FSMContext):
    if not is_main_admin(msg.from_user.id): return
    save_chan("man", msg.text.strip(), False)
    await msg.answer("✔️ تم الحذف."); await state.clear(); await show_admin_panel(msg, user_id=msg.from_user.id)

@dp.callback_query(F.data == "adm_add_sub")
async def add_sub_cb(call: CallbackQuery, state: FSMContext):
    if not is_main_admin(call.from_user.id): return
    await state.set_state(AdminFlow.waiting_for_add_sub_admin)
    await call.message.edit_text("👤 أرسل آيدي الأدمن المحدود:")

@dp.message(AdminFlow.waiting_for_add_sub_admin)
async def process_add_sub(msg: Message, state: FSMContext):
    if not is_main_admin(msg.from_user.id): return
    if msg.text.strip().isdigit():
        add_limited_admin(int(msg.text.strip()))
        await msg.answer("✅ تمت الإضافة.")
    else: await msg.answer("✖️ آيدي غير صحيح.")
    await state.clear(); await show_admin_panel(msg, user_id=msg.from_user.id)

@dp.callback_query(F.data == "adm_del_sub")
async def del_sub_cb(call: CallbackQuery, state: FSMContext):
    if not is_main_admin(call.from_user.id): return
    await state.set_state(AdminFlow.waiting_for_del_sub_admin)
    await call.message.edit_text("🚫 أرسل آيدي الأدمن المحدود للحذف:")

@dp.message(AdminFlow.waiting_for_del_sub_admin)
async def process_del_sub(msg: Message, state: FSMContext):
    if not is_main_admin(msg.from_user.id): return
    if msg.text.strip().isdigit(): remove_limited_admin(int(msg.text.strip()))
    await msg.answer("✔️ تمت المعالجة.")
    await state.clear(); await show_admin_panel(msg, user_id=msg.from_user.id)

@dp.callback_query(F.data == "adm_games")
async def adm_games_cb(call: CallbackQuery):
    if not is_main_admin(call.from_user.id): return
    games = get_local_games()
    btns = [[InlineKeyboardButton(text=f"⚙️ {g['name']} ({len(g.get('active',[]))})", callback_data=f"mg_game:{g['box_id']}", style="primary")] for g in games]
    btns.append([InlineKeyboardButton(text="🔙 رجوع", callback_data="admin_home", style="danger")])
    await call.message.edit_text("🎮 <b>اختر اللعبة لإدارة إنجازاتها:</b>", reply_markup=InlineKeyboardMarkup(inline_keyboard=btns), parse_mode="HTML")

@dp.callback_query(F.data.startswith("mg_"))
async def mg_game_cb(call: CallbackQuery):
    if not is_main_admin(call.from_user.id): return
    parts = call.data.split(":")
    act, bid = parts[0], parts[1]
    g = get_game_by_id(bid)
    if act == "mg_game":
        btns = [[InlineKeyboardButton(text=f"{'✅' if t['id'] in g.get('active',[]) else '❌'} {t['title'][:30]}", callback_data=f"mg_tog:{bid}:{t['id']}", style="success" if t['id'] in g.get('active',[]) else "danger")] for t in g.get("all", [])[:60]]
        btns.append([InlineKeyboardButton(text="🔙 رجوع", callback_data="adm_games", style="primary")])
        await call.message.edit_text(f"🎮 <b>{escape(g['name'])}</b>", reply_markup=InlineKeyboardMarkup(inline_keyboard=btns), parse_mode="HTML")
    elif act == "mg_tog":
        aid = parts[2]
        act_list = g.get("active", [])
        if aid in act_list: act_list.remove(aid)
        else: act_list.append(aid)
        g["active"] = act_list
        await call.answer("تم التحديث ✅")
        try: await call.message.edit_reply_markup(reply_markup=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text=f"{'✅' if t['id'] in act_list else '❌'} {t['title'][:30]}", callback_data=f"mg_tog:{bid}:{t['id']}", style="success" if t['id'] in act_list else "danger")] for t in g.get("all", [])[:60]] + [[InlineKeyboardButton(text="🔙 رجوع", callback_data="adm_games", style="primary")]]))
        except Exception: pass

@dp.callback_query(F.data == "adm_stats")
async def adm_stats_cb(call: CallbackQuery):
    if not is_main_admin(call.from_user.id): return
    s = settings_coll.find_one({"_id": "bot_stats"}) or {}
    txt = f"📊 <b>الإحصائيات:</b>\n👥 المستخدمون: {users_coll.count_documents({})}\n🗃️ الجلسات: {accounts_coll.count_documents({})}\n🔄 المزامنات: {s.get('total_syncs',0)}\n✔️ ناجحة: {s.get('success_syncs',0)}\n✖️ فاشلة: {s.get('failed_syncs',0)}"
    await call.message.edit_text(txt, reply_markup=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="🔙 رجوع", callback_data="admin_home", style="danger")]]), parse_mode="HTML")

@dp.callback_query(F.data == "adm_queue")
async def adm_queue_cb(call: CallbackQuery):
    if not is_main_admin(call.from_user.id): return
    mx = get_max_concurrent()
    txt = f"🚦 <b>الطابور:</b> {active_logins}/{mx}"
    kb = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="➕", callback_data="adm_q_up", style="success"), InlineKeyboardButton(text="➖", callback_data="adm_q_down", style="danger")],[InlineKeyboardButton(text="🔙 رجوع", callback_data="admin_home", style="primary")]])
    await call.message.edit_text(txt, reply_markup=kb, parse_mode="HTML")

@dp.callback_query(F.data.in_(["adm_q_up", "adm_q_down"]))
async def adm_q_adj(call: CallbackQuery):
    if not is_main_admin(call.from_user.id): return
    mx = get_max_concurrent()
    set_max_concurrent(mx + 1 if call.data == "adm_q_up" else max(1, mx - 1))
    await adm_queue_cb(call)

@dp.callback_query(F.data.startswith("adm_err_logs:"))
async def adm_err_logs_cb(call: CallbackQuery):
    if not is_main_admin(call.from_user.id): return
    logs = list(errors_coll.find({}).sort("ts", -1).limit(20))
    if not logs: await call.answer("لا توجد أخطاء.", show_alert=True); return
    item = logs[0]
    await call.message.answer_photo(item["file_id"], caption=f"📸 خطأ: {escape(str(item.get('reason','')))}")

# ================= تشغيل البوت =================
async def main():
    asyncio.create_task(sponsor_auto_delete_loop())
    try:
        await bot.set_my_commands([
            BotCommand(command="start", description="بدء البوت / Start"),
            BotCommand(command="admin", description="لوحة التحكم / Admin")
        ])
    except Exception: pass
    await bot.delete_webhook(drop_pending_updates=True)
    print("✅ البوت يعمل الآن على Railway...")
    await dp.start_polling(bot)

if __name__ == "__main__":
    asyncio.run(main())