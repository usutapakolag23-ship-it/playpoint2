import asyncio
import concurrent.futures
import faulthandler
import io
import json
import logging
import os
import re
import secrets
import sqlite3
import string
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from urllib.parse import unquote

faulthandler.enable()

from instagrapi import Client
from instagrapi.exceptions import (
    ChallengeRequired,
    LoginRequired,
    PleaseWaitFewMinutes,
    MediaNotFound,
    TwoFactorRequired,
)
from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.request import HTTPXRequest
from telegram.ext import (
    ApplicationBuilder,
    CommandHandler,
    MessageHandler,
    CallbackQueryHandler,
    filters,
    ContextTypes,
    ApplicationHandlerStop,
)

# ═══════════════════════════════════════════════════════════════
#  أدوات واجهة
# ═══════════════════════════════════════════════════════════════

def B(text, cb=None, url=None, style=None):
    kwargs = {"text": text}
    if cb is not None:
        kwargs["callback_data"] = cb
    if url is not None:
        kwargs["url"] = url
    if style:
        try:
            if (style in ("pink", "purple")
                    and not globals().get("_ALLOW_EXTRA_COLORS", True)):
                style = "primary"
            return InlineKeyboardButton(style=style, **kwargs)
        except Exception:
            return InlineKeyboardButton(**kwargs)
    return InlineKeyboardButton(**kwargs)


def nav_rows(back_cb="nav:back", home_cb="nav:home", include_stop=True):
    row = [
        B("⬅️ رجوع", cb=back_cb, style="primary"),
        B("🏠 الرئيسية", cb=home_cb, style="success"),
    ]
    rows = [row]
    if include_stop:
        rows.append([
            B("🛑 إنهاء الدورة", cb="act:stop_cycle", style="danger"),
            B("🔐 استخراج كوكيز", cb="acc:cookies", style="primary"),
        ])
    else:
        rows.append([
            B("🔐 استخراج كوكيز", cb="acc:cookies", style="primary"),
        ])
    return rows


# ═══════════════════════════════════════════════════════════════
#  الإعدادات
# ═══════════════════════════════════════════════════════════════

TELEGRAM_TOKEN = os.getenv("TELEGRAM_TOKEN", "123456:ABC-DEF...")
ENV_ADMIN_IDS = [
    int(x) for x in os.getenv("ADMIN_IDS", "111111111").split(",")
    if x.strip()
]
OWNER_CONTACT = os.getenv("OWNER_CONTACT", "@devleper_control")
_ALLOW_EXTRA_COLORS = False  # ← False لتعطيل الوردي/البنفسجي

DB_PATH = os.getenv("DB_PATH", "/data/pod.db")
SESSION_FILE = os.getenv("SESSION_FILE", "/data/ig_session.json")
SESSION_DIR = os.getenv("SESSION_DIR", "/data/ig_sessions")

DATA_JSON_PATH = os.getenv("DATA_JSON_PATH", "/app/bot_data.json")
DATA_JSON_BACKUP = os.getenv("DATA_JSON_BACKUP", "/data/bot_data.json")

DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
IG_PROXY = os.getenv("IG_PROXY", "").strip()

COLLECTION_INACTIVITY_MINUTES = int(os.getenv("COLLECTION_INACTIVITY_MINUTES", "0"))
POLL_INTERVAL = int(os.getenv("POLL_INTERVAL", "6"))
POLL_FETCH_AMOUNT = int(os.getenv("POLL_FETCH_AMOUNT", "50"))

IG_DELAY_MIN = float(os.getenv("IG_DELAY_MIN", "0.03"))
IG_DELAY_MAX = float(os.getenv("IG_DELAY_MAX", "0.08"))

MAX_RETRIES = int(os.getenv("MAX_RETRIES", "10"))
LOGIN_TIMEOUT = int(os.getenv("LOGIN_TIMEOUT", "60"))
NET_TIMEOUT = int(os.getenv("NET_TIMEOUT", "300"))
THREADS_CACHE_TTL = int(os.getenv("THREADS_CACHE_TTL", "180"))
CHECK_CONCURRENCY = int(os.getenv("CHECK_CONCURRENCY", "1"))

_JSON_LOCK = threading.Lock()
_STATE_LOCK = threading.RLock()
_PERSIST_LOCK = threading.Lock()
_persist_event = threading.Event()
_persist_started = False

_KV_CACHE = {}
_ADMINS_CACHE = set(ENV_ADMIN_IDS)
_TG_USERS_CACHE = {}
_LICENSES_CACHE = {}
_USERS_LICENSE_CACHE = {}
_ACCOUNTS_CACHE = {}
_TARGETS_CACHE = {}
_next_account_id = 1
_pod_ref = None

_nav_stack = {}
_menu_msg_ids = {}
_transient = {}
_pending = {}
_flash = {}
thread_cache = {}
_viewing_user = {}
pending_license = set()
pending_login = {}
pending_admin_action = {}
pending_cookie_extraction = {}
pending_cookie_add = {}  # {tg_id: cookie extraction state}
pending_cookie_follow = {}
_panels_local = {}

# ═══════════════════════════════════════════════════════════════
#  PostgreSQL
# ═══════════════════════════════════════════════════════════════

def _pg_url():
    url = DATABASE_URL
    if not url:
        return ""
    if url.startswith("postgres://"):
        url = "postgresql://" + url[len("postgres://"):]
    return url


def _pg_connect():
    url = _pg_url()
    if not url:
        return None
    import psycopg2
    return psycopg2.connect(url, connect_timeout=6)


def pg_init():
    if not DATABASE_URL:
        return
    try:
        conn = _pg_connect()
        if not conn:
            return
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS pod_state (
                    id INTEGER PRIMARY KEY,
                    payload TEXT NOT NULL,
                    updated_at TIMESTAMPTZ DEFAULT NOW()
                )
            """)
        conn.commit()
        conn.close()
    except Exception as e:
        print(f"[pg] init warning: {e}")


def pg_save(payload_dict):
    if not DATABASE_URL:
        return
    try:
        conn = _pg_connect()
        if not conn:
            return
        payload_text = json.dumps(payload_dict, ensure_ascii=False)
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO pod_state (id, payload, updated_at)
                VALUES (1, %s, NOW())
                ON CONFLICT (id) DO UPDATE
                SET payload = EXCLUDED.payload, updated_at = NOW()
            """, (payload_text,))
        conn.commit()
        conn.close()
    except Exception as e:
        print(f"[pg] save warning: {e}")


def pg_load():
    if not DATABASE_URL:
        return None
    try:
        conn = _pg_connect()
        if not conn:
            return None
        with conn.cursor() as cur:
            cur.execute("SELECT payload FROM pod_state WHERE id = 1")
            row = cur.fetchone()
        conn.close()
        if row and row[0]:
            return json.loads(row[0])
    except Exception as e:
        print(f"[pg] load warning: {e}")
    return None


def pg_sync_on_start():
    pg_data = pg_load()
    if not pg_data or not isinstance(pg_data, dict):
        return False
    local_data = None
    if DATA_JSON_BACKUP and os.path.exists(DATA_JSON_BACKUP):
        local_data = _read_json_file(DATA_JSON_BACKUP)
    if not local_data:
        local_data = _read_json_file(DATA_JSON_PATH)
    pg_ts = pg_data.get("saved_at") or ""
    local_ts = (local_data or {}).get("saved_at") or ""
    if not local_data or pg_ts >= local_ts:
        _atomic_write_json(DATA_JSON_PATH, pg_data)
        if DATA_JSON_BACKUP:
            _atomic_write_json(DATA_JSON_BACKUP, pg_data)
        return True
    pg_save(local_data)
    return False


# ═══════════════════════════════════════════════════════════════
#  JSON persistence
# ═══════════════════════════════════════════════════════════════

def _ensure_dir(p):
    d = os.path.dirname(p) or "."
    os.makedirs(d, exist_ok=True)


def _atomic_write_json(path, data):
    try:
        _ensure_dir(path)
        tmp = f"{path}.tmp.{os.getpid()}.{threading.get_ident()}"
        with _JSON_LOCK:
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False, indent=2)
            os.replace(tmp, path)
    except Exception as e:
        print(f"[json] write warning ({path}): {e}")


def _read_json_file(path):
    if not path or not os.path.exists(path):
        return None
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def mark_dirty():
    _persist_event.set()


def _rows(cur):
    try:
        return [dict(r) for r in cur.fetchall()]
    except Exception:
        return []


def _build_export_data(include_sessions=False):
    with _STATE_LOCK:
        kv_copy = dict(_KV_CACHE)
        admins = sorted(_ADMINS_CACHE)
        tg_users = dict(_TG_USERS_CACHE)
        licenses_copy = dict(_LICENSES_CACHE)
        users_lic = dict(_USERS_LICENSE_CACHE)
        accounts_copy = [dict(v) for v in _ACCOUNTS_CACHE.values()]
        targets_copy = [dict(v) for v in _TARGETS_CACHE.values()]

    if _pod_ref is not None:
        parts = _pod_ref.snapshot_parts()
        reels = _pod_ref.snapshot_reels()
    else:
        parts, reels = [], []

    accounts_out = []
    for a in sorted(accounts_copy, key=lambda x: int(x.get("id") or 0)):
        entry = {
            "id": a.get("id"),
            "username": a.get("username") or "",
            "session_file": a.get("session_file") or "",
            "created_at": a.get("created_at") or "",
            "added_by": str(a.get("added_by") or ""),
            "is_shared": int(a.get("is_shared", 0) or 0),
        }
        if include_sessions:
            sf = entry["session_file"]
            if sf and os.path.exists(sf):
                sd = _read_json_file(sf)
                if sd is not None:
                    entry["session"] = sd
        accounts_out.append(entry)

    seen = {}
    for k, v in kv_copy.items():
        if k.startswith("seen_"):
            tid = k[len("seen_"):]
            try:
                seen[tid] = json.loads(v)
            except Exception:
                seen[tid] = []

    try:
        hist = json.loads(kv_copy.get("state_history", "[]"))
    except Exception:
        hist = []

    active_aid = kv_copy.get("active_account_id") or None
    try:
        active_aid = int(active_aid) if active_aid else None
    except Exception:
        active_aid = None

    return {
        "saved_at": datetime.now(timezone.utc).isoformat(),
        "admins": admins,
        "telegram_users": tg_users,
        "licenses": list(licenses_copy.values()),
        "users_licenses": users_lic,
        "accounts": accounts_out,
        "active_account_id": active_aid,
        "targets": targets_copy,
        "active_target": {
            "thread_id": kv_copy.get("target_thread_id") or None,
            "title": kv_copy.get("target_thread_title") or "",
        },
        "state": kv_copy.get("state", "idle"),
        "state_history": hist,
        "participants": parts,
        "reels": reels,
        "seen": seen,
        "last_report": kv_copy.get("last_report", ""),
        "ig_username": kv_copy.get("ig_username", ""),
    }


def _do_persist():
    with _PERSIST_LOCK:
        data_full = _build_export_data(include_sessions=True)
        data_light = dict(data_full)
        data_light["accounts"] = [
            {k: v for k, v in a.items() if k != "session"}
            for a in data_full.get("accounts", [])
        ]
        _atomic_write_json(DATA_JSON_PATH, data_light)
        if DATA_JSON_BACKUP and DATA_JSON_BACKUP != DATA_JSON_PATH:
            _atomic_write_json(DATA_JSON_BACKUP, data_light)
        pg_save(data_full)

        with _STATE_LOCK:
            kv_copy = dict(_KV_CACHE)
            admins = sorted(_ADMINS_CACHE)
            tg_users = dict(_TG_USERS_CACHE)
            licenses_copy = dict(_LICENSES_CACHE)
            users_lic = dict(_USERS_LICENSE_CACHE)
            accounts_copy = [dict(v) for v in _ACCOUNTS_CACHE.values()]
            targets_copy = [dict(v) for v in _TARGETS_CACHE.values()]

        kv_copy["telegram_users"] = json.dumps(tg_users, ensure_ascii=False)
        kv_copy["extra_admins"] = json.dumps(
            [a for a in admins if a not in ENV_ADMIN_IDS]
        )

        parts = data_light["participants"]
        reels = data_light["reels"]

        conn = sqlite3.connect(DB_PATH, timeout=5.0)
        try:
            conn.execute("BEGIN")
            conn.execute("DELETE FROM kv")
            conn.executemany(
                "INSERT INTO kv(k,v) VALUES(?,?)",
                [(str(k), str(v)) for k, v in kv_copy.items()],
            )
            conn.execute("DELETE FROM licenses")
            conn.executemany(
                "INSERT OR REPLACE INTO licenses"
                "(code, days, permanent, vip, used_by, used_at, created_at, created_by) "
                "VALUES(?,?,?,?,?,?,?,?)",
                [
                    (
                        lic.get("code", ""),
                        int(lic.get("days", 0) or 0),
                        1 if lic.get("permanent") else 0,
                        1 if lic.get("vip") else 0,
                        str(lic.get("used_by", "") or ""),
                        lic.get("used_at") or "",
                        lic.get("created_at") or "",
                        str(lic.get("created_by", "") or ""),
                    )
                    for lic in licenses_copy.values()
                    if lic.get("code")
                ],
            )
            conn.execute("DELETE FROM users_license")
            conn.executemany(
                "INSERT OR REPLACE INTO users_license"
                "(tg_id, username, first_name, expires_at, permanent, vip, trial, trial_notified, activated_at, active) "
                "VALUES(?,?,?,?,?,?,?,?,?,?)",
                [
                    (
                        str(tg_id),
                        u.get("username", "") or "",
                        u.get("first_name", "") or "",
                        u.get("expires_at") or "",
                        1 if u.get("permanent") else 0,
                        1 if u.get("vip") else 0,
                        1 if u.get("trial") else 0,
                        1 if u.get("trial_notified") else 0,
                        u.get("activated_at") or "",
                        int(u.get("active", 1) or 0),
                    )
                    for tg_id, u in users_lic.items()
                ],
            )
            conn.execute("DELETE FROM accounts")
            conn.executemany(
                "INSERT OR REPLACE INTO accounts"
                "(id, username, session_file, created_at, added_by, is_shared) "
                "VALUES(?,?,?,?,?,?)",
                [
                    (
                        int(a.get("id") or 0),
                        a.get("username") or "",
                        a.get("session_file") or "",
                        a.get("created_at") or "",
                        str(a.get("added_by") or ""),
                        int(a.get("is_shared", 0) or 0),
                    )
                    for a in accounts_copy
                    if int(a.get("id") or 0) > 0
                ],
            )
            conn.execute("DELETE FROM targets")
            conn.executemany(
                "INSERT OR REPLACE INTO targets(thread_id, title, added_at) "
                "VALUES(?,?,?)",
                [
                    (
                        str(t.get("thread_id") or ""),
                        t.get("title") or "",
                        t.get("added_at") or "",
                    )
                    for t in targets_copy
                    if t.get("thread_id")
                ],
            )
            conn.execute("DELETE FROM participants")
            conn.executemany(
                "INSERT OR REPLACE INTO participants"
                "(ig_username, ig_user_id, joined_at, followed) VALUES(?,?,?,?)",
                [
                    (
                        p.get("ig_username", ""),
                        str(p.get("ig_user_id", "") or ""),
                        p.get("joined_at", "") or "",
                        int(p.get("followed", 0) or 0),
                    )
                    for p in parts
                    if p.get("ig_username")
                ],
            )
            conn.execute("DELETE FROM reels")
            conn.executemany(
                "INSERT OR REPLACE INTO reels"
                "(shortcode, url, owner_ig, added_at) VALUES(?,?,?,?)",
                [
                    (
                        r.get("shortcode", ""),
                        r.get("url", "") or "",
                        r.get("owner_ig", "") or "",
                        r.get("added_at", "") or "",
                    )
                    for r in reels
                    if r.get("shortcode")
                ],
            )
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()


def _persistence_loop():
    while True:
        try:
            _persist_event.wait(timeout=4.0)
            if _persist_event.is_set():
                _persist_event.clear()
                time.sleep(0.6)
                _persist_event.clear()
                _do_persist()
        except Exception as e:
            print(f"[persist] error: {e}")
            time.sleep(2)


def start_persistence():
    global _persist_started
    if _persist_started:
        return
    _persist_started = True
    threading.Thread(target=_persistence_loop, daemon=True).start()


def sync_json_now():
    _do_persist()


# ═══════════════════════════════════════════════════════════════
#  KV + License
# ═══════════════════════════════════════════════════════════════

def kv_get(k, default=None):
    with _STATE_LOCK:
        return _KV_CACHE.get(k, default)


def kv_set(k, v):
    sv = str(v)
    with _STATE_LOCK:
        if _KV_CACHE.get(k) == sv:
            return
        _KV_CACHE[k] = sv
    mark_dirty()


def get_admin_ids():
    return _ADMINS_CACHE


def is_owner(user_id):
    return user_id in ENV_ADMIN_IDS


def is_vip(tg_id):
    """VIP = عضو له أولوية على الحساب الموحّد."""
    try:
        key = str(tg_id)
    except Exception:
        return False
    with _STATE_LOCK:
        u = _USERS_LICENSE_CACHE.get(key)
        return bool(u and u.get("vip"))


def make_user_vip(tg_id, vip=True):
    key = str(tg_id)
    with _STATE_LOCK:
        u = _USERS_LICENSE_CACHE.get(key)
        if not u:
            return False, "المستخدم غير موجود."
        u["vip"] = bool(vip)
    mark_dirty()
    return True, ("💎 تم منح المستخدم صلاحية VIP." if vip
                  else "✅ تم إزالة صلاحية VIP.")


def _reload_admins_and_tg():
    global _TG_USERS_CACHE
    with _STATE_LOCK:
        _ADMINS_CACHE.clear()
        _ADMINS_CACHE.update(ENV_ADMIN_IDS)
        try:
            for x in json.loads(_KV_CACHE.get("extra_admins", "[]")):
                _ADMINS_CACHE.add(int(x))
        except Exception:
            pass
        _TG_USERS_CACHE = {}
        try:
            _TG_USERS_CACHE.update(
                json.loads(_KV_CACHE.get("telegram_users", "{}"))
            )
        except Exception:
            pass


def record_tg_user(u):
    if not u:
        return
    try:
        key = str(u.id)
        uname = u.username or ""
        fname = u.first_name or ""
        old = _TG_USERS_CACHE.get(key) or {}
        if old.get("username") == uname and old.get("first_name") == fname:
            return
        with _STATE_LOCK:
            _TG_USERS_CACHE[key] = {
                "id": u.id,
                "username": uname,
                "first_name": fname,
                "last_seen": datetime.now(timezone.utc).isoformat(),
            }
            snap = dict(_TG_USERS_CACHE)
        kv_set("telegram_users", json.dumps(snap, ensure_ascii=False))
    except Exception:
        pass


def _gen_license_code():
    al = string.ascii_uppercase + string.digits
    return "POD-" + "-".join(
        "".join(secrets.choice(al) for _ in range(4)) for _ in range(3)
    )



# ═══ 🛡️ License hardening helpers ═══

_license_attempts = {}
_LICENSE_WINDOW = 600
_LICENSE_MAX_ATTEMPTS = 5


def _ocr_variants(code):
    """توليد بدائل مصححة لأخطاء OCR الشائعة."""
    if not code:
        return []
    variants = [code]
    swaps = [
        ("O", "0"), ("I", "1"), ("L", "1"),
        ("S", "5"), ("B", "8"), ("Z", "2"),
        ("G", "6"), ("Q", "0"),
    ]
    for old, new in swaps:
        v = code.replace(old, new)
        if v != code and v not in variants:
            variants.append(v)
    v = code
    for old, new in swaps:
        v = v.replace(old, new)
    if v != code and v not in variants:
        variants.append(v)
    return variants


def _license_check_rate(tg_id):
    key = str(tg_id)
    now = time.time()
    attempts = _license_attempts.get(key, [])
    attempts = [t for t in attempts if now - t < _LICENSE_WINDOW]
    _license_attempts[key] = attempts
    if len(attempts) >= _LICENSE_MAX_ATTEMPTS:
        oldest = min(attempts)
        wait_sec = _LICENSE_WINDOW - (now - oldest)
        wait_min = int(wait_sec / 60) + 1
        return False, wait_min
    return True, 0


def _license_record_attempt(tg_id, success=False):
    key = str(tg_id)
    if success:
        _license_attempts.pop(key, None)
        return
    attempts = _license_attempts.get(key, [])
    attempts.append(time.time())
    _license_attempts[key] = attempts[-30:]


def _normalize_license_code(code: str) -> str:
    if not code:
        return ""
    s = str(code).strip()
    s = re.sub(r"\s+", "", s)
    s = s.replace("—", "-").replace("–", "-").replace("_", "-")
    s = s.upper()
    s = re.sub(r"[^A-Z0-9\-]", "", s)
    if s and not s.startswith("POD-"):
        if s.startswith("POD"):
            s = "POD-" + s[3:].lstrip("-")
        else:
            s = "POD-" + s
    return s


def _licenses_from_rows(rows):
    out = {}
    for r in rows:
        code = (r.get("code") or "").strip().upper()
        if not code:
            continue
        out[code] = {
            "code": code,
            "days": int(r.get("days", 0) or 0),
            "permanent": bool(r.get("permanent")),
            "vip": bool(r.get("vip")),
            "used_by": str(r.get("used_by") or ""),
            "used_at": r.get("used_at") or "",
            "created_at": r.get("created_at") or "",
            "created_by": str(r.get("created_by") or ""),
        }
    return out


def _user_lic_from_rows(rows):
    out = {}
    for r in rows:
        tid = str(r.get("tg_id") or "")
        if not tid:
            continue
        out[tid] = {
            "tg_id": tid,
            "username": r.get("username") or "",
            "first_name": r.get("first_name") or "",
            "expires_at": r.get("expires_at") or "",
            "permanent": bool(r.get("permanent")),
            "vip": bool(r.get("vip")),
            "trial": bool(r.get("trial")),
            "trial_notified": bool(r.get("trial_notified")),
            "activated_at": r.get("activated_at") or "",
            "active": int(r.get("active", 1) or 0),
        }
    return out



# ═══ 💎 VIP Admin Handlers ═══

async def _handle_vip_license(update, context):
    """إنشاء كود VIP من لوحة المشرف."""
    try:
        query = update.callback_query
        if query:
            await query.answer()
        user = update.effective_user
        if not user:
            return
        if not (is_owner(user.id) or user.id in _ADMINS_CACHE):
            if query and query.message:
                await query.message.reply_text("🔒 للمشرفين فقط.")
            return
        ok, code = create_license(
            30, permanent=False,
            created_by=str(user.id), vip=True,
        )
        target = (
            query.message if query and query.message
            else update.message
        )
        if not target:
            return
        if ok:
            await target.reply_text(
                f"💎 *كود VIP (30 يوم)*\n"
                f"`{code}`\n\n"
                f"• أولوية على الحساب الموحّد\n"
                f"• صالح لمستخدم واحد",
                parse_mode="Markdown",
                reply_markup=InlineKeyboardMarkup([
                    [B_copy("📋 نسخ الكود", code, cb_fallback=f"adm:copylic:{code}")],
                ]),
            )
        else:
            await target.reply_text(f"❌ {code}")
    except Exception as e:
        try:
            logger.warning(f"[vip] error: {e}")
        except Exception:
            pass


async def cmd_vip(update, context):
    """أمر /vip لإنشاء كود VIP."""
    await _handle_vip_license(update, context)


def create_license(days, permanent, code="", created_by="", vip=False):
    code = (code or "").strip().upper() or _gen_license_code()
    code_norm = _normalize_license_code(code)
    if not code_norm:
        return False, "كود فارغ."
    with _STATE_LOCK:
        if code_norm in _LICENSES_CACHE:
            return False, f"⚠️ الكود موجود مسبقاً: {code_norm}"
        _LICENSES_CACHE[code_norm] = {
            "code": code_norm,
            "days": int(days or 0),
            "permanent": bool(permanent),
            "vip": bool(vip),
            "used_by": "",
            "used_at": "",
            "created_at": datetime.now(timezone.utc).isoformat(),
            "created_by": str(created_by or ""),
        }
    mark_dirty()
    return True, code_norm


def delete_unused_licenses():
    removed = 0
    with _STATE_LOCK:
        for code in list(_LICENSES_CACHE.keys()):
            if not _LICENSES_CACHE[code].get("used_by"):
                del _LICENSES_CACHE[code]
                removed += 1
    if removed:
        mark_dirty()
    return removed


def redeem_license(tg_id, code, username="", first_name=""):
    allowed, wait_min = _license_check_rate(tg_id)
    if not allowed:
        return False, (
            f"⏳ محاولات كثيرة خاطئة.\n"
            f"حاول مرة أخرى بعد {wait_min} دقيقة."
        )

    code = _normalize_license_code(code)
    if not code:
        _license_record_attempt(tg_id, False)
        return False, (
            "❌ الكود فارغ.\n"
            "📝 الصيغة الصحيحة: POD-XXXX-XXXX-XXXX"
        )

    with _STATE_LOCK:
        lic = _LICENSES_CACHE.get(code)
        if not lic:
            for v in _ocr_variants(code):
                lic = _LICENSES_CACHE.get(v)
                if lic:
                    code = v
                    break
        if not lic:
            for k, v in _LICENSES_CACHE.items():
                if _normalize_license_code(k) == code:
                    lic = v
                    code = k
                    break
        if not lic:
            _license_record_attempt(tg_id, False)
            return False, (
                "❌ كود التفعيل غير موجود.\n"
                "💡 تأكد من الكود أو اطلبه من المشرف.\n"
                "📝 الصيغة الصحيحة: POD-XXXX-XXXX-XXXX"
            )
        if lic.get("used_by") and str(lic.get("used_by")) != str(tg_id):
            _license_record_attempt(tg_id, False)
            return False, (
                "⚠️ هذا الكود مستخدم بالفعل من حساب آخر.\n"
                "📩 اطلب كوداً جديداً من المشرف."
            )
        lic["used_by"] = str(tg_id)
        lic["used_at"] = datetime.now(timezone.utc).isoformat()
        now = datetime.now(timezone.utc)
        cur = _USERS_LICENSE_CACHE.get(str(tg_id))
        if lic.get("permanent"):
            perm, exp_iso = True, ""
        else:
            perm = False
            days = max(1, int(lic.get("days", 0) or 0))
            if cur and cur.get("permanent"):
                perm, exp_iso = True, ""
            else:
                base = now
                if cur and cur.get("expires_at"):
                    try:
                        old_exp = datetime.fromisoformat(cur["expires_at"])
                        if old_exp.tzinfo is None:
                            old_exp = old_exp.replace(tzinfo=timezone.utc)
                        if old_exp > now:
                            base = old_exp
                    except Exception:
                        pass
                exp_iso = (base + timedelta(days=days)).isoformat()
        _USERS_LICENSE_CACHE[str(tg_id)] = {
            "tg_id": str(tg_id),
            "username": username or (cur or {}).get("username", ""),
            "first_name": first_name or (cur or {}).get("first_name", ""),
            "expires_at": exp_iso,
            "permanent": perm,
            "vip": bool(lic.get("vip")),
            "trial": False,
            "trial_notified": False,
            "activated_at": (cur or {}).get("activated_at") or now.isoformat(),
            "active": 1,
        }
    mark_dirty()
    _license_record_attempt(tg_id, True)
    if perm:
        _vip_tag = "💎 VIP | " if lic.get("vip") else ""
        return True, _vip_tag + "✅ تم التفعيل! صلاحيتك دائمة."
    days = int(lic.get("days", 0))
    _vip_tag = "💎 VIP | " if lic.get("vip") else ""
    return True, _vip_tag + f"✅ تم التفعيل! صلاحيتك صالحة لمدة {days} يوم."


def extend_user_days(tg_id, days):
    key = str(tg_id)
    with _STATE_LOCK:
        u = _USERS_LICENSE_CACHE.get(key)
        if not u:
            return False, "المستخدم غير موجود."
        if u.get("permanent"):
            return True, "المستخدم لديه صلاحية دائمة بالفعل."
        now = datetime.now(timezone.utc)
        base = now
        if u.get("expires_at"):
            try:
                exp = datetime.fromisoformat(u["expires_at"])
                if exp.tzinfo is None:
                    exp = exp.replace(tzinfo=timezone.utc)
                if exp > now:
                    base = exp
            except Exception:
                pass
        u["expires_at"] = (base + timedelta(days=max(1, days))).isoformat()
        if u.get("trial"):
            u["trial_notified"] = False
    mark_dirty()
    return True, f"✅ تم تمديد الصلاحية {days} يوم."


def user_license_status(tg_id):
    try:
        _uid_s = str(tg_id)
    except Exception:
        _uid_s = "?"
    if is_owner(tg_id):
        try:
            logger.info(f"[license] user={_uid_s} → ALLOW (owner)")
        except Exception:
            pass
        return {"allowed": True, "reason": "owner", "info": {"permanent": True}}
    with _STATE_LOCK:
        u = _USERS_LICENSE_CACHE.get(str(tg_id))
    if not u:
        return {"allowed": False, "reason": "not_activated", "info": {}}
    if int(u.get("active", 1) or 0) == 0:
        return {"allowed": False, "reason": "blocked", "info": u}
    if u.get("permanent"):
        return {"allowed": True, "reason": "permanent", "info": u}
    exp = u.get("expires_at") or ""
    if not exp:
        return {"allowed": False, "reason": "not_activated", "info": u}
    try:
        dt = datetime.fromisoformat(exp)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        if dt <= datetime.now(timezone.utc):
            return {"allowed": False, "reason": "expired", "info": u}
    except Exception:
        return {"allowed": False, "reason": "expired", "info": u}
    return {"allowed": True, "reason": "active", "info": u}


def license_info_text(tg_id):
    st = user_license_status(tg_id)
    _vip = is_vip(tg_id)
    _vip_prefix = "💎 VIP | " if _vip else ""
    if st["reason"] == "owner":
        return "👑 أنت المالك — صلاحيتك دائمة."
    if not st["allowed"]:
        return _vip_prefix + "🔐 لا توجد صلاحية نشطة. أدخل كود تفعيل."
    info = st["info"]
    if info.get("trial"):
        _vip_prefix = "🎁 تجربة مجانية | " + _vip_prefix
    if info.get("permanent"):
        return _vip_prefix + (
            "♾️ صلاحيتك دائمة.\n"
            f"📅 تاريخ التفعيل: {(info.get('activated_at') or '—')[:19]}"
        )
    exp = info.get("expires_at") or ""
    try:
        dt = datetime.fromisoformat(exp)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        delta = dt - datetime.now(timezone.utc)
        days = delta.days
        hours = delta.seconds // 3600
        mins = (delta.seconds % 3600) // 60
        return (
            f"⌛ صلاحيتك تنتهي بعد: {days} يوم، {hours} ساعة، {mins} دقيقة\n"
            f"📅 تاريخ الانتهاء: {dt.strftime('%Y-%m-%d %H:%M')}\n"
            f"🕐 تاريخ التفعيل: {(info.get('activated_at') or '—')[:19]}"
        )
    except Exception:
        return f"⌛ تنتهي في: {exp}"


def delete_user_license(tg_id):
    key = str(tg_id)
    with _STATE_LOCK:
        if key not in _USERS_LICENSE_CACHE:
            return False, "المستخدم غير موجود."
        u = _USERS_LICENSE_CACHE.pop(key)
    mark_dirty()
    name = u.get("username") or u.get("first_name") or key
    return True, f"🗑️ تم حذف المستخدم {name} وإلغاء صلاحيته."


def block_user_license(tg_id, block):
    key = str(tg_id)
    with _STATE_LOCK:
        u = _USERS_LICENSE_CACHE.get(key)
        if not u:
            return False, "المستخدم غير موجود."
        u["active"] = 0 if block else 1
    mark_dirty()
    return True, ("🚫 تم حظر المستخدم." if block else "✅ تم إلغاء الحظر.")


def make_user_permanent(tg_id):
    key = str(tg_id)
    with _STATE_LOCK:
        u = _USERS_LICENSE_CACHE.get(key)
        if not u:
            return False, "المستخدم غير موجود."
        u["permanent"] = True
        u["expires_at"] = ""
        u["trial"] = False
        u["trial_notified"] = False
    mark_dirty()
    return True, "♾️ تم تفعيل صلاحية دائمة."


def get_all_users_snapshot():
    with _STATE_LOCK:
        return dict(_USERS_LICENSE_CACHE)


def get_all_licenses_snapshot():
    with _STATE_LOCK:
        return dict(_LICENSES_CACHE)


# ═══════════════════════════════════════════════════════════════
#  SQLite + import
# ═══════════════════════════════════════════════════════════════

@contextmanager
def db():
    conn = sqlite3.connect(DB_PATH, timeout=5.0)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA busy_timeout=5000")
    except Exception:
        pass
    before = conn.total_changes
    try:
        yield conn
        conn.commit()
        if conn.total_changes > before:
            mark_dirty()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def import_state_from_json():
    data = None
    if DATA_JSON_BACKUP and os.path.exists(DATA_JSON_BACKUP):
        data = _read_json_file(DATA_JSON_BACKUP)
    if not data:
        data = _read_json_file(DATA_JSON_PATH)
    if not data or not isinstance(data, dict):
        return False
    try:
        conn = sqlite3.connect(DB_PATH, timeout=5.0)
        conn.row_factory = sqlite3.Row
        c = conn.cursor()
        admins = data.get("admins") or []
        extra = [
            int(a) for a in admins
            if str(a).isdigit() and int(a) not in ENV_ADMIN_IDS
        ]
        if extra:
            c.execute(
                "INSERT INTO kv(k,v) VALUES('extra_admins',?) "
                "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                (json.dumps(extra),),
            )
        tg_users = data.get("telegram_users")
        if isinstance(tg_users, dict) and tg_users:
            c.execute(
                "INSERT INTO kv(k,v) VALUES('telegram_users',?) "
                "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                (json.dumps(tg_users, ensure_ascii=False),),
            )
        for lic in data.get("licenses") or []:
            code = (lic.get("code") or "").strip().upper()
            if not code:
                continue
            c.execute(
                "INSERT OR REPLACE INTO licenses"
                "(code, days, permanent, vip, used_by, used_at, created_at, created_by) "
                "VALUES(?,?,?,?,?,?,?,?)",
                (
                    code,
                    int(lic.get("days", 0) or 0),
                    1 if lic.get("permanent") else 0,
                    1 if lic.get("vip") else 0,
                    str(lic.get("used_by", "") or ""),
                    lic.get("used_at") or "",
                    lic.get("created_at") or "",
                    str(lic.get("created_by", "") or ""),
                ),
            )
        users_lic = data.get("users_licenses")
        if isinstance(users_lic, dict):
            for tid, u in users_lic.items():
                if not isinstance(u, dict):
                    continue
                c.execute(
                    "INSERT OR REPLACE INTO users_license"
                    "(tg_id, username, first_name, expires_at, permanent, vip, trial, trial_notified, activated_at, active) "
                    "VALUES(?,?,?,?,?,?,?,?,?,?)",
                    (
                        str(tid),
                        u.get("username", "") or "",
                        u.get("first_name", "") or "",
                        u.get("expires_at") or "",
                        1 if u.get("permanent") else 0,
                        1 if u.get("vip") else 0,
                        1 if u.get("trial") else 0,
                        1 if u.get("trial_notified") else 0,
                        u.get("activated_at") or "",
                        int(u.get("active", 1) or 0),
                    ),
                )
        existing = {
            (r["username"] or ""): r["id"]
            for r in c.execute("SELECT id, username FROM accounts").fetchall()
        }
        active_json_id = data.get("active_account_id")
        new_active_id = None
        for a in data.get("accounts") or []:
            uname = a.get("username") or ""
            sf = a.get("session_file") or ""
            if not sf:
                ts = int(time.time() * 1000)
                sf = os.path.join(SESSION_DIR, f"acc_{ts}_{uname or 'acc'}.json")
            if isinstance(a.get("session"), dict):
                _atomic_write_json(sf, a["session"])
            added_by = str(a.get("added_by") or "")
            is_shared = int(a.get("is_shared", 0) or 0)
            if uname in existing:
                aid = existing[uname]
                c.execute(
                    "UPDATE accounts SET session_file=?, username=?, "
                    "added_by=?, is_shared=? WHERE id=?",
                    (sf, uname, added_by, is_shared, aid),
                )
            else:
                cur = c.execute(
                    "INSERT INTO accounts"
                    "(username, session_file, created_at, added_by, is_shared) "
                    "VALUES(?,?,?,?,?)",
                    (
                        uname,
                        sf,
                        a.get("created_at")
                        or datetime.now(timezone.utc).isoformat(),
                        added_by,
                        is_shared,
                    ),
                )
                aid = cur.lastrowid
                existing[uname] = aid
            if active_json_id and str(active_json_id) == str(a.get("id")):
                new_active_id = aid
        if new_active_id:
            c.execute(
                "INSERT INTO kv(k,v) VALUES('active_account_id',?) "
                "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                (str(new_active_id),),
            )
        elif active_json_id:
            c.execute(
                "INSERT INTO kv(k,v) VALUES('active_account_id',?) "
                "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                (str(active_json_id),),
            )
        for t in data.get("targets") or []:
            tid = str(t.get("thread_id") or "")
            if not tid:
                continue
            c.execute(
                "INSERT INTO targets(thread_id, title, added_at) VALUES(?,?,?) "
                "ON CONFLICT(thread_id) DO UPDATE SET title=excluded.title",
                (
                    tid,
                    t.get("title") or "",
                    t.get("added_at")
                    or datetime.now(timezone.utc).isoformat(),
                ),
            )
        at = data.get("active_target") or {}
        if at.get("thread_id"):
            for k, v in [
                ("target_thread_id", str(at["thread_id"])),
                ("target_thread_title", at.get("title") or ""),
            ]:
                c.execute(
                    "INSERT INTO kv(k,v) VALUES(?,?) "
                    "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                    (k, v),
                )
        for k, v in [
            ("state", data.get("state") or "idle"),
            ("state_history", json.dumps(data.get("state_history") or [])),
            ("last_report", data.get("last_report") or ""),
            ("ig_username", data.get("ig_username") or ""),
        ]:
            c.execute(
                "INSERT INTO kv(k,v) VALUES(?,?) "
                "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                (k, str(v)),
            )
        for p in data.get("participants") or []:
            u = p.get("ig_username")
            if not u:
                continue
            c.execute(
                "INSERT OR IGNORE INTO participants"
                "(ig_username, ig_user_id, joined_at, followed) VALUES(?,?,?,?)",
                (
                    u,
                    str(p.get("ig_user_id") or ""),
                    p.get("joined_at") or "",
                    int(p.get("followed") or 0),
                ),
            )
        for r in data.get("reels") or []:
            sc = r.get("shortcode")
            if not sc:
                continue
            c.execute(
                "INSERT OR IGNORE INTO reels"
                "(shortcode, url, owner_ig, added_at) VALUES(?,?,?,?)",
                (
                    sc,
                    r.get("url") or f"https://www.instagram.com/reel/{sc}/",
                    r.get("owner_ig") or "",
                    r.get("added_at") or "",
                ),
            )
        for tid, ids in (data.get("seen") or {}).items():
            if not tid:
                continue
            c.execute(
                "INSERT INTO kv(k,v) VALUES(?,?) "
                "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                (
                    f"seen_{tid}",
                    json.dumps(ids if isinstance(ids, list) else []),
                ),
            )
        conn.commit()
        conn.close()
        return True
    except Exception as e:
        print(f"[json] import warning: {e}")
        return False


def reload_all_caches():
    global _LICENSES_CACHE, _USERS_LICENSE_CACHE
    global _ACCOUNTS_CACHE, _TARGETS_CACHE, _next_account_id
    conn = sqlite3.connect(DB_PATH, timeout=5.0)
    conn.row_factory = sqlite3.Row
    try:
        with _STATE_LOCK:
            _KV_CACHE.clear()
            for r in conn.execute("SELECT k,v FROM kv").fetchall():
                _KV_CACHE[r["k"]] = r["v"]
            _reload_admins_and_tg()
            _LICENSES_CACHE = _licenses_from_rows(
                _rows(conn.execute("SELECT * FROM licenses"))
            )
            _USERS_LICENSE_CACHE = _user_lic_from_rows(
                _rows(conn.execute("SELECT * FROM users_license"))
            )
            accs = {}
            max_id = 0
            for r in conn.execute("SELECT * FROM accounts ORDER BY id").fetchall():
                d = dict(r)
                aid = int(d.get("id") or 0)
                if aid > 0:
                    accs[aid] = d
                    if aid > max_id:
                        max_id = aid
            _ACCOUNTS_CACHE = accs
            _next_account_id = max_id + 1
            tgts = {}
            for r in conn.execute(
                "SELECT * FROM targets ORDER BY added_at DESC"
            ).fetchall():
                d = dict(r)
                tid = str(d.get("thread_id") or "")
                if tid:
                    tgts[tid] = d
            _TARGETS_CACHE = tgts
    finally:
        conn.close()


def db_init():
    _ensure_dir(DB_PATH)
    os.makedirs(SESSION_DIR, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=5.0)
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT);
            CREATE TABLE IF NOT EXISTS participants (
                ig_username TEXT PRIMARY KEY COLLATE NOCASE,
                ig_user_id TEXT, joined_at TEXT,
                followed INTEGER DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS reels (
                shortcode TEXT PRIMARY KEY,
                url TEXT NOT NULL, owner_ig TEXT NOT NULL, added_at TEXT
            );
            CREATE TABLE IF NOT EXISTS accounts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                username TEXT, session_file TEXT, created_at TEXT,
                added_by TEXT DEFAULT '', is_shared INTEGER DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS targets (
                thread_id TEXT PRIMARY KEY, title TEXT, added_at TEXT
            );
            CREATE TABLE IF NOT EXISTS licenses (
                code TEXT PRIMARY KEY, days INTEGER DEFAULT 0,
                permanent INTEGER DEFAULT 0, vip INTEGER DEFAULT 0,
                used_by TEXT DEFAULT '',
                used_at TEXT DEFAULT '', created_at TEXT DEFAULT '',
                created_by TEXT DEFAULT ''
            );
            CREATE TABLE IF NOT EXISTS users_license (
                tg_id TEXT PRIMARY KEY, username TEXT DEFAULT '',
                first_name TEXT DEFAULT '', expires_at TEXT DEFAULT '',
                permanent INTEGER DEFAULT 0, vip INTEGER DEFAULT 0,
                trial INTEGER DEFAULT 0, trial_notified INTEGER DEFAULT 0,
                activated_at TEXT DEFAULT '',
                active INTEGER DEFAULT 1
            );
        """
        )
        try:
            cols = {
                r[1] for r in conn.execute("PRAGMA table_info(accounts)").fetchall()
            }
            if "added_by" not in cols:
                conn.execute(
                    "ALTER TABLE accounts ADD COLUMN added_by TEXT DEFAULT ''"
                )
            if "is_shared" not in cols:
                conn.execute(
                    "ALTER TABLE accounts ADD COLUMN is_shared INTEGER DEFAULT 0"
                )
            try:
                lcols = {r[1] for r in conn.execute(
                    "PRAGMA table_info(licenses)"
                ).fetchall()}
                if "vip" not in lcols:
                    conn.execute(
                        "ALTER TABLE licenses ADD COLUMN vip INTEGER DEFAULT 0"
                    )
            except Exception:
                pass
            try:
                ucols = {r[1] for r in conn.execute(
                    "PRAGMA table_info(users_license)"
                ).fetchall()}
                if "vip" not in ucols:
                    conn.execute(
                        "ALTER TABLE users_license ADD COLUMN vip INTEGER DEFAULT 0"
                    )
                if "trial" not in ucols:
                    conn.execute(
                        "ALTER TABLE users_license ADD COLUMN trial INTEGER DEFAULT 0"
                    )
                if "trial_notified" not in ucols:
                    conn.execute(
                        "ALTER TABLE users_license ADD COLUMN trial_notified INTEGER DEFAULT 0"
                    )
            except Exception:
                pass
        except Exception:
            pass
        conn.commit()
    finally:
        conn.close()
    pg_init()
    pg_sync_on_start()
    import_state_from_json()
    reload_all_caches()
    if not os.path.exists(DATA_JSON_PATH) and not os.path.exists(DATA_JSON_BACKUP):
        _do_persist()
    start_persistence()


# ═══════════════════════════════════════════════════════════════
#  Progress + Regex
# ═══════════════════════════════════════════════════════════════

def make_progress_bar(current, total, width=12):
    """شريط تقدّم من 0% إلى 100%."""
    if total <= 0:
        return "⚪ 0%"
    current = max(0, min(current, total))
    pct = int((current / total) * 100)
    filled = int((current / total) * width)
    bar = "█" * filled + "░" * (width - filled)
    return f"{bar} {pct}%"


USERNAME_RE = re.compile(r"^@?([A-Za-z0-9._]{1,30})$")
USERNAME_AT_RE = re.compile(r"^@([A-Za-z0-9._]{1,30})$")
BULK_NAME_RE = re.compile(r"@?([A-Za-z0-9._]{1,30})")
THREAD_URL_RE = re.compile(r"instagram\.com/direct/t/(\d+)")
SHORTCODE_RE = re.compile(r"^[A-Za-z0-9_-]{5,30}$")

# ═══ 🔧 استخراج اسم المستخدم مع الحفاظ على الشكل الأصلي ═══
_USERNAME_EXTRACT_RE = re.compile(r'@([A-Za-z0-9._]{1,30})')


def _extract_username_preserved(text):
    """✅ يحافظ على _ و . وكل الأحرف الصالحة (مع @ أو بدونه)."""
    if not text:
        return None
    text = str(text).strip()
    if not text:
        return None
    # 1) @username
    m = _USERNAME_EXTRACT_RE.search(text)
    if m:
        uname = m.group(1).rstrip('.')
        if uname and re.match(r"^[A-Za-z0-9._]+$", uname):
            return uname
    # 2) bare username (النص كله)
    if re.match(r"^[A-Za-z0-9._]{2,30}$", text):
        uname = text.rstrip('.')
        if uname and re.match(r"^[A-Za-z0-9._]+$", uname):
            return uname
    # 3) bare username داخل نص (أول توكن صالح)
    for tok in re.split(r"[\s,;]+", text):
        tok = tok.strip().lstrip("@").rstrip(".,;:!?")
        if not tok or len(tok) < 2:
            continue
        if re.match(r"^[A-Za-z0-9._]+$", tok):
            return tok
    return None

REEL_URL_RE = re.compile(
    r"(?:https?://)?(?:www\.|m\.|www\.m\.)?(?:instagram\.com|instagr\.am)/(?:reel|reels|p|tv)/([A-Za-z0-9_-]{5,30})(?![A-Za-z0-9_-])",
    re.IGNORECASE,
)
RELATIVE_REEL_RE = re.compile(
    r"/(?:reel|reels|p|tv)/([A-Za-z0-9_-]{5,30})(?![A-Za-z0-9_-])",
    re.IGNORECASE,
)

MEDIA_KEYS = {
    "clip", "media_share", "xma_share", "reel_share", "felix_share",
    "story_share", "raven_media", "direct_media_share", "media",
    "forwarded", "forward", "share",
}


def _to_dict(obj, depth=0):
    if obj is None or depth > 8:
        return None
    if isinstance(obj, (dict, list, str, int, float, bool)):
        return obj
    for meth in ("model_dump", "dict"):
        fn = getattr(obj, meth, None)
        if callable(fn):
            try:
                return fn()
            except Exception:
                pass
    try:
        return obj.__dict__
    except Exception:
        return str(obj)


def _deep_extract_reels(obj, out_codes, out_pks, context_media=False, depth=0):
    if obj is None or depth > 10:
        return
    if isinstance(obj, str):
        for m in REEL_URL_RE.finditer(obj):
            out_codes.append(m.group(1))
        for m in RELATIVE_REEL_RE.finditer(obj):
            out_codes.append(m.group(1))
        return
    if isinstance(obj, dict):
        media_like = context_media or any(
            k in obj
            for k in (
                "video_versions", "image_versions", "media_type",
                "original_width", "carousel_media", "clip",
                "media_share", "xma_share", "reel_share",
            )
        )
        for k in ("code", "shortcode", "reel_code", "clip_code", "media_code"):
            if media_like or k in ("reel_code", "clip_code"):
                v = obj.get(k)
                if isinstance(v, str) and SHORTCODE_RE.match(v):
                    out_codes.append(v)
        if media_like:
            for k in ("pk", "media_pk", "media_id"):
                v = obj.get(k)
                sv = str(v) if v is not None else ""
                if sv.isdigit() and len(sv) >= 10:
                    out_pks.append(sv)
        for k, v in obj.items():
            child_ctx = media_like or (str(k).lower() in MEDIA_KEYS)
            if isinstance(v, (dict, list, str)):
                _deep_extract_reels(v, out_codes, out_pks, child_ctx, depth + 1)
            elif v is not None and not isinstance(v, (int, float, bool)):
                d = _to_dict(v, depth + 1)
                if d is not None and d is not v:
                    _deep_extract_reels(d, out_codes, out_pks, child_ctx, depth + 1)
        return
    if isinstance(obj, list):
        for x in obj:
            _deep_extract_reels(x, out_codes, out_pks, context_media, depth + 1)
        return
    d = _to_dict(obj, depth + 1)
    if d is not None and d is not obj:
        _deep_extract_reels(d, out_codes, out_pks, context_media, depth + 1)


def _extract_reels_from_message(m):
    codes, pks, texts = [], [], []
    text = (getattr(m, "text", "") or "").strip()
    if text:
        texts.append(text)
    d = _to_dict(m)
    if d is not None:
        _deep_extract_reels(d, codes, pks)
    for attr in (
        "clip", "media_share", "xma_share", "reel_share",
        "felix_share", "story_share",
    ):
        obj = getattr(m, attr, None)
        if obj is not None:
            _deep_extract_reels(obj, codes, pks, context_media=True)
    return list(dict.fromkeys(codes)), list(dict.fromkeys(pks)), texts


def _get_reply_to_id(m):
    try:
        reply_obj = getattr(m, 'reply', None)
        if reply_obj is not None:
            rtm = getattr(reply_obj, 'replied_to_message', None)
            if rtm is None and hasattr(reply_obj, 'get'):
                try:
                    rtm = reply_obj.get('replied_to_message')
                except Exception:
                    rtm = None
            if rtm is not None:
                rid = getattr(rtm, 'id', None) or getattr(rtm, 'item_id', None)
                if rid:
                    return str(rid)
                if isinstance(rtm, dict):
                    rid = rtm.get('id') or rtm.get('item_id')
                    if rid:
                        return str(rid)
        for attr in ('reply_to_message', 'replied_to_message', 'reply_to',
                     'quoted_message'):
            r = getattr(m, attr, None)
            if r is None:
                continue
            if isinstance(r, (str, int)):
                return str(r)
            rid = getattr(r, 'id', None) or getattr(r, 'item_id', None)
            if rid:
                return str(rid)
            if isinstance(r, dict):
                rid = r.get('id') or r.get('item_id')
                if rid:
                    return str(rid)
        d = _to_dict(m)
        if isinstance(d, dict):
            reply = d.get('reply')
            if isinstance(reply, dict):
                rtm = reply.get('replied_to_message')
                if isinstance(rtm, dict):
                    rid = rtm.get('id') or rtm.get('item_id')
                    if rid:
                        return str(rid)
            for k in ('reply_to_message', 'replied_to_message', 'reply_to',
                      'quoted_message'):
                v = d.get(k)
                if isinstance(v, dict):
                    rid = v.get('id') or v.get('item_id')
                    if rid:
                        return str(rid)
                elif v:
                    return str(v)
    except Exception:
        pass
    return None


def _msg_is_from_bot(m, me_username):
    if not me_username:
        return False
    try:
        u = getattr(m, 'user', None)
        if u is not None:
            un = getattr(u, 'username', None)
            if un and un.lower() == me_username.lower():
                return True
    except Exception:
        pass
    try:
        d = _to_dict(m)
        if isinstance(d, dict):
            u = d.get('user') or {}
            if isinstance(u, dict):
                un = u.get('username')
                if un and un.lower() == me_username.lower():
                    return True
    except Exception:
        pass
    return False


def _extract_usernames_from_text(text):
    """✅ يدعم @usernames متعددة ويحافظ على _ و ."""
    out, seen = [], set()
    if not text:
        return out
    # المرحلة 1: كل @username في النص
    for m in _USERNAME_EXTRACT_RE.finditer(text):
        uname = m.group(1).rstrip('.')
        if not uname or len(uname) < 2:
            continue
        if not re.match(r"^[A-Za-z0-9._]+$", uname):
            continue
        low = uname.lower()
        if low in ("http", "https", "www", "com", "instagram"):
            continue
        if low in seen:
            continue
        seen.add(low)
        out.append(uname)
    # المرحلة 2: إذا لا @ - اقرأ الأسطر
    if not out:
        for line in text.splitlines():
            line = line.strip()
            if not line:
                continue
            line = re.sub(r"^\s*\d+\s*[\.\)\-:]\s*", "", line).strip()
            line = re.sub(r"^\s*[\-\*•–—]\s*", "", line).strip()
            token = re.split(r'[\s,;]+', line)[0] if line else ""
            if not token:
                continue
            token = token.lstrip("@").rstrip(".,;:!?")
            if not token or len(token) < 2:
                continue
            if not re.match(r"^[A-Za-z0-9._]+$", token):
                continue
            low = token.lower()
            if low in ("http", "https", "www", "com", "instagram"):
                continue
            if low in seen:
                continue
            seen.add(low)
            out.append(token)
    return out


# ═══════════════════════════════════════════════════════════════
#  IG wrapper
# ═══════════════════════════════════════════════════════════════



# ═══ PATCH-V9-MODERN-DEVICE ═══
_IG_MODERN_DEVICE = {
    "app_version": "355.0.0.36.110",
    "android_version": 33,
    "android_release": "13",
    "dpi": "420dpi",
    "resolution": "1080x2340",
    "manufacturer": "samsung",
    "device": "dm3q",
    "model": "SM-S918B",
    "cpu": "qcom",
    "version_code": "651442400",
}


def _apply_modern_ig_device(c):
    """Force modern Instagram app version to avoid ClientNeedsUpgradeError."""
    try:
        current = getattr(c, "device_settings", None) or {}
        cur_ver = str(current.get("app_version", "0"))
        try:
            major = int(cur_ver.split(".")[0])
        except Exception:
            major = 0
        if major < 350:
            try:
                c.set_device(dict(_IG_MODERN_DEVICE))
            except Exception as e:
                print(f"[ig-device] set_device warning: {e}")
    except Exception:
        try:
            c.set_device(dict(_IG_MODERN_DEVICE))
        except Exception as e:
            print(f"[ig-device] set_device warning: {e}")
    try:
        c.set_locale("en_US")
        c.set_country("US")
        c.set_timezone_offset(0)
    except Exception:
        pass


def _new_client():
    c = Client()
    _apply_modern_ig_device(c)
    c.delay_range = [IG_DELAY_MIN, IG_DELAY_MAX]
    try:
        c.request_timeout = int(os.getenv("IG_REQUEST_TIMEOUT", "20"))
    except Exception:
        pass
    try:
        c.set_retry_config(
            private_transport="requests", max_attempts=1,
            delay_min=0, delay_max=0,
        )
    except Exception:
        try:
            c.set_retry_config(max_attempts=1, delay_min=0, delay_max=0)
        except Exception:
            pass
    try:
        c.set_public_transport("requests")
    except Exception:
        pass
    return c


class IGClient:
    def __init__(self, session_file=None):
        self.session_file = session_file or SESSION_FILE
        self.client = _new_client()
        self._apply_device()
        self.logged_in = False
        self.me_username = None
        self._lock = threading.RLock()
        self.last_sent_msg_id = ""
        self._media_id_cache = {}

    def _apply_device(self):
        try:
            self.client.set_locale("en_US")
            self.client.set_country("US")
            self.client.set_timezone_offset(0)
            if IG_PROXY:
                self.client.set_proxy(IG_PROXY)
        except Exception as e:
            print(f"[IG] device warning: {e}")

    def _friendly_error(self, e):
        msg = str(e)
        low = msg.lower()
        if "logged out" in low or "user_has_logged_out" in low:
            return "❌ الجلسة ملغاة من إنستغرام. أضف حساباً بجلسة جديدة."
        if "expecting value" in low or "jsondecode" in low:
            return "إنستغرام رفض الطلب. جرّب IG_PROXY أو جلسة جديدة."
        if "challenge" in low or "bloks" in low:
            return "APPROVAL_NEEDED: إنستغرام يطلب تحقق."
        if "two-factor" in low or "2fa" in low:
            return "الحساب يتطلب 2FA. استخدم sessionid."
        if "login_required" in low or "login required" in low:
            return "انتهت صلاحية الجلسة. أعد إضافة الحساب."
        if "please wait" in low:
            return "تقييد مؤقت من إنستغرام. انتظر 5–15 دقيقة."
        if "timeout" in low or "timed out" in low:
            return "انتهت مهلة الاتصال بإنستغرام."
        return f"فشل: {msg}"

    def _reset_local(self):
        self.logged_in = False
        self.me_username = None
        self.last_sent_msg_id = ""
        self.client = _new_client()
        self._apply_device()

    def logout(self):
        with self._lock:
            self._reset_local()
            if os.path.exists(self.session_file):
                try:
                    os.remove(self.session_file)
                except Exception:
                    pass
        mark_dirty()
        return True, "تم تسجيل الخروج."

    def _load_session(self, fallback_username=None):
        if not os.path.exists(self.session_file):
            return False
        try:
            data = _read_json_file(self.session_file)
            if not isinstance(data, dict) or not data:
                return False
            self.client = _new_client()
            try:
                self.client.set_settings(data, override_app_version=True)
            except TypeError:
                self.client.set_settings(data)
            except Exception:
                self.client.set_settings(data)
            self._apply_device()
            uname = data.get("username") or fallback_username or ""
            if not uname:
                try:
                    uname = self.client.username or ""
                except Exception:
                    uname = ""
            self.me_username = uname or None
            has_auth = (
                bool(data.get("cookies"))
                or bool((data.get("authorization_data") or {}).get("ds_user_id"))
                or bool(data.get("uuids"))
            )
            self.logged_in = bool(uname) or has_auth
            return self.logged_in
        except Exception as e:
            print(f"[IG] load_session warning: {e}")
            return False

    def _save_session(self):
        _ensure_dir(self.session_file)
        settings = self.client.get_settings()
        if self.me_username:
            settings["username"] = self.me_username
        _atomic_write_json(self.session_file, settings)
        mark_dirty()

    def _validate_session(self):
        info = self.client.account_info()
        if not info or not getattr(info, "username", None):
            raise LoginRequired("Session validation failed")
        return info.username

    def login(self, username, password, force=False):
        with self._lock:
            if force:
                self._reset_local()
                if os.path.exists(self.session_file):
                    try:
                        os.remove(self.session_file)
                    except Exception:
                        pass
            elif self._load_session():
                return True, f"تم تحميل جلسة سابقة: @{self.me_username}"
            last_err = None
            for _ in range(2):
                try:
                    self.client = _new_client()
                    self._apply_device()
                    self.client.login(username, password)
                    uname = self._validate_session()
                    self.me_username = uname
                    self._save_session()
                    self.logged_in = True
                    return True, f"تم تسجيل الدخول إلى @{uname}"
                except ChallengeRequired:
                    return False, "APPROVAL_NEEDED: تحقق مطلوب من الهاتف."
                except TwoFactorRequired:
                    return False, "2FA مطلوب. استخدم sessionid."
                except Exception as e:
                    last_err = e
            return False, (self._friendly_error(last_err) if last_err else "فشل")

    def login_sessionid(self, sessionid, force=True):
        with self._lock:
            if force:
                self._reset_local()
                if os.path.exists(self.session_file):
                    try:
                        os.remove(self.session_file)
                    except Exception:
                        pass
            raw = sessionid.strip().strip('"').strip("'")
            candidates = [raw]
            decoded = unquote(raw)
            if decoded != raw:
                candidates.append(decoded)
            last_err = None
            for _ in range(2):
                for sid in candidates:
                    try:
                        self.client = _new_client()
                        self._apply_device()
                        self.client.login_by_sessionid(sid)
                        uname = self._validate_session()
                        self.me_username = uname
                        self._save_session()
                        self.logged_in = True
                        return True, f"تم الدخول عبر sessionid إلى @{uname}"
                    except ChallengeRequired:
                        return False, "APPROVAL_NEEDED: sessionid يحتاج تأكيد."
                    except Exception as e:
                        last_err = e
            return False, (self._friendly_error(last_err) if last_err else "فشل")

    def is_logged_in(self):
        return bool(self.logged_in)

    def list_threads(self, amount=50):
        with self._lock:
            try:
                threads = self.client.direct_threads(amount=amount)
            except LoginRequired:
                self.logged_in = False
                return None, "انتهت صلاحية الجلسة."
            except Exception as e:
                return None, self._friendly_error(e)
        out = []
        for t in threads:
            try:
                out.append({
                    "id": str(t.id),
                    "title": getattr(t, "thread_title", "") or "",
                    "users": [u.username for u in (t.users or [])
                              if hasattr(u, "username")],
                })
            except Exception:
                continue
        return out, None

    def send_to_thread(self, thread_id, text):
        with self._lock:
            try:
                msg = self.client.direct_send(text, thread_ids=[thread_id])
                mid = ""
                try:
                    mid = str(getattr(msg, 'id', None) or '')
                except Exception:
                    mid = ""
                self.last_sent_msg_id = mid
                return True, None
            except Exception as e:
                self.last_sent_msg_id = ""
                return False, self._friendly_error(e)

    def get_thread_messages(self, thread_id, amount=30):
        with self._lock:
            try:
                msgs = self.client.direct_messages(thread_id, amount=amount)
                return msgs, None
            except LoginRequired:
                self.logged_in = False
                return None, "انتهت صلاحية الجلسة."
            except Exception as e:
                return None, self._friendly_error(e)

    def user_id_from_username(self, username):
        with self._lock:
            try:
                return self.client.user_id_from_username(username), None
            except Exception as e:
                return None, self._friendly_error(e)

    def username_from_user_id(self, user_id):
        with self._lock:
            try:
                return self.client.username_from_user_id(user_id), None
            except Exception as e:
                return None, self._friendly_error(e)

    def media_code_from_pk(self, pk):
        with self._lock:
            try:
                info = self.client.media_info(int(pk))
                code = getattr(info, "code", None)
                owner = getattr(getattr(info, "user", None), "username", None)
                mid = getattr(info, "id", None)
                if mid:
                    try:
                        if not hasattr(self, "_media_id_cache"):
                            self._media_id_cache = {}
                        self._media_id_cache[str(pk)] = str(mid)
                        self._media_id_cache[str(mid)] = str(mid)
                    except Exception:
                        pass
                return (code, owner), None
            except Exception as e:
                return None, self._friendly_error(e)


    def follow_user(self, user_id):
        with self._lock:
            try:
                self.client.user_follow(int(user_id))
                return True, None
            except Exception as e:
                return False, self._friendly_error(e)

    def media_pk_from_url(self, url):
        with self._lock:
            try:
                return self.client.media_pk_from_url(url), None
            except Exception as e:
                return None, self._friendly_error(e)

    def like_media(self, media_pk):
        return True, None  # معطل لتجنب الحظر

    def get_comments(self, media_pk):
        """جلب تعليقات الريل - media_comments أولاً (الأكثر موثوقية)"""
        with self._lock:
            errors = []
            pk_str = str(media_pk)
            media_id = None
            shortcode = None

            def _parse_comments(raw_list):
                out = []
                seen = set()
                for rc in (raw_list or []):
                    try:
                        uname = None
                        if isinstance(rc, dict):
                            u = rc.get("user")
                            if isinstance(u, dict):
                                uname = u.get("username")
                            elif u is not None:
                                uname = getattr(u, "username", None)
                        else:
                            u = getattr(rc, "user", None)
                            if u is not None:
                                uname = getattr(u, "username", None)
                        if uname:
                            key = str(uname).strip().lstrip("@").lower()
                            if key in seen:
                                continue
                            seen.add(key)
                            class _CU:
                                pass
                            cu = _CU()
                            cu.username = str(uname).strip().lstrip("@")
                            class _C:
                                pass
                            c = _C()
                            c.user = cu
                            out.append(c)
                    except Exception:
                        pass
                return out

            # ✅ 1) الطريقة الأساسية: media_comments من instagrapi
            for amt in (0, 30, 100):
                try:
                    res = self.client.media_comments(int(media_pk), amount=amt)
                    if res is not None:
                        try:
                            logger.info(
                                f"[comments] media_comments amt={amt} -> "
                                f"{len(res)} comments for {pk_str}"
                            )
                        except Exception:
                            pass
                        return res, None
                except LoginRequired:
                    self.logged_in = False
                    return None, "انتهت صلاحية الجلسة."
                except PleaseWaitFewMinutes:
                    # ✅ اخرج فوراً: retry_async سينتظر 60s ويعيد
                    return None, "please_wait"
                except MediaNotFound:
                    return None, "الريل غير موجود."
                except Exception as e:
                    errors.append(f"mc{amt}:{str(e)[:100]}")

            # ⚠️ طرق احتياطية فقط إذا فشلت media_comments
            if "_" in pk_str:
                media_id = pk_str
            if not media_id:
                try:
                    media_id = self._media_id_cache.get(pk_str)
                except Exception:
                    pass
            if not media_id:
                try:
                    info = self.client.media_info(int(media_pk))
                    media_id = getattr(info, "id", None)
                    shortcode = getattr(info, "code", None)
                    if media_id:
                        if not hasattr(self, "_media_id_cache"):
                            self._media_id_cache = {}
                        self._media_id_cache[pk_str] = str(media_id)
                except Exception as e:
                    errors.append(f"info:{str(e)[:80]}")
            if not media_id:
                media_id = pk_str

            # 2) GraphQL
            if hasattr(self.client, "media_comments_gql"):
                try:
                    res = self.client.media_comments_gql(int(media_pk), amount=200)
                    if res:
                        parsed = _parse_comments(res)
                        try:
                            logger.info(f"[comments] gql -> {len(parsed)} comments")
                        except Exception:
                            pass
                        if parsed:
                            return parsed, None
                except Exception as e:
                    errors.append(f"gql:{str(e)[:80]}")

            # 3) Web API
            for sess_attr in ("private", "public"):
                sess = getattr(self.client, sess_attr, None)
                if sess is None or not hasattr(sess, "get"):
                    continue
                try:
                    url = f"https://www.instagram.com/api/v1/media/{media_id}/comments/"
                    headers = {
                        "x-ig-app-id": "936619743392459",
                        "x-asbd-id": "129477",
                        "x-ig-www-claim": "0",
                        "x-requested-with": "XMLHttpRequest",
                    }
                    if shortcode:
                        headers["referer"] = (
                            f"https://www.instagram.com/p/{shortcode}/"
                        )
                    resp = sess.get(
                        url, headers=headers,
                        params={"can_support_threading": "false"},
                        timeout=30
                    )
                    if resp.status_code == 200:
                        data = resp.json()
                        if "comments" in data:
                            parsed = _parse_comments(data.get("comments", []))
                            try:
                                logger.info(
                                    f"[comments] {sess_attr}_web -> "
                                    f"{len(parsed)} comments"
                                )
                            except Exception:
                                pass
                            return parsed, None
                except Exception as e:
                    errors.append(f"{sess_attr}_web:{str(e)[:80]}")

            # 4) private_request
            for params in ({}, {"can_support_threading": "false"}):
                try:
                    resp = self.client.private_request(
                        f"media/{media_id}/comments/", params=params
                    )
                    if isinstance(resp, dict) and "comments" in resp:
                        parsed = _parse_comments(resp.get("comments", []))
                        try:
                            logger.info(
                                f"[comments] private_request -> {len(parsed)} comments"
                            )
                        except Exception:
                            pass
                        return parsed, None
                except Exception as e:
                    errors.append(f"priv:{str(e)[:80]}")

            err_summary = "; ".join(errors[:4]) if errors else "no_comments"
            return None, self._friendly_error(Exception(err_summary))

    def get_likers(self, media_pk):
        """جلب قائمة من وضعوا لايك على الريل."""
        with self._lock:
            errors = []
            pk_str = str(media_pk)
            try:
                pk_int = int(media_pk)
            except Exception:
                pk_int = None

            class _Liker:
                def __init__(self, uname):
                    self.username = uname

            def _extract_users(raw_list):
                out, seen = [], set()
                for item in (raw_list or []):
                    try:
                        uname = None
                        if isinstance(item, dict):
                            uname = item.get("username")
                            if not uname:
                                u = item.get("user")
                                if isinstance(u, dict):
                                    uname = u.get("username")
                        else:
                            uname = getattr(item, "username", None)
                            if not uname:
                                u = getattr(item, "user", None)
                                if u is not None:
                                    uname = getattr(u, "username", None)
                        if uname:
                            key = str(uname).strip().lstrip("@").lower()
                            if key in seen:
                                continue
                            seen.add(key)
                            out.append(_Liker(str(uname).strip().lstrip("@")))
                    except Exception:
                        pass
                return out

            if pk_int is not None:
                try:
                    likers = self.client.media_likers(pk_int)
                    if likers is not None:
                        try:
                            logger.info(
                                f"[likers] media_likers -> {len(likers)} likers for {pk_str}"
                            )
                        except Exception:
                            pass
                        return likers, None
                except LoginRequired:
                    self.logged_in = False
                    return None, "انتهت صلاحية الجلسة."
                except PleaseWaitFewMinutes:
                    return None, "please_wait"
                except Exception as e:
                    errors.append(f"ml:{str(e)[:100]}")

            if pk_int is not None and hasattr(self.client, "media_likers_gql"):
                try:
                    likers = self.client.media_likers_gql(pk_int, amount=200)
                    if likers:
                        try:
                            logger.info(
                                f"[likers] gql -> {len(likers)} likers for {pk_str}"
                            )
                        except Exception:
                            pass
                        return likers, None
                except Exception as e:
                    errors.append(f"gql:{str(e)[:80]}")

            media_id = self._media_id_cache.get(pk_str) or pk_str
            try:
                resp = self.client.private_request(
                    f"media/{media_id}/likers/"
                )
                if isinstance(resp, dict):
                    users_raw = resp.get("users") or resp.get("likers") or []
                    parsed = _extract_users(users_raw)
                    if parsed:
                        try:
                            logger.info(
                                f"[likers] private_request -> {len(parsed)} likers for {pk_str}"
                            )
                        except Exception:
                            pass
                        return parsed, None
            except Exception as e:
                errors.append(f"priv:{str(e)[:80]}")

            err_summary = "; ".join(errors[:4]) if errors else "no_likers"
            return None, self._friendly_error(Exception(err_summary))




# ═══════════════════════════════════════════════════════════════
#  State
# ═══════════════════════════════════════════════════════════════

class State:
    IDLE = "idle"
    LOGGED_IN = "logged_in"
    TARGET_SET = "target_set"
    COLLECTING = "collecting"
    COLLECTED = "collected"
    FOLLOWING = "following"
    FOLLOWED = "followed"
    COLLECTING_REELS = "collecting_reels"
    CHECKING = "checking"
    REPORTED = "reported"


async def retry_async(fn, *args, retries=None, label="op", timeout="__default__", **kwargs):
    """✅ timeout=None → بلا حد زمني، timeout="__default__" → NET_TIMEOUT.
    backoff تصاعدي + انتظار 60s عند please_wait.
    """
    n = retries if retries is not None else MAX_RETRIES
    if timeout == "__default__":
        t = NET_TIMEOUT
    elif timeout is None:
        t = None
    elif isinstance(timeout, (int, float)) and timeout <= 0:
        t = None
    else:
        t = timeout
    last_err = None
    for i in range(n):
        try:
            if t is None:
                res = await asyncio.to_thread(fn, *args, **kwargs)
            else:
                res = await asyncio.wait_for(
                    asyncio.to_thread(fn, *args, **kwargs), timeout=t
                )
            if isinstance(res, tuple) and len(res) == 2:
                value, err = res
                if not err:
                    return value, None
                last_err = f"{label}: {err}"
            else:
                return res, None
        except asyncio.TimeoutError:
            last_err = f"{label}: مهلة الاتصال انتهت"
        except Exception as e:
            last_err = f"{label}: {e}"
        if i < n - 1:
            err_low = (last_err or "").lower()
            if ("please_wait" in err_low or "please wait" in err_low
                    or "few_minutes" in err_low):
                await asyncio.sleep(60)
            else:
                backoff = min(2.0 * (1.5 ** i), 30.0)
                await asyncio.sleep(backoff)
    return None, last_err or f"{label}: فشل"



# ═══════════════════════════════════════════════════════════════
#  PodManager
# ═══════════════════════════════════════════════════════════════



# ═══════════════════════════════════════════════════════════════
#  🛡️ STRICT LICENSE GUARD
# ═══════════════════════════════════════════════════════════════

async def strict_license_guard(update, context):
    """Middleware صارم: يمنع أي استخدام بدون ترخيص.
    يُسجَّل في group=-100 (أعلى أولوية) تلقائياً.
    """
    try:
        _ensure_trial_watchdog()
        user = update.effective_user
        if not user:
            return

        record_tg_user(user)
        user_id = user.id

        # ✅ المالك + المشرفون الإضافيون (من داخل البوت) يمرّون دائماً
        if is_owner(user_id):
            return
        try:
            if user_id in _ADMINS_CACHE:
                return
        except Exception:
            pass

        st = user_license_status(user_id)
        if st.get("allowed"):
            return

        # PATCHED-TRIAL-AUTOGRANT
        if st.get("reason") != "blocked" and kv_get("trial_active", "0") == "1":
            try:
                with _STATE_LOCK:
                    _USERS_LICENSE_CACHE[str(user_id)] = {
                        "tg_id": str(user_id),
                        "username": user.username or "",
                        "first_name": user.first_name or "",
                        "expires_at": (datetime.now(timezone.utc) + timedelta(days=36500)).isoformat(),
                        "permanent": False,
                        "vip": False,
                        "trial": True,
                        "trial_notified": False,
                        "activated_at": datetime.now(timezone.utc).isoformat(),
                        "active": 1,
                    }
                mark_dirty()
                return
            except Exception:
                pass

        msg = getattr(update, "message", None)
        cbq = getattr(update, "callback_query", None)

        # سماح: /start و أكواد التفعيل POD-
        if msg and msg.text:
            txt = msg.text.strip()
            if txt.startswith("/start"):
                return
            upper = txt.upper()
            is_pod_code = False
            if upper.startswith("POD-") or upper.startswith("POD "):
                is_pod_code = True
            elif re.match(
                r"^[A-Z0-9]{4}[-\s]?[A-Z0-9]{4}[-\s]?[A-Z0-9]{4}$",
                upper,
            ):
                is_pod_code = True
            elif re.match(
                r"^POD[-\s]?[A-Z0-9]{4}[-\s]?[A-Z0-9]{4}[-\s]?[A-Z0-9]{4}$",
                upper,
            ):
                is_pod_code = True
            if is_pod_code:
                try:
                    pending_license.add(user_id)
                except Exception:
                    pass
                try:
                    logger.info(
                        f"[license-guard] ALLOW POD-code from user={user_id} "
                        f"(len={len(txt)})"
                    )
                except Exception:
                    pass
                return

        # حظر
        try:
            logger.warning(
                f"[license-guard] BLOCKED user={user_id} "
                f"reason={st.get('reason')}"
            )
        except Exception:
            pass

        try:
            if cbq:
                await cbq.answer("🔐 يجب تفعيل البوت أولاً", show_alert=True)
        except Exception:
            pass

        try:
            chat_id = update.effective_chat.id if update.effective_chat else None
            if chat_id:
                text = (
                    "🔐 *البوت غير مفعّل*\n\n"
                    "أرسل كود التفعيل (يبدأ بـ POD-) لإكمال الدخول.\n"
                    "أو أرسل /start للبدء."
                )
                await context.bot.send_message(chat_id, text, parse_mode="Markdown")
        except Exception:
            pass

        raise ApplicationHandlerStop

    except ApplicationHandlerStop:
        raise
    except Exception as e:
        try:
            logger.warning(f"strict_license_guard error: {e}")
        except Exception:
            pass







# ═══ 🔐 Cookie Extraction Flow — FULL REAL LOGIN (v3) ═══

_COOKIE_TIMEOUT = 900          # 15 minutes overall
_COOKIE_CODE_WAIT = 300        # 5 minutes waiting for user code
_COOKIE_CHOICE_WAIT = 120      # 2 minutes waiting for channel choice


def _ck_kb():
    return InlineKeyboardMarkup([
        [B("❌ إلغاء", cb="acc:cookies_cancel", style="danger")]
    ])


def _ck_safe_log(msg):
    try:
        logger.info(msg)
    except Exception:
        try:
            print(f"[cookie] {msg}")
        except Exception:
            pass


async def _ck_send(bot, chat_id, text, **kwargs):
    try:
        return await bot.send_message(chat_id, text, **kwargs)
    except Exception:
        try:
            return await bot.send_message(chat_id, text)
        except Exception:
            return None


_CHANNEL_NAMES = {
    0: "📱 SMS (رسالة نصية)",
    1: "📧 البريد الإلكتروني (Email)",
    2: "🔐 تطبيق المصادقة (TOTP)",
    3: "💬 واتساب (WhatsApp)",
}


async def _cookie_extract_cmd(update, context):
    """Fallback: /cookies command."""
    user = update.effective_user
    if not user:
        return
    chat = update.effective_chat
    if not chat or getattr(chat, "type", "") != "private":
        await update.message.reply_text("🔐 استخدم الأمر في محادثة خاصة.")
        return
    # Simulate callback start
    pending_cookie_extraction[user.id] = {
        "step": "username",
        "username": "",
        "password": "",
        "code": "",
        "code_event": threading.Event(),
        "choice_event": threading.Event(),
        "choice": None,
        "cli": None,
        "started_at": time.time(),
        "channel": "",
    }
    await _ck_send(
        context.bot,
        chat.id,
        "🔐 *تسجيل دخول إنستغرام كامل*\n"
        "━━━━━━━━━━━━━━━━━━━━━━\n\n"
        "⚠️ بياناتك تُستخدم فقط لاستخراج الجلسة ولا تُحفظ.\n\n"
        "👤 *الخطوة 1/3:* أرسل اسم المستخدم / البريد / رقم الهاتف:",
        parse_mode="Markdown",
        reply_markup=_ck_kb(),
    )


async def _cookie_extract_cb(update, context):
    """Start full cookie extraction flow from button."""
    try:
        query = update.callback_query
        await query.answer()
        user = update.effective_user
        if not user:
            return

        chat = query.message.chat if query.message else update.effective_chat
        if not chat:
            return

        if getattr(chat, "type", "") != "private":
            try:
                me = await context.bot.get_me()
                await query.message.reply_text(
                    f"🔐 للاستخدام الآمن افتح محادثة خاصة مع البوت:\n"
                    f"👉 https://t.me/{me.username}?start=cookies"
                )
            except Exception:
                pass
            return

        if not is_owner(user.id) and user.id not in _ADMINS_CACHE:
            st = user_license_status(user.id)
            if not st.get("allowed"):
                await _ck_send(context.bot, chat.id, "🔐 يجب تفعيل البوت أولاً")
                return

        pending_cookie_extraction[user.id] = {
            "step": "username",
            "username": "",
            "password": "",
            "code": "",
            "code_event": threading.Event(),
            "choice_event": threading.Event(),
            "choice": None,
            "cli": None,
            "started_at": time.time(),
            "channel": "",
        }

        await _ck_send(
            context.bot,
            chat.id,
            "🔐 *تسجيل دخول إنستغرام كامل*\n"
            "━━━━━━━━━━━━━━━━━━━━━━\n\n"
            "⚠️ بياناتك تُستخدم فقط لاستخراج الجلسة ولا تُحفظ.\n\n"
            "👤 *الخطوة 1/3:* أرسل اسم المستخدم / البريد / رقم الهاتف:",
            parse_mode="Markdown",
            reply_markup=_ck_kb(),
        )
    except Exception as e:
        _ck_safe_log(f"_cookie_extract_cb error: {e}")


async def _cookie_extract_cancel(update, context):
    """Cancel flow and wake any waiting threads."""
    try:
        query = update.callback_query
        await query.answer()
        user = update.effective_user
        if user:
            st = pending_cookie_extraction.pop(user.id, None)
            if st:
                st["code"] = ""
                st["choice"] = None
                for ev_key in ("code_event", "choice_event"):
                    ev = st.get(ev_key)
                    if ev:
                        try:
                            ev.set()
                        except Exception:
                            pass
        try:
            await query.edit_message_text("❌ تم إلغاء استخراج الكوكيز.")
        except Exception:
            pass
    except Exception:
        pass


async def _cookie_extract_add_account_cb(update, context):
    """Auto-add extracted account to bot."""
    try:
        query = update.callback_query
        await query.answer()
        user = update.effective_user
        if not user:
            return
        data = pending_cookie_add.pop(user.id, None)
        if not data:
            await _ck_send(context.bot, query.message.chat.id,
                           "⚠️ انتهت الجلسة. أعد الاستخراج.")
            return
        sid = data.get("sessionid", "")
        uname = data.get("username", "")
        if not sid:
            await _ck_send(context.bot, query.message.chat.id,
                           "❌ لا يوجد sessionid.")
            return
        if _pod_ref is None:
            await _ck_send(context.bot, query.message.chat.id,
                           "❌ مدير البوت غير جاهز.")
            return

        _is_shared_flag = 1 if _is_admin_tg(user) else 0
        ok, msg = await asyncio.to_thread(
            _pod_ref.add_account_sessionid,
            sid, str(user.id), _is_shared_flag
        )
        if ok:
            await _ck_send(
                context.bot,
                query.message.chat.id,
                f"✅ *تمت إضافة الحساب للبوت!*\n👤 @{uname or msg}",
                parse_mode="Markdown",
            )
        else:
            await _ck_send(
                context.bot,
                query.message.chat.id,
                f"❌ فشل الإضافة: {msg}"
            )
    except Exception as e:
        _ck_safe_log(f"add_account_cb error: {e}")


async def _cookie_extract_msg(update, context):
    """Handle user's messages during extraction."""
    user = update.effective_user
    if not user:
        return
    state = pending_cookie_extraction.get(user.id)
    if not state:
        return

    chat = update.effective_chat
    if not chat or getattr(chat, "type", "") != "private":
        return

    if time.time() - state.get("started_at", 0) > _COOKIE_TIMEOUT:
        pending_cookie_extraction.pop(user.id, None)
        await _ck_send(context.bot, chat.id,
                       "⏰ انتهت مهلة الاستخراج. اضغط الزر من جديد.")
        raise ApplicationHandlerStop

    text = (update.message.text or "").strip()
    if not text:
        return

    step = state.get("step")

    if step == "username":
        state["username"] = text.lstrip("@")
        state["step"] = "password"
        await _ck_send(
            context.bot,
            chat.id,
            "🔑 *الخطوة 2/3:* أرسل كلمة المرور.\n\n"
            "⚠️ سيتم حذف رسالة كلمة المرور تلقائياً بعد القراءة.",
            parse_mode="Markdown",
            reply_markup=_ck_kb(),
        )
        raise ApplicationHandlerStop

    if step == "password":
        state["password"] = text
        try:
            await update.message.delete()
        except Exception:
            pass
        await _ck_send(context.bot, chat.id,
                       "🔄 جاري تسجيل الدخول إلى إنستغرام...")
        state["step"] = "logging_in"
        asyncio.create_task(_cookie_extract_do_login(context, user.id))
        raise ApplicationHandlerStop

    if step == "choose_channel":
        # user picked channel number (0/1/2/3)
        try:
            ch = int(text.strip())
            available = state.get("choices") or []
            if ch not in available and available:
                await _ck_send(
                    context.bot, chat.id,
                    f"⚠️ الخيار {ch} غير متاح. المتاح: {available}\nأرسل رقماً صحيحاً:"
                )
                raise ApplicationHandlerStop
            state["choice"] = ch
            state["choice_event"].set()
        except ValueError:
            # maybe user typed channel name
            txt_low = text.lower()
            mapping = {"sms": 0, "email": 1, "totp": 2, "whatsapp": 3}
            picked = None
            for k, v in mapping.items():
                if k in txt_low:
                    picked = v
                    break
            if picked is not None:
                state["choice"] = picked
                state["choice_event"].set()
            else:
                await _ck_send(context.bot, chat.id,
                               "⚠️ أرسل رقماً (0/1/2/3) أو اسم القناة.")
        raise ApplicationHandlerStop

    if step == "code":
        state["code"] = text
        try:
            await update.message.delete()
        except Exception:
            pass
        state["step"] = "verifying"
        await _ck_send(context.bot, chat.id, "⏳ جاري التحقق من الكود...")
        if state.get("code_event"):
            state["code_event"].set()
        raise ApplicationHandlerStop

    if step in ("logging_in", "verifying"):
        await _ck_send(context.bot, chat.id, "⏳ انتظر...")
        raise ApplicationHandlerStop


async def _cookie_extract_do_login(context, tg_id):
    """Full login with 2FA + Challenge (channel choice + real code)."""
    state = pending_cookie_extraction.get(tg_id)
    if not state:
        return

    try:
        from instagrapi import Client
        from instagrapi.exceptions import (
            TwoFactorRequired, ChallengeRequired, BadPassword,
            LoginRequired, PleaseWaitFewMinutes,
        )
        try:
            from instagrapi.exceptions import ClientNeedsUpgradeError
        except ImportError:
            class ClientNeedsUpgradeError(Exception):
                pass
    except Exception as e:
        await _ck_send(context.bot, tg_id, f"❌ instagrapi غير متوفر: {e}")
        pending_cookie_extraction.pop(tg_id, None)
        return

    username = state["username"]
    password = state["password"]

    cl = Client()
    _apply_modern_ig_device(cl)
    try:
        if IG_PROXY:
            cl.set_proxy(IG_PROXY)
    except Exception:
        pass
    state["cli"] = cl

    loop = asyncio.get_event_loop()

    def choice_handler(choices):
        """Called by instagrapi to choose verification channel."""
        print(f"[challenge] choice_handler CALLED: {choices}")
        state["choices"] = list(choices)
        # If only one available -> use it
        if len(choices) == 1:
            return choices[0]
        # If multiple -> ask user via Telegram (thread-safe)
        # Prefer user choice if already set
        if state.get("choice") in choices:
            return state["choice"]

        # Build message listing choices
        lines = ["📨 *اختر قناة التحقق:*\n"]
        for c in choices:
            name = _CHANNEL_NAMES.get(c, f"طريقة {c}")
            lines.append(f"  `{c}` — {name}")
        lines.append("\nأرسل الرقم فقط (0/1/2/3):")
        msg_text = "\n".join(lines)

        async def _ask():
            await _ck_send(context.bot, tg_id, msg_text, parse_mode="Markdown")
            state["step"] = "choose_channel"
            state["choice"] = None
            if state.get("choice_event"):
                state["choice_event"].clear()

        try:
            fut = asyncio.run_coroutine_threadsafe(_ask(), loop)
            fut.result(timeout=15)
        except Exception as e:
            _ck_safe_log(f"ask channel schedule failed: {e}")

        ev = state.get("choice_event")
        if ev:
            ev.wait(timeout=_COOKIE_CHOICE_WAIT)
        picked = state.get("choice")
        if picked in choices:
            return picked
        # Default to first
        return choices[0]

    def code_handler(u, choice):
        """Called by instagrapi to get verification code from user."""
        print(f"[challenge] code_handler CALLED: u={u}, choice={choice}")
        ch_name = _CHANNEL_NAMES.get(choice, f"طريقة {choice}")
        state["channel"] = ch_name
        state["code"] = ""
        state["step"] = "code"

        async def _ask_code():
            if state.get("code_event"):
                state["code_event"].clear()
            await _ck_send(
                context.bot,
                tg_id,
                f"📨 *الخطوة 3/3 — رمز التحقق*\n"
                f"━━━━━━━━━━━━━━━━━━━━━━\n"
                f"📲 أرسل إنستغرام الكود عبر: *{ch_name}*\n\n"
                f"🔢 أرسل الكود هنا الآن:",
                parse_mode="Markdown",
                reply_markup=_ck_kb(),
            )

        try:
            fut = asyncio.run_coroutine_threadsafe(_ask_code(), loop)
            fut.result(timeout=15)
        except Exception as e:
            _ck_safe_log(f"ask code schedule failed: {e}")

        ev = state.get("code_event")
        if ev:
            if not ev.wait(timeout=_COOKIE_CODE_WAIT):
                _ck_safe_log("timeout waiting for code")
                return ""
        return state.get("code", "") or ""

    cl.challenge_choice_handler = choice_handler
    cl.challenge_code_handler = code_handler

    # ── Attempt login ──
    def _attempt_login(verification_code=None):
        try:
            if verification_code:
                cl.login(username, password, verification_code=verification_code)
            else:
                cl.login(username, password)
            return "ok", None
        except TwoFactorRequired:
            return "need_2fa", None
        except ChallengeRequired:
            return "challenge", None
        except BadPassword:
            return "bad_password", None
        except PleaseWaitFewMinutes:
            return "please_wait", None
        except LoginRequired:
            return "login_required", None
        except ClientNeedsUpgradeError:
            return "needs_upgrade", None
        except Exception as e:
            return "error", f"{type(e).__name__}: {e}"

    # First attempt
    try:
        status, err = await asyncio.to_thread(_attempt_login)
    except Exception as e:
        status, err = "error", str(e)

    # ── 2FA ──
    if status == "need_2fa":
        state["step"] = "code"
        state["code"] = ""
        if state.get("code_event"):
            state["code_event"].clear()
        await _ck_send(
            context.bot, tg_id,
            "🔐 *الحساب محمي بـ 2FA*\n"
            "أرسل كود Google Authenticator / Authy أو كود SMS:",
            parse_mode="Markdown",
            reply_markup=_ck_kb(),
        )
        ev = state.get("code_event")
        ok_wait = await asyncio.to_thread(ev.wait, _COOKIE_CODE_WAIT) if ev else False
        if not ok_wait:
            await _ck_send(context.bot, tg_id, "⏰ انتهت مهلة انتظار الكود.")
            pending_cookie_extraction.pop(tg_id, None)
            return
        code2 = state.get("code", "").strip()
        state["step"] = "verifying"
        await _ck_send(context.bot, tg_id, "⏳ جاري التحقق من كود 2FA...")
        try:
            status, err = await asyncio.to_thread(_attempt_login, code2)
        except Exception as e:
            status, err = "error", str(e)

    # ── Challenge (real code via Email/SMS/WhatsApp/TOTP) ──
    if status == "challenge":
        print(f"[challenge] ===== CHALLENGE DETECTED =====")
        try:
            print(f"[challenge] last_json: {str(cl.last_json)[:800]}")
        except Exception:
            pass
        print(f"[challenge] choice_handler callable: {callable(cl.challenge_choice_handler)}")
        print(f"[challenge] code_handler callable: {callable(cl.challenge_code_handler)}")
        try:
            methods = [m for m in dir(cl) if 'challenge' in m.lower()]
            print(f"[challenge] available methods: {methods}")
        except Exception:
            pass

        # Send initial message to user
        await _ck_send(
            context.bot, tg_id,
            "🔐 إنستغرام يطلب تحققاً إضافياً...\n"
            "سأرسل لك الكود على القناة التي تختارها."
        )

        # Ensure handlers are set
        cl.challenge_choice_handler = choice_handler
        cl.challenge_code_handler = code_handler

        ok_res = False
        # ─── Strategy 1: standard challenge_resolve ───
        try:
            print(f"[challenge] Strategy 1: cl.challenge_resolve(cl.last_json)")
            ok_res = await asyncio.to_thread(cl.challenge_resolve, cl.last_json)
            print(f"[challenge] Strategy 1 result: {ok_res!r}")
        except Exception as e:
            print(f"[challenge] Strategy 1 FAILED: {type(e).__name__}: {e}")
            import traceback
            traceback.print_exc()

        # ─── Strategy 2: manual orchestration (only if strategy 1 failed) ───
        if not ok_res:
            print(f"[challenge] Strategy 2: manual orchestration")
            try:
                last_json = cl.last_json or {}
                user_id = str(last_json.get("user_id") or "")
                if not user_id:
                    # Sometimes stored under challenge
                    challenge_info = last_json.get("challenge", {})
                    if isinstance(challenge_info, dict):
                        user_id = str(challenge_info.get("user_id") or "")
                print(f"[challenge] extracted user_id: {user_id!r}")

                # Get choices
                choices = [0, 1, 2, 3]  # fallback
                try:
                    if hasattr(cl, "challenge_info"):
                        info = cl.challenge_info(user_id)
                        print(f"[challenge] challenge_info: {str(info)[:300]}")
                        step_data = (info or {}).get("step_data", {}) or {}
                        c = step_data.get("choices") or []
                        if c:
                            choices = list(c)
                            print(f"[challenge] found choices: {choices}")
                except Exception as ce:
                    print(f"[challenge] challenge_info failed: {ce}")

                # Ask user for channel choice
                picked_choice = choice_handler(choices)
                print(f"[challenge] picked_choice: {picked_choice}")

                # Send code
                if hasattr(cl, "challenge_send_code"):
                    try:
                        cl.challenge_send_code(user_id, picked_choice)
                        print(f"[challenge] code sent to channel {picked_choice}")
                    except Exception as se:
                        print(f"[challenge] send_code failed: {se}")
                else:
                    print(f"[challenge] challenge_send_code method missing")

                # Get code from user (this is where the 3/3 prompt happens)
                picked_code = code_handler(user_id, picked_choice)
                print(f"[challenge] got code: len={len(str(picked_code or ''))}")

                # Submit code
                if picked_code and hasattr(cl, "challenge_send_code_check"):
                    try:
                        ok_res = cl.challenge_send_code_check(user_id, picked_code)
                        print(f"[challenge] send_code_check result: {ok_res}")
                    except Exception as sce:
                        print(f"[challenge] send_code_check failed: {sce}")
                else:
                    print(f"[challenge] missing method or empty code")
            except Exception as e:
                print(f"[challenge] Strategy 2 FAILED: {type(e).__name__}: {e}")
                import traceback
                traceback.print_exc()

        # ─── Try to verify login ───
        if ok_res:
            try:
                info = await asyncio.to_thread(cl.account_info)
                print(f"[challenge] account_info OK: @{info.username}")
                status = "ok"
            except Exception as ai_e:
                print(f"[challenge] account_info failed: {ai_e} — trying re-login")
                try:
                    status, err = await asyncio.to_thread(_attempt_login)
                    print(f"[challenge] re-login: status={status}, err={err}")
                except Exception as e:
                    status, err = "error", str(e)
        else:
            status = "challenge_failed"
            err = "all challenge strategies failed"
            print(f"[challenge] ALL STRATEGIES FAILED")

    if status != "ok":
        msgs = {
            "bad_password": "❌ كلمة المرور خاطئة.",
            "please_wait": "⏳ إنستغرام يطلب الانتظار. حاول بعد 15 دقيقة.",
            "login_required": "❌ فشل تسجيل الدخول. جرّب مرة أخرى.",
            "challenge_failed": f"❌ فشل تحقق إنستغرام: {err or ''}",
            "error": f"❌ فشل: {err or status}",
            "needs_upgrade": (
                "❌ إنستغرام رفض الدخول (نسخة التطبيق قديمة)\n"
                "━━━━━━━━━━━━━━━━━━━━━━\n\n"
                "🔧 الحل السريع:\n"
                "1. شغّل: `pip install -U instagrapi`\n"
                "2. أعد تشغيل البوت\n\n"
                "💡 بديل: أضف الحساب عبر sessionid من لوحة الكوكيز."
            ),
        }
        await _ck_send(context.bot, tg_id, msgs.get(status, f"❌ فشل: {err or status}"))
        pending_cookie_extraction.pop(tg_id, None)
        return

    # ── Success: extract sessionid ──
    try:
        info = await asyncio.to_thread(cl.account_info)
        uname = info.username
        uid = str(info.pk)
    except Exception:
        uname = username
        uid = ""

    settings = cl.get_settings()
    cookies = settings.get("cookies", {})
    sessionid = (
        cookies.get("sessionid")
        or cookies.get("sessionid_ss")
        or cookies.get("session_id")
        or ""
    )
    if not sessionid:
        await _ck_send(context.bot, tg_id, "❌ لم يتم العثور على sessionid.")
        pending_cookie_extraction.pop(tg_id, None)
        return

    pending_cookie_add[tg_id] = {"sessionid": sessionid, "username": uname}

    msg = (
        f"✅ *تم تسجيل الدخول واستخراج الكوكيز!*\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n\n"
        f"👤 الحساب: `@{uname}`\n"
        f"🆔 ID: `{uid}`\n\n"
        f"📋 *sessionid:*\n"
        f"`{sessionid}`\n"
    )
    kb = InlineKeyboardMarkup([
        [B("➕ إضافة الحساب للبوت الآن", cb="acc:cookies_add", style="success")],
        [B("❌ إغلاق", cb="acc:cookies_cancel", style="danger")],
    ])
    await _ck_send(context.bot, tg_id, msg, parse_mode="Markdown", reply_markup=kb)
    pending_cookie_extraction.pop(tg_id, None)




# ═══ 🍪 Patch13: Cookies Panel + Free Trial + Copy Buttons ═══

pending_cookie_follow = {}
_trial_watchdog_started = False
_trial_watchdog_task = None


def B_copy(text, value, cb_fallback=None, style=None):
    def _mk(**kw):
        if style:
            try:
                return InlineKeyboardButton(style=style, **kw)
            except TypeError:
                return InlineKeyboardButton(**kw)
        return InlineKeyboardButton(**kw)
    try:
        return _mk(text=text, copy_text=str(value))
    except Exception:
        if cb_fallback:
            return B(text, cb=cb_fallback, style=style)
        return B(text, cb="adm:noop", style=style)


def _is_admin_tg(user):
    if not user:
        return False
    try:
        return is_owner(user.id) or user.id in _ADMINS_CACHE
    except Exception:
        return False


def _sessionid_of_account(acc):
    try:
        sf = (acc or {}).get("session_file") or ""
        if not sf or not os.path.exists(sf):
            return ""
        data = _read_json_file(sf) or {}
        ck = data.get("cookies") or {}
        return (
            ck.get("sessionid")
            or ck.get("sessionid_ss")
            or ck.get("session_id")
            or ""
        )
    except Exception:
        return ""


def _accounts_for_panel():
    with _STATE_LOCK:
        return sorted(
            [dict(v) for v in _ACCOUNTS_CACHE.values()],
            key=lambda x: int(x.get("id") or 0),
        )


def _build_cookies_panel():
    accs = _accounts_for_panel()
    lines = [
        "🍪 لوحة الكوكيز",
        "━━━━━━━━━━━━━━━━━━━━━━",
        f"• عدد الحسابات: {len(accs)}",
        "",
    ]
    rows = []
    if not accs:
        lines.append("لا توجد حسابات مضافة.")
    for idx, acc in enumerate(accs[:30], 1):
        uname = acc.get("username") or "?"
        sid = _sessionid_of_account(acc)
        aid = int(acc.get("id") or 0)
        if sid:
            short = sid[:28] + ("…" if len(sid) > 28 else "")
            lines.append(f"{idx}. @{uname}\n   `{short}`")
            rows.append([
                B_copy(
                    f"📋 نسخ كوكيز @{uname}",
                    sid,
                    cb_fallback=f"adm:ckcopy:{aid}",
                    style="primary",
                ),
            ])
        else:
            lines.append(f"{idx}. @{uname}\n   ⚠️ لا توجد كوكيز/جلسة")
            rows.append([
                B(f"⚠️ @{uname} (لا كوكيز)", cb="adm:noop", style="danger"),
            ])
    if len(accs) > 30:
        lines.append(f"… و{len(accs) - 30} حساب آخر (الأزرار لأول 30).")
    rows.append([
        B("👥 متابعة حساب من جميع الحسابات", cb="adm:follow_menu", style="success"),
    ])
    rows.append([
        B("🔄 تحديث", cb="adm:cookies_panel", style="primary"),
        B("⬅️ رجوع", cb="nav:back", style="primary"),
    ])
    text = "\n".join(lines)[:3800]
    return text, InlineKeyboardMarkup(rows)


async def _acc_cookies_panel_cb(update, context):
    query = update.callback_query
    try:
        await query.answer()
    except Exception:
        pass
    user = update.effective_user
    if not _is_admin_tg(user):
        try:
            await query.message.reply_text("🔒 للمشرفين فقط.")
        except Exception:
            pass
        return
    text, kb = _build_cookies_panel()
    try:
        await query.message.edit_text(text, reply_markup=kb)
    except Exception:
        try:
            await query.message.reply_text(text, reply_markup=kb)
        except Exception:
            pass


async def cmd_cookies_panel(update, context):
    user = update.effective_user
    if not _is_admin_tg(user):
        return
    text, kb = _build_cookies_panel()
    await update.message.reply_text(text, reply_markup=kb)


async def _acc_copy_cookie_cb(update, context):
    query = update.callback_query
    try:
        await query.answer("تم")
    except Exception:
        pass
    user = update.effective_user
    if not _is_admin_tg(user):
        return
    data = query.data or ""
    try:
        aid = int(data.split("adm:ckcopy:", 1)[1])
    except Exception:
        return
    with _STATE_LOCK:
        acc = dict(_ACCOUNTS_CACHE.get(aid) or {})
    if not acc:
        await query.message.reply_text("❌ الحساب غير موجود.")
        return
    sid = _sessionid_of_account(acc)
    uname = acc.get("username") or "?"
    if not sid:
        await query.message.reply_text("⚠️ لا توجد كوكيز لهذا الحساب.")
        return
    await query.message.reply_text(
        f"🍪 كوكيز @{uname}\n<code>{sid}</code>\n\n(اضغط على الكود لنسخه)",
        parse_mode="HTML",
    )


async def _acc_copy_lic_cb(update, context):
    query = update.callback_query
    try:
        await query.answer("تم إرسال الكود")
    except Exception:
        pass
    user = update.effective_user
    if not _is_admin_tg(user):
        return
    data = query.data or ""
    code = data.split("adm:copylic:", 1)[1] if "adm:copylic:" in data else ""
    if code:
        await query.message.reply_text(
            f"📋 كود التفعيل:\n<code>{code}</code>\n\n(اضغط على الكود لنسخه)",
            parse_mode="HTML",
        )


async def _adm_noop_cb(update, context):
    try:
        await update.callback_query.answer()
    except Exception:
        pass


async def _acc_follow_menu_cb(update, context):
    query = update.callback_query
    try:
        await query.answer()
    except Exception:
        pass
    user = update.effective_user
    if not _is_admin_tg(user):
        try:
            await query.message.reply_text("🔒 للمشرفين فقط.")
        except Exception:
            pass
        return
    pending_cookie_follow[user.id] = {"stage": "await_username"}
    kb = InlineKeyboardMarkup([[B("❌ إلغاء", cb="adm:follow_cancel", style="danger")]])
    try:
        await query.message.reply_text(
            "👥 متابعة حساب من جميع الحسابات المضافة\n\n"
            "أرسل اسم المستخدم المراد متابعته (مثال: @username):",
            reply_markup=kb,
        )
    except Exception:
        pass


async def _follow_target_all_accounts(target_username):
    accounts = _accounts_for_panel()
    if not accounts:
        return "❌ لا توجد حسابات مضافة في البوت."
    target_uid = None
    last_err = None
    for acc in accounts:
        sf = acc.get("session_file") or ""
        if not sf or not os.path.exists(sf):
            continue
        try:
            ig = IGClient(sf)
            loaded = await asyncio.to_thread(ig._load_session, acc.get("username"))
            if not loaded:
                continue
            uid, err = await asyncio.to_thread(ig.user_id_from_username, target_username)
            if uid:
                target_uid = uid
                break
            last_err = err
        except Exception as e:
            last_err = str(e)
    if not target_uid:
        return f"❌ تعذّر العثور على @{target_username}: {last_err or 'خطأ غير معروف'}"
    out = [f"📊 نتيجة متابعة @{target_username} ({target_uid}):", ""]
    for idx, acc in enumerate(accounts, 1):
        uname = acc.get("username") or f"id{acc.get('id')}"
        sf = acc.get("session_file") or ""
        if not sf or not os.path.exists(sf):
            out.append(f"❌ @{uname}: ملف الجلسة مفقود")
            continue
        try:
            ig = IGClient(sf)
            loaded = await asyncio.to_thread(ig._load_session, uname)
            if not loaded:
                out.append(f"❌ @{uname}: الجلسة منتهية")
                continue
            ok, err = await asyncio.to_thread(ig.follow_user, target_uid)
            if ok:
                out.append(f"✅ @{uname}: تمت المتابعة")
            else:
                out.append(f"❌ @{uname}: {err}")
        except Exception as e:
            out.append(f"❌ @{uname}: {str(e)[:90]}")
        await asyncio.sleep(3.0)
    return "\n".join(out)


async def _acc_follow_confirm_cb(update, context):
    query = update.callback_query
    try:
        await query.answer("جاري التنفيذ...")
    except Exception:
        pass
    user = update.effective_user
    if not _is_admin_tg(user):
        return
    st = pending_cookie_follow.get(user.id) or {}
    target = (st.get("target") or "").strip().lstrip("@")
    if not target:
        await query.message.reply_text("❌ لا يوجد هدف محدد.")
        pending_cookie_follow.pop(user.id, None)
        return
    pending_cookie_follow.pop(user.id, None)
    try:
        await query.message.edit_text(f"⏳ جاري متابعة @{target} من جميع الحسابات...")
    except Exception:
        pass
    report = await _follow_target_all_accounts(target)
    try:
        await query.message.reply_text(report[:3800])
    except Exception:
        pass


async def _acc_follow_cancel_cb(update, context):
    query = update.callback_query
    try:
        await query.answer("تم الإلغاء")
    except Exception:
        pass
    user = update.effective_user
    if user:
        pending_cookie_follow.pop(user.id, None)
        pa = pending_admin_action.get(user.id) or {}
        if pa.get("action") == "trial_days":
            pending_admin_action.pop(user.id, None)
    try:
        await query.edit_message_text("❌ تم إلغاء العملية.")
    except Exception:
        pass


async def _start_free_trial(days, context, reply_chat_id=None):
    _ensure_trial_watchdog()
    try:
        days = int(days)
    except Exception:
        days = 0
    if not (1 <= days <= 365):
        if reply_chat_id:
            await context.bot.send_message(reply_chat_id, "⚠️ عدد أيام غير صالح (1-365).")
        return ""
    now = datetime.now(timezone.utc)
    exp_iso = (now + timedelta(days=days)).isoformat()
    kv_set("trial_days", str(days))
    kv_set("trial_started_at", now.isoformat())
    kv_set("trial_active", "1")
    all_ids = set()
    try:
        all_ids.update(str(x) for x in list(_TG_USERS_CACHE.keys()))
    except Exception:
        pass
    try:
        all_ids.update(str(x) for x in list(_USERS_LICENSE_CACHE.keys()))
    except Exception:
        pass
    granted_ids = []
    skipped = 0
    for tg_id_str in sorted(all_ids):
        if not tg_id_str.isdigit():
            continue
        try:
            tg_id_int = int(tg_id_str)
        except Exception:
            continue
        if is_owner(tg_id_int):
            continue
        try:
            if tg_id_int in _ADMINS_CACHE:
                continue
        except Exception:
            pass
        st = user_license_status(tg_id_int)
        if st.get("allowed"):
            skipped += 1
            continue
        with _STATE_LOCK:
            cur = _USERS_LICENSE_CACHE.get(tg_id_str) or {}
            if cur.get("permanent"):
                skipped += 1
                continue
            tg_u = _TG_USERS_CACHE.get(tg_id_str) or {}
            cur.update({
                "tg_id": tg_id_str,
                "username": cur.get("username") or tg_u.get("username") or "",
                "first_name": cur.get("first_name") or tg_u.get("first_name") or "",
                "expires_at": exp_iso,
                "permanent": False,
                "vip": bool(cur.get("vip", False)),
                "activated_at": now.isoformat(),
                "active": 1,
                "trial": True,
                "trial_notified": False,
            })
            _USERS_LICENSE_CACHE[tg_id_str] = cur
            granted_ids.append(tg_id_str)
    mark_dirty()
    notified = 0
    if granted_ids and _app is not None:
        for tg_id_str in granted_ids:
            try:
                await _app.bot.send_message(
                    int(tg_id_str),
                    f"🎁 لقد قام البوت بفتح التجربة المجانية لمدة {days} يوم.\n"
                    f"اكتب /start للبدء الآن.",
                )
                notified += 1
                await asyncio.sleep(0.05)
            except Exception:
                pass
    msg = (
        f"✅ تم تفعيل التجربة المجانية لمدة {days} يوم.\n"
        f"• تم منحها لـ: {len(granted_ids)} مستخدم\n"
        f"• تم تخطي: {skipped} (لديهم صلاحية/أدمن)\n"
        f"• تم إرسال إشعار لـ: {notified}"
    )
    if reply_chat_id:
        try:
            await context.bot.send_message(reply_chat_id, msg)
        except Exception:
            pass
    return msg


# PATCHED-TRIAL-TOGGLE
async def _acc_free_trial_cb(update, context):
    query = update.callback_query
    try:
        await query.answer()
    except Exception:
        pass
    user = update.effective_user
    if not _is_admin_tg(user):
        try:
            await query.message.reply_text("🔒 للمشرفين فقط.")
        except Exception:
            pass
        return
    is_active = kv_get("trial_active", "0") == "1"
    status_text = "✅ مفعّلة" if is_active else "❌ موقوفة"
    kb = InlineKeyboardMarkup([
        [B("▶️ تشغيل" if not is_active else "⏸️ إيقاف",
           cb="adm:trial_on" if not is_active else "adm:trial_off",
           style="success" if not is_active else "primary")],
        [B("⬅️ رجوع", cb="nav:back", style="primary")],
    ])
    try:
        await query.message.edit_text(
            f"🎁 *الفترة التجريبية*\n"
            f"━━━━━━━━━━━━━━━━━━━━━━\n\n"
            f"الحالة: {status_text}\n\n"
            f"• عند التشغيل: كل مستخدم جديد يحصل على تجربة تلقائياً\n"
            f"• عند الإيقاف: تتوقف التجربة عن الجميع",
            parse_mode="Markdown",
            reply_markup=kb,
        )
    except Exception:
        try:
            await query.message.reply_text(
                f"🎁 الفترة التجريبية - الحالة: {status_text}",
                reply_markup=kb,
            )
        except Exception:
            pass


async def _acc_trial_on_cb(update, context):
    query = update.callback_query
    try:
        await query.answer("تم التشغيل ✅")
    except Exception:
        pass
    user = update.effective_user
    if not _is_admin_tg(user):
        return
    kv_set("trial_active", "1")
    kv_set("trial_started_at", datetime.now(timezone.utc).isoformat())
    granted = 0
    now = datetime.now(timezone.utc)
    exp_iso = (now + timedelta(days=36500)).isoformat()
    with _STATE_LOCK:
        for tg_id_str, u in list(_USERS_LICENSE_CACHE.items()):
            if not isinstance(u, dict):
                continue
            if u.get("permanent"):
                continue
            if int(u.get("active", 1) or 0) == 0:
                continue
            if u.get("expires_at") and not u.get("trial"):
                try:
                    dt = datetime.fromisoformat(u["expires_at"])
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=timezone.utc)
                    if dt > now:
                        continue
                except Exception:
                    pass
            u["trial"] = True
            u["trial_notified"] = False
            u["expires_at"] = exp_iso
            u["active"] = 1
            granted += 1
    mark_dirty()
    kb = InlineKeyboardMarkup([
        [B("⏸️ إيقاف", cb="adm:trial_off", style="primary")],
        [B("⬅️ رجوع", cb="nav:back", style="primary")],
    ])
    try:
        await query.message.edit_text(
            f"✅ *تم تشغيل الفترة التجريبية!*\n"
            f"━━━━━━━━━━━━━━━━━━━━━━\n\n"
            f"• تم منح التجربة لـ {granted} مستخدم\n"
            f"• كل مستخدم جديد سيحصل على تجربة تلقائياً\n"
            f"• التجربة تبقى فعّالة حتى إيقافها",
            parse_mode="Markdown",
            reply_markup=kb,
        )
    except Exception:
        pass


async def _acc_trial_off_cb(update, context):
    query = update.callback_query
    try:
        await query.answer("تم الإيقاف ⏸️")
    except Exception:
        pass
    user = update.effective_user
    if not _is_admin_tg(user):
        return
    kv_set("trial_active", "0")
    removed = 0
    now = datetime.now(timezone.utc)
    with _STATE_LOCK:
        for tg_id_str, u in list(_USERS_LICENSE_CACHE.items()):
            if not isinstance(u, dict):
                continue
            if not u.get("trial"):
                continue
            u["expires_at"] = now.isoformat()
            u["trial_notified"] = True
            removed += 1
    mark_dirty()
    kb = InlineKeyboardMarkup([
        [B("▶️ تشغيل التجربة", cb="adm:trial_on", style="success")],
        [B("⬅️ رجوع", cb="nav:back", style="primary")],
    ])
    try:
        await query.message.edit_text(
            f"⏸️ *تم إيقاف الفترة التجريبية!*\n"
            f"━━━━━━━━━━━━━━━━━━━━━━\n\n"
            f"• تم إلغاء تجربة {removed} مستخدم",
            parse_mode="Markdown",
            reply_markup=kb,
        )
    except Exception:
        pass


async def cmd_free_trial(update, context):
    user = update.effective_user
    if not _is_admin_tg(user):
        return
    args = getattr(context, "args", None) or []
    if args:
        try:
            days = int(args[0])
            if not (1 <= days <= 365):
                raise ValueError
        except Exception:
            await update.message.reply_text("⚠️ الاستخدام: /free_trial <عدد الأيام 1-365>")
            return
        await _start_free_trial(days, context, reply_chat_id=update.effective_chat.id)
    else:
        pending_admin_action[user.id] = {"action": "trial_days"}
        await update.message.reply_text("🎁 أرسل عدد أيام التجربة المجانية (1-365):")


async def _trial_watchdog_loop():
    while True:
        try:
            await asyncio.sleep(60)
            now = datetime.now(timezone.utc)
            to_notify = []
            changed = False
            with _STATE_LOCK:
                for tg_id_str, u in list(_USERS_LICENSE_CACHE.items()):
                    if not isinstance(u, dict):
                        continue
                    if not u.get("trial"):
                        continue
                    if u.get("trial_notified"):
                        continue
                    exp = u.get("expires_at") or ""
                    if not exp:
                        continue
                    try:
                        dt = datetime.fromisoformat(exp)
                        if dt.tzinfo is None:
                            dt = dt.replace(tzinfo=timezone.utc)
                    except Exception:
                        continue
                    if dt <= now:
                        u["trial_notified"] = True
                        changed = True
                        to_notify.append(tg_id_str)
            if changed:
                mark_dirty()
            if to_notify and _app is not None:
                for tg_id_str in to_notify:
                    try:
                        if not tg_id_str.isdigit():
                            continue
                        await _app.bot.send_message(
                            int(tg_id_str),
                            "⌛ انتهت التجربة المجانية!\n"
                            "يرجى طلب كود التفعيل من الأدمن.",
                        )
                        await asyncio.sleep(0.05)
                    except Exception:
                        pass
        except asyncio.CancelledError:
            return
        except Exception:
            pass


def _ensure_trial_watchdog():
    global _trial_watchdog_started, _trial_watchdog_task
    if _trial_watchdog_started:
        return
    try:
        loop = asyncio.get_running_loop()
        _trial_watchdog_started = True
        _trial_watchdog_task = loop.create_task(_trial_watchdog_loop())
    except Exception:
        try:
            loop = asyncio.get_event_loop()
            if loop.is_running():
                _trial_watchdog_started = True
                _trial_watchdog_task = loop.create_task(_trial_watchdog_loop())
        except Exception:
            pass


async def _acc_admin_msg_handler(update, context):
    user = update.effective_user
    if not user or not _is_admin_tg(user):
        return
    msg = update.message
    if not msg or not (msg.text or "").strip():
        return
    txt = (msg.text or "").strip()
    if user.id in pending_cookie_follow:
        st = pending_cookie_follow.get(user.id) or {}
        if st.get("stage") == "await_username":
            uname = txt.lstrip("@").strip()
            if not USERNAME_RE.match(uname):
                await msg.reply_text("❌ اسم مستخدم غير صالح. أرسل @username:")
                raise ApplicationHandlerStop
            pending_cookie_follow[user.id] = {"stage": "confirm", "target": uname}
            kb = InlineKeyboardMarkup([
                [B("✅ تأكيد جميع الحسابات", cb="adm:follow_confirm", style="success")],
                [B("❌ إلغاء", cb="adm:follow_cancel", style="danger")],
            ])
            await msg.reply_text(
                f"🎯 الهدف: @{uname}\n"
                f"اضغط «تأكيد جميع الحسابات» لتنفيذ المتابعة من كل حسابات البوت:",
                reply_markup=kb,
            )
            raise ApplicationHandlerStop
        else:
            await msg.reply_text("⚠️ اضغط زر التأكيد أو الإلغاء.")
            raise ApplicationHandlerStop
    pa = pending_admin_action.get(user.id) or {}
    if pa.get("action") == "trial_days":
        try:
            days = int(txt)
            if not (1 <= days <= 365):
                raise ValueError
        except Exception:
            await msg.reply_text("⚠️ أرسل رقماً صحيحاً من 1 إلى 365:")
            raise ApplicationHandlerStop
        pending_admin_action.pop(user.id, None)
        await _start_free_trial(days, context, reply_chat_id=msg.chat_id)
        raise ApplicationHandlerStop



class PodManager:
    def __init__(self, notify):
        self.notify = notify
        self.state = kv_get("state", State.IDLE)
        self.target_thread_id = kv_get("target_thread_id")
        self.target_thread_title = kv_get("target_thread_title")
        self.poll_task = None
        self._stopping = False
        self._cycle_cancel = threading.Event()
        self._run_task = None
        self._seen_ids = set()
        self._uid_cache = {}
        self.active_account_id = None
        self.ig = IGClient(SESSION_FILE)
        self._threads_cache = None
        self._threads_cache_ts = 0.0

        self._mem_lock = threading.RLock()
        self._parts = {}
        self._reels = {}
        self._load_mem_from_db()

        self._panels = {}
        try:
            raw_panels = json.loads(kv_get("panels", "{}") or "{}")
            self._panels = {int(k): int(v) for k, v in raw_panels.items()}
        except Exception:
            self._panels = {}

        self._refresh_pending = False
        self._refresh_seed = None
        self._refresh_lock = asyncio.Lock()

        self._prog_title = ""
        self._prog_cur = 0
        self._prog_total = 0
        self._prog_last_ts = 0.0
        self._prog_last_pct = -1
        self._prog_lock = asyncio.Lock()
        self._prog_msg_id = None
        self._prog_chat_id = None

        self._bot_msg_ids = set()
        self._prompt_msg_id = None
        self._reel_prompt_msg_id = None
        self._cycle_owner_tg = None
        self._cycle_owner_name = ""
        self._cycle_owner_is_vip = False
        self._last_chance_task = None
        self._reel_owner_manual = {}

        self._init_accounts()

    def _load_mem_from_db(self):
        conn = sqlite3.connect(DB_PATH, timeout=5.0)
        conn.row_factory = sqlite3.Row
        try:
            with self._mem_lock:
                self._parts.clear()
                self._reels.clear()
                for r in conn.execute(
                    "SELECT * FROM participants ORDER BY joined_at ASC"
                ).fetchall():
                    d = dict(r)
                    if d.get("ig_username"):
                        self._parts[d["ig_username"].lower()] = d
                        if d.get("ig_user_id"):
                            self._uid_cache[str(d["ig_user_id"])] = d["ig_username"]
                for r in conn.execute(
                    "SELECT * FROM reels ORDER BY added_at ASC"
                ).fetchall():
                    d = dict(r)
                    if d.get("shortcode"):
                        self._reels[d["shortcode"]] = d
        finally:
            conn.close()

    def reload_from_db(self):
        self._load_mem_from_db()

    def snapshot_parts(self):
        with self._mem_lock:
            return [dict(v) for v in self._parts.values()]

    def snapshot_reels(self):
        with self._mem_lock:
            return [dict(v) for v in self._reels.values()]

    def get_counts(self):
        with self._mem_lock:
            p = len(self._parts)
            r = len(self._reels)
            f = sum(1 for v in self._parts.values() if v.get("followed"))
            with_uid = sum(
                1 for v in self._parts.values() if v.get("ig_user_id")
            )
            reels_with_pk = sum(
                1 for r_ in self._reels.values() if r_.get("pk")
            )
        return {
            "participants": p,
            "reels": r,
            "followed": f,
            "with_uid": with_uid,
            "reels_with_pk": reels_with_pk,
        }

    def get_progress_text(self):
        # ⏳ شريط التقدم يُعرض كرسالة مستقلة، وليس داخل اللوحة
        return ""

    # ═══ رسالة شريط التقدّم ═══
    async def _prog_msg_create(self, chat_id, title):
        if _app is None or not chat_id:
            return
        if self._prog_msg_id and self._prog_chat_id:
            try:
                await _app.bot.delete_message(
                    chat_id=self._prog_chat_id,
                    message_id=self._prog_msg_id,
                )
            except Exception:
                pass
            self._prog_msg_id = None
            self._prog_chat_id = None
        self._prog_chat_id = chat_id
        try:
            m = await _app.bot.send_message(
                chat_id,
                f"{title}\n{make_progress_bar(0, 1)}"
            )
            self._prog_msg_id = m.message_id
        except Exception as e:
            logger.warning(f"prog_msg_create failed: {e}")
            self._prog_msg_id = None

    async def _prog_msg_edit(self, text):
        if not self._prog_msg_id or not self._prog_chat_id:
            return
        try:
            await _app.bot.edit_message_text(
                chat_id=self._prog_chat_id,
                message_id=self._prog_msg_id,
                text=text[:4000],
            )
        except Exception:
            pass

    async def start_progress(self, chat_id, title):
        self._prog_title = title
        self._prog_cur = 0
        self._prog_total = 1
        self._prog_last_ts = time.time()
        self._prog_last_pct = 0
        await self._prog_msg_create(chat_id, title)

    async def update_progress(self, title, current, total, force=False):
        self._prog_title = title
        self._prog_cur = current
        self._prog_total = total
        pct = 0 if total <= 0 else int((current / total) * 100)
        now = time.time()
        if (
            not force
            and current < total
            and pct - self._prog_last_pct < 5
            and now - self._prog_last_ts < 1.0
        ):
            return
        self._prog_last_ts = now
        self._prog_last_pct = pct
        bar = make_progress_bar(current, total)
        await self._prog_msg_edit(f"{title}\n{bar}")

    async def finish_progress(self, text=""):
        self._prog_title = ""
        self._prog_cur = 0
        self._prog_total = 0
        self._prog_last_ts = 0.0
        self._prog_last_pct = -1
        if self._prog_msg_id and self._prog_chat_id:
            msg_id = self._prog_msg_id
            chat_id = self._prog_chat_id
            self._prog_msg_id = None
            self._prog_chat_id = None
            try:
                await _app.bot.delete_message(
                    chat_id=chat_id,
                    message_id=msg_id,
                )
            except Exception:
                pass
        self.schedule_refresh_panels()


    def _new_session_path(self):
        ts = int(time.time() * 1000)
        return os.path.join(SESSION_DIR, f"acc_{ts}.json")

    def _set_cycle_owner(self, tg_id, name=""):
        self._cycle_owner_tg = tg_id
        self._cycle_owner_name = name or ""
        try:
            self._cycle_owner_is_vip = bool(is_vip(tg_id)) if tg_id else False
        except Exception:
            self._cycle_owner_is_vip = False

    async def _send_and_get_id(self, thread_id, text, mark_as=None):
        self.ig.last_sent_msg_id = ""
        ok, err = await retry_async(
            self.ig.send_to_thread, str(thread_id), text, label="send_track"
        )
        if not ok:
            return None, err
        mid = self.ig.last_sent_msg_id
        if mid:
            self._bot_msg_ids.add(mid)
            self._seen_ids.add(mid)
            if mark_as == "prompt":
                self._prompt_msg_id = mid
            elif mark_as == "reel_prompt":
                self._reel_prompt_msg_id = mid
            return mid, None
        for attempt in range(3):
            await asyncio.sleep(0.5 + attempt * 0.3)
            msgs, ferr = await retry_async(
                self.ig.get_thread_messages, str(thread_id), 10,
                label="fetch_sent"
            )
            if ferr or not msgs:
                continue
            me = (self.ig.me_username or "").lower()
            for m in msgs:
                if _msg_is_from_bot(m, me):
                    mid2 = str(getattr(m, 'id', None) or "")
                    if mid2 and mid2 not in self._seen_ids:
                        self._bot_msg_ids.add(mid2)
                        if mark_as == "prompt":
                            self._prompt_msg_id = mid2
                        elif mark_as == "reel_prompt":
                            self._reel_prompt_msg_id = mid2
                        self._seen_ids.add(mid2)
                        return mid2, None
        return None, None

    async def _send_chunked_to_thread(self, thread_id, header, lines,
                                       chunk_size=30, footer=""):
        if not lines:
            return True
        total = len(lines)
        for i in range(0, total, chunk_size):
            chunk = lines[i:i + chunk_size]
            part_no = i // chunk_size + 1
            parts_count = (total + chunk_size - 1) // chunk_size
            prefix = f"({part_no}/{parts_count}) " if parts_count > 1 else ""
            body = prefix + header + "\n\n" + "\n".join(chunk)
            if footer and i + chunk_size >= total:
                body += "\n\n" + footer
            await retry_async(
                self.ig.send_to_thread, str(thread_id), body,
                label=f"chunk_{part_no}"
            )
            await asyncio.sleep(0.4)
        return True

    def list_accounts(self, viewer_tg_id=None):
        with _STATE_LOCK:
            accounts = [dict(v) for v in _ACCOUNTS_CACHE.values()]
        accounts.sort(key=lambda x: int(x.get("id") or 0))
        if viewer_tg_id is None or is_owner(viewer_tg_id):
            return accounts
        uid_str = str(viewer_tg_id)
        out = []
        for a in accounts:
            is_shared = int(a.get("is_shared", 0) or 0) == 1
            added_by = str(a.get("added_by") or "")
            if is_shared or added_by == "" or added_by == uid_str:
                out.append(a)
        return out

    def get_account(self, aid):
        try:
            aid = int(aid)
        except Exception:
            return None
        with _STATE_LOCK:
            return _ACCOUNTS_CACHE.get(aid)

    def _init_accounts(self):
        accs = self.list_accounts()
        if not accs:
            return
        aid_raw = kv_get("active_account_id")
        try:
            aid = int(aid_raw) if aid_raw else None
        except Exception:
            aid = None
        if not aid or not self.get_account(aid):
            aid = accs[0]["id"]
        self._activate_account(aid, silent=True)

    def _activate_account(self, aid, silent=False):
        acc = self.get_account(aid)
        if not acc:
            return False, "الحساب غير موجود."
        if (
            self.active_account_id == aid
            and self.ig.is_logged_in()
            and self.ig.session_file == acc["session_file"]
        ):
            return True, f"✅ الحساب النشط: @{self.ig.me_username or acc['username']}"
        self._stop_poll()
        self.ig = IGClient(acc["session_file"])
        loaded = self.ig._load_session(fallback_username=acc["username"])
        self.active_account_id = aid
        kv_set("active_account_id", aid)
        self._threads_cache = None
        self._threads_cache_ts = 0.0
        if loaded:
            uname = self.ig.me_username or acc["username"] or ""
            self.ig.me_username = uname
            kv_set("ig_username", uname)
            self.set_state(State.LOGGED_IN, record=not silent)
            return True, f"✅ الحساب النشط: @{uname}"
        kv_set("ig_username", acc["username"] or "")
        self.set_state(State.IDLE, record=not silent)
        return False, f"⚠️ جلسة @{acc['username']} منتهية."

    def add_account_sessionid(self, sid, added_by="", is_shared=0):
        global _next_account_id
        path = self._new_session_path()
        ig = IGClient(path)
        ok, msg = ig.login_sessionid(sid, force=True)
        if not ok:
            try:
                if os.path.exists(path):
                    os.remove(path)
            except Exception:
                pass
            return False, msg
        uname = ig.me_username or ""
        with _STATE_LOCK:
            aid = _next_account_id
            _next_account_id += 1
            _ACCOUNTS_CACHE[aid] = {
                "id": aid,
                "username": uname,
                "session_file": path,
                "created_at": datetime.now(timezone.utc).isoformat(),
                "added_by": str(added_by),
                "is_shared": int(is_shared),
            }
        self._stop_poll()
        self.ig = ig
        self.active_account_id = aid
        kv_set("active_account_id", aid)
        kv_set("ig_username", uname)
        self._threads_cache = None
        self._threads_cache_ts = 0.0
        self.set_state(State.LOGGED_IN, record=False)
        mark_dirty()
        return True, msg

    def add_account_password(self, username, password, added_by="", is_shared=0):
        global _next_account_id
        path = self._new_session_path()
        ig = IGClient(path)
        ok, msg = ig.login(username, password, force=True)
        if not ok:
            try:
                if os.path.exists(path):
                    os.remove(path)
            except Exception:
                pass
            return False, msg
        uname = ig.me_username or username
        with _STATE_LOCK:
            aid = _next_account_id
            _next_account_id += 1
            _ACCOUNTS_CACHE[aid] = {
                "id": aid,
                "username": uname,
                "session_file": path,
                "created_at": datetime.now(timezone.utc).isoformat(),
                "added_by": str(added_by),
                "is_shared": int(is_shared),
            }
        self._stop_poll()
        self.ig = ig
        self.active_account_id = aid
        kv_set("active_account_id", aid)
        kv_set("ig_username", uname)
        self._threads_cache = None
        self._threads_cache_ts = 0.0
        self.set_state(State.LOGGED_IN, record=False)
        mark_dirty()
        return True, msg

    def delete_account(self, aid, requester_tg_id=None):
        try:
            aid = int(aid)
        except Exception:
            return False, "رقم حساب غير صالح."
        acc = self.get_account(aid)
        if not acc:
            return False, "الحساب غير موجود."
        if requester_tg_id is not None and not is_owner(requester_tg_id):
            uid_str = str(requester_tg_id)
            is_shared = int(acc.get("is_shared", 0) or 0) == 1
            added_by = str(acc.get("added_by") or "")
            if is_shared or added_by == "":
                return False, "لا يمكنك حذف حساب الفحص المشترك."
            if added_by != uid_str:
                return False, "لا يمكنك حذف حساب أضافه شخص آخر."
        try:
            if acc.get("session_file") and os.path.exists(acc["session_file"]):
                os.remove(acc["session_file"])
        except Exception:
            pass
        with _STATE_LOCK:
            _ACCOUNTS_CACHE.pop(aid, None)
        if self.active_account_id == aid:
            remaining = self.list_accounts()
            if remaining:
                self._activate_account(remaining[0]["id"], silent=True)
            else:
                self.active_account_id = None
                kv_set("active_account_id", "")
                self.ig = IGClient(SESSION_FILE)
                self.set_state(State.IDLE)
                kv_set("ig_username", "")
        mark_dirty()
        return True, f"تم حذف الحساب @{acc['username']}."

    def ensure_active_loaded(self):
        if self.ig.is_logged_in():
            return True
        if self.active_account_id:
            ok, _ = self._activate_account(self.active_account_id, silent=True)
            if ok:
                return True
        accs = self.list_accounts()
        if accs:
            ok, _ = self._activate_account(accs[0]["id"], silent=True)
            return ok
        return False

    def add_participant_manual(self, raw_username, user_id=""):
        cleaned = str(raw_username or "").strip()
        if cleaned.startswith("@"):
            cleaned = cleaned[1:]
        cleaned = cleaned.rstrip(",:;!?")
        if not cleaned:
            return False, "اسم المستخدم فارغ."
        m = USERNAME_RE.match(cleaned)
        if not m:
            return False, f"اسم المستخدم غير صالح: @{raw_username}"
        uname = m.group(1)
        # 🛡️ underscore-patch: احترام _ في الإدخال الأصلي
        try:
            original_clean = str(raw_username or "").strip().lstrip("@")
            if "_" in original_clean and "_" not in uname:
                logger.warning(
                    f"[underscore-patch] add_participant_manual: "
                    f"input='{original_clean}' got='{uname}'"
                )
                if re.match(r"^[A-Za-z0-9._]{1,30}$", original_clean):
                    uname = original_clean
        except Exception:
            pass
        key = uname.lower()
        with self._mem_lock:
            # ✅ فحص user_id أولاً: نفس الشخص باسم مختلف
            if user_id:
                uid_str = str(user_id)
                for existing_key, existing in self._parts.items():
                    if (str(existing.get("ig_user_id") or "") == uid_str
                            and existing_key != key):
                        old_name = existing.get("ig_username") or existing_key
                        return True, f"ℹ️ @{uname} موجود مسبقاً باسم @{old_name}"
            if key in self._parts:
                if user_id and not self._parts[key].get("ig_user_id"):
                    self._parts[key]["ig_user_id"] = str(user_id)
                    mark_dirty()
                return True, f"ℹ️ المشارك @{uname} موجود مسبقاً."
            self._parts[key] = {
                "ig_username": uname,
                "ig_user_id": str(user_id or ""),
                "joined_at": datetime.now(timezone.utc).isoformat(),
                "followed": 0,
            }
            if user_id:
                self._uid_cache[str(user_id)] = uname
        mark_dirty()
        return True, f"✅ تم إضافة @{uname}"

    def add_participants_bulk(self, usernames):
        added, skipped = [], []
        with self._mem_lock:
            for u in usernames:
                clean = u.lstrip("@")
                # 🛡️ underscore-patch: احترام _ في الإدخال الأصلي
                try:
                    if "_" in str(u) and "_" not in clean:
                        orig = str(u).strip().lstrip("@")
                        if re.match(r"^[A-Za-z0-9._]{1,30}$", orig):
                            clean = orig
                except Exception:
                    pass
                if not USERNAME_RE.match(clean):
                    continue
                key = clean.lower()
                if key in self._parts:
                    skipped.append(clean)
                    continue
                self._parts[key] = {
                    "ig_username": clean,
                    "ig_user_id": "",
                    "joined_at": datetime.now(timezone.utc).isoformat(),
                    "followed": 0,
                }
                added.append(clean)
        if added:
            mark_dirty()
        return added, skipped

    def remove_participant(self, uname):
        key = uname.lstrip("@").lower()
        with self._mem_lock:
            if key not in self._parts:
                return False, f"❌ @{uname} غير موجود."
            del self._parts[key]
        mark_dirty()
        return True, f"🗑️ تم حذف @{uname}"

    def remove_reel(self, sc):
        with self._mem_lock:
            if sc not in self._reels:
                return False, f"❌ الريل {sc} غير موجود."
            del self._reels[sc]
        mark_dirty()
        return True, f"🗑️ تم حذف الريل {sc}"

    def add_reel_manual(self, raw_text, owner_override=None):
        text = raw_text.strip()
        if not owner_override:
            parts = text.split(None, 1)
            if len(parts) == 2 and parts[0].startswith("@"):
                cand_owner = parts[0].lstrip("@")
                if USERNAME_RE.match(cand_owner):
                    owner_override = cand_owner
                    text = parts[1].strip()
        m = REEL_URL_RE.search(text) or RELATIVE_REEL_RE.search(text)
        if m:
            sc = m.group(1)
        elif SHORTCODE_RE.match(text):
            sc = text
        else:
            return False, "❌ رابط أو كود ريل غير صالح."
        url = f"https://www.instagram.com/reel/{sc}/"
        owner = owner_override or ""
        if self.ensure_active_loaded():
            pk, err = self.ig.media_pk_from_url(url)
            if not err and pk:
                info, err2 = self.ig.media_code_from_pk(pk)
                if not err2 and info:
                    code2, owner2 = info
                    if code2 and not m:
                        sc = code2
                        url = f"https://www.instagram.com/reel/{sc}/"
                    if owner2 and not owner:
                        owner = owner2
        if not owner:
            return False, "⚠️ يجب تحديد صاحب الريل. مثال: @username https://instagram.com/reel/..."
        with self._mem_lock:
            if sc in self._reels:
                if owner_override:
                    self._reels[sc]["owner_ig"] = owner_override
                    mark_dirty()
                    try:
                        self._reconcile_participants_with_reels()
                    except Exception:
                        pass
                    return True, f"✅ تم تحديث مالك الريل {sc} إلى @{owner_override}"
                return True, f"ℹ️ الريل {sc} موجود مسبقاً."
            self._reels[sc] = {
                "shortcode": sc,
                "url": url,
                "owner_ig": owner,
                "added_at": datetime.now(timezone.utc).isoformat(),
            }
        mark_dirty()
        try:
            self._reconcile_participants_with_reels()
        except Exception:
            pass
        return True, f"✅ تم إضافة الريل @{owner} ({sc})"

    def _schedule_resend_corrected_list(self, delay=2.5):
        """جدولة إرسال القائمة المصححة إلى إنستغرام بعد استقرار الريلزات."""
        old = getattr(self, "_resend_list_task", None)
        if old and not old.done():
            try:
                old.cancel()
            except Exception:
                pass

        async def _runner():
            try:
                await asyncio.sleep(delay)
                await self._send_corrected_participants_list()
            except asyncio.CancelledError:
                pass
            except Exception as e:
                try:
                    logger.warning(f"[resend_list] error: {e}")
                except Exception:
                    pass

        try:
            self._resend_list_task = asyncio.create_task(_runner())
        except Exception:
            pass

    async def _send_corrected_participants_list(self):
        """إرسال القائمة المعدلة النهائية إلى مجموعة إنستغرام."""
        if not self.target_thread_id:
            return
        if not self.ensure_active_loaded():
            return
        if self.state not in (
            State.COLLECTING, State.COLLECTED, State.FOLLOWING,
            State.FOLLOWED, State.COLLECTING_REELS,
            State.CHECKING, State.REPORTED,
        ):
            return
        parts = self.snapshot_parts()
        if not parts:
            return
        sig = "|".join(str(p.get("ig_username") or "") for p in parts)
        if getattr(self, "_resend_list_last_sig", "") == sig:
            return
        self._resend_list_last_sig = sig
        lines = [
            f"{i}. @{str(p.get('ig_username') or '').lstrip('@')}"
            for i, p in enumerate(parts, 1)
        ]
        await self._send_chunked_to_thread(
            self.target_thread_id,
            "📋 قائمة الأسماء المشاركين (المعدلة تلقائياً)",
            lines,
            chunk_size=30,
        )
        try:
            logger.info(
                f"[resend_list] sent corrected list ({len(parts)} participants)"
            )
        except Exception:
            pass

    def _reconcile_participants_with_reels(self, silent=False):
        """
        يقارن أسماء المشاركين مع أصحاب الريلز (IG API).
        يطابق حتى لو كان _ أو . محذوفاً (khadidja03 ↔ khadid__ja__03),
        يصحح الاسم، يحفظ في SQLite، ويجدول إرسال القائمة المصححة لإنستغرام.
        """
        def normalize(u):
            if not u:
                return ""
            return str(u).strip().lstrip("@").lower()

        def strip_punc(u):
            if not u:
                return ""
            return str(u).strip().lstrip("@").lower().replace("_", "").replace(".", "")

        def punc_score(u):
            s = str(u or "")
            return s.count("_") + s.count(".")

        def is_safe_owner(name):
            n = (name or "").strip().lstrip("@").lower()
            return bool(n) and n not in ("unknown", "manual", "?", "none")

        fixes = []
        with self._mem_lock:
            owners_by_lower = {}
            for r in self._reels.values():
                o = (r.get("owner_ig") or "").strip().lstrip("@")
                if not is_safe_owner(o):
                    continue
                owners_by_lower[o.lower()] = o

            if not owners_by_lower:
                return 0, []

            unique_owners = list(owners_by_lower.values())

            to_replace = []
            for key, p in list(self._parts.items()):
                current = p.get("ig_username") or ""
                if not current:
                    continue
                if current.lower() in owners_by_lower:
                    continue

                norm_cur = normalize(current)
                candidates = [
                    o for o in unique_owners if normalize(o) == norm_cur
                ]

                # مطابقة بدون _/. (إصلاح الأسماء التي فقدت الشرطات)
                if not candidates:
                    sp_cur = strip_punc(current)
                    if sp_cur:
                        candidates = [
                            o for o in unique_owners
                            if strip_punc(o) == sp_cur
                        ]

                if len(candidates) == 1:
                    matched = candidates[0]
                    if matched.lower() != current.lower():
                        # لا نستبدل اسماً يحتوي _/. باسم بلا _/.
                        if punc_score(matched) >= punc_score(current):
                            to_replace.append((key, current, matched))
                elif len(candidates) > 1:
                    # إذا تعددت، اختر الأكثر شرطات _/.
                    candidates.sort(key=lambda x: punc_score(x), reverse=True)
                    matched = candidates[0]
                    if matched.lower() != current.lower() and punc_score(matched) >= punc_score(current):
                        to_replace.append((key, current, matched))

            for old_key, old_name, new_name in to_replace:
                p = self._parts.pop(old_key, None)
                if not p:
                    continue
                p["ig_username"] = new_name
                new_key = new_name.lower()
                if new_key in self._parts:
                    existing = self._parts[new_key]
                    if p.get("ig_user_id") and not existing.get("ig_user_id"):
                        existing["ig_user_id"] = p["ig_user_id"]
                    fixes.append((old_name, new_name))
                else:
                    self._parts[new_key] = p
                    if p.get("ig_user_id"):
                        self._uid_cache[str(p["ig_user_id"])] = new_name
                    fixes.append((old_name, new_name))

            parts_snapshot = [dict(v) for v in self._parts.values()]

        if fixes:
            mark_dirty()
            # حفظ فوري في جدول participants داخل SQLite
            try:
                conn = sqlite3.connect(DB_PATH, timeout=5.0)
                try:
                    with conn:
                        conn.execute("DELETE FROM participants")
                        conn.executemany(
                            "INSERT OR REPLACE INTO participants"
                            "(ig_username, ig_user_id, joined_at, followed) "
                            "VALUES(?,?,?,?)",
                            [
                                (
                                    p.get("ig_username", ""),
                                    str(p.get("ig_user_id", "") or ""),
                                    p.get("joined_at", "") or "",
                                    int(p.get("followed", 0) or 0),
                                )
                                for p in parts_snapshot
                                if p.get("ig_username")
                            ],
                        )
                finally:
                    conn.close()
            except Exception as e:
                try:
                    logger.warning(f"[reconcile] sqlite save warning: {e}")
                except Exception:
                    pass

            try:
                logger.info(
                    f"[reconcile] fixed {len(fixes)} usernames: {fixes}"
                )
            except Exception:
                pass

            # إرسال القائمة المصححة تلقائياً في إنستغرام
            self._schedule_resend_corrected_list(delay=2.5)

            if not silent:
                try:
                    self.schedule_refresh_panels()
                except Exception:
                    pass

        return len(fixes), fixes


    def build_collect_panel(self):
        parts = self.snapshot_parts()
        collecting = self.state == State.COLLECTING
        prog = self.get_progress_text()
        lines = [
            "📢 لوحة جمع المشاركين",
            "━━━━━━━━━━━━━━━━━━━━━━",
            f"• الحالة: {'🟢 جاري الجمع' if collecting else '⚪ منتهي/جاهز للتحقق'}",
            f"• عدد المشاركين: {len(parts)}",
        ]
        if prog:
            lines.append("")
            lines.append(prog)
        if collecting:
            lines.append("")
            lines.append(
                "⚠️ يجب على المشاركين الرد (Reply) على رسالة البوت في إنستغرام\n"
                "مع كتابة اسم المستخدم بصيغة @username"
            )
        lines.append("")
        lines.append("👥 المشاركون:")
        for p in parts[:60]:
            lines.append(f"• @{p['ig_username']}")
        if len(parts) > 60:
            lines.append(f"… و{len(parts) - 60} آخرون.")
        rows = []
        row = []
        for p in parts[:40]:
            u = p["ig_username"]
            row.append(B(f"👤 @{u}", cb=f"part:rm:{u}", style="danger"))
            if len(row) == 2:
                rows.append(row)
                row = []
        if row:
            rows.append(row)
        if collecting:
            rows.append([
                B("➕ إضافة مشارك", cb="part:add", style="success"),
                B("📥 قائمة كاملة", cb="nav:bulk", style="success"),
            ])
            rows.append([
                B("🛑 إنهاء الجمع", cb="act:finish_verify", style="danger"),
            ])
        else:
            rows.append([
                B("➕ إضافة مشارك", cb="part:add", style="success"),
                B("📥 قائمة كاملة", cb="nav:bulk", style="success"),
            ])
            rows.append([
                B("✅ تأكيد وإرسال القائمة", cb="nav:confirm_list",
                  style="success"),
            ])
            rows.append([
                B("🔵 بدء التحقق (متابعة+ريلز)", cb="act:tm", style="primary"),
            ])
        rows.append([
            B("🎬 الريلز", cb="nav:reels", style="primary"),
            B("📊 الحالة", cb="nav:status", style="primary"),
        ])
        rows.append([
            B("🛑 إنهاء الدورة", cb="act:stop_cycle", style="danger"), B("🔐 استخراج كوكيز", cb="acc:cookies", style="primary"),
        ])
        rows.extend(nav_rows())
        return "\n".join(lines)[:3800], InlineKeyboardMarkup(rows)

    def build_reels_panel(self):
        reels = self.snapshot_reels()
        counts = self.get_counts()
        collecting = self.state == State.COLLECTING_REELS
        prog = self.get_progress_text()
        lines = [
            "📸 لوحة الريلز",
            "━━━━━━━━━━━━━━━━━━━━━━",
            f"• الحالة: {'🟢 جاري استقبال الريلز' if collecting else '⚪ جاهز للفحص'}",
            f"• المشاركون: {counts['participants']} | الريلز: {len(reels)}",
        ]
        if prog:
            lines.append("")
            lines.append(prog)
        if collecting:
            lines.append("")
            lines.append(
                "⚠️ يجب على كل مشارك الرد (Reply) على رسالة البوت\n"
                "مع رابط ريله الخاص."
            )
        lines.append("")
        lines.append("🎬 الريلز المستلمة:")
        rows = []
        for idx, r in enumerate(reels[:60], 1):
            owner = r.get("owner_ig") or "?"
            sc = r.get("shortcode") or "?"
            lines.append(
                f"{idx}. @{owner} — https://www.instagram.com/reel/{sc}/"
            )
        for idx, r in enumerate(reels[:40], 1):
            owner = r.get("owner_ig") or "?"
            sc = r.get("shortcode") or "?"
            short_sc = (sc[:18] + "…") if len(sc) > 18 else sc
            rows.append([
                B(f"🎬 {idx}. @{owner} ({short_sc})",
                  cb=f"reel:rm:{sc}", style="danger")
            ])
        if len(reels) > 40:
            lines.append(f"… و{len(reels) - 40} ريل آخر.")
        rows.append([
            B("➕ إضافة ريل يدوياً", cb="reel:add", style="success"),
            B("📥 قائمة ريلز", cb="reel:bulk", style="success"),
        ])
        rows.append([
            B("⚡ بدء الفحص", cb="act:check_reels", style="success"),
        ])
        _polling_active = bool(self.poll_task and not self.poll_task.done())
        rows.append([
            B(
                "📡 إيقاف استقبال الريلز" if _polling_active else "📡 تشغيل استقبال الريلز",
                cb="act:toggle_reel_poll",
                style="danger" if _polling_active else "success",
            ),
        ])
        rows.append([
            B("⏳ فرصة أخيرة", cb="act:last_chance", style="primary"),
            B("🔁 إعادة الفحص", cb="act:recheck", style="primary"),
        ])
        rows.append([
            B("🔧 تصحيح الأسماء من الريلز",
              cb="act:reconcile_names", style="primary"),
        ])
        rows.append([
            B("👥 المشاركون", cb="nav:parts", style="primary"),
            B("📊 الحالة", cb="nav:status", style="primary"),
        ])
        rows.append([
            B("🛑 إنهاء الدورة", cb="act:stop_cycle", style="danger"), B("🔐 استخراج كوكيز", cb="acc:cookies", style="primary"),
        ])
        rows.extend(nav_rows())
        return "\n".join(lines)[:3800], InlineKeyboardMarkup(rows)

    def _current_panel(self):
        if self.state in (State.COLLECTING_REELS, State.CHECKING, State.REPORTED):
            return self.build_reels_panel()
        return self.build_collect_panel()

    def schedule_refresh_panels(self, seed_chat_id=None):
        if seed_chat_id:
            self._refresh_seed = seed_chat_id
        if self._refresh_pending:
            return
        self._refresh_pending = True
        try:
            asyncio.create_task(self._debounced_refresh())
        except Exception:
            self._refresh_pending = False

    async def _debounced_refresh(self):
        try:
            await asyncio.sleep(0.35)
            seed = self._refresh_seed
            self._refresh_seed = None
            self._refresh_pending = False
            await self.refresh_panels(seed_chat_id=seed)
        except Exception:
            self._refresh_pending = False

    async def refresh_panels(self, seed_chat_id=None):
        if _app is None:
            return
        chats = set(self._panels.keys()) | set(_panels_local.keys())
        if seed_chat_id:
            chats.add(seed_chat_id)
        if not chats:
            return
        for chat_id in list(chats):
            try:
                stack = _nav_stack.get(chat_id) or ["main"]
                current = stack[-1]
                if current in ("parts", "reels"):
                    await render_screen(chat_id, current, push=False)
            except Exception:
                pass

    def list_targets(self):
        with _STATE_LOCK:
            items = [dict(v) for v in _TARGETS_CACHE.values()]
        items.sort(key=lambda x: x.get("added_at") or "", reverse=True)
        return items

    def get_threads_cached(self, force=False, amount=100):
        now = time.time()
        if (
            not force
            and self._threads_cache is not None
            and (now - self._threads_cache_ts) < THREADS_CACHE_TTL
        ):
            return self._threads_cache, None
        threads, err = self.ig.list_threads(amount=amount)
        if not err and threads is not None:
            self._threads_cache = threads
            self._threads_cache_ts = now
            with _STATE_LOCK:
                for t in threads:
                    tid = str(t.get("id") or "")
                    if not tid:
                        continue
                    old = _TARGETS_CACHE.get(tid) or {}
                    _TARGETS_CACHE[tid] = {
                        "thread_id": tid,
                        "title": t.get("title") or "",
                        "added_at": old.get("added_at")
                        or datetime.now(timezone.utc).isoformat(),
                    }
            mark_dirty()
        return threads, err

    def save_target(self, thread_id, title):
        tid = str(thread_id)
        with _STATE_LOCK:
            old = _TARGETS_CACHE.get(tid) or {}
            _TARGETS_CACHE[tid] = {
                "thread_id": tid,
                "title": title or "",
                "added_at": old.get("added_at")
                or datetime.now(timezone.utc).isoformat(),
            }
        self.target_thread_id = tid
        self.target_thread_title = title or f"thread-{tid}"
        kv_set("target_thread_id", self.target_thread_id)
        kv_set("target_thread_title", self.target_thread_title)
        self.set_state(State.TARGET_SET)
        mark_dirty()

    def set_target_by_id(self, thread_id, title=None):
        if not self.ensure_active_loaded():
            return False, "لم تسجّل الدخول."
        tid = str(thread_id)
        if not title:
            if self._threads_cache:
                for t in self._threads_cache:
                    if str(t.get("id")) == tid:
                        title = t.get("title")
                        break
            if not title:
                with _STATE_LOCK:
                    r = _TARGETS_CACHE.get(tid)
                    if r:
                        title = r.get("title")
                if not title:
                    title = f"thread-{tid}"
        self.save_target(tid, title)
        return True, f"✅ تم تحديد المجموعة: {title}"

    def _push_history(self, prev_state):
        raw = kv_get("state_history", "[]")
        try:
            hist = json.loads(raw)
        except Exception:
            hist = []
        hist.append(prev_state)
        hist = hist[-20:]
        kv_set("state_history", json.dumps(hist))

    def set_state(self, s, record=True):
        if record and s != self.state:
            self._push_history(self.state)
        if s != self.state:
            self.state = s
            kv_set("state", s)

    async def go_back(self):
        raw = kv_get("state_history", "[]")
        try:
            hist = json.loads(raw)
        except Exception:
            hist = []
        if not hist:
            return False, "لا يوجد خطوة سابقة."
        prev = hist.pop()
        kv_set("state_history", json.dumps(hist))
        self.state = prev
        kv_set("state", prev)
        if prev == State.COLLECTING:
            self._start_poll()
        elif prev not in (State.COLLECTING, State.COLLECTING_REELS):
            self._stop_poll()
        self.schedule_refresh_panels()
        return True, f"⬅️ تم الرجوع إلى: {prev}"

    def stop_cycle(self):
        self._cycle_cancel.set()
        self._stop_poll()
        if self._run_task and not self._run_task.done():
            try:
                self._run_task.cancel()
            except Exception:
                pass
        with self._mem_lock:
            self._parts.clear()
            self._reels.clear()
        kv_set("state_history", "[]")
        self._seen_ids.clear()
        self._prompt_msg_id = None
        self._reel_prompt_msg_id = None
        with _STATE_LOCK:
            for k in list(_KV_CACHE.keys()):
                if k.startswith("seen_") or k.startswith("activity_"):
                    _KV_CACHE.pop(k, None)
        self._prog_title = ""
        self._prog_cur = 0
        self._prog_total = 0
        if self.ensure_active_loaded():
            self.set_state(State.LOGGED_IN, record=False)
        else:
            self.set_state(State.IDLE, record=False)
        mark_dirty()
        return True, "🛑 تم إنهاء الدورة."

    def reset(self):
        return self.stop_cycle()

    def load_session_if_exists(self):
        if self.ensure_active_loaded():
            kv_set("ig_username", self.ig.me_username or "")
            if self.state == State.IDLE:
                self.set_state(State.LOGGED_IN, record=False)
            return True
        return False

    def logout(self):
        self._stop_poll()
        self.ig.logout()
        kv_set("ig_username", "")
        if self.state in (State.LOGGED_IN, State.TARGET_SET):
            self.set_state(State.IDLE)
        return True, "تم تسجيل الخروج."

    def _load_seen(self):
        raw = kv_get(f"seen_{self.target_thread_id}", "[]")
        try:
            self._seen_ids = set(json.loads(raw))
        except Exception:
            self._seen_ids = set()

    def _save_seen(self):
        lst = list(self._seen_ids)[-3000:]
        self._seen_ids = set(lst)
        kv_set(f"seen_{self.target_thread_id}", json.dumps(lst))

    async def send_manual_message(self, thread_id, text):
        if not self.ensure_active_loaded():
            return False, "⚠️ لم تسجل الدخول."
        if not thread_id:
            return False, "لم يتم تحديد مجموعة."
        ok, err = await retry_async(
            self.ig.send_to_thread, str(thread_id), text, label="manual_send"
        )
        if ok:
            return True, "✅ تم إرسال الرسالة."
        return False, f"❌ فشل الإرسال: {err}"

    async def start_collection(self, chat_id=None):
        if not self.ensure_active_loaded():
            return False, "لم تسجّل الدخول."
        if not self.target_thread_id:
            return False, "لم تحدد مجموعة."
        if self.state == State.COLLECTING:
            requester_vip = bool(is_vip(chat_id)) if chat_id else False
            owner_vip = (
                bool(is_vip(self._cycle_owner_tg))
                if self._cycle_owner_tg else False
            )
            if owner_vip and not requester_vip:
                return False, (
                    "🔒 البوت مشغول بمستخدم VIP حالياً.\n"
                    "حاول مرة أخرى بعد قليل."
                )
            if requester_vip and not owner_vip:
                self._cycle_cancel.set()
                self._stop_poll()
                try:
                    if self._run_task and not self._run_task.done():
                        self._run_task.cancel()
                except Exception:
                    pass
                self.set_state(State.IDLE, record=False)
            else:
                return False, "⚠️ الجمع نشط بالفعل."
        self._cycle_cancel.clear()
        prev_state = self.state
        with self._mem_lock:
            self._parts.clear()
            self._reels.clear()
        mark_dirty()
        self.set_state(State.COLLECTING)
        if chat_id:
            self._set_cycle_owner(chat_id, "")

        prompt = (
            "📢 Pod — الجولة الأولى\n\n"
            "✍️ اكتب اسم المستخدم الخاص بك كـ *رد (Reply)* على هذه الرسالة:\n"
            "مثال: @username\n"
            "⚠️ يجب الرد على هذه الرسالة بالتحديد (Reply).\n"
            "⏳ الجمع مستمر حتى يُغلق المشرف."
        )
        self._prompt_msg_id = None
        pid, err = await self._send_and_get_id(
            self.target_thread_id, prompt, mark_as="prompt"
        )
        if pid is None and err:
            self.set_state(prev_state, record=False)
            return False, f"فشل إرسال الرسالة: {err}"

        msgs, ferr = await retry_async(
            self.ig.get_thread_messages, self.target_thread_id,
            POLL_FETCH_AMOUNT, label="fetch_initial",
        )
        if not ferr and msgs:
            self._seen_ids = set()
            for m in msgs:
                mid = str(getattr(m, "id", None) or "")
                if mid:
                    self._seen_ids.add(mid)
            if self._prompt_msg_id:
                self._seen_ids.add(self._prompt_msg_id)
            self._save_seen()

        kv_set(f"activity_{self.target_thread_id}", int(time.time()))
        self._start_poll()
        self.schedule_refresh_panels(seed_chat_id=chat_id)
        return True, "✅ تم بدء الجمع."

    async def end_collection(self):
        if self.state != State.COLLECTING:
            return False, "لا يوجد جمع نشط."
        self._stop_poll()
        self.set_state(State.COLLECTED)
        self.schedule_refresh_panels()
        return True, "✅ انتهى الجمع. راجع القائمة ثم «تأكيد وإرسال»."

    async def send_names_to_ig(self):
        parts = self.snapshot_parts()
        if not parts:
            return False, "القائمة فارغة."
        lines = [f"{i}. @{p['ig_username'].lstrip('@')}"
                 for i, p in enumerate(parts, 1)]
        await self._send_chunked_to_thread(
            self.target_thread_id,
            "📋 قائمة الأسماء المشاركين",
            lines, chunk_size=30,
        )
        self.schedule_refresh_panels()
        return True, f"✅ أُرسلت {len(parts)} اسم على دفعات (30/رسالة)."

    async def confirm_and_stage2(self, chat_id=None):
        if not self.ensure_active_loaded():
            return False, "لم تسجّل الدخول."
        if self.state != State.COLLECTED:
            return False, "الحالة لا تسمح بالتأكيد."
        parts = self.snapshot_parts()
        if not parts:
            return False, "القائمة فارغة."
        ok, msg = await self.send_names_to_ig()
        if not ok:
            return False, msg
        return await self.follow_all(chat_id=chat_id)

    async def follow_all(self, chat_id=None):
        if not self.ensure_active_loaded():
            return False, "لم تسجّل الدخول."
        if self.state not in (State.COLLECTED, State.FOLLOWING, State.FOLLOWED):
            return False, f"الحالة لا تسمح: {self.state}"
        self._cycle_cancel.clear()
        self.set_state(State.FOLLOWING)
        parts = self.snapshot_parts()
        # تم نزع المتابعة (follow_user) لتجنب حظر الحسابات
        await self._send_reel_request()
        await asyncio.sleep(0.2)
        self.set_state(State.COLLECTING_REELS)
        self._start_poll()
        self.schedule_refresh_panels(seed_chat_id=chat_id)
        return True, "✅ تم تخطي المتابعة. الآن أرسل الريلز في المجموعة."

    async def _send_reel_request(self):
        msg = (
            "📸 الآن أرسلوا روابط ريلاتكم في المجموعة."
        )
        self._reel_prompt_msg_id = None
        await self._send_and_get_id(
            self.target_thread_id, msg, mark_as="reel_prompt"
        )

    async def check_all(self, chat_id=None, silent_to_owner=False):
        if not self.ensure_active_loaded():
            return False, "لم تسجّل الدخول."
        if self.state not in (
            State.COLLECTING_REELS, State.FOLLOWED,
            State.COLLECTED, State.REPORTED,
        ):
            return False, f"الحالة لا تسمح بالفحص: {self.state}"
        self._cycle_cancel.clear()
        self._stop_poll()
        self.set_state(State.CHECKING)

        parts = self.snapshot_parts()
        reels = self.snapshot_reels()
        if not reels:
            self.set_state(State.REPORTED)
            return False, "لا توجد ريلز للفحص."
        if not parts:
            self.set_state(State.REPORTED)
            return False, "لا يوجد مشاركون."

        total_reels = len(reels)
        await self.start_progress(chat_id, "⚡ بدء فحص الريلز (تعليقات + إعجابات)...")
        sem = asyncio.Semaphore(max(1, CHECK_CONCURRENCY))
        results = [None] * total_reels
        done_count = 0
        lock = asyncio.Lock()

        async def worker(idx, r):
            nonlocal done_count
            if self._cycle_cancel.is_set():
                return
            sc = r.get("shortcode") or "?"
            with self._mem_lock:
                cur_r = self._reels.get(sc)
                owner = (cur_r.get("owner_ig") if cur_r else r.get("owner_ig")) or "?"
            async with sem:
                if self._cycle_cancel.is_set():
                    return
                await asyncio.sleep(1.0)

                pk, err = None, None
                with self._mem_lock:
                    cur_r2 = self._reels.get(sc)
                    if cur_r2 and cur_r2.get("pk"):
                        pk = cur_r2["pk"]

                if not pk:
                    pk, err = await retry_async(
                        self.ig.media_pk_from_url, r["url"],
                        label=f"pk_{sc}", timeout=None, retries=10
                    )
                    if pk and not err:
                        try:
                            with self._mem_lock:
                                if sc in self._reels:
                                    self._reels[sc]["pk"] = str(pk)
                        except Exception:
                            pass

                if err or not pk:
                    async with lock:
                        results[idx] = (owner, sc, set(), set(),
                                        f"خطأ تحميل: {err}", True,
                                        "لم يتم تحميل الريل")
                        done_count += 1
                        await self.update_progress(
                            f"⚡ فحص الريلز: @{owner} ({sc})",
                            done_count, total_reels,
                        )
                    return

                if not owner or str(owner).lower() in ("unknown", "manual", "?"):
                    info_o, ierr_o = await retry_async(
                        self.ig.media_code_from_pk, pk,
                        label=f"owner_{sc}", timeout=None
                    )
                    if not ierr_o and info_o:
                        _c_o, owner_o = info_o
                        if owner_o:
                            owner = owner_o
                            with self._mem_lock:
                                if sc in self._reels:
                                    self._reels[sc]["owner_ig"] = owner
                            mark_dirty()

                comments, cerr = await retry_async(
                    self.ig.get_comments, pk,
                    label=f"comments_{sc}", timeout=None, retries=10
                )
                commenters = set()
                comments_err_msg = None
                if cerr or comments is None:
                    comments_err_msg = f"خطأ تعليقات: {cerr}"
                else:
                    for c in comments:
                        try:
                            uname = None
                            if isinstance(c, dict):
                                u = c.get("user")
                                if isinstance(u, dict):
                                    uname = u.get("username")
                                elif u is not None:
                                    uname = getattr(u, "username", None)
                            else:
                                u = getattr(c, "user", None)
                                if u is not None:
                                    uname = getattr(u, "username", None)
                            if uname:
                                commenters.add(str(uname).strip().lstrip("@").lower())
                        except Exception:
                            pass

                likers_raw, lerr = await retry_async(
                    self.ig.get_likers, pk,
                    label=f"likers_{sc}", timeout=None, retries=8
                )
                liker_set = set()
                likes_failed = False
                likes_err_msg = None
                if lerr or likers_raw is None:
                    likes_failed = True
                    likes_err_msg = lerr or "فشل جلب الإعجابات"
                else:
                    for lk in likers_raw:
                        try:
                            uname = getattr(lk, "username", None)
                            if uname:
                                liker_set.add(str(uname).strip().lstrip("@").lower())
                        except Exception:
                            pass

                try:
                    logger.info(
                        f"[check] @{owner} ({sc}): comments={len(commenters)}, "
                        f"likers={len(liker_set)} (likes_failed={likes_failed})"
                    )
                except Exception:
                    pass

                async with lock:
                    results[idx] = (
                        owner, sc, commenters, liker_set,
                        comments_err_msg, likes_failed, likes_err_msg
                    )
                    done_count += 1
                    await self.update_progress(
                        f"⚡ فحص الريلز: @{owner} ({sc})",
                        done_count, total_reels,
                    )

        await asyncio.gather(*[worker(i, r) for i, r in enumerate(reels)])
        if self._cycle_cancel.is_set():
            await self.finish_progress()
            return False, "🛑 تم إلغاء الفحص."

        try:
            n_fix, _fx = self._reconcile_participants_with_reels(silent=True)
            if n_fix > 0:
                try:
                    logger.info(f"[check_all] post-reconcile: {n_fix} fixes")
                except Exception:
                    pass
                parts = self.snapshot_parts()
        except Exception:
            pass

        try:
            kv_set("last_check_results", json.dumps([
                [it[0], it[1], list(it[2]), list(it[3]), it[4], it[5], it[6]]
                if it else None
                for it in results
            ]))
        except Exception:
            pass

        checked_comments = sum(1 for it in results if it and not it[4])
        checked_likes = sum(1 for it in results if it and not it[5])

        per_comments = {
            p["ig_username"]: {"total": 0, "passed": 0}
            for p in parts
        }
        per_likes = {
            p["ig_username"]: {"total": 0, "passed": 0}
            for p in parts
        }
        failed_likes_reels = []

        for item in results:
            if not item:
                continue
            owner, sc, commenters, likers, err_c, likes_failed, err_l = item
            owner_norm = str(owner or "").strip().lstrip("@").lower()
            owner_valid = owner_norm and owner_norm not in (
                "unknown", "manual", "?", "none", ""
            )

            if not err_c:
                for p in parts:
                    u = p["ig_username"]
                    u_norm = str(u or "").strip().lstrip("@").lower()
                    if owner_valid and u_norm == owner_norm:
                        continue
                    per_comments[u]["total"] += 1
                    if u_norm in commenters:
                        per_comments[u]["passed"] += 1

            if likes_failed:
                failed_likes_reels.append((owner, sc))
            else:
                for p in parts:
                    u = p["ig_username"]
                    u_norm = str(u or "").strip().lstrip("@").lower()
                    if owner_valid and u_norm == owner_norm:
                        continue
                    per_likes[u]["total"] += 1
                    if u_norm in likers:
                        per_likes[u]["passed"] += 1

        passed_c, failed_c = [], []
        for u, st in per_comments.items():
            if st["total"] == 0:
                continue
            (passed_c if st["passed"] == st["total"] else failed_c).append((u, st))
        passed_c.sort(key=lambda x: x[0].lower())
        failed_c.sort(key=lambda x: x[0].lower())

        passed_l, failed_l = [], []
        for u, st in per_likes.items():
            if st["total"] == 0:
                continue
            (passed_l if st["passed"] == st["total"] else failed_l).append((u, st))
        passed_l.sort(key=lambda x: x[0].lower())
        failed_l.sort(key=lambda x: x[0].lower())

        lines_comments = []
        for i, (u, st) in enumerate(passed_c, 1):
            lines_comments.append(f"{i}. @{u} ✅")
        for j, (u, st) in enumerate(failed_c, len(passed_c) + 1):
            missed = st["total"] - st["passed"]
            lines_comments.append(f"{j}. @{u} ❌-{missed}")

        lines_likes = []
        for i, (u, st) in enumerate(passed_l, 1):
            lines_likes.append(f"{i}. @{u} ✅")
        for j, (u, st) in enumerate(failed_l, len(passed_l) + 1):
            missed = st["total"] - st["passed"]
            lines_likes.append(f"{j}. @{u} ❌-{missed}")

        lines_failed_likes = []
        for owner, sc in failed_likes_reels:
            lines_failed_likes.append(
                f"• @{owner} — https://www.instagram.com/reel/{sc}/ "
                f"(فشل ريلز هاذا)"
            )

        header = (
            f"📊 تقرير فحص الـ Pod\n"
            f"━━━━━━━━━━━━━━━━━━━━━━\n"
            f"👥 عدد المشاركين: {len(parts)}\n"
            f"🎬 عدد الريلزات: {total_reels}\n"
            f"✅ عدد الريلزات المفحوصة (تعليقات): {checked_comments}\n"
            f"👍 عدد الريلزات المفحوصة (إعجابات): {checked_likes}\n"
        )
        # ═══ 🖊 قائمة المطبقين في التعليقات (منفصلة) ═══
        comments_header = (
            header
            + "\n━━━ 🖊 قائمة المطبقين في التعليقات ━━━"
        )
        comments_items = lines_comments if lines_comments else ["(لا يوجد)"]

        # ═══ 👍 قائمة المطبقين في الإعجابات (منفصلة) ═══
        likes_header = (
            header
            + "\n━━━ 👍 قائمة المطبقين في الإعجابات ━━━"
        )
        likes_items = lines_likes if lines_likes else ["(لا يوجد)"]
        likes_note = (
            "📝 ملاحظة: المستخدم يمكن لا يضع في الريلز الخاص به "
            "يعتبر مقبولا ايضا"
        )

        await self._send_chunked_to_thread(
            self.target_thread_id,
            comments_header,
            comments_items,
            chunk_size=30,
        )
        await self._send_chunked_to_thread(
            self.target_thread_id,
            likes_header,
            likes_items,
            chunk_size=30,
            footer=likes_note,
        )
        if lines_failed_likes:
            await self._send_chunked_to_thread(
                self.target_thread_id,
                "━━━ ⚠️ ريلزات فشل جلب الإعجابات ━━━",
                lines_failed_likes,
                chunk_size=30,
            )

        _report_full = (
            comments_header + "\n" + "\n".join(comments_items)
            + "\n\n" + likes_header + "\n" + "\n".join(likes_items)
            + "\n\n" + likes_note
        )
        kv_set("last_report", _report_full[:4000])
        self.set_state(State.REPORTED)
        self.schedule_refresh_panels()

        owner_tg = self._cycle_owner_tg or chat_id
        if owner_tg:
            kv_set(f"last_report_{owner_tg}", report_text)
            try:
                for ch in chunks:
                    await send_long_tg_message(owner_tg, ch[:4000])
                    await asyncio.sleep(0.5)
            except Exception as e:
                logger.warning(f"send report tg failed: {e}")
            try:
                set_flash(owner_tg, "✅ اكتمل الفحص.")
            except Exception:
                pass
        kv_set("last_report", report_text)

        if self.target_thread_id:
            try:
                def _split_for_ig(txt, limit=900):
                    parts_out, cur = [], ""
                    for ln in txt.split("\n"):
                        if len(cur) + len(ln) + 1 > limit:
                            if cur:
                                parts_out.append(cur)
                            cur = ln
                        else:
                            cur = (cur + "\n" + ln) if cur else ln
                    if cur:
                        parts_out.append(cur)
                    return parts_out

                for ch in chunks:
                    for part_msg in _split_for_ig(ch, 900):
                        await retry_async(
                            self.ig.send_to_thread, str(self.target_thread_id),
                            part_msg, label="report_ig", timeout=None
                        )
                        await asyncio.sleep(1.0)
            except Exception as e:
                logger.warning(f"send report ig failed: {e}")

        return True, report_text


    async def send_last_chance(self):
        parts = self.snapshot_parts()
        raw = kv_get("last_check_results", "")
        if not raw:
            return False, "لا توجد نتائج فحص سابقة."
        try:
            results = json.loads(raw)
        except Exception:
            return False, "تعذّر قراءة النتائج."
        failed = {}
        for item in results:
            if not item:
                continue
            if len(item) >= 7:
                owner, sc, commenters, _likers, err_c, _lf, _el = item
                if err_c:
                    continue
            else:
                owner, sc, commenters, _lk, err_c = item
                if err_c:
                    continue
            commenters_low = {c.lower() for c in commenters}
            for p in parts:
                u = p["ig_username"]
                if u.lower() == owner.lower():
                    continue
                if u.lower() not in commenters_low:
                    failed.setdefault(u, []).append((owner, sc))
        if not failed:
            return True, "لا يوجد راسبون."
        lines = []
        for u in sorted(failed.keys(), key=str.lower):
            reels_list = failed[u]
            lines.append(f"@{u} ❌ (-{len(reels_list)})")
        await self._send_chunked_to_thread(
            self.target_thread_id,
            "⏳ آخر فرصة للتعليق قبل إغلاق الدورة — الرجاء الرد على هذه الرسالة بعد التعليق",
            lines, chunk_size=30,
        )
        return True, "✅ أُرسلت الفرصة الأخيرة."

    def _start_poll(self):
        self._stopping = False
        if self.poll_task and not self.poll_task.done():
            self.poll_task.cancel()
        self.poll_task = asyncio.create_task(self._poll_loop())

    def _stop_poll(self):
        self._stopping = True
        if self.poll_task and not self.poll_task.done():
            self.poll_task.cancel()

    async def _resolve_username(self, user_id):
        uid = str(user_id)
        if uid in self._uid_cache:
            return self._uid_cache[uid]
        with self._mem_lock:
            for p in self._parts.values():
                if str(p.get("ig_user_id")) == uid and p.get("ig_username"):
                    self._uid_cache[uid] = p["ig_username"]
                    return p["ig_username"]
        uname, _ = await retry_async(
            self.ig.username_from_user_id, user_id, label="uid_to_name"
        )
        if uname:
            self._uid_cache[uid] = uname
        return uname

    async def _poll_loop(self):
        self._load_seen()
        try:
            while not self._stopping:
                if self._cycle_cancel.is_set():
                    break
                if self.state not in (State.COLLECTING, State.COLLECTING_REELS):
                    break
                msgs, err = await retry_async(
                    self.ig.get_thread_messages, self.target_thread_id,
                    POLL_FETCH_AMOUNT, label="poll",
                )
                if err:
                    await asyncio.sleep(POLL_INTERVAL * 2)
                    continue
                before = self.get_counts()
                changed_seen = False
                for m in reversed(msgs or []):
                    mid = str(getattr(m, "id", None) or "")
                    if not mid or mid in self._seen_ids:
                        continue
                    self._seen_ids.add(mid)
                    changed_seen = True
                    await self._handle_message(m)
                if changed_seen:
                    self._save_seen()
                after = self.get_counts()
                dp = after["participants"] - before["participants"]
                dr = after["reels"] - before["reels"]
                if dp > 0 or dr > 0:
                    kv_set(
                        f"activity_{self.target_thread_id}", int(time.time())
                    )
                    self.schedule_refresh_panels()
                if (COLLECTION_INACTIVITY_MINUTES > 0
                        and self.state == State.COLLECTING):
                    last_act = int(
                        kv_get(f"activity_{self.target_thread_id}", "0") or 0
                    )
                    if (last_act and time.time() - last_act
                            >= COLLECTION_INACTIVITY_MINUTES * 60):
                        await self.end_collection()
                        break
                await asyncio.sleep(POLL_INTERVAL)
        except asyncio.CancelledError:
            pass
        except Exception as e:
            print(f"[poll] fatal: {e}")

    async def _handle_message(self, m):
        me = (self.ig.me_username or "").lower()
        if _msg_is_from_bot(m, me):
            return
        user_id = getattr(m, "user_id", None)
        if not user_id:
            try:
                d = _to_dict(m)
                if isinstance(d, dict):
                    user_id = d.get("user_id")
            except Exception:
                pass
        if not user_id:
            return
        reply_to = _get_reply_to_id(m)
        username = None
        try:
            uobj = getattr(m, "user", None)
            if uobj is not None:
                username = getattr(uobj, "username", None)
        except Exception:
            username = None
        if not username:
            username = await self._resolve_username(user_id)
        if not username:
            return
        if username.lower() == me:
            return

        codes, pks, texts = _extract_reels_from_message(m)
        if not codes and pks:
            for pk in pks:
                info, err = await retry_async(
                    self.ig.media_code_from_pk, pk, label="pk_to_code"
                )
                if not err and info:
                    code2, _owner2 = info
                    if code2:
                        codes.append(code2)

        key = username.lower()
        with self._mem_lock:
            is_participant = key in self._parts
            if not is_participant:
                _sp = re.sub(r"[._]", "", key.lstrip("@"))
                for _pk, _pv in self._parts.items():
                    if re.sub(r"[._]", "", str(_pv.get("ig_username") or "").lower()) == _sp:
                        is_participant = True
                        break

        if self.state == State.COLLECTING:
            is_reply_to_prompt = bool(
                reply_to and self._prompt_msg_id
                and reply_to == self._prompt_msg_id
            )
            prompt_known = bool(self._prompt_msg_id)

            extracted = None
            for t in texts:
                extracted = _extract_username_preserved(t)
                if extracted:
                    break

            # 🛡️ underscore-patch: احترام _ إذا أرسله المستخدم
            if (extracted and username
                    and '_' in extracted
                    and '_' not in username
                    and extracted.replace('_', '').lower() == username.lower()):
                try:
                    logger.warning(
                        f"[underscore-patch] API='{username}' "
                        f"text='{extracted}' → using TEXT"
                    )
                except Exception:
                    pass
                source_uname = extracted
            else:
                # ✅ أولوية لاسم IG API (المصدر الموثوق)
                source_uname = username or extracted

            if is_reply_to_prompt or not prompt_known:
                if source_uname:
                    if (extracted and username
                            and extracted.lower() != username.lower()):
                        logger.info(
                            f"[username] text='{extracted}' "
                            f"IG='{username}' — using IG API"
                        )
                    self.add_participant_manual(source_uname, user_id)
                return

            if source_uname:
                if (extracted and username
                        and extracted.lower() != username.lower()):
                    logger.info(
                        f"[username] non-reply text='{extracted}' "
                        f"IG='{username}' — using IG API"
                    )
                self.add_participant_manual(source_uname, user_id)
            return

        if codes and is_participant:
            for sc in codes:
                url = f"https://www.instagram.com/reel/{sc}/"
                with self._mem_lock:
                    if sc in self._reels:
                        continue
                    self._reels[sc] = {
                        "shortcode": sc,
                        "url": url,
                        "owner_ig": username,
                        "added_at": datetime.now(timezone.utc).isoformat(),
                    }
            mark_dirty()
            try:
                self._reconcile_participants_with_reels()
            except Exception:
                pass


# ═══════════════════════════════════════════════════════════════
#  Telegram UI Helpers
# ═══════════════════════════════════════════════════════════════

logging.basicConfig(
    format="%(asctime)s | %(levelname)s | %(message)s",
    level=logging.INFO,
)
logger = logging.getLogger("podbot")

_app = None
pod = None

# ═══════════════════════════════════════════════════════════════
#  📥 Bulk Reels Router (group=-1)
# ═══════════════════════════════════════════════════════════════

def _extract_all_reel_shortcodes(text):
    out = []
    seen = set()
    line_owners = {}
    raw = text or ""
    for line in raw.splitlines():
        om = re.search(r'@([A-Za-z0-9._]{1,30})', line)
        owner_hint = om.group(1) if om else ""
        for m in REEL_URL_RE.finditer(line):
            sc = m.group(1)
            if sc:
                if owner_hint and sc not in line_owners:
                    line_owners[sc] = owner_hint
                if sc not in seen:
                    seen.add(sc)
                    out.append(sc)
        for m in RELATIVE_REEL_RE.finditer(line):
            sc = m.group(1)
            if sc:
                if owner_hint and sc not in line_owners:
                    line_owners[sc] = owner_hint
                if sc not in seen:
                    seen.add(sc)
                    out.append(sc)
    if not out:
        for m in REEL_URL_RE.finditer(raw):
            sc = m.group(1)
            if sc and sc not in seen:
                seen.add(sc)
                out.append(sc)
        for m in RELATIVE_REEL_RE.finditer(raw):
            sc = m.group(1)
            if sc and sc not in seen:
                seen.add(sc)
                out.append(sc)
    if not out:
        for m in re.finditer(
            r'(?:instagram\.com|instagr\.am)/(?:reel|reels|p|tv)/([A-Za-z0-9_-]{5,30})',
            raw, re.IGNORECASE
        ):
            sc = m.group(1)
            if sc and sc not in seen:
                seen.add(sc)
                out.append(sc)
    return out, line_owners


async def _resolve_owners_bg(chat_id, codes):
    try:
        if pod is None or not pod.ensure_active_loaded():
            return
        sem = asyncio.Semaphore(1)
        async def one(sc):
            async with sem:
                await asyncio.sleep(1.0)
                try:
                    url = f"https://www.instagram.com/reel/{sc}/"
                    pk, err = await asyncio.to_thread(pod.ig.media_pk_from_url, url)
                    if err or not pk:
                        return
                    try:
                        with pod._mem_lock:
                            if sc in pod._reels:
                                pod._reels[sc]["pk"] = str(pk)
                    except Exception:
                        pass
                    info, err2 = await asyncio.to_thread(pod.ig.media_code_from_pk, pk)
                    if err2 or not info:
                        return
                    _c, owner2 = info
                    if owner2:
                        with pod._mem_lock:
                            if sc in pod._reels:
                                pod._reels[sc]["owner_ig"] = owner2
                        mark_dirty()
                        try:
                            pod.schedule_refresh_panels(seed_chat_id=chat_id)
                        except Exception:
                            pass
                        try:
                            pod._reconcile_participants_with_reels()
                        except Exception:
                            pass
                except Exception:
                    pass
        await asyncio.gather(*[one(sc) for sc in codes])
    except Exception:
        pass



async def _handle_bulk_reels(update, context):
    chat_id = update.effective_chat.id
    msg = update.message if update else None
    text = (msg.text if msg else "") or ""
    try:
        if msg:
            await msg.delete()
    except Exception:
        pass
    if pod is None:
        set_flash(chat_id, "❌ البوت غير جاهز.")
        await render_screen(chat_id, "reels", push=False)
        return

    codes, line_owners = _extract_all_reel_shortcodes(text)
    if not codes:
        _pending.pop(chat_id, None)
        set_flash(chat_id, "❌ لم أجد أي رابط إنستغرام.")
        await render_screen(chat_id, "reels", push=False)
        return

    _pending.pop(chat_id, None)
    _nav_stack[chat_id] = ["main", "reels"]

    added_now = 0
    new_shortcodes = []
    for sc in codes:
        canonical = f"https://www.instagram.com/reel/{sc}/"
        owner_hint = line_owners.get(sc) or "unknown"
        with pod._mem_lock:
            if sc in pod._reels:
                cur_owner = (pod._reels[sc].get("owner_ig") or "").strip()
                if owner_hint != "unknown" and cur_owner in ("", "unknown", "manual"):
                    pod._reels[sc]["owner_ig"] = owner_hint
                continue
            pod._reels[sc] = {
                "shortcode": sc,
                "url": canonical,
                "owner_ig": owner_hint,
                "added_at": datetime.now(timezone.utc).isoformat(),
            }
            new_shortcodes.append(sc)
            added_now += 1
    mark_dirty()

    set_flash(chat_id, f"✅ أُضيف {added_now}/{len(codes)} ريل")
    await render_screen(chat_id, "reels", push=False)

    if new_shortcodes:
        try:
            asyncio.create_task(_resolve_owners_bg(chat_id, new_shortcodes))
        except Exception:
            pass


async def _pre_text_router(update, context):
    try:
        cid = update.effective_chat.id
        uid = update.effective_user.id if update.effective_user else None
        msg = update.message if update else None
        txt = (msg.text if msg else "") or ""
    except Exception:
        return
    if not cid or not txt:
        return

    pend = _pending.get(cid) or {}
    mode = pend.get("mode") if isinstance(pend, dict) else None
    has_link = bool(REEL_URL_RE.search(txt) or RELATIVE_REEL_RE.search(txt))

    if mode in ("reels_bulk", "add_reel") or has_link:
        await _handle_bulk_reels(update, context)
        raise ApplicationHandlerStop

    if uid:
        t = txt.strip()
        code_re = re.compile(r'^POD[-\s_]?[A-Z0-9][A-Z0-9_-]{6,30}$', re.IGNORECASE)
        is_pend = uid in pending_license
        looks = bool(code_re.match(t))
        if is_pend or looks:
            try:
                pending_license.discard(uid)
            except Exception:
                pass
            u = update.effective_user
            ok, m = redeem_license(uid, t, u.username or "", u.first_name or "")
            try:
                if msg:
                    await msg.delete()
            except Exception:
                pass
            set_flash(cid, ("✅ " if ok else "❌ ") + m)
            await render_screen(cid, "main", push=False)
            raise ApplicationHandlerStop


async def _pre_cb_router(update, context):
    try:
        cq = update.callback_query
        data = cq.data if cq and cq.data else ""
        cid = cq.message.chat_id if cq and cq.message else None
    except Exception:
        return
    if not data or not cid:
        return

    if data == "reel:bulk":
        _pending[cid] = {"mode": "reels_bulk"}
        try:
            await cq.answer()
        except Exception:
            pass
        await render_screen(cid, "prompt_reels_bulk")
        raise ApplicationHandlerStop

    if data == "reel:add":
        _pending[cid] = {"mode": "add_reel"}
        try:
            await cq.answer()
        except Exception:
            pass
        await render_screen(cid, "prompt_reel")
        raise ApplicationHandlerStop

    if data.startswith("reel:rm:yes:"):
        sc = data[len("reel:rm:yes:"):]
        try:
            await cq.answer()
        except Exception:
            pass
        ok, m = pod.remove_reel(sc)
        set_flash(cid, ("✅ " if ok else "❌ ") + m)
        await render_screen(cid, "reels", push=False)
        raise ApplicationHandlerStop

    if data == "act:reconcile_names":
        try:
            await cq.answer()
        except Exception:
            pass
        if pod is None:
            set_flash(cid, "❌ البوت غير جاهز.")
            await render_screen(cid, "reels", push=False)
            raise ApplicationHandlerStop
        try:
            n, fixes = pod._reconcile_participants_with_reels(silent=True)
            if n > 0:
                msg_txt = f"✅ تم تصحيح {n} اسم:\n"
                for old_n, new_n in fixes[:15]:
                    msg_txt += f"• @{old_n} → @{new_n}\n"
                if len(fixes) > 15:
                    msg_txt += f"… و{len(fixes) - 15} آخرون."
            else:
                msg_txt = "ℹ️ لا توجد أسماء تحتاج تصحيحاً."
            set_flash(cid, msg_txt)
        except Exception as e:
            set_flash(cid, f"❌ خطأ: {str(e)[:100]}")
        await render_screen(cid, "reels", push=False)
        raise ApplicationHandlerStop

    if data == "reel:rm:no":
        try:
            await cq.answer()
        except Exception:
            pass
        await render_screen(cid, "reels", push=False)
        raise ApplicationHandlerStop

    if data.startswith("reel:rm:"):
        sc = data[len("reel:rm:"):]
        try:
            await cq.answer()
        except Exception:
            pass
        kb = InlineKeyboardMarkup([
            [B("✅ نعم احذف", cb=f"reel:rm:yes:{sc}", style="danger")],
            [B("❌ لا رجوع", cb="reel:rm:no", style="success")],
        ])
        mid = _menu_msg_ids.get(cid) or cq.message.message_id
        try:
            await _app.bot.edit_message_text(
                chat_id=cid, message_id=mid,
                text=f"⚠️ هل تريد حذف الريل {sc}؟",
                reply_markup=kb,
            )
        except Exception:
            pass
        raise ApplicationHandlerStop





def is_admin(update):
    return (
        update.effective_user is not None
        and update.effective_user.id in _ADMINS_CACHE
    )


async def delete_user_msg(update):
    try:
        if update and update.effective_message:
            await update.effective_message.delete()
    except Exception:
        pass


def find_tg_id_by_username(username):
    if not username:
        return None
    uname = username.lstrip("@").strip().lower()
    if not uname:
        return None
    with _STATE_LOCK:
        for tid, u in _USERS_LICENSE_CACHE.items():
            tg_u = (u.get("username") or "").strip().lstrip("@").lower()
            if tg_u and tg_u == uname:
                try:
                    return int(tid)
                except Exception:
                    continue
        for tid, u in _TG_USERS_CACHE.items():
            tg_u = (u.get("username") or "").strip().lstrip("@").lower()
            if tg_u and tg_u == uname:
                try:
                    return int(tid)
                except Exception:
                    continue
    return None


async def guard_license(update):
    u = update.effective_user
    if u is None:
        return False
    if is_owner(u.id):
        return True
    st = user_license_status(u.id)
    if st["allowed"]:
        return True
    reason = st["reason"]
    if reason == "expired":
        text = ("⌛ انتهت صلاحية اشتراكك.\n"
                "للاستمرار، اشترِ كود تفعيل جديد من المسؤول.")
    elif reason == "blocked":
        text = "🚫 تم إيقاف وصولك من المسؤول."
    else:
        text = ("🔐 البوت يحتاج إلى تفعيل.\n"
                "أدخل كود التفعيل أو اشترِ واحداً من المسؤول.")
    kb = contact_menu()
    try:
        if update.callback_query:
            await update.callback_query.message.reply_text(text, reply_markup=kb)
        elif update.effective_message:
            await update.effective_message.reply_text(text, reply_markup=kb)
    except Exception:
        pass
    return False


async def notify(text):
    logger.info(f"[notify] {text}")


def contact_menu(extra_rows=None):
    rows = []
    if OWNER_CONTACT:
        if OWNER_CONTACT.startswith("@"):
            rows.append([B(
                f"💬 تواصل مع المسؤول {OWNER_CONTACT}",
                url=f"https://t.me/{OWNER_CONTACT.lstrip('@')}",
                style="primary",
            )])
        else:
            rows.append([B(
                f"💬 تواصل مع المسؤول {OWNER_CONTACT}",
                cb="lic:contact", style="primary",
            )])
    if not rows:
        rows.append([B("🏠 الرئيسية", cb="nav:home", style="success")])
    if extra_rows:
        rows.extend(extra_rows)
    return InlineKeyboardMarkup(rows)


def set_flash(chat_id, msg):
    if msg:
        _flash[chat_id] = msg


async def cleanup_transient(chat_id):
    ids = _transient.pop(chat_id, [])
    for mid in ids:
        try:
            await _app.bot.delete_message(chat_id=chat_id, message_id=mid)
        except Exception:
            pass


async def send_transient(chat_id, text, reply_markup=None, delete_after=None):
    if _app is None:
        return
    try:
        m = await _app.bot.send_message(
            chat_id, text[:4000], reply_markup=reply_markup
        )
        if delete_after is None:
            _transient.setdefault(chat_id, []).append(m.message_id)
        else:
            async def _del():
                await asyncio.sleep(delete_after)
                try:
                    await _app.bot.delete_message(
                        chat_id=chat_id, message_id=m.message_id
                    )
                except Exception:
                    pass
            asyncio.create_task(_del())
        return m
    except Exception as e:
        logger.warning(f"transient send failed: {e}")


async def send_long_tg_message(chat_id, text, reply_markup=None):
    if _app is None:
        return
    LIMIT = 3800
    if len(text) <= LIMIT:
        await _app.bot.send_message(chat_id, text, reply_markup=reply_markup)
        return
    parts, cur = [], ""
    for line in text.split("\n"):
        if len(cur) + len(line) + 1 > LIMIT:
            parts.append(cur)
            cur = line
        else:
            cur = (cur + "\n" + line) if cur else line
    if cur:
        parts.append(cur)
    for i, p in enumerate(parts):
        kb = reply_markup if i == len(parts) - 1 else None
        await _app.bot.send_message(chat_id, p, reply_markup=kb)


def status_text():
    if pod is None:
        return "البوت غير مهيأ."
    counts = pod.get_counts()
    lines = [
        "📊 الحالة الحالية",
        "━━━━━━━━━━━━━━━━━━━━━━",
        f"• الحالة: {pod.state}",
        f"• الحساب النشط: @{kv_get('ig_username', '—')}",
        f"• المجموعة: {pod.target_thread_title or '—'}",
        f"• المشاركون: {counts['participants']}",
        f"• الريلز: {counts['reels']}",
        f"• المتابَعون: {counts['followed']}",
    ]
    return "\n".join(lines)


# ═══════════════════════════════════════════════════════════════
#  Admin Panels
# ═══════════════════════════════════════════════════════════════

def admin_panel_text():
    users = get_all_users_snapshot()
    lics = get_all_licenses_snapshot()
    unused = sum(1 for l in lics.values() if not l.get("used_by"))
    active = sum(
        1 for u in users.values()
        if user_license_status(u["tg_id"])["allowed"]
    )
    return (
        "👑 لوحة الإدارة\n"
        "━━━━━━━━━━━━━━━━━━━━━━\n"
        f"👥 المستخدمون: {len(users)}\n"
        f"🟢 النشطون: {active}\n"
        f"🔑 الأكواد: {len(lics)} (متاح: {unused})\n"
        f"👤 المشرفون: {len(_ADMINS_CACHE)}\n"
    )


def admin_panel_kb():
    rows = [
        [B("🔑 إنشاء كود", cb="admin:new_lic", style="success"),
         B("📋 الأكواد", cb="admin:licenses", style="primary")],
        [B("👥 المستخدمون", cb="admin:users", style="primary"),
         B("🧹 حذف الأكواد غير المستخدمة",
           cb="admin:clean_lics", style="danger")],
        [B("📢 إرسال رسالة جماعية",
           cb="admin:broadcast", style="primary")],
        [B("🔄 تصدير JSON", cb="json:export", style="primary"),
         B("📥 استيراد JSON", cb="json:import", style="primary")],
        [
            B("🍪 لوحة الكوكيز", cb="adm:cookies_panel", style="primary"),
            B("🎁 التجربة المجانية", cb="adm:free_trial", style="success"),
        ],
    ]
    rows.extend(nav_rows())
    return InlineKeyboardMarkup(rows)


def admin_user_actions_kb():
    users = get_all_users_snapshot()
    rows = []
    row = []
    for tid, u in list(users.items())[:30]:
        name = u.get("username") or u.get("first_name") or tid
        st = user_license_status(tid)
        icon = "🟢" if st["allowed"] else ("🟠" if st["reason"] == "expired" else "🔴")
        row.append(B(f"{icon} {name}", cb=f"admin:user:{tid}",
                     style="primary"))
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    rows.extend(nav_rows())
    return InlineKeyboardMarkup(rows)


def admin_user_detail_text(tid):
    with _STATE_LOCK:
        u = _USERS_LICENSE_CACHE.get(str(tid))
    if not u:
        return "المستخدم غير موجود."
    st = user_license_status(tid)
    name = u.get("username") or u.get("first_name") or tid
    lines = [
        f"👤 المستخدم: {name}",
        f"🆔 TG ID: {tid}",
        "━━━━━━━━━━━━━━━━━━━━━━",
        f"• الحالة: {'✅ نشط' if st['allowed'] else '❌ ' + st['reason']}",
    ]
    if u.get("permanent"):
        lines.append("• الصلاحية: ♾️ دائمة")
    else:
        lines.append(f"• الانتهاء: {u.get('expires_at') or '—'}")
    lines.append(f"• التفعيل: {(u.get('activated_at') or '—')[:19]}")
    lines.append(f"• الحظر: {'🚫 محظور' if int(u.get('active', 1) or 0) == 0 else '✅ لا'}")
    return "\n".join(lines)


def admin_user_detail_kb(tid):
    tid = str(tid)
    with _STATE_LOCK:
        u = _USERS_LICENSE_CACHE.get(tid) or {}
    blocked = int(u.get("active", 1) or 0) == 0
    rows = [
        [B("➕ تمديد 7 أيام", cb=f"admin:ext:7:{tid}", style="success"),
         B("➕ تمديد 30 يوم", cb=f"admin:ext:30:{tid}", style="success")],
        [B("➕ تمديد 90 يوم", cb=f"admin:ext:90:{tid}", style="success"),
         B("♾️ تفعيل دائم", cb=f"admin:perm:{tid}", style="danger")],
    ]
    if blocked:
        rows.append([B("✅ إلغاء الحظر",
                       cb=f"admin:unblock:{tid}", style="success")])
    else:
        rows.append([B("🚫 حظر المستخدم",
                       cb=f"admin:block:{tid}", style="danger")])
    rows.append([B("🗑️ حذف المستخدم",
                   cb=f"admin:deluser:{tid}", style="danger")])
    rows.extend(nav_rows())
    rows.append([
        B("🔑 لوحة الكوكيز", cb="adm:cookies_panel", style="primary"),
        B("🎁 التجربة المجانية", cb="adm:free_trial", style="success"),
    ])
    return InlineKeyboardMarkup(rows)


# ═══════════════════════════════════════════════════════════════
#  Screen Renderer
# ═══════════════════════════════════════════════════════════════

async def render_screen(chat_id, screen, push=True, edit=True):
    if _app is None:
        return
    try:
        text, kb = _get_screen_data(chat_id, screen)
    except Exception as e:
        logger.warning(f"_get_screen_data({screen}) failed: {e}")
        text, kb = f"⚠️ خطأ: {e}", InlineKeyboardMarkup(nav_rows())
    if screen in ("parts", "reels"):
        _panels_local[chat_id] = True
        pod._panels[chat_id] = 1

    mid = _menu_msg_ids.get(chat_id)
    if mid and edit:
        try:
            await _app.bot.edit_message_text(
                chat_id=chat_id,
                message_id=mid,
                text=text[:4000],
                reply_markup=kb,
            )
        except Exception as e:
            if "not modified" not in str(e).lower():
                try:
                    m = await _app.bot.send_message(
                        chat_id, text[:4000], reply_markup=kb
                    )
                    _menu_msg_ids[chat_id] = m.message_id
                except Exception as e2:
                    logger.warning(f"render_screen send failed: {e2}")
                    return
    else:
        try:
            m = await _app.bot.send_message(
                chat_id, text[:4000], reply_markup=kb
            )
            _menu_msg_ids[chat_id] = m.message_id
        except Exception as e:
            logger.warning(f"render_screen send failed: {e}")
            return

    if push:
        stack = _nav_stack.setdefault(chat_id, ["main"])
        if not stack or stack[-1] != screen:
            stack.append(screen)
            if len(stack) > 20:
                _nav_stack[chat_id] = stack[-20:]


# ═══════════════════════════════════════════════════════════════
#  Screen Data — كل الشاشات
# ═══════════════════════════════════════════════════════════════

def _get_screen_data(chat_id, screen):
    uid = chat_id
    owner_view = is_owner(uid)
    pending = _pending.get(chat_id) or {}
    collect_mode = pending.get("mode") == "collect"
    prog_text = pod.get_progress_text() if pod else ""

    def with_flash(text):
        fl = _flash.pop(chat_id, None)
        if fl:
            return fl + "\n\n" + text
        return text

    # ═══ prompt_reels_bulk ═══
    if screen == "prompt_reels_bulk":
        return with_flash(
            "📥 الصق روابط الريلز الآن (سطر واحد أو أكثر):\n\n"
            "💡 يقبل: reel, reels, p, tv, instagr.am\n"
            "💡 مرقّم/غير مرقّم/ملتصق/بفواصل\n"
            "🤖 يستخرج صاحب كل ريل تلقائياً."
        ), InlineKeyboardMarkup(nav_rows())

    # ═══ main ═══
    if screen == "main":
        base = (
            "🤖 Pod Check Server\n"
            "━━━━━━━━━━━━━━━━━━━━━━\n"
            "👋 ابدأ بسرعة:\n"
            "1️⃣ «المرحلة الأولى» — اختر المجموعة واجمع المشاركين.\n"
            "2️⃣ «المرحلة الثانية» — متابعة المشاركين وطلب الريلز.\n"
            "3️⃣ «المرحلة الثالثة» — بدء الفحص والتقارير.\n"
        )
        if prog_text:
            base += "\n\n" + prog_text
        text = with_flash(base)
        rows = [
            [B("🚀 المرحلة الأولى: اختر المجموعة",
               cb="act:select_group", style="success")],
            [B("👥 المرحلة الثانية: متابعة + ريلز",
               cb="act:tm", style="success")],
            [B("⚡ المرحلة الثالثة: بدء الفحص",
               cb="act:check_reels", style="success")],
            [B("👤 الحسابات", cb="nav:accounts", style="primary"),
             B("🔐 إضافة حساب", cb="nav:add_acc", style="success")],
            [B("📋 المجموعات", cb="nav:groups", style="primary"),
             B("🎯 المحفوظة", cb="nav:saved", style="primary")],
            [B("👥 المشاركون", cb="nav:parts", style="primary"),
             B("🎬 لوحة الريلز", cb="nav:reels", style="primary")],
            [B("📊 الحالة", cb="nav:status", style="primary"),
             B("📄 تقريري", cb="nav:report", style="primary")],
            [B("⏳ صلاحيتي", cb="lic:my_info", style="primary")],
            [B("✉️ رسالة يدوية", cb="nav:manual_msg", style="primary"),
             B("📥 استيراد JSON", cb="json:import", style="primary")],
            [B("💾 تصدير JSON", cb="json:export", style="primary")],
            [B("🛑 إنهاء الدورة", cb="act:stop_cycle", style="danger"), B("🔐 استخراج كوكيز", cb="acc:cookies", style="primary")],
        ]
        if owner_view:
            rows.append([B("👑 لوحة الإدارة", cb="nav:admin", style="success")])
        return text, InlineKeyboardMarkup(rows)

    # ═══ status ═══
    if screen == "status":
        return with_flash(status_text()), InlineKeyboardMarkup(nav_rows())

    # ═══ report ═══
    if screen == "report":
        last = kv_get(f"last_report_{uid}", "")
        if not last:
            text = with_flash("📄 لا يوجد تقرير خاص بك بعد.")
        else:
            text = with_flash(last)
        return text[:3800], InlineKeyboardMarkup(nav_rows())

    # ═══ accounts ═══
    if screen == "accounts":
        accs = pod.list_accounts(uid)
        lines = ["👤 الحسابات المضافة:"]
        rows = []
        has_shared = any(
            int(a.get("is_shared", 0) or 0) == 1
            or str(a.get("added_by") or "") == ""
            for a in accs
        )
        if has_shared:
            lines.append("🌟 = حساب الفحص المشترك")
            lines.append("")
        if not accs:
            lines.append("لا توجد حسابات بعد.")
        for a in accs:
            mark = "✅" if int(a["id"]) == pod.active_account_id else "⚪"
            uname = a.get("username") or f"acc#{a['id']}"
            is_shared = (
                int(a.get("is_shared", 0) or 0) == 1
                or str(a.get("added_by") or "") == ""
            )
            star = "🌟 " if is_shared else ""
            label = f"{star}{mark} @{uname}"
            if is_shared:
                label += " (مشترك)"
            lines.append(f"{label} — id={a['id']}")
            row = [B(f"{mark} اختيار @{uname}",
                     cb=f"acc:use:{a['id']}", style="primary")]
            if owner_view:
                row.append(B("🔴 حذف", cb=f"acc:del:{a['id']}", style="danger"))
            else:
                added_by = str(a.get("added_by") or "")
                if not is_shared and added_by == str(uid):
                    row.append(B("🔴 حذف",
                                 cb=f"acc:del:{a['id']}", style="danger"))
            rows.append(row)
        rows.append([B("➕ إضافة حساب", cb="nav:add_acc", style="success")])
        rows.extend(nav_rows())
        return with_flash("\n".join(lines)[:3800]), InlineKeyboardMarkup(rows)

    # ═══ add_account ═══
    if screen == "add_account":
        text = with_flash("🔐 اختر طريقة إضافة الحساب:")
        rows = [
            [B("🍪 تسجيل بالكوكيز (sessionid)",
               cb="acc:add_cookie", style="success")],
            [B("🔐 تسجيل بالاسم وكلمة المرور",
               cb="acc:add_pass", style="primary")],
        ]
        rows.extend(nav_rows())
        return text, InlineKeyboardMarkup(rows)

    # ═══ prompt screens ═══
    if screen == "prompt_cookie":
        text = with_flash(
            "🍪 أرسل الآن قيمة sessionid فقط في رسالة:\n"
            "سيتم حذف رسالتك تلقائياً بعد المعالجة."
        )
        return text, InlineKeyboardMarkup(nav_rows())

    if screen == "prompt_pass_user":
        text = with_flash("🔐 أرسل اسم المستخدم / البريد / الهاتف:")
        return text, InlineKeyboardMarkup(nav_rows())

    if screen == "prompt_pass_pass":
        uname = (pending_login.get(chat_id) or {}).get("username") or ""
        text = with_flash(f"🔐 أرسل كلمة المرور للحساب @{uname}:")
        return text, InlineKeyboardMarkup(nav_rows())

    # ═══ groups ═══
    if screen == "groups":
        rows = []
        lines = (["🚀 اختر مجموعة لبدء الجمع:"] if collect_mode
                 else ["📋 اختر مجموعة:"])
        if prog_text:
            lines.append(prog_text)
        threads = pod._threads_cache or []
        if not threads:
            lines.append("لم يتم جلب المجموعات بعد.")
            rows.append([B("🔄 جلب المجموعات", cb="grp:fetch", style="success")])
        else:
            thread_cache.clear()
            for t in threads[:30]:
                title = t["title"] or "(بدون اسم)"
                tid = str(t["id"])
                thread_cache[tid] = title
                lines.append(f"• {title} — {len(t['users'])} عضو — id={tid}")
                short = (title[:24] + "…") if len(title) > 24 else title
                cb = (f"grp:start:{tid}" if collect_mode else f"grp:use:{tid}")
                label = (f"🚀 {short}" if collect_mode else f"🎯 {short}")
                rows.append([B(
                    label, cb=cb,
                    style="success" if collect_mode else "primary",
                )])
        rows.append([
            B("🔄 تحديث", cb="grp:refresh", style="primary"),
            B("🔗 إضافة برابط/اسم", cb="grp:link", style="success"),
        ])
        rows.extend(nav_rows())
        return with_flash("\n".join(lines)[:3800]), InlineKeyboardMarkup(rows)

    # ═══ saved targets ═══
    if screen == "saved":
        targets = pod.list_targets()
        lines = (["🚀 اختر مجموعة لبدء الجمع:"] if collect_mode
                 else ["🎯 المجموعات المحفوظة:"])
        if prog_text:
            lines.append(prog_text)
        rows = []
        if not targets:
            lines.append("لا توجد مجموعات محفوظة.")
        for t in targets:
            tid = str(t.get("thread_id"))
            mark = "✅" if tid == str(pod.target_thread_id) else "⚪"
            title = t.get("title") or f"thread-{tid}"
            lines.append(f"{mark} {title} — id={tid}")
            short = (title[:24] + "…") if len(title) > 24 else title
            cb = (f"grp:start:{tid}" if collect_mode else f"grp:use:{tid}")
            label = (f"🚀 {short}" if collect_mode else f"🎯 {short}")
            rows.append([B(
                label, cb=cb,
                style="success" if collect_mode else "primary",
            )])
        rows.extend(nav_rows())
        return with_flash("\n".join(lines)[:3800]), InlineKeyboardMarkup(rows)

    # ═══ parts (لوحة الجمع) ═══
    if screen == "parts":
        text, kb = pod.build_collect_panel()
        return with_flash(text), kb

    # ═══ reels (لوحة الريلز) ═══
    if screen == "reels":
        text, kb = pod.build_reels_panel()
        return with_flash(text), kb

    # ═══ bulk ═══
    if screen == "bulk":
        text = with_flash(
            "📥 أرسل قائمة أسماء المستخدمين (كل اسم في سطر):\n"
            "مثال:\n"
            "@user1\n"
            "@user2\n"
            "user3"
        )
        return text, InlineKeyboardMarkup(nav_rows())

    # ═══ add_part ═══
    if screen == "add_part":
        text = with_flash("➕ أرسل اسم المستخدم (مثال: @username):")
        return text, InlineKeyboardMarkup(nav_rows())

    # ═══ add_reel ═══
    if screen == "add_reel":
        text = with_flash(
            "🎬 أرسل رابط الريل مع صاحبها:\n"
            "مثال: @owner https://instagram.com/reel/...\n"
            "أو: @owner SHORTCODE"
        )
        return text, InlineKeyboardMarkup(nav_rows())

    # ═══ confirm_list ═══
    if screen == "confirm_list":
        parts = pod.snapshot_parts()
        if not parts:
            return with_flash("القائمة فارغة."), InlineKeyboardMarkup(nav_rows())
        lines = ["📋 تأكيد القائمة", "━━━━━━━━━━━━━━━━━━━━━━"]
        for i, p in enumerate(parts, 1):
            lines.append(f"{i}. @{p['ig_username']}")
        lines.append("")
        lines.append(f"الإجمالي: {len(parts)}")
        rows = [
            [B("✅ إرسال ومتابعة الجميع",
               cb="act:confirm_send", style="success")],
            [B("⬅️ رجوع", cb="nav:parts", style="primary"),
             B("🏠 الرئيسية", cb="nav:home", style="success")],
        ]
        return with_flash("\n".join(lines)[:3800]), InlineKeyboardMarkup(rows)

    # ═══ manual_msg ═══
    if screen == "manual_msg":
        text = with_flash(
            "✉️ أرسل الرسالة التي تريد إرسالها إلى المجموعة:\n"
            f"المجموعة الحالية: {pod.target_thread_title or '—'}"
        )
        return text, InlineKeyboardMarkup(nav_rows())

    # ═══ admin ═══
    if screen == "admin":
        if not owner_view:
            return with_flash("⛔ للإدارة فقط."), InlineKeyboardMarkup(nav_rows())
        return with_flash(admin_panel_text()), admin_panel_kb()

    # ═══ admin_licenses ═══
    if screen == "admin_licenses":
        if not owner_view:
            return with_flash("⛔ للإدارة فقط."), InlineKeyboardMarkup(nav_rows())
        lics = get_all_licenses_snapshot()
        used = [l for l in lics.values() if l.get("used_by")]
        unused = [l for l in lics.values() if not l.get("used_by")]
        lines = [
            "📋 الأكواد",
            "━━━━━━━━━━━━━━━━━━━━━━",
            f"✅ مستخدمة: {len(used)} | ⚪ متاحة: {len(unused)}",
            "",
        ]
        for l in list(lics.values())[:60]:
            mark = "✅" if l.get("used_by") else "⚪"
            perm = " ♾️" if l.get("permanent") else f" ({l.get('days',0)}d)"
            code = l["code"]
            used_by = l.get("used_by", "")
            lines.append(
                f"{mark} {code}{perm}" + (f" → {used_by}" if used_by else "")
            )
        rows = [
            [B("➕ إنشاء كود", cb="admin:new_lic", style="success"),
             B("🧹 حذف غير المستخدمة",
               cb="admin:clean_lics", style="danger")],
        ]
        rows.extend(nav_rows())
        return with_flash("\n".join(lines)[:3800]), InlineKeyboardMarkup(rows)

    # ═══ admin_users ═══
    if screen == "admin_users":
        if not owner_view:
            return with_flash("⛔ للإدارة فقط."), InlineKeyboardMarkup(nav_rows())
        users = get_all_users_snapshot()
        if not users:
            return (with_flash("لا يوجد مستخدمون بعد."),
                    InlineKeyboardMarkup(nav_rows()))
        return with_flash(f"👥 المستخدمون ({len(users)}):"), admin_user_actions_kb()

    # ═══ admin_user (detail) ═══
    if screen == "admin_user":
        if not owner_view:
            return with_flash("⛔ للإدارة فقط."), InlineKeyboardMarkup(nav_rows())
        tid = _viewing_user.get(chat_id)
        if not tid:
            return (with_flash("اختر مستخدمًا أولاً."),
                    InlineKeyboardMarkup(nav_rows()))
        return (with_flash(admin_user_detail_text(tid)),
                admin_user_detail_kb(tid))

    # ═══ fallback ═══
    return with_flash("⚠️ شاشة غير معروفة."), InlineKeyboardMarkup(nav_rows())


# ═══════════════════════════════════════════════════════════════
#  Command Handlers
# ═══════════════════════════════════════════════════════════════

async def cmd_start(update, ctx):
    u = update.effective_user
    if u is None:
        return
    record_tg_user(u)
    if not await guard_license(update):
        return
    chat_id = update.effective_chat.id
    _nav_stack[chat_id] = ["main"]
    await render_screen(chat_id, "main", push=False, edit=False)


async def cmd_admin(update, ctx):
    u = update.effective_user
    if u is None or not is_owner(u.id):
        return
    record_tg_user(u)
    chat_id = update.effective_chat.id
    await render_screen(chat_id, "admin", push=True, edit=False)


async def cmd_status(update, ctx):
    u = update.effective_user
    if u is None:
        return
    record_tg_user(u)
    if not await guard_license(update):
        return
    await update.message.reply_text(status_text())


# ═══════════════════════════════════════════════════════════════
#  Callback Handlers
# ═══════════════════════════════════════════════════════════════

async def on_callback(update, ctx):
    # ═══ Auto Callback Intercept ═══
    try:
        _cbq = update.callback_query
        _cbd = _cbq.data if _cbq and _cbq.data else ""
        _cb_cid = _cbq.message.chat_id if _cbq and _cbq.message else None
    except Exception:
        _cbd = ""
        _cb_cid = None
    if _cbd and _cb_cid:
        if _cbd == "reel:bulk":
            _pending[_cb_cid] = {"mode": "reels_bulk"}
            try: await _cbq.answer()
            except Exception: pass
            await render_screen(_cb_cid, "prompt_reels_bulk")
            return
        if _cbd == "reel:add":
            _pending[_cb_cid] = {"mode": "add_reel"}
            try: await _cbq.answer()
            except Exception: pass
            await render_screen(_cb_cid, "prompt_reel")
            return
        if _cbd.startswith("reel:rm:yes:"):
            _sc = _cbd[len("reel:rm:yes:"):]
            try: await _cbq.answer()
            except Exception: pass
            _ok, _m = pod.remove_reel(_sc)
            set_flash(_cb_cid, ("✅ " if _ok else "❌ ") + _m)
            await render_screen(_cb_cid, "reels", push=False)
            return
        if _cbd == "reel:rm:no":
            try: await _cbq.answer()
            except Exception: pass
            await render_screen(_cb_cid, "reels", push=False)
            return
        if _cbd.startswith("reel:rm:"):
            _sc = _cbd[len("reel:rm:"):]
            try: await _cbq.answer()
            except Exception: pass
            _kb = InlineKeyboardMarkup([
                [B("✅ نعم احذف", cb=f"reel:rm:yes:{_sc}", style="danger")],
                [B("❌ لا رجوع", cb="reel:rm:no", style="success")],
            ])
            _mid = _menu_msg_ids.get(_cb_cid) or _cbq.message.message_id
            try:
                await _app.bot.edit_message_text(
                    chat_id=_cb_cid, message_id=_mid,
                    text=f"⚠️ هل تريد حذف الريل {_sc}؟",
                    reply_markup=_kb,
                )
            except Exception:
                pass
            return
    # ═══════════════════════════════════════════

    try:
        _cbq = update.callback_query
        _cbd = _cbq.data if _cbq and _cbq.data else ""
        _cbcid = _cbq.message.chat_id if _cbq and _cbq.message else None
    except Exception:
        _cbd = ""
        _cbcid = None
    if _cbd == "reel:bulk" and _cbcid:
        _pending[_cbcid] = {"mode": "reels_bulk"}
        try:
            await _cbq.answer()
        except Exception:
            pass
        await render_screen(_cbcid, "prompt_reels_bulk")
        return
    # ═══════════════════════════════════════════════

    # ═══ Bulk reels + delete confirm intercepts ═══
    try:
        _cq = update.callback_query
        _d = _cq.data if _cq and _cq.data else ""
        _cid = _cq.message.chat_id if _cq and _cq.message else None
    except Exception:
        _d = ""
        _cid = None

    if _d and _cid:
        if _d.startswith("reel:rm:yes:"):
            _sc = _d[len("reel:rm:yes:"):]
            try: await _cq.answer()
            except Exception: pass
            ok, _m = pod.remove_reel(_sc)
            set_flash(_cid, ("✅ " if ok else "❌ ") + _m)
            await render_screen(_cid, "reels", push=False)
            return
        if _d == "reel:rm:no":
            try: await _cq.answer()
            except Exception: pass
            await render_screen(_cid, "reels", push=False)
            return
        if _d.startswith("reel:rm:"):
            _sc = _d[len("reel:rm:"):]
            try: await _cq.answer()
            except Exception: pass
            _kb = InlineKeyboardMarkup([
                [B("✅ نعم احذف", cb=f"reel:rm:yes:{_sc}", style="danger")],
                [B("❌ لا رجوع", cb="reel:rm:no", style="success")],
            ])
            _mid = _menu_msg_ids.get(_cid) or _cq.message.message_id
            try:
                await _app.bot.edit_message_text(
                    chat_id=_cid, message_id=_mid,
                    text=f"⚠️ هل تريد حذف الريل {_sc}؟",
                    reply_markup=_kb,
                )
            except Exception:
                pass
            return
        if _d == "reel:bulk":
            _pending[_cid] = {"mode": "reels_bulk"}
            try: await _cq.answer()
            except Exception: pass
            await render_screen(_cid, "prompt_reels_bulk")
            return

    q = update.callback_query
    if q is None:
        return
    u = q.from_user
    if u is None:
        return
    record_tg_user(u)
    data = q.data or ""
    chat_id = q.message.chat.id if q.message else u.id

    # Lic paths (no guard)
    if data == "lic:enter":
        await q.answer()
        pending_license.add(chat_id)
        set_flash(chat_id, "🔑 أرسل كود التفعيل الآن:")
        await render_screen(chat_id, "main", push=False)
        return
    if data == "lic:contact":
        await q.answer()
        return
    if data == "lic:my_info":
        await q.answer()
        info = license_info_text(u.id)
        set_flash(chat_id, info)
        await render_screen(chat_id, "main", push=False)
        return

    # Guard for everything else
    if not await guard_license(update):
        await q.answer()
        return

    await q.answer()

    # ═══ Navigation ═══
    if data == "nav:home":
        _nav_stack[chat_id] = ["main"]
        await render_screen(chat_id, "main", push=False)
        return
    if data == "nav:back":
        stack = _nav_stack.get(chat_id) or ["main"]
        if len(stack) > 1:
            stack.pop()
            await render_screen(chat_id, stack[-1], push=False)
        else:
            await render_screen(chat_id, "main", push=False)
        return
    if data == "nav:status":
        await render_screen(chat_id, "status", push=True)
        return
    if data == "nav:accounts":
        await render_screen(chat_id, "accounts", push=True)
        return
    if data == "nav:add_acc":
        await render_screen(chat_id, "add_account", push=True)
        return
    if data == "nav:groups":
        _pending[chat_id] = {"mode": "select"}
        await render_screen(chat_id, "groups", push=True)
        return
    if data == "nav:saved":
        _pending[chat_id] = {"mode": "select"}
        await render_screen(chat_id, "saved", push=True)
        return
    if data == "nav:parts":
        await render_screen(chat_id, "parts", push=True)
        return
    if data == "nav:reels":
        await render_screen(chat_id, "reels", push=True)
        return
    if data == "nav:bulk":
        _pending[chat_id] = {"kind": "bulk_parts"}
        await render_screen(chat_id, "bulk", push=True)
        return
    if data == "nav:confirm_list":
        await render_screen(chat_id, "confirm_list", push=True)
        return
    if data == "nav:report":
        await render_screen(chat_id, "report", push=True)
        return
    if data == "nav:manual_msg":
        _pending[chat_id] = {"kind": "manual_msg"}
        await render_screen(chat_id, "manual_msg", push=True)
        return
    if data == "nav:admin":
        if not is_owner(u.id):
            return
        await render_screen(chat_id, "admin", push=True)
        return

    # ═══ Actions ═══
    if data == "act:select_group":
        if not pod.ensure_active_loaded():
            set_flash(chat_id, "⚠️ لم تسجّل الدخول. أضف حساباً أولاً.")
            await render_screen(chat_id, "add_account", push=True)
            return
        _pending[chat_id] = {"mode": "collect"}
        await render_screen(chat_id, "groups", push=True)
        return
    if data == "act:tm":
        if pod.state == State.COLLECTED:
            ok, msg = await pod.confirm_and_stage2(chat_id=chat_id)
            set_flash(chat_id, msg)
            await render_screen(chat_id, "reels" if ok else "parts",
                                 push=False)
        elif pod.state in (State.FOLLOWING, State.FOLLOWED,
                            State.COLLECTING_REELS):
            ok, msg = await pod.follow_all(chat_id=chat_id)
            set_flash(chat_id, msg)
            await render_screen(chat_id, "reels", push=False)
        else:
            set_flash(chat_id, "⚠️ الحالة لا تسمح بالمرحلة الثانية.")
            await render_screen(chat_id, "main", push=False)
        return
    if data == "act:finish_verify":
        ok, msg = await pod.end_collection()
        set_flash(chat_id, msg)
        await render_screen(chat_id, "parts", push=False)
        return
    if data == "act:confirm_send":
        ok, msg = await pod.confirm_and_stage2(chat_id=chat_id)
        set_flash(chat_id, msg)
        await render_screen(chat_id, "reels" if ok else "parts", push=False)
        return
    if data == "act:check_reels":
        if pod._run_task and not pod._run_task.done():
            set_flash(chat_id, "⚠️ الفحص جارٍ بالفعل.")
            await render_screen(chat_id, "reels", push=False)
            return
        async def _run():
            try:
                await pod.check_all(chat_id=chat_id)
            except Exception as e:
                logger.warning(f"check_all task: {e}")
        pod._run_task = asyncio.create_task(_run())
        # اذهب للوحة الريلز لإظهار شريط التقدم
        await render_screen(chat_id, "reels", push=False)
        return
    if data == "act:recheck":
        if pod._run_task and not pod._run_task.done():
            set_flash(chat_id, "⚠️ الفحص جارٍ بالفعل.")
            await render_screen(chat_id, "reels", push=False)
            return
        async def _run2():
            try:
                await pod.check_all(chat_id=chat_id)
            except Exception as e:
                logger.warning(f"recheck task: {e}")
        pod._run_task = asyncio.create_task(_run2())
        await render_screen(chat_id, "reels", push=False)
        return
    if data == "act:last_chance":
        ok, msg = await pod.send_last_chance()
        set_flash(chat_id, msg)
        await render_screen(chat_id, "reels", push=False)
        return
    if data == "act:stop_cycle":
        ok, msg = pod.stop_cycle()
        set_flash(chat_id, msg)
        await render_screen(chat_id, "main", push=False)
        return

    # ═══ Accounts ═══
    if data.startswith("acc:use:"):
        aid = int(data.split(":")[2])
        ok, msg = pod._activate_account(aid)
        set_flash(chat_id, msg)
        await render_screen(chat_id, "accounts", push=False)
        return
    if data.startswith("acc:del:"):
        aid = int(data.split(":")[2])
        ok, msg = pod.delete_account(aid, requester_tg_id=u.id)
        set_flash(chat_id, msg)
        await render_screen(chat_id, "accounts", push=False)
        return
    if data == "acc:add_cookie":
        pending_login[chat_id] = {"kind": "sessionid"}
        await render_screen(chat_id, "prompt_cookie", push=True)
        return
    if data == "acc:add_pass":
        pending_login[chat_id] = {"kind": "pass_user"}
        await render_screen(chat_id, "prompt_pass_user", push=True)
        return

    # ═══ Groups ═══
    if data in ("grp:fetch", "grp:refresh"):
        if not pod.ensure_active_loaded():
            set_flash(chat_id, "لم تسجّل الدخول.")
            await render_screen(chat_id, "groups", push=False)
            return
        set_flash(chat_id, "⏳ جلب المجموعات...")
        await render_screen(chat_id, "groups", push=False)
        threads, err = await asyncio.to_thread(
            pod.get_threads_cached, True, 100
        )
        if err:
            set_flash(chat_id, f"❌ {err}")
        else:
            set_flash(chat_id, f"✅ {len(threads or [])} مجموعة")
        await render_screen(chat_id, "groups", push=False)
        return
    if data == "grp:link":
        set_flash(
            chat_id,
            "🔗 أرسل رابط/اسم مجموعة عبر الشاشة التالية."
        )
        await render_screen(chat_id, "manual_msg", push=False)
        return
    if data.startswith("grp:start:"):
        tid = data.split(":", 2)[2]
        title = thread_cache.get(tid, f"thread-{tid}")
        ok, msg = pod.set_target_by_id(tid, title)
        if not ok:
            set_flash(chat_id, msg)
            await render_screen(chat_id, "groups", push=False)
            return
        _pending.pop(chat_id, None)
        ok, msg = await pod.start_collection(chat_id=chat_id)
        set_flash(chat_id, msg)
        await render_screen(chat_id, "parts", push=True)
        return
    if data.startswith("grp:use:"):
        tid = data.split(":", 2)[2]
        title = thread_cache.get(tid, f"thread-{tid}")
        ok, msg = pod.set_target_by_id(tid, title)
        set_flash(chat_id, msg)
        _pending.pop(chat_id, None)
        await render_screen(chat_id, "main", push=False)
        return

    # ═══ Participants ═══
    if data.startswith("part:rm:"):
        uname = data.split(":", 2)[2]
        ok, msg = pod.remove_participant(uname)
        set_flash(chat_id, msg)
        await render_screen(chat_id, "parts", push=False)
        return
    if data == "part:add":
        _pending[chat_id] = {"kind": "add_part"}
        await render_screen(chat_id, "add_part", push=True)
        return

    # ═══ Reels ═══
    if data.startswith("reel:rm:"):
        sc = data.split(":", 2)[2]
        ok, msg = pod.remove_reel(sc)
        set_flash(chat_id, msg)
        await render_screen(chat_id, "reels", push=False)
        return
    if data == "reel:add":
        _pending[chat_id] = {"kind": "add_reel"}
        await render_screen(chat_id, "add_reel", push=True)
        return

    # ═══ Admin ═══
    if data == "admin:new_lic":
        if not is_owner(u.id):
            return
        _pending[chat_id] = {"kind": "admin_new_lic"}
        set_flash(
            chat_id,
            "🔑 أرسل: عدد الأيام (مثال: 30)\n"
            "أو: دائم\n"
            "أو: 30 POD-XXXX-XXXX-XXXX (بكود مخصص)"
        )
        await render_screen(chat_id, "admin", push=False)
        return
    if data == "admin:licenses":
        if not is_owner(u.id):
            return
        await render_screen(chat_id, "admin_licenses", push=True)
        return
    if data == "admin:users":
        if not is_owner(u.id):
            return
        await render_screen(chat_id, "admin_users", push=True)
        return
    if data == "admin:clean_lics":
        if not is_owner(u.id):
            return
        removed = delete_unused_licenses()
        set_flash(chat_id, f"🧹 حُذف {removed} كود غير مستخدم.")
        await render_screen(chat_id, "admin", push=False)
        return
    if data == "admin:broadcast":
        if not is_owner(u.id):
            return
        _pending[chat_id] = {"kind": "admin_broadcast"}
        set_flash(chat_id, "📢 أرسل نص الرسالة للإرسال الجماعي:")
        await render_screen(chat_id, "admin", push=False)
        return
    if data.startswith("admin:user:"):
        if not is_owner(u.id):
            return
        tid = data.split(":")[2]
        _viewing_user[chat_id] = tid
        await render_screen(chat_id, "admin_user", push=True)
        return
    if data.startswith("admin:ext:"):
        if not is_owner(u.id):
            return
        parts = data.split(":")
        days = int(parts[2])
        tid = parts[3]
        ok, msg = extend_user_days(tid, days)
        set_flash(chat_id, msg)
        _viewing_user[chat_id] = tid
        await render_screen(chat_id, "admin_user", push=False)
        return
    if data.startswith("admin:perm:"):
        if not is_owner(u.id):
            return
        tid = data.split(":")[2]
        ok, msg = make_user_permanent(tid)
        set_flash(chat_id, msg)
        _viewing_user[chat_id] = tid
        await render_screen(chat_id, "admin_user", push=False)
        return
    if data.startswith("admin:block:"):
        if not is_owner(u.id):
            return
        tid = data.split(":")[2]
        ok, msg = block_user_license(tid, True)
        set_flash(chat_id, msg)
        _viewing_user[chat_id] = tid
        await render_screen(chat_id, "admin_user", push=False)
        return
    if data.startswith("admin:unblock:"):
        if not is_owner(u.id):
            return
        tid = data.split(":")[2]
        ok, msg = block_user_license(tid, False)
        set_flash(chat_id, msg)
        _viewing_user[chat_id] = tid
        await render_screen(chat_id, "admin_user", push=False)
        return
    if data.startswith("admin:deluser:"):
        if not is_owner(u.id):
            return
        tid = data.split(":")[2]
        ok, msg = delete_user_license(tid)
        set_flash(chat_id, msg)
        _viewing_user.pop(chat_id, None)
        await render_screen(chat_id, "admin_users", push=False)
        return

    # ═══ JSON ═══
    if data == "json:export":
        try:
            payload = _build_export_data(include_sessions=True)
            js = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
            bio = io.BytesIO(js)
            bio.name = (
                f"pod_backup_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
            )
            await _app.bot.send_document(
                chat_id, document=bio, caption="📤 نسخة JSON"
            )
        except Exception as e:
            set_flash(chat_id, f"❌ فشل التصدير: {e}")
            await render_screen(chat_id, "main", push=False)
        return
    if data == "json:import":
        _pending[chat_id] = {"kind": "json_import"}
        set_flash(
            chat_id,
            "📥 أرسل ملف JSON كمستند أو الصق محتواه كرسالة نصية."
        )
        await render_screen(chat_id, "main", push=False)
        return


# ═══════════════════════════════════════════════════════════════
#  Text Message Handler
# ═══════════════════════════════════════════════════════════════


# ═══════════════════════════════════════════════════════════════
#  📥 Bulk Reels + Direct License (auto-injected)
# ═══════════════════════════════════════════════════════════════

_CODE_PATTERN = re.compile(
    r'^POD[-\s_]?[A-Z0-9][A-Z0-9_-]{6,30}$',
    re.IGNORECASE
)


def _looks_like_code(text):
    if not text:
        return False
    t = text.strip()
    if len(t) < 10:
        return False
    return bool(_CODE_PATTERN.match(t))



# ═══════════════════════════════════════════════════════════════
#  📥 Bulk Reels — فصل الروابط الملتصقة وإضافة فورية + جلب الأصحاب
# ═══════════════════════════════════════════════════════════════

async def on_text(update, ctx):
    # ═══ Auto Bulk Reels Intercept ═══
    try:
        _ab_cid = update.effective_chat.id
        _ab_msg = update.message if update else None
        _ab_txt = (_ab_msg.text if _ab_msg else "") or ""
        _ab_uid = update.effective_user.id if update.effective_user else None
    except Exception:
        _ab_cid = None
        _ab_msg = None
        _ab_txt = ""
        _ab_uid = None
    if _ab_cid and _ab_txt:
        _ab_pend = _pending.get(_ab_cid) or {}
        _ab_mode = _ab_pend.get("mode") if _ab_pend else None
        _ab_has_ig = ("instagram.com/" in _ab_txt or "instagr.am/" in _ab_txt or "/reel/" in _ab_txt or _ab_mode == "reels_bulk")
        if _ab_mode == "reels_bulk" or (_ab_has_ig and _ab_mode != "add_reel"):
            await _handle_bulk_reels(update, context)
            return
    # ═══ Direct License Auto-Activate ═══
    if _ab_cid and _ab_uid and _ab_txt:
        _ab_t = _ab_txt.strip()
        _ab_code_re = re.compile(r"^POD[-\s_]?[A-Z0-9][A-Z0-9_-]{6,30}$", re.IGNORECASE)
        _ab_is_pend = _ab_uid in pending_license
        _ab_looks = bool(_ab_code_re.match(_ab_t))
        if _ab_is_pend or _ab_looks:
            try:
                pending_license.discard(_ab_uid)
            except Exception:
                pass
            _ab_u = update.effective_user
            _ab_ok, _ab_m = redeem_license(_ab_uid, _ab_t, _ab_u.username or "", _ab_u.first_name or "")
            try:
                await _ab_msg.delete()
            except Exception:
                pass
            set_flash(_ab_cid, ("✅ " if _ab_ok else "❌ ") + _ab_m)
            await render_screen(_ab_cid, "main", push=False)
            return
    # ═══════════════════════════════════════════

    try:
        _bi_cid = update.effective_chat.id
        _bi_msg = update.message if update else None
        _bi_txt = (_bi_msg.text if _bi_msg else "") or ""
    except Exception:
        _bi_cid = None
        _bi_msg = None
        _bi_txt = ""
    if _bi_cid and _bi_txt:
        _bi_has_link = bool(REEL_URL_RE.search(_bi_txt) or RELATIVE_REEL_RE.search(_bi_txt))
        _bi_pend = _pending.get(_bi_cid) or {}
        _bi_mode = _bi_pend.get("mode") if _bi_pend else None
        if _bi_has_link and _bi_mode in (None, "reels_bulk", "add_reel", "prompt_reels_bulk"):
            await _handle_bulk_reels(update, context)
            return
    # ═══════════════════════════════════════════════

    # ═══ Bulk reels + direct license intercepts ═══
    try:
        _ot_cid = update.effective_chat.id
        _ot_uid = update.effective_user.id if update.effective_user else None
        _ot_msg = update.message if update else None
        _ot_txt = (_ot_msg.text if _ot_msg else "") or ""
    except Exception:
        _ot_cid = None
        _ot_uid = None
        _ot_msg = None
        _ot_txt = ""

    if _ot_cid:
        _ot_pend = _pending.get(_ot_cid) or {}
        # Bulk reels
        if _ot_pend.get("mode") == "reels_bulk":
            _stack = _nav_stack.get(_ot_cid) or []
            if _stack and _stack[-1] == "prompt_reels_bulk":
                await _handle_bulk_reels(update, context)
                return
            else:
                _pending.pop(_ot_cid, None)
        # Direct license code
        if _ot_uid and _ot_txt:
            _t = _ot_txt.strip()
            _is_pending_lic = _ot_uid in pending_license
            _looks = _looks_like_code(_t)
            _other_mode = _ot_pend.get("mode") if _ot_pend else None
            if _is_pending_lic or (_looks and not _other_mode):
                try:
                    pending_license.discard(_ot_uid)
                except Exception:
                    pass
                _u = update.effective_user
                ok, _m = redeem_license(_ot_uid, _t, _u.username or "", _u.first_name or "")
                try:
                    await _ot_msg.delete()
                except Exception:
                    pass
                set_flash(_ot_cid, ("✅ " if ok else "❌ ") + _m)
                await render_screen(_ot_cid, "main", push=False)
                return

    u = update.effective_user
    if u is None:
        return
    chat_id = update.effective_chat.id
    record_tg_user(u)
    text = (update.message.text or "").strip()

    # License entry (before guard — user needs to activate)
    if chat_id in pending_license:
        if not text:
            return
        pending_license.discard(chat_id)
        await delete_user_msg(update)
        ok, msg = redeem_license(
            u.id, text, u.username or "", u.first_name or ""
        )
        set_flash(chat_id, msg)
        _nav_stack[chat_id] = ["main"]
        await render_screen(chat_id, "main", push=False, edit=False)
        return

    if not await guard_license(update):
        return

    if not text:
        return

    # pending_login
    pl = pending_login.get(chat_id)
    if pl:
        kind = pl.get("kind")
        await delete_user_msg(update)
        if kind == "sessionid":
            pending_login.pop(chat_id, None)
            set_flash(chat_id, "⏳ جارٍ تسجيل الدخول عبر sessionid...")
            await render_screen(chat_id, "accounts", push=False)
            ok, msg = await asyncio.to_thread(
                pod.add_account_sessionid, text, str(u.id), 0
            )
            set_flash(chat_id, msg)
            await render_screen(chat_id, "accounts", push=False)
            return
        if kind == "pass_user":
            pending_login[chat_id] = {
                "kind": "pass_pass", "username": text
            }
            await render_screen(chat_id, "prompt_pass_pass", push=False)
            return
        if kind == "pass_pass":
            username = pl.get("username") or ""
            pending_login.pop(chat_id, None)
            set_flash(chat_id, "⏳ جارٍ تسجيل الدخول...")
            await render_screen(chat_id, "accounts", push=False)
            ok, msg = await asyncio.to_thread(
                pod.add_account_password, username, text, str(u.id), 0
            )
            set_flash(chat_id, msg)
            await render_screen(chat_id, "accounts", push=False)
            return

    # _pending
    p = _pending.get(chat_id) or {}
    kind = p.get("kind")
    if kind:
        _pending.pop(chat_id, None)
        await delete_user_msg(update)

        if kind == "add_part":
            ok, msg = pod.add_participant_manual(text)
            set_flash(chat_id, msg)
            await render_screen(chat_id, "parts", push=False)
            return

        if kind == "bulk_parts":
            names = _extract_usernames_from_text(text)
            if not names:
                set_flash(chat_id, "❌ لم أجد أسماء صالحة.")
                await render_screen(chat_id, "parts", push=False)
                return
            added, skipped = pod.add_participants_bulk(names)
            set_flash(
                chat_id,
                f"✅ أضيف {len(added)} | تجاهل {len(skipped)}"
            )
            await render_screen(chat_id, "parts", push=False)
            return

        if kind == "add_reel":
            ok, msg = pod.add_reel_manual(text)
            set_flash(chat_id, msg)
            await render_screen(chat_id, "reels", push=False)
            return

        if kind == "manual_msg":
            if not pod.target_thread_id:
                set_flash(chat_id, "لم تحدد مجموعة.")
            else:
                ok, msg = await pod.send_manual_message(
                    pod.target_thread_id, text
                )
                set_flash(chat_id, msg)
            await render_screen(chat_id, "main", push=False)
            return

        if kind == "admin_new_lic":
            if not is_owner(u.id):
                await render_screen(chat_id, "main", push=False)
                return
            s = text.strip().lower()
            if s in ("perm", "permanent", "∞", "دائم", "دائمة", "دائمه"):
                ok, res = create_license(0, True, "", str(u.id))
            else:
                m = re.match(r"^(\d+)\s*(.*)$", text.strip())
                if not m:
                    set_flash(
                        chat_id,
                        "❌ صيغة غير صالحة. اكتب عدد أيام أو 'دائم'."
                    )
                    await render_screen(chat_id, "admin", push=False)
                    return
                days = int(m.group(1))
                code_hint = m.group(2).strip()
                ok, res = create_license(days, False, code_hint, str(u.id))
            if ok:
                set_flash(chat_id, f"✅ تم إنشاء الكود:\n{res}")
            else:
                set_flash(chat_id, f"❌ {res}")
            await render_screen(chat_id, "admin", push=False)
            return

        if kind == "admin_broadcast":
            if not is_owner(u.id):
                await render_screen(chat_id, "main", push=False)
                return
            users = get_all_users_snapshot()
            sent = 0
            for tid in users.keys():
                try:
                    await _app.bot.send_message(int(tid), text)
                    sent += 1
                except Exception:
                    pass
            set_flash(chat_id, f"✅ أُرسلت لـ {sent} مستخدم.")
            await render_screen(chat_id, "admin", push=False)
            return

        if kind == "json_import":
            try:
                data = json.loads(text)
                if not isinstance(data, dict):
                    raise ValueError("JSON ليس كائنًا")
                if DATA_JSON_BACKUP:
                    _atomic_write_json(DATA_JSON_BACKUP, data)
                _atomic_write_json(DATA_JSON_PATH, data)
                ok = import_state_from_json()
                reload_all_caches()
                pod.reload_from_db()
                set_flash(
                    chat_id,
                    "✅ تم استيراد JSON." if ok else "⚠️ فشل الاستيراد."
                )
            except Exception as e:
                set_flash(chat_id, f"❌ JSON غير صالح: {e}")
            await render_screen(chat_id, "main", push=False)
            return

    # Default: main menu
    _nav_stack[chat_id] = ["main"]
    await render_screen(chat_id, "main", push=False, edit=False)


# ═══════════════════════════════════════════════════════════════
#  Document Handler — JSON import via file
# ═══════════════════════════════════════════════════════════════

async def on_document(update, ctx):
    u = update.effective_user
    if u is None:
        return
    chat_id = update.effective_chat.id
    record_tg_user(u)
    if not await guard_license(update):
        return
    p = _pending.get(chat_id) or {}
    if p.get("kind") != "json_import":
        return
    _pending.pop(chat_id, None)
    try:
        doc = update.message.document
        file = await _app.bot.get_file(doc.file_id)
        bio = io.BytesIO()
        await file.download_to_memory(bio)
        bio.seek(0)
        data = json.loads(bio.read().decode("utf-8"))
        if not isinstance(data, dict):
            raise ValueError("JSON ليس كائنًا")
        if DATA_JSON_BACKUP:
            _atomic_write_json(DATA_JSON_BACKUP, data)
        _atomic_write_json(DATA_JSON_PATH, data)
        ok = import_state_from_json()
        reload_all_caches()
        pod.reload_from_db()
        set_flash(
            chat_id,
            "✅ تم استيراد JSON." if ok else "⚠️ فشل الاستيراد."
        )
    except Exception as e:
        set_flash(chat_id, f"❌ خطأ في الاستيراد: {e}")
    await render_screen(chat_id, "main", push=False)


# ═══════════════════════════════════════════════════════════════
#  Main
# ═══════════════════════════════════════════════════════════════

async def _post_init(app):
    global _pod_ref
    pod.load_session_if_exists()
    if pod.active_account_id:
        try:
            pod._activate_account(pod.active_account_id, silent=True)
        except Exception:
            pass
    _pod_ref = pod
    logger.info("Bot ready.")





# ═══ PATCH-V4-TRIAL-FUNCTIONS ═══
async def _acc_trial_on_cb(update, context):
    """Turn ON trial. Button becomes BLUE (primary)."""
    query = update.callback_query
    try:
        await query.answer("✅ تم التشغيل")
    except Exception:
        pass
    user = update.effective_user
    if not _is_admin_tg(user):
        return

    kv_set("trial_active", "1")
    kv_set("trial_started_at", datetime.now(timezone.utc).isoformat())

    granted = 0
    now = datetime.now(timezone.utc)
    exp_iso = (now + timedelta(days=36500)).isoformat()
    with _STATE_LOCK:
        for tg_id_str, u in list(_USERS_LICENSE_CACHE.items()):
            if not isinstance(u, dict):
                continue
            if u.get("permanent"):
                continue
            if int(u.get("active", 1) or 0) == 0:
                continue
            u["trial"] = True
            u["trial_notified"] = False
            u["expires_at"] = exp_iso
            u["active"] = 1
            granted += 1
    mark_dirty()

    kb = InlineKeyboardMarkup([
        [B("⏸️ إيقاف", cb="adm:trial_off", style="primary")],
        [B("⬅️ رجوع", cb="nav:back", style="primary")],
    ])

    text = (
        "🎁 *الفترة التجريبية*\n"
        "━━━━━━━━━━━━━━━━━━━━━━\n\n"
        "✅ *التجربة نشطة الآن*\n\n"
        f"• تم منح التجربة لـ {granted} مستخدم\n"
        "• المستخدمون الجدد يحصلون تلقائياً\n"
        "• اضغط الزر الأزرق (⏸️) للإيقاف"
    )

    try:
        await query.message.edit_text(text, parse_mode="Markdown", reply_markup=kb)
    except Exception:
        pass


async def _acc_trial_off_cb(update, context):
    """Turn OFF trial. Button becomes GREEN (success)."""
    query = update.callback_query
    try:
        await query.answer("⏸️ تم الإيقاف")
    except Exception:
        pass
    user = update.effective_user
    if not _is_admin_tg(user):
        return

    kv_set("trial_active", "0")

    removed = 0
    now = datetime.now(timezone.utc)
    with _STATE_LOCK:
        for tg_id_str, u in list(_USERS_LICENSE_CACHE.items()):
            if not isinstance(u, dict):
                continue
            if not u.get("trial"):
                continue
            u["expires_at"] = now.isoformat()
            u["trial_notified"] = True
            removed += 1
    mark_dirty()

    kb = InlineKeyboardMarkup([
        [B("▶️ تشغيل", cb="adm:trial_on", style="success")],
        [B("⬅️ رجوع", cb="nav:back", style="primary")],
    ])

    text = (
        "🎁 *الفترة التجريبية*\n"
        "━━━━━━━━━━━━━━━━━━━━━━\n\n"
        "⏸️ *التجربة موقوفة الآن*\n\n"
        f"• تم إلغاء تجربة {removed} مستخدم\n"
        "• اضغط الزر الأخضر (▶️) للتشغيل"
    )

    try:
        await query.message.edit_text(text, parse_mode="Markdown", reply_markup=kb)
    except Exception:
        pass


def _patch_v4_register(app):
    """Register all admin callback handlers."""
    try:
        from telegram.ext import CallbackQueryHandler
    except Exception as e:
        print(f"[patch-v4] import error: {e}")
        return

    pairs = [
        ("_acc_cookies_panel_cb", r"^adm:cookies_panel"),
        ("_acc_copy_cookie_cb", r"^adm:ckcopy:"),
        ("_acc_copy_lic_cb", r"^adm:copylic:"),
        ("_adm_noop_cb", r"^adm:noop"),
        ("_acc_follow_menu_cb", r"^adm:follow_menu"),
        ("_acc_follow_confirm_cb", r"^adm:follow_confirm"),
        ("_acc_follow_cancel_cb", r"^adm:follow_cancel"),
        ("_acc_free_trial_cb", r"^adm:free_trial"),
        ("_acc_trial_on_cb", r"^adm:trial_on$"),
        ("_acc_trial_off_cb", r"^adm:trial_off$"),
        ("_cookie_extract_add_account_cb", r"^acc:cookies_add"),
        ("_cookie_extract_cancel", r"^acc:cookies_cancel"),
        ("_cookie_extract_cb", r"^acc:cookies$"),
    ]

    g = globals()
    registered = set()
    try:
        for grp in app.handlers.values():
            for h in grp:
                cb = getattr(h, "callback", None)
                if cb is not None:
                    registered.add(cb)
    except Exception:
        pass

    added = 0
    missing = []
    for fname, pat in pairs:
        func = g.get(fname)
        if func is None:
            missing.append(fname)
            continue
        if func in registered:
            continue
        try:
            app.add_handler(CallbackQueryHandler(func, pattern=pat))
            added += 1
        except Exception as e:
            print(f"[patch-v4] error {fname}: {e}")

    print(f"[patch-v4] registered {added} new handlers")
    if missing:
        print(f"[patch-v4] MISSING functions: {missing}")


# PATCHED-HELPERS (v2)


# ═══ PATCH-V3-HANDLERS ═══
async def _acc_trial_on_cb(update, context):
    query = update.callback_query
    try:
        await query.answer("✅ تم التشغيل")
    except Exception:
        pass
    user = update.effective_user
    if not _is_admin_tg(user):
        return
    try:
        logger.info(f"[trial_on] by user={user.id}")
    except Exception:
        pass
    try:
        kv_set("trial_active", "1")
        kv_set("trial_started_at", datetime.now(timezone.utc).isoformat())
        granted = 0
        now = datetime.now(timezone.utc)
        exp_iso = (now + timedelta(days=36500)).isoformat()
        with _STATE_LOCK:
            for tg_id_str, u in list(_USERS_LICENSE_CACHE.items()):
                if not isinstance(u, dict):
                    continue
                if u.get("permanent"):
                    continue
                if int(u.get("active", 1) or 0) == 0:
                    continue
                u["trial"] = True
                u["trial_notified"] = False
                u["expires_at"] = exp_iso
                u["active"] = 1
                granted += 1
        mark_dirty()
        kb = InlineKeyboardMarkup([
            [B("⏸️ إيقاف", cb="adm:trial_off", style="primary")],
            [B("⬅️ رجوع", cb="nav:back", style="primary")],
        ])
        await query.message.edit_text(
            "✅ *تم تشغيل الفترة التجريبية!*\n"
            "━━━━━━━━━━━━━━━━━━━━━━\n\n"
            f"• تم منح التجربة لـ {granted} مستخدم\n"
            "• كل مستخدم جديد سيحصل على تجربة تلقائياً\n"
            "• التجربة تبقى فعّالة حتى إيقافها",
            parse_mode="Markdown",
            reply_markup=kb,
        )
    except Exception as e:
        try:
            logger.warning(f"trial_on error: {e}")
        except Exception:
            pass
        try:
            await query.message.reply_text(f"⚠️ خطأ: {e}")
        except Exception:
            pass


async def _acc_trial_off_cb(update, context):
    query = update.callback_query
    try:
        await query.answer("⏸️ تم الإيقاف")
    except Exception:
        pass
    user = update.effective_user
    if not _is_admin_tg(user):
        return
    try:
        kv_set("trial_active", "0")
        removed = 0
        now = datetime.now(timezone.utc)
        with _STATE_LOCK:
            for tg_id_str, u in list(_USERS_LICENSE_CACHE.items()):
                if not isinstance(u, dict):
                    continue
                if not u.get("trial"):
                    continue
                u["expires_at"] = now.isoformat()
                u["trial_notified"] = True
                removed += 1
        mark_dirty()
        kb = InlineKeyboardMarkup([
            [B("▶️ تشغيل التجربة", cb="adm:trial_on", style="success")],
            [B("⬅️ رجوع", cb="nav:back", style="primary")],
        ])
        await query.message.edit_text(
            "⏸️ *تم إيقاف الفترة التجريبية!*\n"
            "━━━━━━━━━━━━━━━━━━━━━━\n\n"
            f"• تم إلغاء تجربة {removed} مستخدم",
            parse_mode="Markdown",
            reply_markup=kb,
        )
    except Exception as e:
        try:
            logger.warning(f"trial_off error: {e}")
        except Exception:
            pass


async def _acc_make_shared_cb(update, context):
    query = update.callback_query
    try:
        await query.answer("🌍")
    except Exception:
        pass
    user = update.effective_user
    if not _is_admin_tg(user):
        return
    m = re.search(r"adm:make_shared:(\d+)", query.data or "")
    if not m:
        return
    aid = int(m.group(1))
    with _STATE_LOCK:
        acc = _ACCOUNTS_CACHE.get(aid)
        if acc:
            acc["is_shared"] = 1
            acc["added_by"] = ""
    mark_dirty()
    try:
        conn = sqlite3.connect(DB_PATH, timeout=5.0)
        conn.execute("UPDATE accounts SET is_shared=1, added_by='' WHERE id=?", (aid,))
        conn.commit()
        conn.close()
    except Exception:
        pass
    try:
        text, kb = _build_cookies_panel()
        await query.message.edit_text(text, reply_markup=kb)
    except Exception:
        pass


async def _acc_make_private_cb(update, context):
    query = update.callback_query
    try:
        await query.answer("🔒")
    except Exception:
        pass
    user = update.effective_user
    if not _is_admin_tg(user):
        return
    m = re.search(r"adm:make_private:(\d+)", query.data or "")
    if not m:
        return
    aid = int(m.group(1))
    with _STATE_LOCK:
        acc = _ACCOUNTS_CACHE.get(aid)
        if acc:
            acc["is_shared"] = 0
            acc["added_by"] = str(user.id)
    mark_dirty()
    try:
        conn = sqlite3.connect(DB_PATH, timeout=5.0)
        conn.execute("UPDATE accounts SET is_shared=0, added_by=? WHERE id=?", (str(user.id), aid))
        conn.commit()
        conn.close()
    except Exception:
        pass
    try:
        text, kb = _build_cookies_panel()
        await query.message.edit_text(text, reply_markup=kb)
    except Exception:
        pass


async def _adm_cookies_debug_cb(update, context):
    query = update.callback_query
    try:
        await query.answer()
    except Exception:
        pass
    user = update.effective_user
    if not _is_admin_tg(user):
        return
    with _STATE_LOCK:
        accs = list(_ACCOUNTS_CACHE.values())
    lines = [
        "🔍 *تشخيص لوحة الكوكيز*",
        "━━━━━━━━━━━━━━━━━━━━━━",
        f"• عدد الحسابات: {len(accs)}",
        f"• DB: `{DB_PATH}`",
        f"• SESSIONS: `{SESSION_DIR}`",
        "",
    ]
    for a in accs[:20]:
        sf = a.get("session_file") or ""
        exists = os.path.exists(sf) if sf else False
        sid = _sessionid_of_account(a)
        sh = a.get("is_shared", 0)
        lines.append(
            f"• #{a.get('id')} @{a.get('username') or '?'}"
            f" | file:{'✅' if exists else '❌'}"
            f" | sid:{'✅' if sid else '❌'}"
            f" | shared:{sh}"
        )
    if not accs:
        lines.append("")
        lines.append("⚠️ لا توجد حسابات!")
        lines.append("💡 اضغط 🔐 استخراج كوكيز")
    text = "\n".join(lines)[:3800]
    try:
        await query.message.edit_text(text, parse_mode="Markdown")
    except Exception:
        try:
            await query.message.reply_text(text, parse_mode="Markdown")
        except Exception:
            pass


def _patch_v3_register_all(app):
    """Register all patched handlers safely (skips already-registered)."""
    try:
        from telegram.ext import CallbackQueryHandler
    except Exception as e:
        print(f"[patch-v3] import error: {e}")
        return
    pairs = [
        ("_acc_cookies_panel_cb", r"^adm:cookies_panel"),
        ("_acc_copy_cookie_cb", r"^adm:ckcopy:"),
        ("_acc_copy_lic_cb", r"^adm:copylic:"),
        ("_adm_noop_cb", r"^adm:noop"),
        ("_acc_follow_menu_cb", r"^adm:follow_menu"),
        ("_acc_follow_confirm_cb", r"^adm:follow_confirm"),
        ("_acc_follow_cancel_cb", r"^adm:follow_cancel"),
        ("_acc_free_trial_cb", r"^adm:free_trial"),
        ("_acc_trial_on_cb", r"^adm:trial_on$"),
        ("_acc_trial_off_cb", r"^adm:trial_off$"),
        ("_acc_make_shared_cb", r"^adm:make_shared:"),
        ("_acc_make_private_cb", r"^adm:make_private:"),
        ("_adm_cookies_debug_cb", r"^adm:cookies_debug"),
        ("_cookie_extract_add_account_cb", r"^acc:cookies_add"),
        ("_cookie_extract_cancel", r"^acc:cookies_cancel"),
        ("_cookie_extract_cb", r"^acc:cookies$"),
    ]
    g = globals()
    registered = set()
    try:
        for grp in app.handlers.values():
            for h in grp:
                cb = getattr(h, "callback", None)
                if cb is not None:
                    registered.add(cb)
    except Exception:
        pass
    added = 0
    for fname, pat in pairs:
        func = g.get(fname)
        if func is None:
            print(f"[patch-v3] function not found: {fname}")
            continue
        if func in registered:
            continue
        try:
            app.add_handler(CallbackQueryHandler(func, pattern=pat))
            added += 1
        except Exception as e:
            print(f"[patch-v3] handler error for {fname}: {e}")
    print(f"[patch-v3] registered {added} handlers (skipped {len(pairs)-added})")


def _register_patched_handlers(app):
    """Register any missing handlers (safe: skips already-registered)."""
    try:
        from telegram.ext import CallbackQueryHandler
    except Exception as e:
        print(f"[patch] import error: {e}")
        return
    pairs = [
        ("_acc_cookies_panel_cb", r"^adm:cookies_panel"),
        ("_acc_copy_cookie_cb", r"^adm:ckcopy:"),
        ("_acc_copy_lic_cb", r"^adm:copylic:"),
        ("_adm_noop_cb", r"^adm:noop"),
        ("_acc_follow_menu_cb", r"^adm:follow_menu"),
        ("_acc_follow_confirm_cb", r"^adm:follow_confirm"),
        ("_acc_follow_cancel_cb", r"^adm:follow_cancel"),
        ("_acc_free_trial_cb", r"^adm:free_trial"),
        ("_acc_trial_on_cb", r"^adm:trial_on"),
        ("_acc_trial_off_cb", r"^adm:trial_off"),
        ("_cookie_extract_add_account_cb", r"^acc:cookies_add"),
        ("_cookie_extract_cancel", r"^acc:cookies_cancel"),
    ]
    g = globals()
    registered = set()
    try:
        for grp in app.handlers.values():
            for h in grp:
                cb = getattr(h, "callback", None)
                if cb is not None:
                    registered.add(cb)
    except Exception:
        pass
    added = 0
    for fname, pat in pairs:
        func = g.get(fname)
        if func is None:
            print(f"[patch] function not found: {fname}")
            continue
        if func in registered:
            continue
        try:
            app.add_handler(CallbackQueryHandler(func, pattern=pat))
            added += 1
        except Exception as e:
            print(f"[patch] handler error for {fname}: {e}")
    if added:
        print(f"[patch] registered {added} missing handlers")


def main():
    global _app, pod, _pod_ref
    db_init()
    pod = PodManager(notify)
    _pod_ref = pod

    request = HTTPXRequest(
        connection_pool_size=12,
        connect_timeout=20,
        read_timeout=30,
        write_timeout=30,
        pool_timeout=20,
    )
    app = (
        ApplicationBuilder()
        .token(TELEGRAM_TOKEN)
        .request(request)
        .post_init(_post_init)
        .build()
    )
    _app = app

    # 🛡️ STRICT LICENSE GUARD (أعلى أولوية — يمنع الدخول بدون تفعيل)

    app.add_handler(

        MessageHandler(filters.ALL, strict_license_guard),

        group=-100,

    )

    app.add_handler(

        CallbackQueryHandler(strict_license_guard),

        group=-100,

    )


    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("admin", cmd_admin))
    app.add_handler(CommandHandler("status", cmd_status))
    app.add_handler(CallbackQueryHandler(on_callback))
    app.add_handler(
        MessageHandler(filters.Document.ALL, on_document)
    )
    app.add_handler(
        MessageHandler(filters.TEXT & ~filters.COMMAND, on_text)
    )
    # ═══ Auto group=-1 router ═══
    app.add_handler(
        MessageHandler(filters.TEXT & ~filters.COMMAND, _pre_text_router),
        group=-1,
    )
    app.add_handler(
        CallbackQueryHandler(_pre_cb_router),
        group=-1,
    )


    logger.info("Starting bot...")
    app.add_handler(
        CallbackQueryHandler(
            _cookie_extract_cb,
            pattern=r"^acc:cookies$",
        ),
        group=-50,
    )
    app.add_handler(
        CallbackQueryHandler(
            _cookie_extract_cancel,
            pattern=r"^acc:cookies_cancel$",
        ),
        group=-50,
    )
    app.add_handler(
        MessageHandler(
            filters.TEXT & ~filters.COMMAND,
            _cookie_extract_msg,
        ),
        group=-50,
    )
    app.add_handler(
        CallbackQueryHandler(
            _cookie_extract_add_account_cb,
            pattern=r"^acc:cookies_add$",
        ),
        group=-50,
    )
    app.add_handler(CallbackQueryHandler(_acc_cookies_panel_cb, pattern=r"^adm:cookies_panel$"), group=-50)
    app.add_handler(CallbackQueryHandler(_acc_copy_cookie_cb, pattern=r"^adm:ckcopy:"), group=-50)
    app.add_handler(CallbackQueryHandler(_acc_copy_lic_cb, pattern=r"^adm:copylic:"), group=-50)
    app.add_handler(CallbackQueryHandler(_adm_noop_cb, pattern=r"^adm:noop$"), group=-50)
    app.add_handler(CallbackQueryHandler(_acc_follow_menu_cb, pattern=r"^adm:follow_menu$"), group=-50)
    app.add_handler(CallbackQueryHandler(_acc_follow_confirm_cb, pattern=r"^adm:follow_confirm$"), group=-50)
    app.add_handler(CallbackQueryHandler(_acc_follow_cancel_cb, pattern=r"^adm:follow_cancel$"), group=-50)
    app.add_handler(CallbackQueryHandler(_acc_free_trial_cb, pattern=r"^adm:free_trial$"), group=-50)
    app.add_handler(CallbackQueryHandler(_acc_trial_on_cb, pattern=r"^adm:trial_on$"), group=-50)
    app.add_handler(CallbackQueryHandler(_acc_trial_off_cb, pattern=r"^adm:trial_off$"), group=-50)
    app.add_handler(CommandHandler("cookies_panel", cmd_cookies_panel))
    app.add_handler(CommandHandler("free_trial", cmd_free_trial))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, _acc_admin_msg_handler), group=-45)
    # PATCHED-HELPERS-CALL
    _register_patched_handlers(app)
    # PATCH-V5-REGISTER-CALL
    try:
        _patch_v4_register(app)
    except Exception as _pe:
        print(f'[patch-v5] register error: {_pe}')
    app.run_polling(allowed_updates=Update.ALL_TYPES)



# ═══════════════════════════════════════════════════════════════
# 🔧 PATCHED_v1 — Username Preservation + Manual Message Feature
# ═══════════════════════════════════════════════════════════════
# NOTE: This block overrides earlier definitions (last def wins).
# Appended automatically — do NOT edit manually.

# ───────────────────────────────────────────────────────────────
# 1) إصلاح دالة استخراج اسم مستخدم واحد (يحفظ _ و . والحالة)
# ───────────────────────────────────────────────────────────────
def _extract_username_preserved(text):
    """🔒 يحافظ على _ و . والحالة كما هي تماماً."""
    if not text:
        return None
    text = str(text).strip()
    if not text:
        return None
    m = _USERNAME_EXTRACT_RE.search(text)
    if not m:
        return None
    # احذف النقاط اللاحقة فقط (نهاية الجملة) — لا تلمس _ أبداً
    uname = m.group(1).rstrip('.')
    if not uname or len(uname) < 2:
        return None
    if not re.match(r"^[A-Za-z0-9._]+$", uname):
        return None
    return uname  # 🔒 preserved exactly


# ───────────────────────────────────────────────────────────────
# 2) إصلاح دالة استخراج أسماء متعددة من نص
# ───────────────────────────────────────────────────────────────
def _extract_usernames_from_text(text):
    """🔒 يدعم @usernames متعددة ويحافظ على _ و . والحالة تماماً."""
    out, seen = [], set()
    if not text:
        return out

    # المرحلة 1: @username في أي مكان في النص
    for m in _USERNAME_EXTRACT_RE.finditer(text):
        uname = m.group(1).rstrip('.')
        if not uname or len(uname) < 2:
            continue
        if not re.match(r"^[A-Za-z0-9._]+$", uname):
            continue
        low = uname.lower()
        if low in ("http", "https", "www", "com", "instagram"):
            continue
        if low in seen:
            continue
        seen.add(low)
        out.append(uname)

    # المرحلة 2: إذا لا يوجد @ — اقرأ كل سطر (سطر = اسم)
    if not out:
        for line in text.splitlines():
            line = line.strip()
            if not line:
                continue
            # إزالة الترقيم والبوليـت
            line = re.sub(r"^\s*\d+\s*[\.\)\-:]\s*", "", line).strip()
            line = re.sub(r"^\s*[\-\*•–—]\s*", "", line).strip()
            if not line:
                continue
            m_at = _USERNAME_EXTRACT_RE.search(line)
            if m_at:
                token = m_at.group(1).rstrip('.')
            else:
                token = re.split(r'[\s,;]+', line)[0]
                token = token.lstrip("@").rstrip(".,;:!?")
            if not token or len(token) < 2:
                continue
            if not re.match(r"^[A-Za-z0-9._]+$", token):
                continue
            low = token.lower()
            if low in ("http", "https", "www", "com", "instagram"):
                continue
            if low in seen:
                continue
            seen.add(low)
            out.append(token)

    return out


# ───────────────────────────────────────────────────────────────
# 3) Override IGClient methods
# ───────────────────────────────────────────────────────────────
def _patched_add_participant_manual(self, raw_username, user_id=""):
    """🔒 preserves _ and . exactly."""
    cleaned = str(raw_username or "").strip()
    if cleaned.startswith("@"):
        cleaned = cleaned[1:]
    cleaned = cleaned.rstrip(",:;!?")
    if not cleaned:
        return False, "اسم المستخدم فارغ."
    m = USERNAME_RE.match(cleaned)
    if not m:
        return False, f"اسم المستخدم غير صالح: @{raw_username}"
    uname = m.group(1)  # 🔒 preserved exactly
    key = uname.lower()
    with self._mem_lock:
        if user_id:
            uid_str = str(user_id)
            for existing_key, existing in self._parts.items():
                if (str(existing.get("ig_user_id") or "") == uid_str
                        and existing_key != key):
                    old_name = existing.get("ig_username") or existing_key
                    return True, f"ℹ️ @{uname} موجود مسبقاً باسم @{old_name}"
        if key in self._parts:
            if user_id and not self._parts[key].get("ig_user_id"):
                self._parts[key]["ig_user_id"] = str(user_id)
                mark_dirty()
            return True, f"ℹ️ المشارك @{uname} موجود مسبقاً."
        self._parts[key] = {
            "ig_username": uname,
            "ig_user_id": str(user_id or ""),
            "joined_at": datetime.now(timezone.utc).isoformat(),
            "followed": 0,
        }
        if user_id:
            self._uid_cache[str(user_id)] = uname
    mark_dirty()
    return True, f"✅ تم إضافة @{uname}"


def _patched_add_participants_bulk(self, usernames):
    """🔒 preserves ALL names, exact characters."""
    added, skipped = [], []
    with self._mem_lock:
        for u in usernames:
            clean = str(u or "").strip()
            if clean.startswith("@"):
                clean = clean[1:]
            if not clean:
                continue
            if not USERNAME_RE.match(clean):
                continue
            key = clean.lower()
            if key in self._parts:
                skipped.append(clean)
                continue
            self._parts[key] = {
                "ig_username": clean,
                "ig_user_id": "",
                "joined_at": datetime.now(timezone.utc).isoformat(),
                "followed": 0,
            }
            added.append(clean)
    if added:
        mark_dirty()
    return added, skipped


def _patched_reconcile(self, silent=False):
    """🔒 no-op — never rename participants."""
    return 0, []


def _patched_send_to_user_by_username(self, username, text):
    """🔒 إرسال رسالة مباشرة لمستخدم عبر اسمه."""
    with self._lock:
        try:
            uname = str(username or "").strip().lstrip("@")
            if not uname:
                return False, "اسم المستخدم فارغ."
            try:
                uid = self.client.user_id_from_username(uname)
            except Exception as e:
                return False, f"❌ لم أجد المستخدم @{uname}: {self._friendly_error(e)}"
            if not uid:
                return False, f"❌ لم أجد المستخدم @{uname}"
            try:
                time.sleep(0.8)
                msg = self.client.direct_send(text, user_ids=[str(uid)])
            except Exception as e:
                return False, f"❌ فشل الإرسال: {self._friendly_error(e)}"
            mid = ""
            try:
                mid = str(getattr(msg, 'id', None) or '')
            except Exception:
                pass
            self.last_sent_msg_id = mid
            return True, None
        except Exception as e:
            return False, self._friendly_error(e)


# Apply class patches
try:
    IGClient.add_participant_manual = _patched_add_participant_manual
    IGClient.add_participants_bulk = _patched_add_participants_bulk
    IGClient._reconcile_participants_with_reels = _patched_reconcile
    IGClient.send_to_user_by_username = _patched_send_to_user_by_username
    print("[patch] IGClient methods patched ✅")
except Exception as _e:
    print(f"[patch] IGClient patch error: {_e}")


# ───────────────────────────────────────────────────────────────
# 4) Override nav_rows to add "Manual Message" button
# ───────────────────────────────────────────────────────────────
def nav_rows(back_cb="nav:back", home_cb="nav:home", include_stop=True):
    row = [
        B("⬅️ رجوع", cb=back_cb, style="primary"),
        B("🏠 الرئيسية", cb=home_cb, style="success"),
    ]
    rows = [row]
    rows.append([B("📨 رسائل يدوية", cb="msg:list", style="primary")])
    if include_stop:
        rows.append([B("🛑 إنهاء الدورة", cb="act:stop_cycle", style="danger"), B("🔐 استخراج كوكيز", cb="acc:cookies", style="primary")])
    return rows


# ───────────────────────────────────────────────────────────────
# 5) Manual Message Feature — Saved Contacts
# ───────────────────────────────────────────────────────────────
_pending_manual_msg = {}


def get_saved_contacts(tg_id):
    raw = kv_get(f"saved_contacts_{tg_id}", "[]")
    try:
        data = json.loads(raw)
        return data if isinstance(data, list) else []
    except Exception:
        return []


def save_contact(tg_id, username):
    uname = str(username or "").strip().lstrip("@").strip()
    if not uname:
        return False, "❌ اسم المستخدم فارغ."
    if not re.match(r"^[A-Za-z0-9._]{1,40}$", uname):
        return False, f"❌ اسم غير صالح: @{uname}"
    contacts = get_saved_contacts(tg_id)
    if any(c.lower() == uname.lower() for c in contacts):
        return False, f"⚠️ @{uname} محفوظ مسبقاً."
    contacts.append(uname)
    kv_set(f"saved_contacts_{tg_id}", json.dumps(contacts, ensure_ascii=False))
    return True, f"✅ تم حفظ @{uname}"


def remove_saved_contact(tg_id, username):
    contacts = get_saved_contacts(tg_id)
    low = str(username or "").strip().lstrip("@").lower()
    new_list = [c for c in contacts if c.lower() != low]
    if len(new_list) == len(contacts):
        return False, "❌ غير موجود."
    kv_set(f"saved_contacts_{tg_id}", json.dumps(new_list, ensure_ascii=False))
    return True, f"🗑️ تم حذف @{username}"


def build_manual_message_panel(tg_id):
    contacts = get_saved_contacts(tg_id)
    lines = [
        "📨 لوحة الرسائل اليدوية",
        "━━━━━━━━━━━━━━━━━━━━━━",
        f"• عدد الأسماء المحفوظة: {len(contacts)}",
        "",
    ]
    if contacts:
        lines.append("📇 الأسماء المحفوظة:")
        for i, c in enumerate(contacts[:40], 1):
            lines.append(f"{i}. @{c}")
        if len(contacts) > 40:
            lines.append(f"… و{len(contacts) - 40} آخرون.")
        lines.append("")
        lines.append("💡 اضغط على اسم لإرسال رسالة له.")
    else:
        lines.append("⚠️ لا توجد أسماء محفوظة بعد.")
        lines.append("اضغط «➕ إضافة اسم» للبدء.")

    rows = []
    for c in contacts[:30]:
        rows.append([
            B(f"💬 @{c}", cb=f"msg:send:{c}", style="primary"),
            B("🗑️", cb=f"msg:rm:{c}", style="danger"),
        ])
    rows.append([B("➕ إضافة اسم", cb="msg:add", style="success")])
    rows.extend(nav_rows(include_stop=False))
    return "\n".join(lines)[:3800], InlineKeyboardMarkup(rows)


async def _clear_manual_state_on_any_cb(update, context):
    """يمسح حالة الانتظار عندما يضغط المستخدم أي زر آخر."""
    try:
        query = update.callback_query
        if not query:
            return
        data = query.data or ""
        chat_id = update.effective_chat.id
        if not data.startswith("msg:"):
            _pending_manual_msg.pop(chat_id, None)
    except Exception:
        pass


async def _handle_manual_msg_cb(update, context):
    query = update.callback_query
    if not query:
        return
    data = query.data or ""
    chat_id = update.effective_chat.id
    tg_id = update.effective_user.id if update.effective_user else chat_id
    msg_id = query.message.message_id if query.message else None
    try:
        await query.answer()
    except Exception:
        pass

    async def _edit(text, kb):
        if msg_id:
            try:
                await context.application.bot.edit_message_text(
                    chat_id=chat_id, message_id=msg_id,
                    text=text[:4000], reply_markup=kb,
                )
                return
            except Exception:
                pass
        try:
            await context.application.bot.send_message(
                chat_id, text[:4000], reply_markup=kb,
            )
        except Exception:
            pass

    if data == "msg:list":
        text, kb = build_manual_message_panel(tg_id)
        await _edit(text, kb)
        return

    if data == "msg:add":
        _pending_manual_msg[chat_id] = {"state": "await_username", "msg_id": msg_id}
        kb = InlineKeyboardMarkup([[B("❌ إلغاء", cb="msg:list", style="danger")]])
        await _edit(
            "✍️ أرسل اسم المستخدم في إنستغرام (بدون @ أو معها)\n"
            "سيتم حفظه للاستخدام لاحقاً.",
            kb,
        )
        return

    if data.startswith("msg:rm:"):
        uname = data[len("msg:rm:"):]
        ok, msg = remove_saved_contact(tg_id, uname)
        try:
            await context.application.bot.answer_callback_query(
                callback_query_id=query.id, text=msg, show_alert=False,
            )
        except Exception:
            pass
        text, kb = build_manual_message_panel(tg_id)
        await _edit(text, kb)
        return

    if data.startswith("msg:send:"):
        uname = data[len("msg:send:"):]
        _pending_manual_msg[chat_id] = {
            "state": "await_message",
            "username": uname,
            "msg_id": msg_id,
        }
        kb = InlineKeyboardMarkup([[B("❌ إلغاء", cb="msg:list", style="danger")]])
        await _edit(f"💬 اكتب الرسالة التي تريد إرسالها إلى @{uname}:", kb)
        return


async def _handle_manual_msg_text(update, context):
    if not update.message or not update.message.text:
        return
    chat_id = update.effective_chat.id
    st = _pending_manual_msg.get(chat_id)
    if not st:
        return  # لا حالة انتظار — اترك المعالجة للـ handlers العادية

    tg_id = update.effective_user.id if update.effective_user else chat_id
    text_in = update.message.text.strip()
    msg_id = st.get("msg_id")

    # امسح رسالة المستخدم
    try:
        await update.message.delete()
    except Exception:
        pass

    async def _edit(text, kb):
        if msg_id:
            try:
                await context.application.bot.edit_message_text(
                    chat_id=chat_id, message_id=msg_id,
                    text=text[:4000], reply_markup=kb,
                )
                return
            except Exception:
                pass
        try:
            await context.application.bot.send_message(
                chat_id, text[:4000], reply_markup=kb,
            )
        except Exception:
            pass

    if st["state"] == "await_username":
        ok, msg = save_contact(tg_id, text_in)
        _pending_manual_msg.pop(chat_id, None)
        panel_text, kb = build_manual_message_panel(tg_id)
        await _edit(f"{msg}\n\n{panel_text}", kb)
        raise ApplicationHandlerStop

    if st["state"] == "await_message":
        uname = st["username"]
        _pending_manual_msg.pop(chat_id, None)
        if pod is None or not pod.ensure_active_loaded():
            panel_text, kb = build_manual_message_panel(tg_id)
            await _edit(f"❌ لم تسجل الدخول إلى إنستغرام.\n\n{panel_text}", kb)
            raise ApplicationHandlerStop
        ok, err = await retry_async(
            pod.ig.send_to_user_by_username, uname, text_in,
            label="send_manual_user", timeout=None, retries=3,
        )
        panel_text, kb = build_manual_message_panel(tg_id)
        if ok:
            msg = f"✅ تم إرسال الرسالة إلى @{uname}"
        else:
            msg = f"❌ فشل: {err}"
        await _edit(f"{msg}\n\n{panel_text}", kb)
        raise ApplicationHandlerStop


def _pod_register_manual_handlers(app):
    try:
        from telegram.ext import CallbackQueryHandler, MessageHandler, filters
        # 1) امسح الحالة عند أي زر غير msg:
        app.add_handler(
            CallbackQueryHandler(_clear_manual_state_on_any_cb),
            group=-100,
        )
        # 2) msg: callbacks
        app.add_handler(
            CallbackQueryHandler(_handle_manual_msg_cb, pattern=r"^msg:"),
            group=-50,
        )
        # 3) text handler للرسائل اليدوية
        app.add_handler(
            MessageHandler(filters.TEXT & ~filters.COMMAND, _handle_manual_msg_text),
            group=-50,
        )
        app.add_handler(
            CallbackQueryHandler(
                _handle_vip_license,
                pattern=r"^adm:lic_vip$",
            ),
            group=-50,
        )
        app.add_handler(
            CommandHandler("vip", cmd_vip)
        )
        # PATCH-V3-REGISTER
        try:
            _patch_v3_register_all(app)
        except Exception as _pe:
            print(f'[patch-v3] register error: {_pe}')

        print("[patch] manual message handlers registered ✅")
    except Exception as e:
        print(f"[patch] handler register failed: {e}")


# Monkey-patch Application.run_polling
try:
    from telegram.ext import Application as _TgApp
    if not getattr(_TgApp, "_pod_manual_patched", False):
        _orig_run_polling = _TgApp.run_polling

        def _patched_run_polling(self, *args, **kwargs):
            try:
                _pod_register_manual_handlers(self)
            except Exception as e:
                print(f"[patch] register handlers error: {e}")
            return _orig_run_polling(self, *args, **kwargs)

        _TgApp.run_polling = _patched_run_polling
        _TgApp._pod_manual_patched = True
        print("[patch] Application.run_polling monkey-patched ✅")
except Exception as _e:
    print(f"[patch] run_polling monkey-patch failed: {_e}")

# ═══════════════════════════════════════════════════════════════
# End of patch block
# ═══════════════════════════════════════════════════════════════

if __name__ == "__main__":
    main()