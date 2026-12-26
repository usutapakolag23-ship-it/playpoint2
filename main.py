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
from telegram.constants import ParseMode
from telegram.request import HTTPXRequest
from telegram.ext import (
    ApplicationBuilder,
    CommandHandler,
    MessageHandler,
    CallbackQueryHandler,
    filters,
    ContextTypes,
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
            return InlineKeyboardButton(style=style, **kwargs)
        except TypeError:
            return InlineKeyboardButton(**kwargs)
    return InlineKeyboardButton(**kwargs)


def nav_rows(back_cb="nav:back", home_cb="nav:home", include_stop=True):
    row = [
        B("⬅️ رجوع", cb=back_cb, style="primary"),
        B("🏠 الرئيسية", cb=home_cb, style="success"),
    ]
    rows = [row]
    if include_stop:
        rows.append([B("🛑 إنهاء الدورة", cb="act:stop_cycle", style="danger")])
    return rows


def html_escape(s):
    if s is None:
        return ""
    s = str(s)
    return (s.replace("&", "&amp;")
             .replace("<", "&lt;")
             .replace(">", "&gt;"))


def code(s):
    """للنسخ السهل في تيليجرام"""
    return f"<code>{html_escape(s)}</code>"


# ═══════════════════════════════════════════════════════════════
#  الإعدادات
# ═══════════════════════════════════════════════════════════════

TELEGRAM_TOKEN = os.getenv("TELEGRAM_TOKEN", "123456:ABC-DEF...")
ENV_ADMIN_IDS = [
    int(x) for x in os.getenv("ADMIN_IDS", "111111111").split(",")
    if x.strip()
]
OWNER_CONTACT = os.getenv("OWNER_CONTACT", "@YourAdminUsername")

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

MAX_RETRIES = int(os.getenv("MAX_RETRIES", "2"))
LOGIN_TIMEOUT = int(os.getenv("LOGIN_TIMEOUT", "35"))
NET_TIMEOUT = int(os.getenv("NET_TIMEOUT", "9"))
THREADS_CACHE_TTL = int(os.getenv("THREADS_CACHE_TTL", "180"))
CHECK_CONCURRENCY = int(os.getenv("CHECK_CONCURRENCY", "5"))

_JSON_LOCK = threading.Lock()
_STATE_LOCK = threading.RLock()
_PERSIST_LOCK = threading.Lock()
_persist_event = threading.Event()
_persist_started = False

_KV_CACHE = {}
_ADMINS_CACHE = set(ENV_ADMIN_IDS)          # كل الأدمينات (كامل + قراءة)
_READONLY_ADMINS_CACHE = set()              # أدمينات القراءة فقط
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


# ═══════════════════════════════════════════════════════════════
#  KV + License + Admins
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


def is_admin(user_id):
    return user_id in _ADMINS_CACHE


def is_readonly_admin(user_id):
    return user_id in _READONLY_ADMINS_CACHE and not is_owner(user_id)


def is_full_admin(user_id):
    """Owner أو أدمين كامل (ليس قراءة فقط)."""
    return is_owner(user_id) or (is_admin(user_id) and not is_readonly_admin(user_id))


def add_admin_by_id(tg_id, readonly=False):
    """إضافة أدمين جديد بالـ ID. يعيد (ok, msg)."""
    try:
        tid = int(tg_id)
    except Exception:
        return False, "❌ ID غير صالح."
    if tid <= 0:
        return False, "❌ ID غير صالح."
    if tid in ENV_ADMIN_IDS:
        return False, "⚠️ هذا المالك الأساسي."
    with _STATE_LOCK:
        if tid in _ADMINS_CACHE and not readonly:
            return False, "⚠️ هذا المستخدم أدمين بالفعل."
        _ADMINS_CACHE.add(tid)
        if readonly:
            _READONLY_ADMINS_CACHE.add(tid)
        else:
            _READONLY_ADMINS_CACHE.discard(tid)
    _sync_admin_kv()
    mark_dirty()
    if readonly:
        return True, f"✅ تم إضافة {code(tid)} كأدمين قراءة فقط."
    return True, f"✅ تم إضافة {code(tid)} كأدمين كامل."


def remove_admin_by_id(tg_id):
    try:
        tid = int(tg_id)
    except Exception:
        return False, "❌ ID غير صالح."
    if tid in ENV_ADMIN_IDS:
        return False, "⚠️ لا يمكن حذف المالك الأساسي."
    with _STATE_LOCK:
        if tid not in _ADMINS_CACHE:
            return False, "⚠️ هذا المستخدم ليس أدمين."
        _ADMINS_CACHE.discard(tid)
        _READONLY_ADMINS_CACHE.discard(tid)
    _sync_admin_kv()
    mark_dirty()
    return True, f"🗑️ تم حذف {code(tid)} من الأدمينات."


def _sync_admin_kv():
    with _STATE_LOCK:
        admins = sorted(_ADMINS_CACHE)
        extra = [a for a in admins if a not in ENV_ADMIN_IDS]
        ro = sorted(_READONLY_ADMINS_CACHE)
        _KV_CACHE["extra_admins"] = json.dumps(extra)
        _KV_CACHE["readonly_admins"] = json.dumps(ro)


def _reload_admins_and_tg():
    global _TG_USERS_CACHE
    with _STATE_LOCK:
        _ADMINS_CACHE.clear()
        _ADMINS_CACHE.update(ENV_ADMIN_IDS)
        _READONLY_ADMINS_CACHE.clear()
        try:
            for x in json.loads(_KV_CACHE.get("extra_admins", "[]")):
                _ADMINS_CACHE.add(int(x))
        except Exception:
            pass
        try:
            for x in json.loads(_KV_CACHE.get("readonly_admins", "[]")):
                tid = int(x)
                _READONLY_ADMINS_CACHE.add(tid)
                _ADMINS_CACHE.add(tid)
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


def _normalize_license_code(code_str: str) -> str:
    if not code_str:
        return ""
    s = str(code_str).strip()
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
        c = (r.get("code") or "").strip().upper()
        if not c:
            continue
        out[c] = {
            "code": c,
            "days": int(r.get("days", 0) or 0),
            "permanent": bool(r.get("permanent")),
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
            "activated_at": r.get("activated_at") or "",
            "active": int(r.get("active", 1) or 0),
        }
    return out


def create_license(days, permanent, code_str="", created_by=""):
    c = (code_str or "").strip().upper() or _gen_license_code()
    cn = _normalize_license_code(c)
    if not cn:
        return False, "كود فارغ."
    with _STATE_LOCK:
        if cn in _LICENSES_CACHE:
            return False, f"⚠️ الكود موجود: {cn}"
        _LICENSES_CACHE[cn] = {
            "code": cn,
            "days": int(days or 0),
            "permanent": bool(permanent),
            "used_by": "",
            "used_at": "",
            "created_at": datetime.now(timezone.utc).isoformat(),
            "created_by": str(created_by or ""),
        }
    mark_dirty()
    return True, cn


def delete_unused_licenses():
    removed = 0
    with _STATE_LOCK:
        for c in list(_LICENSES_CACHE.keys()):
            if not _LICENSES_CACHE[c].get("used_by"):
                del _LICENSES_CACHE[c]
                removed += 1
    if removed:
        mark_dirty()
    return removed


def redeem_license(tg_id, code_str, username="", first_name=""):
    cn = _normalize_license_code(code_str)
    if not cn:
        return False, "❌ الكود فارغ."
    with _STATE_LOCK:
        lic = _LICENSES_CACHE.get(cn)
        if not lic:
            for k, v in _LICENSES_CACHE.items():
                if _normalize_license_code(k) == cn:
                    lic = v
                    cn = k
                    break
        if not lic:
            return False, "❌ كود التفعيل غير موجود."
        if lic.get("used_by") and str(lic.get("used_by")) != str(tg_id):
            return False, "⚠️ هذا الكود مستخدم."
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
            "activated_at": (cur or {}).get("activated_at") or now.isoformat(),
            "active": 1,
        }
    mark_dirty()
    if perm:
        return True, "✅ تم التفعيل! صلاحيتك دائمة."
    return True, f"✅ تم التفعيل! صلاحيتك لمدة {int(lic.get('days', 0))} يوم."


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
    mark_dirty()
    return True, f"✅ تم تمديد الصلاحية {days} يوم."


def user_license_status(tg_id):
    if is_owner(tg_id):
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
    if st["reason"] == "owner":
        return "👑 أنت المالك — صلاحيتك دائمة."
    if not st["allowed"]:
        return "🔐 لا توجد صلاحية نشطة. أدخل كود تفعيل."
    info = st["info"]
    if info.get("permanent"):
        return (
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
    return True, f"🗑️ تم حذف {name}."


def block_user_license(tg_id, block):
    key = str(tg_id)
    with _STATE_LOCK:
        u = _USERS_LICENSE_CACHE.get(key)
        if not u:
            return False, "المستخدم غير موجود."
        u["active"] = 0 if block else 1
    mark_dirty()
    return True, ("🚫 تم الحظر." if block else "✅ تم فك الحظر.")


def make_user_permanent(tg_id):
    key = str(tg_id)
    with _STATE_LOCK:
        u = _USERS_LICENSE_CACHE.get(key)
        if not u:
            return False, "المستخدم غير موجود."
        u["permanent"] = True
        u["expires_at"] = ""
    mark_dirty()
    return True, "♾️ صلاحية دائمة."


def get_all_users_snapshot():
    with _STATE_LOCK:
        return dict(_USERS_LICENSE_CACHE)


def get_all_licenses_snapshot():
    with _STATE_LOCK:
        return dict(_LICENSES_CACHE)


def get_all_accounts_snapshot():
    with _STATE_LOCK:
        return [dict(v) for v in _ACCOUNTS_CACHE.values()]


# ═══════════════════════════════════════════════════════════════
#  SQLite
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
                permanent INTEGER DEFAULT 0, used_by TEXT DEFAULT '',
                used_at TEXT DEFAULT '', created_at TEXT DEFAULT '',
                created_by TEXT DEFAULT ''
            );
            CREATE TABLE IF NOT EXISTS users_license (
                tg_id TEXT PRIMARY KEY, username TEXT DEFAULT '',
                first_name TEXT DEFAULT '', expires_at TEXT DEFAULT '',
                permanent INTEGER DEFAULT 0, activated_at TEXT DEFAULT '',
                active INTEGER DEFAULT 1
            );
        """
        )
        conn.commit()
    finally:
        conn.close()
    pg_init()
    reload_all_caches()


# ═══════════════════════════════════════════════════════════════
#  Progress + Regex
# ═══════════════════════════════════════════════════════════════

def make_progress_bar(current, total, width=12):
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

REEL_URL_RE = re.compile(
    r"(?:https?://)?(?:www\.|m\.)?instagram\.com/(?:reel|reels|p|tv)/([A-Za-z0-9_-]{5,30})",
    re.IGNORECASE,
)
RELATIVE_REEL_RE = re.compile(
    r"/(?:reel|reels|tv)/([A-Za-z0-9_-]{5,30})", re.IGNORECASE
)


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


def _get_reply_to_id(m):
    try:
        reply_obj = getattr(m, 'reply', None)
        if reply_obj is not None:
            rtm = getattr(reply_obj, 'replied_to_message', None)
            if rtm is not None:
                rid = getattr(rtm, 'id', None) or getattr(rtm, 'item_id', None)
                if rid:
                    return str(rid)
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
    return False


def _extract_usernames_from_text(text):
    """يستخرج أسماء المستخدمين من نص (مرقّم أو غير مرقّم، بـ @ أو بدون)."""
    out, seen = [], set()
    for line in (text or "").splitlines():
        line = line.strip()
        if not line:
            continue
        line = re.sub(r"^\s*\d+\s*[\.\)\-:]\s*", "", line).strip()
        line = re.sub(r"^\s*[\-\*•–—]\s*", "", line).strip()
        m = BULK_NAME_RE.match(line)
        if not m:
            continue
        uname = m.group(1).strip().rstrip(".,;:!?")
        if not uname or len(uname) < 2:
            continue
        low = uname.lower()
        if low in ("http", "https", "www", "com", "instagram"):
            continue
        if low in seen:
            continue
        seen.add(low)
        out.append(uname)
    return out


# ═══════════════════════════════════════════════════════════════
#  IG wrapper
# ═══════════════════════════════════════════════════════════════

def _new_client():
    c = Client()
    c.delay_range = [IG_DELAY_MIN, IG_DELAY_MAX]
    try:
        c.request_timeout = 6
    except Exception:
        pass
    try:
        c.set_retry_config(
            private_transport="requests", max_attempts=1,
            delay_min=0, delay_max=0,
        )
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
        if "logged out" in low:
            return "❌ الجلسة ملغاة."
        if "challenge" in low or "bloks" in low:
            return "APPROVAL_NEEDED: تحقق مطلوب."
        if "two-factor" in low:
            return "2FA مطلوب."
        if "login_required" in low or "login required" in low:
            return "انتهت صلاحية الجلسة."
        if "please wait" in low:
            return "تقييد مؤقت."
        if "timeout" in low:
            return "انتهت مهلة الاتصال."
        return f"فشل: {msg}"

    def _reset_local(self):
        self.logged_in = False
        self.me_username = None
        self.last_sent_msg_id = ""
        self.client = _new_client()
        self._apply_device()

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
            except Exception:
                self.client.set_settings(data)
            self._apply_device()
            uname = data.get("username") or fallback_username or ""
            self.me_username = uname or None
            has_auth = (
                bool(data.get("cookies"))
                or bool((data.get("authorization_data") or {}).get("ds_user_id"))
                or bool(data.get("uuids"))
            )
            self.logged_in = bool(uname) or has_auth
            return self.logged_in
        except Exception:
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
                        return True, f"تم الدخول إلى @{uname}"
                    except ChallengeRequired:
                        return False, "APPROVAL_NEEDED"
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
                mid = str(getattr(msg, 'id', None) or '')
                self.last_sent_msg_id = mid
                return True, None
            except Exception as e:
                self.last_sent_msg_id = ""
                return False, self._friendly_error(e)

    def send_direct(self, user_id, text):
        with self._lock:
            try:
                self.client.direct_send(text, user_ids=[int(user_id)])
                return True, None
            except Exception as e:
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
                code_v = getattr(info, "code", None)
                owner = getattr(getattr(info, "user", None), "username", None)
                return (code_v, owner), None
            except Exception as e:
                return None, self._friendly_error(e)

    def follow_user(self, user_id):
        with self._lock:
            try:
                self.client.user_follow(user_id)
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
        with self._lock:
            try:
                self.client.media_like(media_pk)
                return True, None
            except Exception as e:
                return False, self._friendly_error(e)

    def get_comments(self, media_pk):
        with self._lock:
            try:
                return self.client.media_comments(media_pk, amount=0), None
            except LoginRequired:
                self.logged_in = False
                return None, "انتهت صلاحية الجلسة."
            except PleaseWaitFewMinutes:
                return None, "تم تقييد الطلبات."
            except MediaNotFound:
                return None, "الريل غير موجود."
            except Exception as e:
                return None, self._friendly_error(e)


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


async def retry_async(fn, *args, retries=None, label="op", **kwargs):
    n = retries if retries is not None else MAX_RETRIES
    last_err = None
    for i in range(n):
        try:
            res = await asyncio.wait_for(
                asyncio.to_thread(fn, *args, **kwargs), timeout=NET_TIMEOUT
            )
            if isinstance(res, tuple) and len(res) == 2:
                value, err = res
                if not err:
                    return value, None
                last_err = f"{label}: {err}"
            else:
                return res, None
        except asyncio.TimeoutError:
            last_err = f"{label}: مهلة"
        except Exception as e:
            last_err = f"{label}: {e}"
        if i < n - 1:
            await asyncio.sleep(0.3)
    return None, last_err or f"{label}: فشل"


# ═══════════════════════════════════════════════════════════════
#  PodManager (مُعدَّل للمراحل + فصل الدورات)
# ═══════════════════════════════════════════════════════════════

class PodManager:
    def __init__(self, notify_fn):
        self.notify = notify_fn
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

        self._prog_title = ""
        self._prog_cur = 0
        self._prog_total = 0
        self._prog_last_ts = 0.0
        self._prog_last_pct = -1
        self._prog_msg_id = None
        self._prog_chat_id = None
        self._prog_owner = None   # ← صاحب الدورة

        self._bot_msg_ids = set()
        self._prompt_msg_id = None
        self._reel_prompt_msg_id = None
        self._cycle_owner_tg = None
        self._cycle_owner_name = ""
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
        return {"participants": p, "reels": r, "followed": f}

    def get_progress_text(self):
        if self._prog_total > 0:
            return (
                f"⏳ {self._prog_title}\n"
                f"{make_progress_bar(self._prog_cur, self._prog_total)}"
            )
        return ""

    # ═══ Cycle ownership ═══
    def set_cycle_owner(self, tg_id, name=""):
        self._cycle_owner_tg = tg_id
        self._cycle_owner_name = name or ""
        if tg_id:
            kv_set("cycle_owner", tg_id)

    def get_cycle_owner(self):
        if self._cycle_owner_tg:
            return self._cycle_owner_tg
        v = kv_get("cycle_owner", "")
        try:
            return int(v) if v else None
        except Exception:
            return None

    def is_cycle_owner(self, tg_id):
        owner = self.get_cycle_owner()
        if owner is None:
            return True
        return int(owner) == int(tg_id)

    def clear_cycle_owner(self):
        self._cycle_owner_tg = None
        self._cycle_owner_name = ""
        kv_set("cycle_owner", "")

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
                chat_id, f"{title}\n{make_progress_bar(0, 1)}",
                parse_mode=ParseMode.HTML,
            )
            self._prog_msg_id = m.message_id
        except Exception:
            self._prog_msg_id = None

    async def _prog_msg_edit(self, text):
        if not self._prog_msg_id or not self._prog_chat_id:
            return
        try:
            await _app.bot.edit_message_text(
                chat_id=self._prog_chat_id,
                message_id=self._prog_msg_id,
                text=text[:4000],
                parse_mode=ParseMode.HTML,
            )
        except Exception:
            pass

    async def start_progress(self, chat_id, title):
        self._prog_title = title
        self._prog_cur = 0
        self._prog_total = 1
        self._prog_last_ts = time.time()
        self._prog_last_pct = 0
        self._prog_owner = chat_id
        await self._prog_msg_create(chat_id, title)
        self.schedule_refresh_panels(seed_chat_id=chat_id)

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
        self.schedule_refresh_panels()

    async def finish_progress(self, text=""):
        self._prog_title = ""
        self._prog_cur = 0
        self._prog_total = 0
        self._prog_last_ts = 0.0
        self._prog_last_pct = -1
        if self._prog_msg_id and self._prog_chat_id:
            try:
                await _app.bot.edit_message_text(
                    chat_id=self._prog_chat_id,
                    message_id=self._prog_msg_id,
                    text=f"✅ اكتمل\n{make_progress_bar(100, 100)}",
                    parse_mode=ParseMode.HTML,
                )
            except Exception:
                pass
            msg_id = self._prog_msg_id
            chat_id = self._prog_chat_id
            self._prog_msg_id = None
            self._prog_chat_id = None

            async def _del():
                await asyncio.sleep(3)
                try:
                    await _app.bot.delete_message(
                        chat_id=chat_id, message_id=msg_id
                    )
                except Exception:
                    pass
            asyncio.create_task(_del())
        self.schedule_refresh_panels()

    def _new_session_path(self):
        ts = int(time.time() * 1000)
        rnd = secrets.token_hex(3)
        return os.path.join(SESSION_DIR, f"acc_{ts}_{rnd}.json")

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
        if viewer_tg_id is None or is_owner(viewer_tg_id) or is_full_admin(viewer_tg_id):
            return accounts
        return accounts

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
            return True, f"✅ النشط: @{self.ig.me_username or acc['username']}"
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
            return True, f"✅ النشط: @{uname}"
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

    def delete_account(self, aid, requester_tg_id=None):
        try:
            aid = int(aid)
        except Exception:
            return False, "رقم غير صالح."
        acc = self.get_account(aid)
        if not acc:
            return False, "الحساب غير موجود."
        if requester_tg_id is not None and not is_full_admin(requester_tg_id):
            uid_str = str(requester_tg_id)
            is_shared = int(acc.get("is_shared", 0) or 0) == 1
            added_by = str(acc.get("added_by") or "")
            if is_shared or added_by == "":
                return False, "لا يمكنك حذف حساب مشترك."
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
        return True, f"تم حذف @{acc['username']}."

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
        m = USERNAME_RE.match(raw_username.strip())
        if not m:
            return False, "اسم غير صالح."
        uname = m.group(1).lstrip("@")
        key = uname.lower()
        with self._mem_lock:
            if key in self._parts:
                if user_id and not self._parts[key].get("ig_user_id"):
                    self._parts[key]["ig_user_id"] = str(user_id)
                    mark_dirty()
                return True, f"ℹ️ @{uname} موجود."
            self._parts[key] = {
                "ig_username": uname,
                "ig_user_id": str(user_id or ""),
                "joined_at": datetime.now(timezone.utc).isoformat(),
                "followed": 0,
            }
            if user_id:
                self._uid_cache[str(user_id)] = uname
        mark_dirty()
        return True, f"✅ @{uname}"

    def add_participants_bulk(self, usernames):
        added, skipped = [], []
        with self._mem_lock:
            for u in usernames:
                clean = u.lstrip("@")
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
        return True, f"🗑️ @{uname}"

    def remove_reel(self, sc):
        with self._mem_lock:
            if sc not in self._reels:
                return False, f"❌ الريل غير موجود."
            del self._reels[sc]
        mark_dirty()
        return True, f"🗑️ الريل {sc}"

    def add_reel_manual(self, raw_text, owner_override=None):
        text = raw_text.strip()
        if not owner_override:
            parts = text.split(None, 1)
            if len(parts) == 2 and parts[0].startswith("@"):
                cand = parts[0].lstrip("@")
                if USERNAME_RE.match(cand):
                    owner_override = cand
                    text = parts[1].strip()
        m = REEL_URL_RE.search(text) or RELATIVE_REEL_RE.search(text)
        if m:
            sc = m.group(1)
        elif SHORTCODE_RE.match(text):
            sc = text
        else:
            return False, "❌ رابط أو كود غير صالح."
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
            return False, "⚠️ حدد صاحب الريل: @username https://instagram.com/reel/..."
        with self._mem_lock:
            if sc in self._reels:
                if owner_override:
                    self._reels[sc]["owner_ig"] = owner_override
                    mark_dirty()
                    return True, f"✅ تحديث المالك @{owner_override}"
                return True, f"ℹ️ الريل موجود."
            self._reels[sc] = {
                "shortcode": sc,
                "url": url,
                "owner_ig": owner,
                "added_at": datetime.now(timezone.utc).isoformat(),
            }
        mark_dirty()
        return True, f"✅ ريل @{owner} ({sc})"

    # ═══ Panels ═══
    def build_collect_panel(self):
        parts = self.snapshot_parts()
        collecting = self.state == State.COLLECTING
        prog = self.get_progress_text()
        lines = [
            "👥 المرحلة الثانية: إحصاء المشاركين",
            "━━━━━━━━━━━━━━━━━━━━━━",
            f"• الحالة: {'🟢 جاري الجمع' if collecting else '⚪ جاهز'}",
            f"• عدد المشاركين: <b>{len(parts)}</b>",
        ]
        if prog:
            lines.append("")
            lines.append(prog)
        if collecting:
            lines.append("")
            lines.append(
                "⚠️ يجب على المشاركين الرد (Reply) على رسالة البوت\n"
                "مع كتابة @username"
            )
        lines.append("")
        lines.append("👥 المشاركون:")
        for p in parts[:60]:
            lines.append(f"• {code('@'+p['ig_username'])}")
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
                B("▶️ بدء الجمع", cb="act:start_collect", style="success"),
                B("➕ إضافة مشارك", cb="part:add", style="success"),
            ])
            rows.append([
                B("📥 قائمة كاملة", cb="nav:bulk", style="success"),
            ])
            if parts:
                rows.append([
                    B("🔄 تحديث القائمة", cb="act:finish_verify", style="success"),
                ])

        rows.append([
            B("🎬 المرحلة الثالثة: الريلز", cb="act:tm", style="primary"),
        ])
        rows.append([
            B("📊 الحالة", cb="nav:status", style="primary"),
        ])
        rows.append([
            B("🛑 إنهاء الدورة", cb="act:stop_cycle", style="danger"),
        ])
        rows.extend(nav_rows())
        return "\n".join(lines)[:3800], InlineKeyboardMarkup(rows)

    def build_reels_panel(self):
        reels = self.snapshot_reels()
        counts = self.get_counts()
        collecting = self.state == State.COLLECTING_REELS
        prog = self.get_progress_text()
        lines = [
            "🎬 المرحلة الثالثة: استقبال الريلز",
            "━━━━━━━━━━━━━━━━━━━━━━",
            f"• الحالة: {'🟢 جاري الاستقبال' if collecting else '⚪ جاهز'}",
            f"• المشاركون: {counts['participants']} | الريلز: <b>{len(reels)}</b>",
        ]
        if prog:
            lines.append("")
            lines.append(prog)
        if collecting:
            lines.append("")
            lines.append(
                "⚠️ يجب على كل مشارك الرد على رسالة البوت\n"
                "مع رابط ريله."
            )
        lines.append("")
        lines.append("🎬 الريلز:")
        rows = []
        for idx, r in enumerate(reels[:60], 1):
            owner = r.get("owner_ig") or "?"
            sc = r.get("shortcode") or "?"
            lines.append(f"{idx}. {code('@'+owner)} — {code(sc)}")
        for idx, r in enumerate(reels[:40], 1):
            owner = r.get("owner_ig") or "?"
            sc = r.get("shortcode") or "?"
            short_sc = (sc[:18] + "…") if len(sc) > 18 else sc
            rows.append([
                B(f"🎬 {idx}. @{owner} ({short_sc})",
                  cb=f"reel:rm:{sc}", style="danger")
            ])
        if len(reels) > 40:
            lines.append(f"… و{len(reels) - 40} ريل.")

        rows.append([
            B("📸 طلب الريلز", cb="act:reel_request", style="success"),
            B("➕ إضافة ريل يدوياً", cb="reel:add", style="success"),
        ])
        rows.append([
            B("⏳ فرصة أخيرة", cb="act:last_chance", style="primary"),
            B("🔁 إعادة الفحص", cb="act:recheck", style="primary"),
        ])
        rows.append([
            B("⚡ المرحلة الرابعة: بدء الفحص",
              cb="act:check_reels", style="success"),
        ])
        rows.append([
            B("👥 المشاركون", cb="nav:parts", style="primary"),
            B("📊 الحالة", cb="nav:status", style="primary"),
        ])
        rows.append([
            B("🛑 إنهاء الدورة", cb="act:stop_cycle", style="danger"),
        ])
        rows.extend(nav_rows())
        return "\n".join(lines)[:3800], InlineKeyboardMarkup(rows)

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
        return True, f"✅ المجموعة: {title}"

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
            return False, "لا يوجد سابق."
        prev = hist.pop()
        kv_set("state_history", json.dumps(hist))
        self.state = prev
        kv_set("state", prev)
        if prev == State.COLLECTING:
            self._start_poll()
        elif prev not in (State.COLLECTING, State.COLLECTING_REELS):
            self._stop_poll()
        self.schedule_refresh_panels()
        return True, f"⬅️ {prev}"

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
        self.clear_cycle_owner()
        if self.ensure_active_loaded():
            self.set_state(State.LOGGED_IN, record=False)
        else:
            self.set_state(State.IDLE, record=False)
        mark_dirty()
        return True, "🛑 تم إنهاء الدورة."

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
            return False, "لم تحدد مجموعة."
        ok, err = await retry_async(
            self.ig.send_to_thread, str(thread_id), text, label="manual_send"
        )
        if ok:
            return True, "✅ تم الإرسال."
        return False, f"❌ {err}"

    async def send_direct_to_username(self, username, text):
        if not self.ensure_active_loaded():
            return False, "⚠️ لم تسجل الدخول."
        uname = username.lstrip("@").strip()
        if not uname:
            return False, "اسم غير صالح."
        uid, err = await retry_async(
            self.ig.user_id_from_username, uname, label="uid"
        )
        if err or not uid:
            return False, f"❌ تعذّر إيجاد @{uname}"
        ok, err = await retry_async(
            self.ig.send_direct, uid, text, label="dm"
        )
        if ok:
            return True, f"✅ أُرسلت رسالة إلى @{uname}"
        return False, f"❌ {err}"

    # ═══ Collection cycle ═══
    async def start_collection(self, chat_id=None):
        if not self.ensure_active_loaded():
            return False, "لم تسجّل الدخول."
        if not self.target_thread_id:
            return False, "لم تحدد مجموعة."
        if self.state == State.COLLECTING:
            return False, "⚠️ الجمع نشط."
        self._cycle_cancel.clear()
        prev_state = self.state
        with self._mem_lock:
            self._parts.clear()
            self._reels.clear()
        mark_dirty()
        self.set_state(State.COLLECTING)
        if chat_id:
            self.set_cycle_owner(chat_id, "")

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
            return False, f"فشل الإرسال: {err}"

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
        return True, "✅ بدأ الجمع."

    async def end_collection(self):
        if self.state != State.COLLECTING:
            return False, "لا يوجد جمع."
        self._stop_poll()
        self.set_state(State.COLLECTED)
        self.schedule_refresh_panels()
        return True, "✅ انتهى الجمع."

    async def send_names_to_ig(self):
        parts = self.snapshot_parts()
        if not parts:
            return False, "القائمة فارغة."
        lines = [f"{i}. @{p['ig_username'].lstrip('@')}"
                 for i, p in enumerate(parts, 1)]
        await self._send_chunked_to_thread(
            self.target_thread_id,
            "📋 قائمة المشاركين",
            lines, chunk_size=30,
        )
        self.schedule_refresh_panels()
        return True, f"✅ أُرسل {len(parts)} اسم."

    async def follow_all(self, chat_id=None):
        if not self.ensure_active_loaded():
            return False, "لم تسجّل الدخول."
        if self.state not in (State.COLLECTED, State.FOLLOWING, State.FOLLOWED):
            return False, f"الحالة: {self.state}"
        self._cycle_cancel.clear()
        self.set_state(State.FOLLOWING)
        parts = [p for p in self.snapshot_parts() if not p.get("followed")]
        if not parts:
            await self._send_reel_request()
            await asyncio.sleep(0.2)
            self.set_state(State.COLLECTING_REELS)
            self._start_poll()
            self.schedule_refresh_panels(seed_chat_id=chat_id)
            return True, "الجميع متابَعون."

        total = len(parts)
        await self.start_progress(chat_id, "👥 متابعة المشاركين...")
        ok_n = fail_n = 0
        for i, p in enumerate(parts, 1):
            if self._cycle_cancel.is_set():
                await self.finish_progress()
                return False, "🛑 إلغاء."
            uid = p.get("ig_user_id")
            if not uid:
                uid, _ = await retry_async(
                    self.ig.user_id_from_username, p["ig_username"],
                    label=f"uid_{p['ig_username']}",
                )
            if not uid:
                fail_n += 1
                await self.update_progress(
                    f"👥 متابعة @{p['ig_username']}", i, total
                )
                continue
            ok, _ = await retry_async(
                self.ig.follow_user, uid, label=f"follow_{p['ig_username']}"
            )
            key = p["ig_username"].lower()
            with self._mem_lock:
                if key in self._parts:
                    self._parts[key]["ig_user_id"] = str(uid)
                    if ok:
                        self._parts[key]["followed"] = 1
            if ok:
                ok_n += 1
            else:
                fail_n += 1
            if i % 10 == 0:
                mark_dirty()
            await self.update_progress(
                f"👥 متابعة @{p['ig_username']}", i, total
            )
        if self._cycle_cancel.is_set():
            await self.finish_progress()
            return False, "🛑 إلغاء."
        mark_dirty()
        await self.finish_progress()
        await self._send_reel_request()
        await asyncio.sleep(0.2)
        self.set_state(State.COLLECTING_REELS)
        self._start_poll()
        self.schedule_refresh_panels(seed_chat_id=chat_id)
        return (
            True,
            f"✅ متابعة: {ok_n} | ❌ فشل: {fail_n}\n"
            "الآن المشاركون يرسلون الريلز."
        )

    async def _send_reel_request(self):
        msg = (
            "🔔 تمت متابعتكم جميعًا.\n"
            "الرجاء قبول طلب المتابعة.\n\n"
            "📸 أرسلوا رابط ريل واحد لكل مشارك كـ *رد (Reply)* على هذه الرسالة."
        )
        self._reel_prompt_msg_id = None
        await self._send_and_get_id(
            self.target_thread_id, msg, mark_as="reel_prompt"
        )

    # ═══ Check all ═══
    async def check_all(self, chat_id=None, silent_to_owner=False):
        if not self.ensure_active_loaded():
            return False, "لم تسجّل الدخول."
        if self.state not in (
            State.COLLECTING_REELS, State.FOLLOWED,
            State.COLLECTED, State.REPORTED,
        ):
            return False, f"الحالة: {self.state}"
        self._cycle_cancel.clear()
        self._stop_poll()
        self.set_state(State.CHECKING)

        parts = self.snapshot_parts()
        reels = self.snapshot_reels()
        if not reels:
            self.set_state(State.REPORTED)
            return False, "لا ريلز."
        if not parts:
            self.set_state(State.REPORTED)
            return False, "لا مشاركون."

        total_reels = len(reels)
        await self.start_progress(chat_id, "⚡ فحص الريلز...")
        sem = asyncio.Semaphore(max(1, CHECK_CONCURRENCY))
        results = [None] * total_reels
        done_count = 0
        lock = asyncio.Lock()

        async def worker(idx, r):
            nonlocal done_count
            if self._cycle_cancel.is_set():
                return
            owner = r.get("owner_ig") or "?"
            sc = r.get("shortcode") or "?"
            async with sem:
                if self._cycle_cancel.is_set():
                    return
                pk, err = await retry_async(
                    self.ig.media_pk_from_url, r["url"], label=f"pk_{sc}"
                )
                if err or not pk:
                    async with lock:
                        results[idx] = (owner, sc, set(), False, f"خطأ: {err}")
                        done_count += 1
                        await self.update_progress(
                            f"⚡ @{owner} ({sc})", done_count, total_reels
                        )
                    return
                like_ok, _ = await retry_async(
                    self.ig.like_media, pk, label=f"like_{sc}"
                )
                comments, cerr = await retry_async(
                    self.ig.get_comments, pk, label=f"comments_{sc}"
                )
                if cerr or comments is None:
                    async with lock:
                        results[idx] = (owner, sc, set(), bool(like_ok),
                                        f"خطأ: {cerr}")
                        done_count += 1
                        await self.update_progress(
                            f"⚡ @{owner} ({sc})", done_count, total_reels
                        )
                    return
                commenters = set()
                for c in comments:
                    try:
                        commenters.add(c.user.username.lower())
                    except Exception:
                        pass
                async with lock:
                    results[idx] = (owner, sc, commenters, bool(like_ok), None)
                    done_count += 1
                    await self.update_progress(
                        f"⚡ @{owner} ({sc})", done_count, total_reels
                    )

        await asyncio.gather(*[worker(i, r) for i, r in enumerate(reels)])
        if self._cycle_cancel.is_set():
            await self.finish_progress()
            return False, "🛑 إلغاء."

        try:
            kv_set("last_check_results", json.dumps([
                [it[0], it[1], list(it[2]), it[3], it[4]] if it else None
                for it in results
            ]))
        except Exception:
            pass

        per_participant = {
            p["ig_username"]: {"total": 0, "passed": 0, "missed": []}
            for p in parts
        }
        likes_ok = 0
        for item in results:
            if item and item[3]:
                likes_ok += 1
            if not item:
                continue
            owner, sc, commenters, _lk, err = item
            if err:
                continue
            url_full = f"https://www.instagram.com/reel/{sc}/"
            for p in parts:
                u = p["ig_username"]
                if u.lower() == owner.lower():
                    continue
                per_participant[u]["total"] += 1
                if u.lower() in commenters:
                    per_participant[u]["passed"] += 1
                else:
                    per_participant[u]["missed"].append((owner, sc, url_full))

        passed_list, failed_list = [], []
        for u, st in per_participant.items():
            if st["total"] == 0:
                continue
            if st["passed"] == st["total"]:
                passed_list.append((u, st))
            else:
                failed_list.append((u, st))
        passed_list.sort(key=lambda x: x[0].lower())
        failed_list.sort(key=lambda x: x[0].lower())

        SEP = "━━━━━━━━━━━━━━━━━━━━━━━━━"

        # ✅ التنسيق المُعجب به (إلى مجموعة إنستغرام - بدون روابط)
        ig_lines_passed = [f"{i}. @{u} ✅"
                           for i, (u, _st) in enumerate(passed_list, 1)]
        ig_lines_failed = [f"{i}. @{u} ❌ (-{st['total'] - st['passed']})"
                           for i, (u, st) in enumerate(failed_list, 1)]

        if self.target_thread_id:
            if ig_lines_passed:
                await self._send_chunked_to_thread(
                    self.target_thread_id,
                    f"✅ قائمة المطبقين — {len(passed_list)}",
                    ig_lines_passed, chunk_size=30,
                )
            if ig_lines_failed:
                await self._send_chunked_to_thread(
                    self.target_thread_id,
                    f"❌ قائمة غير المطبقين — {len(failed_list)}",
                    ig_lines_failed, chunk_size=30,
                )

        # ✅ تقرير مفصل في تيليجرام (مع الروابط)
        tg_report = [
            "📊 تقرير فحص الـ Pod",
            SEP,
            f"👥 المشاركون: <b>{len(parts)}</b>",
            f"🎬 الريلز: <b>{total_reels}</b>",
            f"👍 الإعجاب: <b>{likes_ok}/{total_reels}</b>",
            SEP,
            "",
        ]
        if passed_list:
            tg_report.append(f"✅ المطبقون — {len(passed_list)}")
            tg_report.append(SEP)
            for i, (u, _st) in enumerate(passed_list, 1):
                tg_report.append(f"{i}. {code('@'+u)} ✅")
            tg_report.append("")
        if failed_list:
            tg_report.append(f"❌ غير المطبقين — {len(failed_list)}")
            tg_report.append(SEP)
            for i, (u, st) in enumerate(failed_list, 1):
                missed = st["total"] - st["passed"]
                tg_report.append(f"{i}. {code('@'+u)} ❌ (-{missed})")
                for owner, sc, url in st["missed"]:
                    tg_report.append(f"   ⮜ {code(url)}")
                tg_report.append("")
        report_text = "\n".join(tg_report)

        await self.finish_progress()
        self.set_state(State.REPORTED)
        self.schedule_refresh_panels()

        owner_tg = self.get_cycle_owner() or chat_id
        if owner_tg:
            kv_set(f"last_report_{owner_tg}", report_text)
            if not silent_to_owner:
                try:
                    await send_long_tg_message(owner_tg, report_text)
                except Exception:
                    pass

        return True, report_text

    async def send_last_chance(self):
        parts = self.snapshot_parts()
        raw = kv_get("last_check_results", "")
        if not raw:
            return False, "لا نتائج."
        try:
            results = json.loads(raw)
        except Exception:
            return False, "تعذّر القراءة."
        failed = {}
        for item in results:
            if not item or item[4]:
                continue
            owner, sc, commenters, _lk, _er = item
            cl = {c.lower() for c in commenters}
            for p in parts:
                u = p["ig_username"]
                if u.lower() == owner.lower():
                    continue
                if u.lower() not in cl:
                    failed.setdefault(u, []).append((owner, sc))
        if not failed:
            return True, "لا راسبون."
        lines = [f"@{u} ❌ (-{len(v)})"
                 for u, v in sorted(failed.items(), key=lambda x: x[0].lower())]
        await self._send_chunked_to_thread(
            self.target_thread_id,
            "⏳ آخر فرصة — الرجاء الرد بعد التعليق",
            lines, chunk_size=30,
        )
        return True, "✅ أُرسلت."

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
                    kv_set(f"activity_{self.target_thread_id}", int(time.time()))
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
        if not username or username.lower() == me:
            return

        # استخراج الريلز من الرسالة
        codes = []
        text = (getattr(m, "text", "") or "")
        for pat in (REEL_URL_RE, RELATIVE_REEL_RE):
            for mm in pat.finditer(text):
                codes.append(mm.group(1))
        # clip/media_share
        for attr in ("clip", "media_share", "xma_share", "reel_share"):
            obj = getattr(m, attr, None)
            if obj is not None:
                try:
                    code_v = getattr(obj, "code", None)
                    if code_v and SHORTCODE_RE.match(str(code_v)):
                        codes.append(str(code_v))
                except Exception:
                    pass
        codes = list(dict.fromkeys(codes))

        key = username.lower()
        with self._mem_lock:
            is_participant = key in self._parts

        if self.state == State.COLLECTING:
            is_reply_to_prompt = bool(
                reply_to and self._prompt_msg_id
                and reply_to == self._prompt_msg_id
            )
            prompt_known = bool(self._prompt_msg_id)

            if is_reply_to_prompt:
                parsed = False
                for t in text.splitlines():
                    mm = USERNAME_AT_RE.match(t.strip())
                    if mm:
                        self.add_participant_manual(mm.group(1), user_id)
                        parsed = True
                        break
                if not parsed:
                    self.add_participant_manual(username, user_id)
                return
            if not prompt_known:
                for t in text.splitlines():
                    mm = USERNAME_AT_RE.match(t.strip())
                    if mm:
                        self.add_participant_manual(mm.group(1), user_id)
                        return
            return

        if codes and is_participant:
            if self._reel_prompt_msg_id and reply_to:
                if reply_to != self._reel_prompt_msg_id:
                    return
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


# ═══════════════════════════════════════════════════════════════
#  Telegram helpers
# ═══════════════════════════════════════════════════════════════

logging.basicConfig(
    format="%(asctime)s | %(levelname)s | %(message)s",
    level=logging.INFO,
)
logger = logging.getLogger("podbot")

_app = None
pod = None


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


def tg_username_by_id(tg_id):
    key = str(tg_id)
    with _STATE_LOCK:
        u = _TG_USERS_CACHE.get(key) or {}
        if u.get("username"):
            return "@" + u["username"]
        if u.get("first_name"):
            return u["first_name"]
        u2 = _USERS_LICENSE_CACHE.get(key) or {}
        if u2.get("username"):
            return "@" + u2["username"]
        if u2.get("first_name"):
            return u2["first_name"]
    return f"ID:{key}"


async def guard_license(update):
    u = update.effective_user
    if u is None:
        return False
    if is_admin(u.id):
        return True
    st = user_license_status(u.id)
    if st["allowed"]:
        return True
    reason = st["reason"]
    if reason == "expired":
        text = "⌛ انتهت صلاحية اشتراكك."
    elif reason == "blocked":
        text = "🚫 تم إيقاف وصولك."
    else:
        text = "🔐 البوت يحتاج إلى تفعيل."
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
                f"💬 تواصل {OWNER_CONTACT}",
                url=f"https://t.me/{OWNER_CONTACT.lstrip('@')}",
                style="primary",
            )])
    rows.append([B("🔑 لدي كود تفعيل", cb="lic:enter", style="success")])
    if extra_rows:
        rows.extend(extra_rows)
    return InlineKeyboardMarkup(rows)


def set_flash(chat_id, msg):
    if msg:
        _flash[chat_id] = msg


async def send_long_tg_message(chat_id, text, reply_markup=None,
                                parse_mode=ParseMode.HTML):
    if _app is None:
        return
    LIMIT = 3800
    if len(text) <= LIMIT:
        try:
            await _app.bot.send_message(
                chat_id, text, reply_markup=reply_markup,
                parse_mode=parse_mode,
            )
        except Exception:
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
        try:
            await _app.bot.send_message(
                chat_id, p, reply_markup=kb, parse_mode=parse_mode
            )
        except Exception:
            await _app.bot.send_message(chat_id, p, reply_markup=kb)


def status_text():
    if pod is None:
        return "البوت غير مهيأ."
    counts = pod.get_counts()
    owner = pod.get_cycle_owner()
    owner_name = tg_username_by_id(owner) if owner else "—"
    lines = [
        "📊 الحالة",
        "━━━━━━━━━━━━━━━━━━━━━━",
        f"• الحالة: <b>{pod.state}</b>",
        f"• الحساب: {code('@'+kv_get('ig_username', '—'))}",
        f"• المجموعة: <b>{pod.target_thread_title or '—'}</b>",
        f"• المشاركون: <b>{counts['participants']}</b>",
        f"• الريلز: <b>{counts['reels']}</b>",
        f"• المتابَعون: <b>{counts['followed']}</b>",
        f"• صاحب الدورة: {owner_name}",
    ]
    return "\n".join(lines)


# ═══════════════════════════════════════════════════════════════
#  Admin Panels (مع الميزات الجديدة)
# ═══════════════════════════════════════════════════════════════

def admin_panel_text():
    users = get_all_users_snapshot()
    lics = get_all_licenses_snapshot()
    accounts = get_all_accounts_snapshot()
    unused = sum(1 for l in lics.values() if not l.get("used_by"))
    active = sum(
        1 for u in users.values()
        if user_license_status(u["tg_id"])["allowed"]
    )
    return (
        "👑 لوحة الإدارة\n"
        "━━━━━━━━━━━━━━━━━━━━━━\n"
        f"👥 المستخدمون: <b>{len(users)}</b>\n"
        f"🟢 النشطون: <b>{active}</b>\n"
        f"🔑 الأكواد: <b>{len(lics)}</b> (متاح: {unused})\n"
        f"📱 الحسابات: <b>{len(accounts)}</b>\n"
        f"👤 المشرفون: <b>{len(_ADMINS_CACHE)}</b>\n"
    )


def admin_panel_kb(tg_id):
    """لوحة الإدارة. الأزرار تختلف حسب الصلاحية."""
    is_owner_user = is_owner(tg_id)
    is_full = is_full_admin(tg_id)
    rows = []

    if is_full:
        rows.append([
            B("🔑 إنشاء كود", cb="admin:new_lic", style="success"),
            B("📋 الأكواد", cb="admin:licenses", style="primary"),
        ])
        rows.append([
            B("👥 المستخدمون", cb="admin:users", style="primary"),
            B("🧹 حذف غير المستخدمة", cb="admin:clean_lics", style="danger"),
        ])
        rows.append([
            B("📢 رسالة جماعية", cb="admin:broadcast", style="primary"),
        ])

    # متاح للجميع (بما فيهم القراءة فقط)
    rows.append([
        B("📱 الحسابات المسجلة", cb="admin:accounts", style="primary"),
    ])

    if is_owner_user:
        rows.append([
            B("👤 المتابعين", cb="admin:followers", style="success"),
        ])

    rows.append([
        B("👑 إدارة الأدمين", cb="admin:admins", style="primary"),
    ])

    if is_full:
        rows.append([
            B("🔄 تصدير JSON", cb="json:export", style="primary"),
            B("📥 استيراد JSON", cb="json:import", style="primary"),
        ])

    rows.extend(nav_rows())
    return InlineKeyboardMarkup(rows)


# ═══ الحسابات المسجلة ═══
def admin_accounts_text():
    accounts = get_all_accounts_snapshot()
    accounts.sort(key=lambda x: int(x.get("id") or 0))
    if not accounts:
        return "📱 لا توجد حسابات مسجلة.\n\nاستخدم زر «إضافة حساب» من القائمة الرئيسية."
    lines = [
        "📱 الحسابات المسجلة",
        "━━━━━━━━━━━━━━━━━━━━━━",
        f"📊 الإجمالي: <b>{len(accounts)}</b>",
        "",
    ]
    for a in accounts:
        aid = a.get("id")
        uname = a.get("username") or "?"
        added_by = str(a.get("added_by") or "")
        is_shared = int(a.get("is_shared", 0) or 0) == 1
        created = (a.get("created_at") or "")[:19]
        adder_name = tg_username_by_id(added_by) if added_by else "—"
        shared_mark = " 🔗" if is_shared else ""
        lines.append(f"• #{aid} {code('@'+uname)}{shared_mark}")
        lines.append(f"   أضافه: {adder_name} | {created}")
    return "\n".join(lines)[:4000]


# ═══ المتابعين (bulk follow) ═══
def followers_panel_text():
    accounts = get_all_accounts_snapshot()
    total = len(accounts)
    return (
        "👤 متابعة جماعية\n"
        "━━━━━━━━━━━━━━━━━━━━━━\n"
        f"📱 عدد الحسابات المتاحة: <b>{total}</b>\n"
        "\n"
        "هذه الميزة تستخدم حساباتك المسجلة لمتابعة مستخدم مستهدف.\n"
        "\n"
        "🔢 أدخل عدد الحسابات التي تريد استخدامها\n"
        "(مثال: 450 من أصل 500 حساب)\n"
        "\n"
        "⚠️ سيتم استخدام كل حساب متاح للمتابعة."
    )


def followers_panel_kb():
    rows = [
        [B("✏️ إدخال العدد", cb="admin:foll_count", style="success")],
    ]
    rows.extend(nav_rows())
    return InlineKeyboardMarkup(rows)


# ═══ إدارة الأدمين ═══
def admins_panel_text():
    owner_list = list(ENV_ADMIN_IDS)
    extra_list = sorted(a for a in _ADMINS_CACHE if a not in ENV_ADMIN_IDS)
    lines = [
        "👑 إدارة الأدمين",
        "━━━━━━━━━━━━━━━━━━━━━━",
        "",
        "🔒 المالكون (لا يمكن حذفهم):",
    ]
    for oid in owner_list:
        lines.append(f"• {code(oid)} {tg_username_by_id(oid)}")

    if extra_list:
        lines.append("")
        lines.append("👤 الأدمينات الإضافيون:")
        for aid in extra_list:
            ro_mark = "📖 قراءة فقط" if aid in _READONLY_ADMINS_CACHE else "✅ كامل"
            lines.append(f"• {code(aid)} {tg_username_by_id(aid)} — {ro_mark}")
    else:
        lines.append("")
        lines.append("لا يوجد أدمينات إضافيون.")
    return "\n".join(lines)


def admins_panel_kb():
    rows = [
        [B("➕ إضافة أدمين كامل", cb="admin:add_full", style="success")],
        [B("📖 إضافة أدمين قراءة فقط", cb="admin:add_readonly", style="primary")],
        [B("🗑️ حذف أدمين", cb="admin:del_admin", style="danger")],
    ]
    rows.extend(nav_rows())
    return InlineKeyboardMarkup(rows)


# ═══ المستخدمين ═══
def admin_user_actions_kb():
    users = get_all_users_snapshot()
    rows = []
    row = []
    for tid, u in list(users.items())[:30]:
        name = u.get("username") or u.get("first_name") or tid
        st = user_license_status(tid)
        icon = "🟢" if st["allowed"] else ("🟠" if st["reason"] == "expired" else "🔴")
        row.append(B(f"{icon} {name}", cb=f"admin:user:{tid}", style="primary"))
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
        f"👤 {name}",
        f"🆔 TG ID: {code(tid)}",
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
        rows.append([B("✅ فك الحظر", cb=f"admin:unblock:{tid}", style="success")])
    else:
        rows.append([B("🚫 حظر", cb=f"admin:block:{tid}", style="danger")])
    rows.append([B("🗑️ حذف", cb=f"admin:deluser:{tid}", style="danger")])
    rows.extend(nav_rows())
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
                chat_id=chat_id, message_id=mid,
                text=text[:4000], reply_markup=kb,
                parse_mode=ParseMode.HTML,
            )
            if push:
                stack = _nav_stack.setdefault(chat_id, ["main"])
                if not stack or stack[-1] != screen:
                    stack.append(screen)
                    if len(stack) > 20:
                        _nav_stack[chat_id] = stack[-20:]
            return
        except Exception:
            pass
    try:
        m = await _app.bot.send_message(
            chat_id, text[:4000], reply_markup=kb,
            parse_mode=ParseMode.HTML,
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
#  Screen Data
# ═══════════════════════════════════════════════════════════════

def _get_screen_data(chat_id, screen):
    uid = chat_id
    owner_view = is_owner(uid)
    is_full = is_full_admin(uid)
    pending = _pending.get(chat_id) or {}
    prog_text = pod.get_progress_text() if pod else ""

    def with_flash(text):
        fl = _flash.pop(chat_id, None)
        if fl:
            return fl + "\n\n" + text
        return text

    # ═══ main ═══
    if screen == "main":
        base = (
            "🤖 Pod Check Server\n"
            "━━━━━━━━━━━━━━━━━━━━━━\n"
            "👋 اختر مرحلة:\n"
            "1️⃣ المجموعة\n"
            "2️⃣ المشاركون\n"
            "3️⃣ الريلز\n"
            "4️⃣ الفحص\n"
        )
        if prog_text:
            base += "\n\n" + prog_text
        text = with_flash(base)

        # لوحة المالك/الأدمين
        if is_admin(uid) and not is_full:
            text += f"\n\n📖 <i>أنت أدمين قراءة فقط</i>\n"
        elif is_admin(uid):
            text += f"\n\n👑 <i>أنت أدمين كامل</i>\n"

        owner = pod.get_cycle_owner() if pod else None
        if owner and owner != uid:
            text += f"\n⚠️ <i>الدورة الحالية يديرها {tg_username_by_id(owner)}</i>\n"

        rows = [
            [B("📋 المرحلة ١: اختر المجموعة",
               cb="act:select_group", style="success")],
            [B("👥 المرحلة ٢: المشاركون",
               cb="nav:parts", style="success")],
            [B("🎬 المرحلة ٣: الريلز",
               cb="nav:reels", style="success")],
            [B("⚡ المرحلة ٤: الفحص",
               cb="act:check_reels", style="success")],
            [B("👤 الحسابات", cb="nav:accounts", style="primary"),
             B("🔐 إضافة حساب", cb="nav:add_acc", style="success")],
            [B("📋 المجموعات", cb="nav:groups", style="primary"),
             B("🎯 المحفوظة", cb="nav:saved", style="primary")],
            [B("📊 الحالة", cb="nav:status", style="primary"),
             B("👤 حسابي", cb="nav:my", style="primary")],
        ]
        if is_admin(uid):
            rows.append([B("👑 لوحة الإدارة", cb="nav:admin", style="success")])
        rows.append([
            B("🛑 إنهاء الدورة", cb="act:stop_cycle", style="danger"),
        ])
        return text, InlineKeyboardMarkup(rows)

    # ═══ المرحلة ١: اختيار المجموعة ═══
    if screen == "groups":
        text = "📋 المجموعات\n━━━━━━━━━━━━━━━━━━━━━━\n"
        if pod.target_thread_id:
            text += f"🎯 الحالية: <b>{pod.target_thread_title or '—'}</b>\n\n"
        saved = pod.list_targets()
        threads, err = (pod._threads_cache, None) if pod._threads_cache else (None, None)
        if err:
            text += f"⚠️ {err}\n"
        elif threads is None:
            text += "اضغط «جلب» لجلب المجموعات.\n"
        else:
            text += f"📊 {len(threads)} مجموعة:\n"
        rows = [
            [B("🔄 جلب/تحديث", cb="act:fetch_threads", style="success"),
             B("🔗 إضافة برابط", cb="act:add_group_url", style="success")],
            [B("✉️ إرسال رسالة يدوية", cb="act:manual_msg", style="primary"),
             B("🎯 المحفوظة", cb="nav:saved", style="primary")],
        ]
        for t in (saved[:10]):
            tid = t["thread_id"]
            title = t.get("title") or f"thread-{tid}"
            mark = " ✅" if tid == pod.target_thread_id else ""
            rows.append([
                B(f"📌 {title[:25]}{mark}", cb=f"target:set:{tid}",
                  style="success" if mark else "primary")
            ])
        rows.extend(nav_rows(back_cb="nav:home"))
        return text, InlineKeyboardMarkup(rows)

    # ═══ المحفوظة (threads) ═══
    if screen == "saved":
        text = "🎯 المجموعات المحفوظة\n━━━━━━━━━━━━━━━━━━━━━━\n"
        threads = pod._threads_cache or []
        if threads:
            text += f"📊 {len(threads)} مجموعة:\n\n"
            for t in threads[:15]:
                title = t.get("title") or f"thread-{t.get('id')}"
                text += f"• {title[:40]}\n"
        else:
            text += "اضغط جلب أولاً.\n"
        rows = [[B("🔄 جلب", cb="act:fetch_threads", style="success")]]
        for t in threads[:30]:
            tid = t.get("id")
            title = (t.get("title") or f"thread-{tid}")[:25]
            rows.append([B(f"📌 {title}", cb=f"target:set:{tid}", style="primary")])
        rows.extend(nav_rows())
        return text, InlineKeyboardMarkup(rows)

    # ═══ الحسابات ═══
    if screen == "accounts":
        accounts = pod.list_accounts(uid)
        text = "👤 الحسابات\n━━━━━━━━━━━━━━━━━━━━━━\n"
        text += f"📱 العدد: <b>{len(accounts)}</b>\n\n"
        active = pod.active_account_id
        rows = [[B("🔐 إضافة حساب", cb="nav:add_acc", style="success")]]
        for a in accounts[:30]:
            aid = a["id"]
            uname = a.get("username") or "?"
            mark = " 🟢" if aid == active else ""
            rows.append([
                B(f"📱 @{uname}{mark}", cb=f"acc:activate:{aid}",
                  style="primary")
            ])
            text += f"• #{aid} {code('@'+uname)}{mark}\n"
        rows.extend(nav_rows())
        return text, InlineKeyboardMarkup(rows)

    # ═══ إضافة حساب ═══
    if screen == "add_acc":
        text = (
            "🔐 إضافة حساب\n"
            "━━━━━━━━━━━━━━━━━━━━━━\n"
            "أدخل <b>sessionid</b> من متصفح إنستغرام (الأفضل)\n"
            "أو اكتب:\n"
            "<code>user:pass</code>\n\n"
            "⚠️ sessionid آمن وسريع."
        )
        rows = nav_rows()
        return text, InlineKeyboardMarkup(rows)

    # ═══ المجموعات ═══
    if screen == "groups_old":
        return _get_screen_data(chat_id, "groups")

    # ═══ الحالة ═══
    if screen == "status":
        return with_flash(status_text()), InlineKeyboardMarkup(nav_rows())

    # ═══ حسابي ═══
    if screen == "my":
        text = "👤 حسابي\n━━━━━━━━━━━━━━━━━━━━━━\n"
        text += f"🆔 {code(uid)}\n"
        text += license_info_text(uid)
        rows = [
            [B("🔑 كود تفعيل", cb="lic:enter", style="success")],
        ]
        rows.extend(nav_rows())
        return text, InlineKeyboardMarkup(rows)

    # ═══ Participients (Stage 2) ═══
    if screen == "parts":
        txt, kb = pod.build_collect_panel()
        # فلتر الهيدر
        header = "👥 المرحلة الثانية\n"
        return txt, kb

    # ═══ Reels (Stage 3) ═══
    if screen == "reels":
        txt, kb = pod.build_reels_panel()
        return txt, kb

    # ═══ Bulk ═══
    if screen == "bulk":
        text = (
            "📥 إضافة قائمة كاملة\n"
            "━━━━━━━━━━━━━━━━━━━━━━\n"
            "أرسل قائمة أسماء المستخدمين (سطر لكل اسم)\n"
            "التنسيقات المدعومة:\n"
            "• <code>@username</code>\n"
            "• <code>username</code>\n"
            "• <code>1. @username</code>\n"
            "• <code>1. username</code>\n"
            "• <code>- username</code>\n"
            "\n"
            "📋 مثال:\n"
            "<code>1. @user1\n2. @user2\nuser3</code>"
        )
        rows = nav_rows()
        return text, InlineKeyboardMarkup(rows)

    # ═══ Admin ═══
    if screen == "admin":
        if not is_admin(uid):
            return "⛔ غير مصرح.", InlineKeyboardMarkup(nav_rows())
        return admin_panel_text(), admin_panel_kb(uid)

    if screen == "admin_accounts":
        if not is_admin(uid):
            return "⛔ غير مصرح.", InlineKeyboardMarkup(nav_rows())
        return admin_accounts_text(), InlineKeyboardMarkup(nav_rows())

    if screen == "admin_followers":
        if not is_owner(uid):
            return "⛔ هذه الميزة للمالك فقط.", InlineKeyboardMarkup(nav_rows())
        return followers_panel_text(), followers_panel_kb()

    if screen == "admin_admins":
        if not is_admin(uid):
            return "⛔ غير مصرح.", InlineKeyboardMarkup(nav_rows())
        return admins_panel_text(), admins_panel_kb()

    if screen == "admin_licenses":
        if not is_full:
            return "⛔ غير مصرح.", InlineKeyboardMarkup(nav_rows())
        lics = get_all_licenses_snapshot()
        unused = [l for l in lics.values() if not l.get("used_by")]
        used = [l for l in lics.values() if l.get("used_by")]
        lines = [
            "🔑 الأكواد",
            "━━━━━━━━━━━━━━━━━━━━━━",
            f"🟢 متاح: <b>{len(unused)}</b>",
            f"🔴 مستخدم: <b>{len(used)}</b>",
            "",
            "🟢 الأكواد المتاحة:",
        ]
        for l in unused[:30]:
            code_s = l["code"]
            days = "♾️" if l.get("permanent") else f"{l['days']}ي"
            lines.append(f"• {code(code_s)} — {days}")
        if len(unused) > 30:
            lines.append(f"… و{len(unused)-30}")
        rows = [
            [B("🔄 تحديث", cb="nav:admin_licenses", style="primary")],
        ]
        rows.extend(nav_rows())
        return "\n".join(lines), InlineKeyboardMarkup(rows)

    if screen == "admin_users":
        if not is_full:
            return "⛔ غير مصرح.", InlineKeyboardMarkup(nav_rows())
        users = get_all_users_snapshot()
        return (
            f"👥 المستخدمون — {len(users)}\nاختر مستخدماً للتحكم به.",
            admin_user_actions_kb()
        )

    # افتراضي
    return "⚠️ شاشة غير معروفة.", InlineKeyboardMarkup(nav_rows())


# ═══════════════════════════════════════════════════════════════
#  Handlers
# ═══════════════════════════════════════════════════════════════

async def cmd_start(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    u = update.effective_user
    record_tg_user(u)
    if not await guard_license(update):
        return
    await render_screen(u.id, "main", push=False)
    # رسالة ترحيب
    try:
        await update.message.reply_text(
            "👋 مرحباً! استخدم الأزرار للتنقل.",
            reply_markup=InlineKeyboardMarkup([[B("🏠 القائمة", cb="nav:home")]]),
        )
    except Exception:
        pass


async def cmd_admin(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    u = update.effective_user
    if not is_admin(u.id):
        return
    await render_screen(u.id, "admin", push=True)


async def cmd_help(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    u = update.effective_user
    if not await guard_license(update):
        return
    text = (
        "📖 المساعدة\n"
        "━━━━━━━━━━━━━━━━━━━━━━\n"
        "المراحل:\n"
        "1️⃣ اختر مجموعة (أو أضف برابط)\n"
        "2️⃣ اجمع المشاركين (تلقائي/يدوي/قائمة)\n"
        "3️⃣ استقبل الريلز\n"
        "4️⃣ الفحص والتقرير\n\n"
        "للاستفسار: " + OWNER_CONTACT
    )
    await update.message.reply_text(text)


async def on_text(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    u = update.effective_user
    if u is None:
        return
    record_tg_user(u)
    text = (update.message.text or "").strip()
    chat_id = update.effective_chat.id

    # ═══ الأدمين: متابعة المتابعين ═══
    if chat_id in pending_admin_action:
        action = pending_admin_action.get(chat_id)
        if action and action.get("type") == "followers_count":
            try:
                n = int(text.strip())
                total_acc = len(get_all_accounts_snapshot())
                if n <= 0 or n > total_acc:
                    await update.message.reply_text(
                        f"❌ أدخل رقماً بين 1 و {total_acc}"
                    )
                    return
                pending_admin_action[chat_id] = {
                    "type": "followers_usernames",
                    "count": n,
                }
                await update.message.reply_text(
                    f"✅ سيتم استخدام <b>{n}</b> حساب.\n\n"
                    "📝 الآن أدخل اسم المستخدم المستهدف\n"
                    "(أو عدة أسماء، سطر لكل اسم):\n"
                    "مثال:\n"
                    "<code>@target_user</code>\n"
                    "أو:\n"
                    "<code>@user1\n@user2</code>",
                    parse_mode=ParseMode.HTML,
                )
                return
            except ValueError:
                await update.message.reply_text("❌ أدخل رقماً صحيحاً.")
                return

        if action and action.get("type") == "followers_usernames":
            count = action.get("count", 0)
            targets = _extract_usernames_from_text(text)
            if not targets:
                await update.message.reply_text("❌ لم أجد أسماء مستخدمين.")
                return
            pending_admin_action[chat_id] = {
                "type": "followers_confirm",
                "count": count,
                "targets": targets,
            }
            lines = [
                "⚠️ <b>تأكيد عملية المتابعة</b>",
                "━━━━━━━━━━━━━━━━━━━━━━",
                f"📱 عدد الحسابات: <b>{count}</b>",
                f"🎯 الأهداف: <b>{len(targets)}</b>",
                "",
                "الأهداف:",
            ]
            for t in targets[:20]:
                lines.append(f"• {code('@'+t)}")
            if len(targets) > 20:
                lines.append(f"… و{len(targets)-20}")
            lines.append("")
            lines.append(f"📊 إجمالي المتابعات: <b>{count * len(targets)}</b>")
            await update.message.reply_text(
                "\n".join(lines),
                parse_mode=ParseMode.HTML,
                reply_markup=InlineKeyboardMarkup([
                    [B("✅ تأكيد", cb="admin:foll_confirm", style="success")],
                    [B("❌ إلغاء", cb="admin:foll_cancel", style="danger")],
                ]),
            )
            return

        if action and action.get("type") == "followers_confirm":
            # تم إرسال رسالة أثناء انتظار التأكيد - نتجاهل
            return

    # ═══ إضافة أدمين ═══
    if chat_id in _pending:
        p = _pending[chat_id]
        if p.get("mode") == "add_admin":
            ok, msg = add_admin_by_id(text, readonly=p.get("readonly", False))
            _pending.pop(chat_id, None)
            await update.message.reply_text(msg, parse_mode=ParseMode.HTML)
            if ok:
                await render_screen(chat_id, "admin_admins", push=False)
            return
        if p.get("mode") == "del_admin":
            ok, msg = remove_admin_by_id(text)
            _pending.pop(chat_id, None)
            await update.message.reply_text(msg, parse_mode=ParseMode.HTML)
            if ok:
                await render_screen(chat_id, "admin_admins", push=False)
            return

        if p.get("mode") == "add_group_url":
            m = THREAD_URL_RE.search(text)
            if not m:
                await update.message.reply_text(
                    "❌ رابط غير صالح. مثال:\n"
                    "<code>https://instagram.com/direct/t/123456</code>",
                    parse_mode=ParseMode.HTML,
                )
                return
            tid = m.group(1)
            ok, msg = pod.set_target_by_id(tid)
            _pending.pop(chat_id, None)
            await update.message.reply_text(msg)
            await render_screen(chat_id, "parts", push=False)
            return

        if p.get("mode") == "manual_msg":
            ok, msg = await pod.send_manual_message(pod.target_thread_id, text)
            _pending.pop(chat_id, None)
            await update.message.reply_text(msg)
            return

        if p.get("mode") == "dm_user":
            ok, msg = await pod.send_direct_to_username(p.get("username"), text)
            _pending.pop(chat_id, None)
            await update.message.reply_text(msg)
            return

        if p.get("mode") == "add_participant":
            m = USERNAME_RE.match(text.strip())
            if not m:
                await update.message.reply_text("❌ اسم غير صالح.")
                return
            ok, msg = pod.add_participant_manual(m.group(1))
            _pending.pop(chat_id, None)
            await update.message.reply_text(msg)
            await render_screen(chat_id, "parts", push=False)
            return

        if p.get("mode") == "add_reel":
            ok, msg = pod.add_reel_manual(text)
            _pending.pop(chat_id, None)
            await update.message.reply_text(msg)
            await render_screen(chat_id, "reels", push=False)
            return

    # ═══ Bulk add ═══
    if _pending.get(chat_id, {}).get("mode") == "bulk":
        names = _extract_usernames_from_text(text)
        if not names:
            await update.message.reply_text("❌ لم أجد أسماء.")
            return
        added, skipped = pod.add_participants_bulk(names)
        _pending.pop(chat_id, None)
        await update.message.reply_text(
            f"✅ أُضيف: <b>{len(added)}</b>\n"
            f"ℹ️ موجود مسبقاً: <b>{len(skipped)}</b>",
            parse_mode=ParseMode.HTML,
        )
        await render_screen(chat_id, "parts", push=False)
        return

    # ═══ Add account ═══
    if screen := _nav_stack.get(chat_id, ["main"])[-1]:
        if screen == "add_acc":
            # sessionid or user:pass
            if ":" in text and not text.startswith("http"):
                parts_ = text.split(":", 1)
                if len(parts_) == 2 and parts_[0] and parts_[1]:
                    await update.message.reply_text(
                        "⏳ تسجيل الدخول بكلمة المرور..."
                    )
                    return
            # sessionid
            await update.message.reply_text("⏳ تسجيل الدخول بـ sessionid...")
            ok, msg = pod.add_account_sessionid(
                text, added_by=str(u.id), is_shared=0
            )
            if ok:
                await update.message.reply_text(
                    f"✅ {msg}\nالحساب الآن نشط."
                )
                _nav_stack[chat_id] = ["main"]
                await render_screen(chat_id, "accounts", push=False)
            else:
                await update.message.reply_text(f"❌ {msg}")
            return

    # ═══ Add admin flow ═══
    if _pending.get(chat_id, {}).get("mode") in ("add_admin", "del_admin"):
        # تمت معالجتها في الأعلى
        return

    # رسالة افتراضية
    await update.message.reply_text("استخدم الأزرار للتنقل.\n/start للقائمة.")


async def on_callback(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    u = update.effective_user
    record_tg_user(u)
    chat_id = update.effective_chat.id
    data = q.data or ""

    if not await guard_license(update):
        return

    # ═══ Navigation ═══
    if data == "nav:home":
        _nav_stack[chat_id] = ["main"]
        await render_screen(chat_id, "main", push=False)
        return
    if data == "nav:back":
        stack = _nav_stack.get(chat_id, ["main"])
        if len(stack) > 1:
            stack.pop()
        _nav_stack[chat_id] = stack
        await render_screen(chat_id, stack[-1], push=False)
        return

    if data == "nav:parts":
        await render_screen(chat_id, "parts", push=True)
        return
    if data == "nav:reels":
        await render_screen(chat_id, "reels", push=True)
        return
    if data == "nav:groups":
        await render_screen(chat_id, "groups", push=True)
        return
    if data == "nav:saved":
        await render_screen(chat_id, "saved", push=True)
        return
    if data == "nav:accounts":
        await render_screen(chat_id, "accounts", push=True)
        return
    if data == "nav:add_acc":
        await render_screen(chat_id, "add_acc", push=True)
        return
    if data == "nav:status":
        await render_screen(chat_id, "status", push=True)
        return
    if data == "nav:my":
        await render_screen(chat_id, "my", push=True)
        return
    if data == "nav:bulk":
        _pending[chat_id] = {"mode": "bulk"}
        await render_screen(chat_id, "bulk", push=True)
        return
    if data == "nav:admin":
        if not is_admin(u.id):
            await q.answer("⛔ غير مصرح", show_alert=True)
            return
        await render_screen(chat_id, "admin", push=True)
        return
    if data == "nav:admin_licenses":
        if not is_full_admin(u.id):
            await q.answer("⛔", show_alert=True)
            return
        await render_screen(chat_id, "admin_licenses", push=True)
        return

    if data == "admin:accounts":
        if not is_admin(u.id):
            await q.answer("⛔", show_alert=True)
            return
        await render_screen(chat_id, "admin_accounts", push=True)
        return

    if data == "admin:followers":
        if not is_owner(u.id):
            await q.answer("⛔ للمالك فقط", show_alert=True)
            return
        await render_screen(chat_id, "admin_followers", push=True)
        return

    if data == "admin:foll_count":
        pending_admin_action[chat_id] = {"type": "followers_count"}
        await q.edit_message_text(
            followers_panel_text() +
            "\n\n✏️ <b>أدخل العدد الآن في رسالة:</b>",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([
                [B("❌ إلغاء", cb="admin:foll_cancel", style="danger")]
            ]),
        )
        return

    if data == "admin:foll_confirm":
        action = pending_admin_action.get(chat_id)
        if not action or action.get("type") != "followers_confirm":
            await q.answer("لا شيء للتأكيد", show_alert=True)
            return
        count = action.get("count", 0)
        targets = action.get("targets", [])
        pending_admin_action.pop(chat_id, None)
        await q.edit_message_text("⏳ جاري تنفيذ المتابعات...")
        asyncio.create_task(_do_bulk_follow(chat_id, count, targets))
        return

    if data == "admin:foll_cancel":
        pending_admin_action.pop(chat_id, None)
        await render_screen(chat_id, "admin_followers", push=False)
        return

    if data == "admin:admins":
        if not is_admin(u.id):
            await q.answer("⛔", show_alert=True)
            return
        await render_screen(chat_id, "admin_admins", push=True)
        return

    if data == "admin:add_full":
        if not is_owner(u.id):
            await q.answer("⛔ للمالك فقط", show_alert=True)
            return
        _pending[chat_id] = {"mode": "add_admin", "readonly": False}
        await q.edit_message_text(
            "➕ إضافة أدمين كامل\n\nأرسل TG ID الخاص به:",
            reply_markup=InlineKeyboardMarkup([
                [B("❌ إلغاء", cb="nav:home", style="danger")]
            ]),
        )
        return

    if data == "admin:add_readonly":
        if not is_owner(u.id):
            await q.answer("⛔ للمالك فقط", show_alert=True)
            return
        _pending[chat_id] = {"mode": "add_admin", "readonly": True}
        await q.edit_message_text(
            "📖 إضافة أدمين قراءة فقط\n\nأرسل TG ID الخاص به:",
            reply_markup=InlineKeyboardMarkup([
                [B("❌ إلغاء", cb="nav:home", style="danger")]
            ]),
        )
        return

    if data == "admin:del_admin":
        if not is_owner(u.id):
            await q.answer("⛔ للمالك فقط", show_alert=True)
            return
        _pending[chat_id] = {"mode": "del_admin"}
        await q.edit_message_text(
            "🗑️ حذف أدمين\n\nأرسل TG ID:",
            reply_markup=InlineKeyboardMarkup([
                [B("❌ إلغاء", cb="nav:home", style="danger")]
            ]),
        )
        return

    # ═══ Actions: Start collect ═══
    if data == "act:start_collect":
        if pod.is_cycle_owner(u.id) is False:
            await q.answer(
                f"⚠️ الدورة يديرها {tg_username_by_id(pod.get_cycle_owner())}",
                show_alert=True,
            )
            return
        ok, msg = await pod.start_collection(chat_id)
        await q.answer(msg, show_alert=True)
        await render_screen(chat_id, "parts", push=False)
        return

    if data == "act:finish_verify":
        ok, msg = await pod.end_collection()
        await q.answer(msg, show_alert=True)
        await render_screen(chat_id, "parts", push=False)
        return

    if data == "act:tm":
        if pod.is_cycle_owner(u.id) is False:
            await q.answer("⚠️ الدورة لشخص آخر", show_alert=True)
            return
        ok, msg = await pod.follow_all(chat_id)
        await q.answer(msg[:200], show_alert=True)
        await render_screen(chat_id, "reels", push=False)
        return

    if data == "act:reel_request":
        await pod._send_reel_request()
        await q.answer("✅ أُرسل الطلب", show_alert=True)
        return

    if data == "act:check_reels":
        if pod.is_cycle_owner(u.id) is False:
            await q.answer("⚠️ الدورة لشخص آخر", show_alert=True)
            return
        await q.answer("⏳ جاري الفحص...")
        asyncio.create_task(pod.check_all(chat_id=chat_id))
        return

    if data == "act:recheck":
        if pod.is_cycle_owner(u.id) is False:
            await q.answer("⚠️ الدورة لشخص آخر", show_alert=True)
            return
        await q.answer("⏳ إعادة الفحص...")
        asyncio.create_task(pod.check_all(chat_id=chat_id))
        return

    if data == "act:last_chance":
        ok, msg = await pod.send_last_chance()
        await q.answer(msg[:200], show_alert=True)
        return

    if data == "act:stop_cycle":
        ok, msg = pod.stop_cycle()
        await q.answer(msg, show_alert=True)
        _nav_stack[chat_id] = ["main"]
        await render_screen(chat_id, "main", push=False)
        return

    if data == "act:select_group":
        await render_screen(chat_id, "groups", push=True)
        return

    if data == "act:fetch_threads":
        await q.answer("⏳ جلب المجموعات...")
        threads, err = await asyncio.to_thread(pod.get_threads_cached, True)
        if err:
            await q.answer(f"❌ {err}", show_alert=True)
            return
        await render_screen(chat_id, "saved", push=False)
        return

    if data == "act:add_group_url":
        _pending[chat_id] = {"mode": "add_group_url"}
        await q.edit_message_text(
            "🔗 إضافة مجموعة برابط\n\n"
            "أرسل الرابط:\n"
            "<code>https://instagram.com/direct/t/123456</code>",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([
                [B("❌ إلغاء", cb="nav:groups", style="danger")]
            ]),
        )
        return

    if data == "act:manual_msg":
        if not pod.target_thread_id:
            await q.answer("⚠️ اختر مجموعة أولاً", show_alert=True)
            return
        _pending[chat_id] = {"mode": "manual_msg"}
        await q.edit_message_text(
            "✉️ إرسال رسالة يدوية\n\n"
            f"إلى: <b>{pod.target_thread_title}</b>\n\n"
            "اكتب رسالتك:",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([
                [B("❌ إلغاء", cb="nav:groups", style="danger")]
            ]),
        )
        return

    if data == "act:dm_user":
        _pending[chat_id] = {"mode": "dm_user_input"}
        await q.edit_message_text(
            "✉️ إرسال رسالة لمستخدم\n\n"
            "أرسل: <code>@username رسالتك</code>\n"
            "أو أرسل الاسم أولاً:",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([
                [B("❌ إلغاء", cb="nav:groups", style="danger")]
            ]),
        )
        return

    if data.startswith("target:set:"):
        tid = data.split(":", 2)[2]
        ok, msg = pod.set_target_by_id(tid)
        await q.answer(msg[:200], show_alert=True)
        if ok:
            await render_screen(chat_id, "parts", push=False)
        return

    if data.startswith("acc:activate:"):
        aid = int(data.split(":", 2)[2])
        ok, msg = pod._activate_account(aid)
        await q.answer(msg[:200], show_alert=True)
        await render_screen(chat_id, "accounts", push=False)
        return

    if data.startswith("part:rm:"):
        uname = data.split(":", 2)[2]
        ok, msg = pod.remove_participant(uname)
        await q.answer(msg[:200], show_alert=True)
        await render_screen(chat_id, "parts", push=False)
        return

    if data == "part:add":
        _pending[chat_id] = {"mode": "add_participant"}
        await q.edit_message_text(
            "➕ إضافة مشارك\n\nأرسل اسم المستخدم:",
            reply_markup=InlineKeyboardMarkup([
                [B("❌ إلغاء", cb="nav:parts", style="danger")]
            ]),
        )
        return

    if data.startswith("reel:rm:"):
        sc = data.split(":", 2)[2]
        ok, msg = pod.remove_reel(sc)
        await q.answer(msg[:200], show_alert=True)
        await render_screen(chat_id, "reels", push=False)
        return

    if data == "reel:add":
        _pending[chat_id] = {"mode": "add_reel"}
        await q.edit_message_text(
            "➕ إضافة ريل\n\n"
            "أرسل: <code>@owner https://instagram.com/reel/ABC123/</code>\n"
            "أو: <code>https://instagram.com/reel/ABC123/</code>\n"
            "أو كود فقط: <code>ABC123</code>",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([
                [B("❌ إلغاء", cb="nav:reels", style="danger")]
            ]),
        )
        return

    # ═══ Admin actions ═══
    if data.startswith("admin:user:"):
        if not is_full_admin(u.id):
            await q.answer("⛔", show_alert=True)
            return
        tid = data.split(":", 2)[2]
        await q.edit_message_text(
            admin_user_detail_text(tid),
            parse_mode=ParseMode.HTML,
            reply_markup=admin_user_detail_kb(tid),
        )
        return

    if data == "admin:users":
        if not is_full_admin(u.id):
            await q.answer("⛔", show_alert=True)
            return
        await render_screen(chat_id, "admin_users", push=True)
        return

    if data == "admin:new_lic":
        if not is_full_admin(u.id):
            await q.answer("⛔", show_alert=True)
            return
        # إنشاء كود افتراضي 30 يوم
        ok, code_str = create_license(30, False, created_by=str(u.id))
        if ok:
            await q.answer("✅ تم إنشاء كود", show_alert=True)
            await send_long_tg_message(
                chat_id,
                f"🔑 كود جديد:\n{code(code_str)}\n\n"
                f"⏱️ الصلاحية: 30 يوم\n"
                f"👤 بواسطة: {tg_username_by_id(u.id)}",
            )
        else:
            await q.answer(code_str, show_alert=True)
        return

    if data == "admin:licenses":
        if not is_full_admin(u.id):
            await q.answer("⛔", show_alert=True)
            return
        await render_screen(chat_id, "admin_licenses", push=True)
        return

    if data == "admin:clean_lics":
        if not is_owner(u.id):
            await q.answer("⛔", show_alert=True)
            return
        removed = delete_unused_licenses()
        await q.answer(f"🧹 حذف {removed}", show_alert=True)
        await render_screen(chat_id, "admin", push=False)
        return

    if data == "admin:broadcast":
        if not is_full_admin(u.id):
            await q.answer("⛔", show_alert=True)
            return
        _pending[chat_id] = {"mode": "broadcast"}
        await q.edit_message_text(
            "📢 رسالة جماعية\n\nأرسل نص الرسالة:",
            reply_markup=InlineKeyboardMarkup([
                [B("❌ إلغاء", cb="nav:admin", style="danger")]
            ]),
        )
        return

    if data.startswith("admin:ext:"):
        if not is_full_admin(u.id):
            await q.answer("⛔", show_alert=True)
            return
        parts = data.split(":", 3)
        days = int(parts[2])
        tid = parts[3]
        ok, msg = extend_user_days(tid, days)
        await q.answer(msg[:200], show_alert=True)
        await q.edit_message_text(
            admin_user_detail_text(tid),
            parse_mode=ParseMode.HTML,
            reply_markup=admin_user_detail_kb(tid),
        )
        return

    if data.startswith("admin:perm:"):
        if not is_full_admin(u.id):
            await q.answer("⛔", show_alert=True)
            return
        tid = data.split(":", 2)[2]
        ok, msg = make_user_permanent(tid)
        await q.answer(msg[:200], show_alert=True)
        await q.edit_message_text(
            admin_user_detail_text(tid),
            parse_mode=ParseMode.HTML,
            reply_markup=admin_user_detail_kb(tid),
        )
        return

    if data.startswith("admin:block:"):
        if not is_full_admin(u.id):
            await q.answer("⛔", show_alert=True)
            return
        tid = data.split(":", 2)[2]
        ok, msg = block_user_license(tid, True)
        await q.answer(msg[:200], show_alert=True)
        await q.edit_message_text(
            admin_user_detail_text(tid),
            parse_mode=ParseMode.HTML,
            reply_markup=admin_user_detail_kb(tid),
        )
        return

    if data.startswith("admin:unblock:"):
        if not is_full_admin(u.id):
            await q.answer("⛔", show_alert=True)
            return
        tid = data.split(":", 2)[2]
        ok, msg = block_user_license(tid, False)
        await q.answer(msg[:200], show_alert=True)
        await q.edit_message_text(
            admin_user_detail_text(tid),
            parse_mode=ParseMode.HTML,
            reply_markup=admin_user_detail_kb(tid),
        )
        return

    if data.startswith("admin:deluser:"):
        if not is_owner(u.id):
            await q.answer("⛔", show_alert=True)
            return
        tid = data.split(":", 2)[2]
        ok, msg = delete_user_license(tid)
        await q.answer(msg[:200], show_alert=True)
        await render_screen(chat_id, "admin_users", push=False)
        return

    if data == "lic:enter":
        await q.edit_message_text(
            "🔑 أدخل كود التفعيل:",
            reply_markup=InlineKeyboardMarkup([
                [B("❌ إلغاء", cb="nav:home", style="danger")]
            ]),
        )
        _pending[chat_id] = {"mode": "license"}
        return

    if data == "json:export":
        if not is_full_admin(u.id):
            await q.answer("⛔", show_alert=True)
            return
        # تصدير سريع بدون جلسات
        data_export = {
            "exported_at": datetime.now(timezone.utc).isoformat(),
            "accounts": get_all_accounts_snapshot(),
            "admins": sorted(_ADMINS_CACHE),
            "readonly_admins": sorted(_READONLY_ADMINS_CACHE),
            "users_count": len(get_all_users_snapshot()),
        }
        text_json = json.dumps(data_export, ensure_ascii=False, indent=2)
        await q.message.reply_document(
            io.BytesIO(text_json.encode()),
            filename=f"pod_export_{int(time.time())}.json",
        )
        return

    if data == "json:import":
        await q.answer("استخدم /start بعد رفع ملف")
        return

    await q.answer("⚠️ زر غير معروف")


async def _do_bulk_follow(chat_id, count, targets):
    """تنفيذ المتابعات من الحسابات المسجلة."""
    accounts = get_all_accounts_snapshot()
    if len(accounts) < count:
        await send_long_tg_message(
            chat_id,
            f"⚠️ الحسابات المتاحة {len(accounts)} أقل من المطلوب {count}"
        )
        return

    # اختيار الحسابات
    import random
    selected = random.sample(accounts, count)

    # جدول التوزيع: لكل حساب هدف واحد (round robin)
    # إذا count > len(targets): كل target يأخذ عدة حسابات
    plan = []
    idx = 0
    for acc in selected:
        target = targets[idx % len(targets)]
        plan.append((acc, target))
        idx += 1

    await send_long_tg_message(
        chat_id,
        f"⏳ بدء المتابعة: {len(plan)} عملية\n"
        f"📱 الحسابات: {count}\n"
        f"🎯 الأهداف: {len(targets)}"
    )

    # تنفيذ بالتوازي المحدود
    sem = asyncio.Semaphore(5)
    ok_n = fail_n = 0
    done = 0
    lock = asyncio.Lock()

    async def do_one(acc, target):
        nonlocal ok_n, fail_n, done
        async with sem:
            try:
                # تحميل الجلسة
                ig = IGClient(acc["session_file"])
                if not ig._load_session(fallback_username=acc["username"]):
                    async with lock:
                        fail_n += 1
                        done += 1
                    return
                uid, err = await retry_async(
                    ig.user_id_from_username, target,
                    label=f"uid_{target}",
                )
                if err or not uid:
                    async with lock:
                        fail_n += 1
                        done += 1
                    return
                ok, err = await retry_async(
                    ig.follow_user, uid,
                    label=f"follow_{target}",
                )
                async with lock:
                    if ok:
                        ok_n += 1
                    else:
                        fail_n += 1
                    done += 1
                    if done % 20 == 0 or done == len(plan):
                        try:
                            await _app.bot.send_message(
                                chat_id,
                                f"📊 تقدّم: {done}/{len(plan)}\n"
                                f"✅ {ok_n} | ❌ {fail_n}",
                            )
                        except Exception:
                            pass
            except Exception:
                async with lock:
                    fail_n += 1
                    done += 1

    tasks = [do_one(acc, target) for acc, target in plan]
    await asyncio.gather(*tasks)

    await send_long_tg_message(
        chat_id,
        f"✅ اكتملت العملية\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n"
        f"✅ نجح: {ok_n}\n"
        f"❌ فشل: {fail_n}"
    )


async def cmd_add_admin_input(update, ctx, chat_id, text):
    """معالج إدخال إضافة أدمين"""
    pass  # مُدمج في on_text


# ═══════════════════════════════════════════════════════════════
#  Main
# ═══════════════════════════════════════════════════════════════

def main():
    global _app, pod

    db_init()
    pod = PodManager(notify)
    pod.load_session_if_exists()

    app = (
        ApplicationBuilder()
        .token(TELEGRAM_TOKEN)
        .request(HTTPXRequest(connect_timeout=30, read_timeout=30))
        .build()
    )
    _app = app

    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("admin", cmd_admin))
    app.add_handler(CommandHandler("help", cmd_help))
    app.add_handler(CallbackQueryHandler(on_callback))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, on_text))

    print("🤖 Bot starting...")
    app.run_polling(drop_pending_updates=True)


if __name__ == "__main__":
    main()