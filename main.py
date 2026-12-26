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
_ADMINS_CACHE = set(ENV_ADMIN_IDS)
_READONLY_ADMINS_CACHE = set()  # ← جديد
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
        readonly_admins = sorted(_READONLY_ADMINS_CACHE)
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
        "readonly_admins": readonly_admins,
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
            readonly_admins = sorted(_READONLY_ADMINS_CACHE)
            tg_users = dict(_TG_USERS_CACHE)
            licenses_copy = dict(_LICENSES_CACHE)
            users_lic = dict(_USERS_LICENSE_CACHE)
            accounts_copy = [dict(v) for v in _ACCOUNTS_CACHE.values()]
            targets_copy = [dict(v) for v in _TARGETS_CACHE.values()]

        kv_copy["telegram_users"] = json.dumps(tg_users, ensure_ascii=False)
        kv_copy["extra_admins"] = json.dumps(
            [a for a in admins if a not in ENV_ADMIN_IDS]
        )
        kv_copy["readonly_admins"] = json.dumps(
            [a for a in readonly_admins if a not in ENV_ADMIN_IDS]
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
                "(code, days, permanent, used_by, used_at, created_at, created_by) "
                "VALUES(?,?,?,?,?,?,?)",
                [
                    (
                        lic.get("code", ""),
                        int(lic.get("days", 0) or 0),
                        1 if lic.get("permanent") else 0,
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
                "(tg_id, username, first_name, expires_at, permanent, activated_at, active) "
                "VALUES(?,?,?,?,?,?,?)",
                [
                    (
                        str(tg_id),
                        u.get("username", "") or "",
                        u.get("first_name", "") or "",
                        u.get("expires_at") or "",
                        1 if u.get("permanent") else 0,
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
#  KV + License + Admin permissions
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
    try:
        return int(user_id) in _READONLY_ADMINS_CACHE
    except Exception:
        return False


def is_any_admin(user_id):
    return is_admin(user_id) or is_readonly_admin(user_id)


def admin_can_write(user_id):
    """الأدمن الكامل فقط يقدر يكتب/يعدل/يحذف. الأدمن القراءة-فقط لا."""
    return is_admin(user_id)


def add_readonly_admin(uid):
    try:
        uid = int(uid)
    except Exception:
        return False, "ID غير صالح."
    with _STATE_LOCK:
        if uid in _ADMINS_CACHE:
            return False, "هذا المستخدم مشرف كامل بالفعل."
        _READONLY_ADMINS_CACHE.add(uid)
    mark_dirty()
    return True, f"👁️ تم إضافة {uid} كمشرف قراءة فقط."


def remove_readonly_admin(uid):
    try:
        uid = int(uid)
    except Exception:
        return False, "ID غير صالح."
    with _STATE_LOCK:
        _READONLY_ADMINS_CACHE.discard(uid)
    mark_dirty()
    return True, f"🗑️ تم حذف {uid} من مشرفي القراءة فقط."


def add_full_admin(uid):
    try:
        uid = int(uid)
    except Exception:
        return False, "ID غير صالح."
    with _STATE_LOCK:
        if uid in ENV_ADMIN_IDS:
            return False, "هذا المستخدم مالك بالفعل."
        _READONLY_ADMINS_CACHE.discard(uid)
        _ADMINS_CACHE.add(uid)
    mark_dirty()
    return True, f"👑 تم إضافة {uid} كمشرف كامل."


def tg_name_from_id(tid):
    if not tid:
        return "—"
    s = str(tid)
    u = _TG_USERS_CACHE.get(s)
    if u:
        return u.get("username") or u.get("first_name") or f"ID:{s}"
    return f"ID:{s}"


def _reload_admins_and_tg():
    global _TG_USERS_CACHE
    with _STATE_LOCK:
        _ADMINS_CACHE.clear()
        _ADMINS_CACHE.update(ENV_ADMIN_IDS)
        _READONLY_ADMINS_CACHE.clear()
        try:
            for x in json.loads(_KV_CACHE.get("extra_admins", "[]")):
                _ADMINS_CACHE.add(int(x))
            for x in json.loads(_KV_CACHE.get("readonly_admins", "[]")):
                _READONLY_ADMINS_CACHE.add(int(x))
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


def create_license(days, permanent, code="", created_by=""):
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
    code = _normalize_license_code(code)
    if not code:
        return False, "❌ الكود فارغ."
    with _STATE_LOCK:
        lic = _LICENSES_CACHE.get(code)
        if not lic:
            for k, v in _LICENSES_CACHE.items():
                if _normalize_license_code(k) == code:
                    lic = v
                    code = k
                    break
        if not lic:
            return False, "❌ كود التفعيل غير موجود."
        if lic.get("used_by") and str(lic.get("used_by")) != str(tg_id):
            return False, "⚠️ هذا الكود مستخدم بالفعل."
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
    days = int(lic.get("days", 0))
    return True, f"✅ تم التفعيل! صلاحيتك صالحة لمدة {days} يوم."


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
        ro_admins = data.get("readonly_admins") or []
        ro_extra = [
            int(a) for a in ro_admins
            if str(a).isdigit() and int(a) not in ENV_ADMIN_IDS
        ]
        if ro_extra:
            c.execute(
                "INSERT INTO kv(k,v) VALUES('readonly_admins',?) "
                "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                (json.dumps(ro_extra),),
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
                "(code, days, permanent, used_by, used_at, created_at, created_by) "
                "VALUES(?,?,?,?,?,?,?)",
                (
                    code,
                    int(lic.get("days", 0) or 0),
                    1 if lic.get("permanent") else 0,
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
                    "(tg_id, username, first_name, expires_at, permanent, activated_at, active) "
                    "VALUES(?,?,?,?,?,?,?)",
                    (
                        str(tid),
                        u.get("username", "") or "",
                        u.get("first_name", "") or "",
                        u.get("expires_at") or "",
                        1 if u.get("permanent") else 0,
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

    def send_dm_to_user(self, username, text):
        """إرسال رسالة خاصة لمستخدم إنستغرام بواسطة اسم المستخدم."""
        with self._lock:
            try:
                uid = self.client.user_id_from_username(username)
                self.client.direct_send(text, user_ids=[uid])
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
                code = getattr(info, "code", None)
                owner = getattr(getattr(info, "user", None), "username", None)
                return (code, owner), None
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
            last_err = f"{label}: مهلة الاتصال انتهت"
        except Exception as e:
            last_err = f"{label}: {e}"
        if i < n - 1:
            await asyncio.sleep(0.3)
    return None, last_err or f"{label}: فشل"


# ═══════════════════════════════════════════════════════════════
#  PodManager
# ═══════════════════════════════════════════════════════════════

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
        return {"participants": p, "reels": r, "followed": f}

    def get_progress_text(self):
        if self._prog_total > 0:
            return (
                f"⏳ {self._prog_title}\n"
                f"{make_progress_bar(self._prog_cur, self._prog_total)}"
            )
        return ""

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
        return os.path.join(SESSION_DIR, f"acc_{ts}.json")

    def _set_cycle_owner(self, tg_id, name=""):
        self._cycle_owner_tg = tg_id
        self._cycle_owner_name = name or ""

    async def _verify_cycle_owner(self, uid):
        """التحقق من أن المستخدم هو مالك الدورة الحالية. إذا لا يوجد مالك، يتم تعيينه."""
        if not uid:
            return True, None
        if self._cycle_owner_tg is None:
            self._set_cycle_owner(uid)
            return True, None
        if self._cycle_owner_tg == uid:
            return True, None
        # مستخدم آخر — مسموح فقط إذا كانت الدورة غير نشطة
        if self.state in (State.IDLE, State.LOGGED_IN, State.TARGET_SET):
            self._set_cycle_owner(uid)
            return True, None
        owner_name = tg_name_from_id(self._cycle_owner_tg)
        return False, f"⚠️ الدورة النشطة حالياً تخص {owner_name}. انتظر انتهاءها."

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
        if viewer_tg_id is None or is_owner(viewer_tg_id) or is_admin(viewer_tg_id):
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
        if requester_tg_id is not None and not (
            is_owner(requester_tg_id) or is_admin(requester_tg_id)
        ):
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
        m = USERNAME_RE.match(raw_username.strip())
        if not m:
            return False, "اسم المستخدم غير صالح."
        uname = m.group(1).lstrip("@")
        key = uname.lower()
        with self._mem_lock:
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
                    return True, f"✅ تم تحديث مالك الريل {sc} إلى @{owner_override}"
                return True, f"ℹ️ الريل {sc} موجود مسبقاً."
            self._reels[sc] = {
                "shortcode": sc,
                "url": url,
                "owner_ig": owner,
                "added_at": datetime.now(timezone.utc).isoformat(),
            }
        mark_dirty()
        return True, f"✅ تم إضافة الريل @{owner} ({sc})"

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
        self._cycle_owner_tg = None  # ← إعادة تعيين مالك الدورة
        self._cycle_owner_name = ""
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
        parts = [p for p in self.snapshot_parts() if not p.get("followed")]
        if not parts:
            await self._send_reel_request()
            await asyncio.sleep(0.2)
            self.set_state(State.COLLECTING_REELS)
            self._start_poll()
            self.schedule_refresh_panels(seed_chat_id=chat_id)
            return True, "الجميع متابَعون. طُلبت الريلز."

        total = len(parts)
        await self.start_progress(chat_id, "👥 جاري متابعة المشاركين...")
        ok_n = fail_n = 0
        for i, p in enumerate(parts, 1):
            if self._cycle_cancel.is_set():
                await self.finish_progress()
                return False, "🛑 تم إلغاء المتابعة."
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
            return False, "🛑 تم إلغاء المتابعة."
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
            "الآن يجب على المشاركين الرد (Reply) على رسالة الريلز بروابط ريلاتهم."
        )

    async def _send_reel_request(self):
        msg = (
            "🔔 تمت متابعتكم جميعًا.\n"
            "الرجاء قبول طلب المتابعة.\n\n"
            "📸 الآن أرسلوا رابط ريل واحد فقط لكل مشارك كـ *رد (Reply)* على هذه الرسالة."
        )
        self._reel_prompt_msg_id = None
        await self._send_and_get_id(
            self.target_thread_id, msg, mark_as="reel_prompt"
        )

    async def start_reel_collection(self, chat_id=None):
        """بدء استقبال الريلز بدون متابعة (للمرحلة 3)."""
        if not self.ensure_active_loaded():
            return False, "لم تسجّل الدخول."
        if not self.target_thread_id:
            return False, "لم تحدد مجموعة."
        self._cycle_cancel.clear()
        self.set_state(State.COLLECTING_REELS)
        if chat_id:
            self._set_cycle_owner(chat_id, "")
        await self._send_reel_request()
        await asyncio.sleep(0.2)
        self._start_poll()
        self.schedule_refresh_panels(seed_chat_id=chat_id)
        return True, "✅ تم بدء استقبال الريلز."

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
        await self.start_progress(chat_id, "⚡ بدء فحص الريلز...")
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
                        results[idx] = (owner, sc, set(), False,
                                        f"خطأ تحميل: {err}")
                        done_count += 1
                        await self.update_progress(
                            f"⚡ فحص الريلز: @{owner} ({sc})",
                            done_count, total_reels,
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
                                        f"خطأ تعليقات: {cerr}")
                        done_count += 1
                        await self.update_progress(
                            f"⚡ فحص الريلز: @{owner} ({sc})",
                            done_count, total_reels,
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
                        f"⚡ فحص الريلز: @{owner} ({sc})",
                        done_count, total_reels,
                    )

        await asyncio.gather(*[worker(i, r) for i, r in enumerate(reels)])
        if self._cycle_cancel.is_set():
            await self.finish_progress()
            return False, "🛑 تم إلغاء الفحص."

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
                    per_participant[u]["missed"].append(
                        (owner, sc, url_full)
                    )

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
        report_lines = [
            "📊 تقرير فحص الـ Pod",
            SEP,
            f"👥 المشاركون: {len(parts)}",
            f"🎬 الريلز: {total_reels}",
            f"👍 الإعجاب: {likes_ok}/{total_reels}",
            SEP,
            "",
        ]

        if passed_list:
            report_lines.append(f"✅ المطبقون — {len(passed_list)}")
            report_lines.append(SEP)
            for i, (u, st) in enumerate(passed_list, 1):
                report_lines.append(f"{i}. @{u} ✅")
            report_lines.append("")

        if failed_list:
            report_lines.append(f"❌ غير المطبقين — {len(failed_list)}")
            report_lines.append(SEP)
            for i, (u, st) in enumerate(failed_list, 1):
                missed = st["total"] - st["passed"]
                report_lines.append(f"{i}. @{u} ❌ (-{missed})")
            report_lines.append("")

        # ═══ إرسال إلى مجموعة إنستغرام (كما في الصورة، بدون روابط) ═══
        if self.target_thread_id:
            if passed_list:
                plines = [
                    f"{i}. @{u} ✅"
                    for i, (u, st) in enumerate(passed_list, 1)
                ]
                await self._send_chunked_to_thread(
                    self.target_thread_id,
                    "✅ قائمة المطبقين",
                    plines, chunk_size=30,
                )
            if failed_list:
                flines = [
                    f"{i}. @{u} ❌ (-{st['total'] - st['passed']})"
                    for i, (u, st) in enumerate(failed_list, 1)
                ]
                await self._send_chunked_to_thread(
                    self.target_thread_id,
                    "❌ قائمة غير المطبقين",
                    flines, chunk_size=30,
                )

        # ═══ رسائل خاصة لغير المطبقين عبر تيليجرام (مع الروابط) ═══
        for u, st in failed_list:
            tg_id = find_tg_id_by_username(u)
            if not tg_id:
                continue
            try:
                missed = st["total"] - st["passed"]
                pm = [
                    f"⚠️ مرحباً @{u}",
                    "",
                    f"📋 فاتك التعليق على {missed} ريل من أصل {st['total']}.",
                    "",
                    "🎬 الريلز التي لم تعلق عليها:",
                ]
                for owner, sc, url_full in st["missed"][:20]:
                    pm.append(f"• @{owner}: {url_full}")
                if len(st["missed"]) > 20:
                    pm.append(f"… و{len(st['missed']) - 20} ريل آخر.")
                pm.append("")
                pm.append("⏳ الرجاء التعليق عليها قبل إغلاق الدورة.")
                await send_long_tg_message(tg_id, "\n".join(pm))
            except Exception as e:
                logger.warning(f"private msg @{u} failed: {e}")

        await self.finish_progress()
        self.set_state(State.REPORTED)
        self.schedule_refresh_panels()

        report_text = "\n".join(report_lines)
        owner_tg = self._cycle_owner_tg or chat_id
        if owner_tg:
            kv_set(f"last_report_{owner_tg}", report_text)
            if not silent_to_owner:
                try:
                    await send_long_tg_message(owner_tg, report_text)
                except Exception as e:
                    logger.warning(f"send report failed: {e}")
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
            if not item or item[4]:
                continue
            owner, sc, commenters, _lk, _er = item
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

        if self.state == State.COLLECTING:
            is_reply_to_prompt = bool(
                reply_to and self._prompt_msg_id
                and reply_to == self._prompt_msg_id
            )
            prompt_known = bool(self._prompt_msg_id)

            if is_reply_to_prompt:
                parsed = False
                for t in texts:
                    mm = USERNAME_AT_RE.match(t.strip())
                    if mm:
                        self.add_participant_manual(mm.group(1), user_id)
                        parsed = True
                        break
                if not parsed:
                    self.add_participant_manual(username, user_id)
                return

            if not prompt_known:
                for t in texts:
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
#  Telegram UI Helpers
# ═══════════════════════════════════════════════════════════════

logging.basicConfig(
    format="%(asctime)s | %(levelname)s | %(message)s",
    level=logging.INFO,
)
logger = logging.getLogger("podbot")

_app = None
pod = None


def is_admin_update(update):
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
    if is_owner(u.id) or is_any_admin(u.id):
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
    rows.append([B("🔑 لدي كود تفعيل", cb="lic:enter", style="success")])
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
    if pod._cycle_owner_tg:
        lines.append(f"• مالك الدورة: {tg_name_from_id(pod._cycle_owner_tg)}")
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
    with _STATE_LOCK:
        accounts_n = len(_ACCOUNTS_CACHE)
        read_only_n = len(_READONLY_ADMINS_CACHE)
    return (
        "👑 لوحة الإدارة\n"
        "━━━━━━━━━━━━━━━━━━━━━━\n"
        f"👥 المستخدمون: {len(users)}\n"
        f"🟢 النشطون: {active}\n"
        f"🔑 الأكواد: {len(lics)} (متاح: {unused})\n"
        f"👤 المشرفون الكاملون: {len(_ADMINS_CACHE)}\n"
        f"👁️ مشرفو القراءة-فقط: {read_only_n}\n"
        f"📱 الحسابات المضافة: {accounts_n}\n"
    )


def admin_panel_kb(readonly=False):
    if readonly:
        rows = [
            [B("📋 الأكواد", cb="admin:licenses", style="primary")],
            [B("👥 المستخدمون", cb="admin:users", style="primary")],
            [B("👤 الحسابات المضافة", cb="admin:accounts", style="primary")],
            [B("📊 الحالة", cb="nav:status", style="primary")],
        ]
    else:
        rows = [
            [B("🔑 إنشاء كود", cb="admin:new_lic", style="success"),
             B("📋 الأكواد", cb="admin:licenses", style="primary")],
            [B("👥 المستخدمون", cb="admin:users", style="primary"),
             B("🧹 حذف الأكواد غير المستخدمة",
               cb="admin:clean_lics", style="danger")],
            [B("👤 الحسابات المضافة", cb="admin:accounts", style="primary"),
             B("👥 متابعة جماعية", cb="admin:followers", style="primary")],
            [B("👑 إضافة أدمن كامل", cb="admin:new_admin", style="primary"),
             B("👁️ إضافة أدمن قراءة-فقط",
               cb="admin:new_readonly", style="primary")],
            [B("📢 إرسال جماعي", cb="admin:broadcast", style="primary")],
            [B("🔄 تصدير JSON", cb="json:export", style="primary"),
             B("📥 استيراد JSON", cb="json:import", style="primary")],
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


def admin_user_detail_kb(tid, readonly=False):
    tid = str(tid)
    with _STATE_LOCK:
        u = _USERS_LICENSE_CACHE.get(tid) or {}
    blocked = int(u.get("active", 1) or 0) == 0
    if readonly:
        rows = []
    else:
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
    return InlineKeyboardMarkup(rows)


# ═══════════════════════════════════════════════════════════════
#  Bulk Follow feature (Admin)
# ═══════════════════════════════════════════════════════════════

async def admin_bulk_follow(chat_id, target_username, count):
    """استخدام حسابات مضافة للمتابعة الجماعية."""
    accounts = list(_ACCOUNTS_CACHE.values())
    if not accounts:
        return False, "لا توجد حسابات مضافة."
    n = min(count, len(accounts))
    await send_transient(chat_id,
        f"⏳ جاري استخدام {n} حساب لمتابعة @{target_username}...",
        delete_after=None)
    ok_n = fail_n = 0
    results = []
    for i, acc in enumerate(accounts[:n], 1):
        try:
            ig = IGClient(acc["session_file"])
            if not ig._load_session(fallback_username=acc.get("username")):
                fail_n += 1
                results.append((acc.get("username"), False, "جلسة منتهية"))
                continue
            uid, err = ig.user_id_from_username(target_username)
            if err or not uid:
                fail_n += 1
                results.append((acc.get("username"), False, err or "no uid"))
                continue
            ok, err = ig.follow_user(uid)
            if ok:
                ok_n += 1
                results.append((acc.get("username"), True, None))
            else:
                fail_n += 1
                results.append((acc.get("username"), False, err))
        except Exception as e:
            fail_n += 1
            results.append((acc.get("username"), False, str(e)))
        await asyncio.sleep(0.4)
        # تحديث كل 10 حسابات
        if i % 10 == 0:
            try:
                await _app.bot.edit_message_text(
                    chat_id=chat_id,
                    message_id=_transient[chat_id][-1],
                    text=f"⏳ متابعة @{target_username}: {i}/{n}\n✅ {ok_n} | ❌ {fail_n}",
                )
            except Exception:
                pass
    # النتيجة النهائية
    final = (
        f"✅ اكتمل المتابعة الجماعية\n"
        f"• الهدف: @{target_username}\n"
        f"• تم بنجاح: {ok_n}\n"
        f"• فشل: {fail_n}\n"
        f"• المجموع: {n}\n"
    )
    failed_list = [r for r in results if not r[1]]
    if failed_list:
        final += "\n❌ الحسابات التي فشلت:\n"
        for u, _, err in failed_list[:20]:
            final += f"• @{u}: {err}\n"
    return True, final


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
        except Exception:
            try:
                m = await _app.bot.send_message(
                    chat_id, text[:4000], reply_markup=kb
                )
                _menu_msg_ids[chat_id] = m.message_id
            except Exception as e:
                logger.warning(f"render_screen send failed: {e}")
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
    full_admin = is_admin(uid)
    ro_admin = is_readonly_admin(uid)
    pending = _pending.get(chat_id) or {}
    collect_mode = pending.get("mode") == "collect"
    prog_text = pod.get_progress_text() if pod else ""
    readonly_view = ro_admin and not full_admin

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
            "👋 اختر المرحلة:\n"
            "1️⃣ اختيار المجموعة\n"
            "2️⃣ جمع المشاركين\n"
            "3️⃣ استقبال الريلز\n"
            "4️⃣ الفحص والتقرير\n"
        )
        if prog_text:
            base += "\n\n" + prog_text
        text = with_flash(base)
        rows = [
            [B("1️⃣ المرحلة 1: اختيار المجموعة",
               cb="nav:phase1", style="success")],
            [B("2️⃣ المرحلة 2: جمع المشاركين",
               cb="nav:phase2", style="success")],
            [B("3️⃣ المرحلة 3: استقبال الريلز",
               cb="nav:phase3", style="success")],
            [B("4️⃣ المرحلة 4: الفحص والتقرير",
               cb="nav:phase4", style="success")],
            [B("👤 الحسابات", cb="nav:accounts", style="primary"),
             B("📋 المجموعات", cb="nav:groups", style="primary")],
            [B("💬 رسالة يدوية", cb="nav:manual_msg", style="primary"),
             B("📊 الحالة", cb="nav:status", style="primary")],
        ]
        if full_admin or ro_admin:
            rows.append([B("⚙️ لوحة الإدارة", cb="admin:main", style="primary")])
        rows.append([B("🛑 إنهاء الدورة", cb="act:stop_cycle", style="danger")])
        return text, InlineKeyboardMarkup(rows)

    # ═══ Phase 1: Select Group ═══
    if screen == "phase1":
        base = "1️⃣ المرحلة 1: اختيار المجموعة\n━━━━━━━━━━━━━━━━━━━━━━\n"
        if pod.target_thread_title:
            base += f"✅ المجموعة الحالية: {pod.target_thread_title}\n"
        else:
            base += "⚠️ لم تحدد مجموعة بعد.\n"
        base += "\nاختر من القائمة أو أضف مجموعة برابط."
        text = with_flash(base)
        rows = []
        threads, err = pod.get_threads_cached()
        if threads and not err:
            for t in threads[:15]:
                title = t.get("title") or f"thread-{t['id']}"
                tid = str(t.get("id") or "")
                rows.append([B(f"👥 {title}", cb=f"grp:sel:{tid}",
                               style="primary")])
        else:
            rows.append([B("⚠️ اضغط لجلب المجموعات",
                           cb="grp:refresh", style="success")])
        rows.append([
            B("🔄 تحديث/جلب المعلومات", cb="grp:refresh", style="success"),
            B("➕ إضافة برابط", cb="grp:add_link", style="success"),
        ])
        rows.append([
            B("💬 رسالة يدوية", cb="nav:manual_msg", style="primary"),
        ])
        rows.extend(nav_rows())
        return text, InlineKeyboardMarkup(rows)

    # ═══ Phase 2: Collect Participants ═══
    if screen == "phase2":
        parts = pod.snapshot_parts()
        collecting = pod.state == State.COLLECTING
        base = (
            "2️⃣ المرحلة 2: جمع المشاركين\n"
            "━━━━━━━━━━━━━━━━━━━━━━\n"
            f"• الحالة: {'🟢 جاري الجمع' if collecting else '⚪ متوقف'}\n"
            f"• عدد المشاركين: {len(parts)}\n"
        )
        if prog_text:
            base += "\n" + prog_text
        if collecting:
            base += (
                "\n⚠️ المشاركون يردون على رسالة البوت في إنستغرام\n"
                "بصيغة @username"
            )
        text = with_flash(base)
        rows = []
        if not collecting:
            rows.append([B("▶️ بدء الجمع في المجموعة",
                           cb="act:start_collect", style="success")])
        else:
            rows.append([B("⏹️ إنهاء الجمع",
                           cb="act:end_collect", style="danger")])
        rows.append([
            B("➕ إضافة يدوي", cb="part:add", style="success"),
            B("📥 قائمة كاملة", cb="nav:bulk", style="success"),
        ])
        rows.append([B("👥 عرض المشاركين", cb="nav:parts", style="primary")])
        rows.extend(nav_rows())
        return text, InlineKeyboardMarkup(rows)

    # ═══ Phase 3: Collect Reels ═══
    if screen == "phase3":
        reels = pod.snapshot_reels()
        collecting = pod.state == State.COLLECTING_REELS
        base = (
            "3️⃣ المرحلة 3: استقبال الريلز\n"
            "━━━━━━━━━━━━━━━━━━━━━━\n"
            f"• الحالة: {'🟢 جاري الاستقبال' if collecting else '⚪ متوقف'}\n"
            f"• عدد الريلز: {len(reels)}\n"
        )
        if prog_text:
            base += "\n" + prog_text
        if collecting:
            base += (
                "\n⚠️ المشاركون يردون على رسالة البوت\n"
                "برابط الريل الخاص بهم."
            )
        text = with_flash(base)
        rows = []
        if not collecting:
            rows.append([B("▶️ استقبال الريلز (بدون متابعة)",
                           cb="act:start_reels", style="success")])
        else:
            rows.append([B("⏹️ إنهاء الاستقبال",
                           cb="act:end_collect", style="danger")])
        rows.append([B("👥 متابعة + طلب ريلز",
                       cb="act:follow_and_reels", style="primary")])
        rows.append([
            B("➕ إضافة ريل يدوياً", cb="reel:add", style="success"),
            B("🎬 عرض الريلز", cb="nav:reels", style="primary"),
        ])
        rows.extend(nav_rows())
        return text, InlineKeyboardMarkup(rows)

    # ═══ Phase 4: Check ═══
    if screen == "phase4":
        counts = pod.get_counts()
        base = (
            "4️⃣ المرحلة 4: الفحص والتقرير\n"
            "━━━━━━━━━━━━━━━━━━━━━━\n"
            f"• المشاركون: {counts['participants']}\n"
            f"• الريلز: {counts['reels']}\n"
            f"• المتابَعون: {counts['followed']}\n"
        )
        if prog_text:
            base += "\n" + prog_text
        text = with_flash(base)
        rows = [
            [B("⚡ بدء الفحص", cb="act:check_reels", style="success")],
            [B("⏳ فرصة أخيرة", cb="act:last_chance", style="primary"),
             B("🔁 إعادة فحص", cb="act:recheck", style="primary")],
            [B("📊 الحالة", cb="nav:status", style="primary")],
        ]
        rows.extend(nav_rows())
        return text, InlineKeyboardMarkup(rows)

    # ═══ Manual Message ═══
    if screen == "manual_msg":
        text = with_flash(
            "💬 إرسال رسالة يدوية\n"
            "━━━━━━━━━━━━━━━━━━━━━━\n"
            "اختر المجموعة لإرسال رسالة:"
        )
        rows = []
        threads, err = pod.get_threads_cached()
        if threads and not err:
            for t in threads[:15]:
                title = t.get("title") or f"thread-{t['id']}"
                tid = str(t.get("id") or "")
                rows.append([B(f"💬 {title}", cb=f"manual:sel:{tid}",
                               style="primary")])
        else:
            rows.append([B("🔄 جلب المجموعات",
                           cb="manual:refresh", style="success")])
        rows.append([
            B("🔄 تحديث", cb="manual:refresh", style="success"),
            B("➕ إضافة مجموعة", cb="manual:add_group", style="success"),
        ])
        rows.append([
            B("📨 إرسال لمستخدم إنستغرام",
               cb="manual:to_user", style="primary"),
        ])
        rows.extend(nav_rows())
        return text, InlineKeyboardMarkup(rows)

    # ═══ Accounts ═══
    if screen == "accounts":
        accs = pod.list_accounts(viewer_tg_id=uid)
        lines = ["👤 الحسابات المضافة", "━━━━━━━━━━━━━━━━━━━━━━"]
        if not accs:
            lines.append("لا توجد حسابات. أضف حساباً جديداً.")
        for a in accs[:30]:
            uname = a.get("username") or "?"
            aid = a.get("id")
            shared = "🔗" if int(a.get("is_shared", 0)) else ""
            active_mark = "🟢" if pod.active_account_id == aid else "⚪"
            added_by = str(a.get("added_by") or "")
            tg_name = tg_name_from_id(added_by) if added_by else "—"
            lines.append(f"{active_mark} @{uname} {shared} — أضافها: {tg_name}")
        text = with_flash("\n".join(lines))
        rows = []
        for a in accs[:20]:
            uname = a.get("username") or "?"
            aid = a.get("id")
            rows.append([
                B(f"🟢 تشغيل @{uname}", cb=f"acc:sel:{aid}", style="success"),
                B(f"🗑️ حذف", cb=f"acc:del:{aid}", style="danger"),
            ])
        rows.append([B("➕ إضافة حساب",
                       cb="nav:add_acc", style="success")])
        rows.extend(nav_rows())
        return text, InlineKeyboardMarkup(rows)

    # ═══ Add Account ═══
    if screen == "add_acc":
        text = with_flash(
            "🔐 إضافة حساب جديد\n"
            "━━━━━━━━━━━━━━━━━━━━━━\n"
            "اختر طريقة الإضافة:"
        )
        rows = [
            [B("🍪 عبر SessionID", cb="acc:add_sessionid",
               style="success")],
            [B("🔑 عبر Username + Password",
               cb="acc:add_password", style="primary")],
        ]
        rows.extend(nav_rows())
        return text, InlineKeyboardMarkup(rows)

    # ═══ Groups ═══
    if screen == "groups":
        targets = pod.list_targets()
        threads, err = pod.get_threads_cached()
        lines = ["📋 المجموعات", "━━━━━━━━━━━━━━━━━━━━━━"]
        if pod.target_thread_title:
            lines.append(f"✅ الحالية: {pod.target_thread_title}")
        if threads and not err:
            lines.append(f"\n• متاح: {len(threads)} مجموعة")
        else:
            lines.append("\n⚠️ لم يتم جلب المجموعات بعد.")
        text = with_flash("\n".join(lines))
        rows = []
        if threads and not err:
            for t in threads[:15]:
                title = t.get("title") or f"thread-{t['id']}"
                tid = str(t.get("id") or "")
                rows.append([B(f"👥 {title}", cb=f"grp:sel:{tid}",
                               style="primary")])
        rows.append([
            B("🔄 تحديث/جلب المعلومات", cb="grp:refresh", style="success"),
            B("➕ إضافة برابط", cb="grp:add_link", style="success"),
        ])
        rows.append([B("💬 رسالة يدوية", cb="nav:manual_msg",
                       style="primary")])
        rows.extend(nav_rows())
        return text, InlineKeyboardMarkup(rows)

    # ═══ Participants View ═══
    if screen == "parts":
        parts = pod.snapshot_parts()
        lines = [
            "👥 المشاركون",
            "━━━━━━━━━━━━━━━━━━━━━━",
            f"• العدد: {len(parts)}",
            "",
        ]
        for i, p in enumerate(parts[:80], 1):
            f_mark = "✅" if p.get("followed") else "⚪"
            lines.append(f"{i}. @{p['ig_username']} {f_mark}")
        if len(parts) > 80:
            lines.append(f"… و{len(parts) - 80} آخر.")
        text = with_flash("\n".join(lines))
        rows = []
        for p in parts[:30]:
            u = p["ig_username"]
            rows.append([B(f"🗑️ @{u}", cb=f"part:rm:{u}",
                           style="danger")])
        rows.append([
            B("➕ إضافة يدوي", cb="part:add", style="success"),
            B("📥 قائمة كاملة", cb="nav:bulk", style="success"),
        ])
        rows.extend(nav_rows())
        return text, InlineKeyboardMarkup(rows)

    # ═══ Reels View ═══
    if screen == "reels":
        reels = pod.snapshot_reels()
        lines = [
            "🎬 الريلز",
            "━━━━━━━━━━━━━━━━━━━━━━",
            f"• العدد: {len(reels)}",
            "",
        ]
        for i, r in enumerate(reels[:50], 1):
            owner = r.get("owner_ig") or "?"
            sc = r.get("shortcode") or "?"
            lines.append(f"{i}. @{owner} — {sc}")
        if len(reels) > 50:
            lines.append(f"… و{len(reels) - 50} آخر.")
        text = with_flash("\n".join(lines))
        rows = []
        for r in reels[:30]:
            sc = r.get("shortcode") or "?"
            owner = r.get("owner_ig") or "?"
            rows.append([B(f"🗑️ @{owner} ({sc})",
                           cb=f"reel:rm:{sc}", style="danger")])
        rows.append([
            B("➕ إضافة يدوياً", cb="reel:add", style="success"),
        ])
        rows.extend(nav_rows())
        return text, InlineKeyboardMarkup(rows)

    # ═══ Status ═══
    if screen == "status":
        text = with_flash(status_text())
        rows = []
        rows.extend(nav_rows())
        return text, InlineKeyboardMarkup(rows)

    # ═══ Bulk input ═══
    if screen == "bulk":
        text = with_flash(
            "📥 قائمة كاملة\n"
            "━━━━━━━━━━━━━━━━━━━━━━\n"
            "أرسل قائمة بأسماء المستخدمين (يمكن أن تكون مرقمة أو غير مرقمة،\n"
            "مع @ أو بدون @، سطراً لكل اسم):\n\n"
            "مثال:\n"
            "1. @user1\n"
            "2. user2\n"
            "user3"
        )
        rows = [
            [B("✅ جاهز - أرسل القائمة الآن",
               cb="bulk:ready", style="success")],
        ]
        rows.extend(nav_rows())
        return text, InlineKeyboardMarkup(rows)

    # ═══ Confirm List ═══
    if screen == "confirm_list":
        parts = pod.snapshot_parts()
        lines = [
            "✅ تأكيد القائمة",
            "━━━━━━━━━━━━━━━━━━━━━━",
            f"• عدد المشاركين: {len(parts)}",
            "",
            "الأسماء:",
        ]
        for i, p in enumerate(parts[:30], 1):
            lines.append(f"{i}. @{p['ig_username']}")
        if len(parts) > 30:
            lines.append(f"… و{len(parts) - 30} آخر.")
        text = with_flash("\n".join(lines))
        rows = [
            [B("✅ إرسال + متابعة + طلب ريلز",
               cb="act:confirm_flow", style="success")],
            [B("📤 إرسال القائمة فقط",
               cb="act:send_names_only", style="primary")],
        ]
        rows.extend(nav_rows())
        return text, InlineKeyboardMarkup(rows)

    # ═══ Admin Main ═══
    if screen == "admin_main":
        if not is_any_admin(uid):
            return "⛔ غير مصرح.", InlineKeyboardMarkup(nav_rows())
        text = with_flash(admin_panel_text())
        return text, admin_panel_kb(readonly=readonly_view)

    # ═══ Admin Licenses ═══
    if screen == "admin_licenses":
        lics = get_all_licenses_snapshot()
        lines = ["📋 الأكواد", "━━━━━━━━━━━━━━━━━━━━━━"]
        if not lics:
            lines.append("لا توجد أكواد.")
        for code, l in list(lics.items())[:60]:
            status = "🔴 مستخدم" if l.get("used_by") else "🟢 متاح"
            days = "♾️" if l.get("permanent") else f"{l.get('days', 0)}ي"
            lines.append(f"• {code} — {days} — {status}")
        text = with_flash("\n".join(lines)[:3800])
        rows = []
        if not readonly_view:
            rows.append([B("➕ إنشاء كود جديد",
                           cb="admin:new_lic", style="success")])
        rows.extend(nav_rows())
        return text, InlineKeyboardMarkup(rows)

    # ═══ Admin Users ═══
    if screen == "admin_users":
        text = with_flash(
            "👥 المستخدمون\n"
            "━━━━━━━━━━━━━━━━━━━━━━\n"
            "اختر مستخدم لعرض تفاصيله:"
        )
        rows = []
        users = get_all_users_snapshot()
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
        return text, InlineKeyboardMarkup(rows)

    # ═══ Admin Accounts View (NEW) ═══
    if screen == "admin_accounts":
        if not is_any_admin(uid):
            return "⛔ غير مصرح.", InlineKeyboardMarkup(nav_rows())
        with _STATE_LOCK:
            accounts = [dict(v) for v in _ACCOUNTS_CACHE.values()]
        accounts.sort(key=lambda x: int(x.get("id") or 0))
        lines = [
            "👤 الحسابات المضافة",
            "━━━━━━━━━━━━━━━━━━━━━━",
            f"• المجموع: {len(accounts)}\n",
        ]
        for i, a in enumerate(accounts[:60], 1):
            uname = a.get("username") or "?"
            added_by = str(a.get("added_by") or "")
            tg_name = tg_name_from_id(added_by) if added_by else "—"
            shared = "🔗 مشترك" if int(a.get("is_shared", 0)) else ""
            lines.append(
                f"{i}. @{uname} {shared}\n"
                f"   ➕ أضافها: {tg_name}"
            )
        if len(accounts) > 60:
            lines.append(f"… و{len(accounts) - 60} حساب آخر.")
        text = with_flash("\n".join(lines)[:3800])
        rows = [
            [B("🔄 تحديث", cb="admin:accounts", style="primary")],
        ]
        rows.extend(nav_rows())
        return text, InlineKeyboardMarkup(rows)

    # ═══ Admin Followers Feature (NEW) ═══
    if screen == "admin_followers":
        if not full_admin:
            return "⛔ غير مصرح.", InlineKeyboardMarkup(nav_rows())
        with _STATE_LOCK:
            accounts = list(_ACCOUNTS_CACHE.values())
        n = len(accounts)
        text = with_flash(
            "👥 متابعة جماعية\n"
            "━━━━━━━━━━━━━━━━━━━━━━\n"
            f"• الحسابات المتاحة: {n}\n\n"
            f"اختر عدد الحسابات التي تريد استخدامها (1-{n}):"
        )
        rows = []
        if n > 0:
            quick = [1, 5, 10, 25, 50, 100, 250, 500]
            quick = [q for q in quick if q <= n]
            row = []
            for q in quick:
                row.append(B(f"{q}", cb=f"flw:cnt:{q}", style="primary"))
                if len(row) == 4:
                    rows.append(row)
                    row = []
            if row:
                rows.append(row)
        rows.append([B("✏️ عدد مخصص", cb="flw:cnt:custom",
                       style="success")])
        rows.extend(nav_rows())
        return text, InlineKeyboardMarkup(rows)

    # ═══ Admin New Admin (NEW) ═══
    if screen == "admin_new_admin":
        if not full_admin:
            return "⛔ غير مصرح.", InlineKeyboardMarkup(nav_rows())
        text = with_flash(
            "👑 إضافة أدمن كامل\n"
            "━━━━━━━━━━━━━━━━━━━━━━\n"
            "أرسل ID المستخدم في تيليجرام (رقم):"
        )
        rows = [B("⬅️ رجوع", cb="nav:back", style="primary")]
        rows.extend(nav_rows())
        return text, InlineKeyboardMarkup(rows)

    # ═══ Admin New Readonly (NEW) ═══
    if screen == "admin_new_readonly":
        if not full_admin:
            return "⛔ غير مصرح.", InlineKeyboardMarkup(nav_rows())
        with _STATE_LOCK:
            ro = sorted(_READONLY_ADMINS_CACHE)
        lines = [
            "👁️ إضافة أدمن قراءة-فقط",
            "━━━━━━━━━━━━━━━━━━━━━━",
            "أرسل ID المستخدم في تيليجرام (رقم):",
            "",
            f"• المشرفون الحاليون: {', '.join(str(x) for x in ro) or '—'}",
        ]
        text = with_flash("\n".join(lines))
        rows = [B("⬅️ رجوع", cb="nav:back", style="primary")]
        rows.extend(nav_rows())
        return text, InlineKeyboardMarkup(rows)

    # ═══ Default fallback ═══
    text = with_flash("🏠 الرئيسية")
    return text, InlineKeyboardMarkup(
        [[B("🏠 الرئيسية", cb="nav:home", style="success")]]
    )


# ═══════════════════════════════════════════════════════════════
#  Callback / Message Handlers
# ═══════════════════════════════════════════════════════════════

async def callback_handler(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not q:
        return
    try:
        await q.answer()
    except Exception:
        pass
    data = q.data or ""
    chat_id = q.message.chat_id
    uid = q.from_user.id
    record_tg_user(q.from_user)

    # Licenses allowed even without activation
    if data.startswith("lic:"):
        await handle_license_cb(update, ctx, data, chat_id, uid)
        return

    if not await guard_license(update):
        return

    # ── Admin-only screens: block non-admins
    if data.startswith("admin:") or data.startswith("flw:"):
        if not is_any_admin(uid):
            await q.answer("⛔ غير مصرح", show_alert=True)
            return
        # كتابة فقط للأدمن الكامل
        write_actions = (
            "admin:new_lic", "admin:clean_lics", "admin:broadcast",
            "admin:ext:", "admin:perm:", "admin:block:", "admin:unblock:",
            "admin:deluser:", "admin:new_admin", "admin:new_readonly",
            "admin:followers", "flw:",
        )
        is_write = any(data.startswith(w) for w in write_actions)
        if is_write and not is_admin(uid):
            await q.answer("⛔ قراءة فقط", show_alert=True)
            return

    # ── Navigation
    if data == "nav:home":
        _nav_stack[chat_id] = ["main"]
        await render_screen(chat_id, "main", push=False)
        return
    if data == "nav:back":
        stack = _nav_stack.get(chat_id) or ["main"]
        if len(stack) > 1:
            stack.pop()
        else:
            stack = ["main"]
        _nav_stack[chat_id] = stack
        await render_screen(chat_id, stack[-1], push=False)
        return

    if data.startswith("nav:"):
        screen = data.split(":", 1)[1]
        await render_screen(chat_id, screen)
        return

    # ── Actions
    if data == "act:stop_cycle":
        ok, msg = pod.stop_cycle()
        set_flash(chat_id, msg)
        await render_screen(chat_id, "main", push=False)
        return

    if data == "act:start_collect":
        allowed, err_msg = await pod._verify_cycle_owner(uid)
        if not allowed:
            set_flash(chat_id, err_msg)
            await render_screen(chat_id, "phase2", push=False)
            return
        ok, msg = await pod.start_collection(chat_id=chat_id)
        set_flash(chat_id, msg)
        await render_screen(chat_id, "phase2", push=False)
        return

    if data == "act:end_collect":
        ok, msg = await pod.end_collection()
        set_flash(chat_id, msg)
        await render_screen(chat_id, "phase2", push=False)
        return

    if data == "act:start_reels":
        allowed, err_msg = await pod._verify_cycle_owner(uid)
        if not allowed:
            set_flash(chat_id, err_msg)
            await render_screen(chat_id, "phase3", push=False)
            return
        ok, msg = await pod.start_reel_collection(chat_id=chat_id)
        set_flash(chat_id, msg)
        await render_screen(chat_id, "phase3", push=False)
        return

    if data == "act:follow_and_reels":
        allowed, err_msg = await pod._verify_cycle_owner(uid)
        if not allowed:
            set_flash(chat_id, err_msg)
            await render_screen(chat_id, "phase3", push=False)
            return
        ok, msg = await pod.follow_all(chat_id=chat_id)
        set_flash(chat_id, msg)
        await render_screen(chat_id, "phase3", push=False)
        return

    if data == "act:confirm_flow":
        ok, msg = await pod.confirm_and_stage2(chat_id=chat_id)
        set_flash(chat_id, msg[:300])
        await render_screen(chat_id, "phase3", push=False)
        return

    if data == "act:send_names_only":
        ok, msg = await pod.send_names_to_ig()
        set_flash(chat_id, msg)
        await render_screen(chat_id, "confirm_list", push=False)
        return

    if data == "act:check_reels":
        allowed, err_msg = await pod._verify_cycle_owner(uid)
        if not allowed:
            set_flash(chat_id, err_msg)
            await render_screen(chat_id, "phase4", push=False)
            return
        ok, msg = await pod.check_all(chat_id=chat_id)
        set_flash(chat_id, msg[:300] if ok else msg)
        await render_screen(chat_id, "phase4", push=False)
        return

    if data == "act:last_chance":
        ok, msg = await pod.send_last_chance()
        set_flash(chat_id, msg)
        await render_screen(chat_id, "phase4", push=False)
        return

    if data == "act:recheck":
        ok, msg = await pod.check_all(chat_id=chat_id)
        set_flash(chat_id, msg[:300] if ok else msg)
        await render_screen(chat_id, "phase4", push=False)
        return

    if data == "act:finish_verify":
        ok, msg = await pod.end_collection()
        set_flash(chat_id, msg)
        await render_screen(chat_id, "parts", push=False)
        return

    # ── Participants
    if data == "part:add":
        _pending[chat_id] = {"mode": "add_part"}
        await send_transient(chat_id,
            "➕ أرسل اسم المستخدم (مثال: @username):")
        return

    if data.startswith("part:rm:"):
        uname = data.split(":", 2)[2]
        ok, msg = pod.remove_participant(uname)
        set_flash(chat_id, msg)
        await render_screen(chat_id, "parts", push=False)
        return

    # ── Reels
    if data == "reel:add":
        _pending[chat_id] = {"mode": "add_reel"}
        await send_transient(chat_id,
            "🎬 أرسل رابط الريل أو الكود، مع @username:\n"
            "مثال: @owner https://instagram.com/reel/XXXXX")
        return

    if data.startswith("reel:rm:"):
        sc = data.split(":", 2)[2]
        ok, msg = pod.remove_reel(sc)
        set_flash(chat_id, msg)
        await render_screen(chat_id, "reels", push=False)
        return

    # ── Bulk
    if data == "bulk:ready":
        _pending[chat_id] = {"mode": "bulk_list"}
        await send_transient(chat_id,
            "📥 أرسل القائمة الآن (سطر لكل اسم):")
        return

    # ── Groups
    if data == "grp:refresh":
        if not pod.ensure_active_loaded():
            set_flash(chat_id, "⚠️ لم تسجّل الدخول.")
            await render_screen(chat_id, "groups", push=False)
            return
        set_flash(chat_id, "🔄 جاري جلب المجموعات...")
        await render_screen(chat_id, "groups", push=False)
        threads, err = pod.get_threads_cached(force=True)
        if err:
            set_flash(chat_id, f"❌ خطأ: {err}")
        else:
            set_flash(chat_id, f"✅ تم جلب {len(threads or [])} مجموعة.")
        await render_screen(chat_id, "groups", push=False)
        return

    if data == "grp:add_link":
        _pending[chat_id] = {"mode": "add_group_link"}
        await send_transient(chat_id,
            "➕ أرسل رابط المجموعة:\n"
            "مثال: https://instagram.com/direct/t/1234567890")
        return

    if data.startswith("grp:sel:"):
        tid = data.split(":", 2)[2]
        ok, msg = pod.set_target_by_id(tid)
        set_flash(chat_id, msg)
        await render_screen(chat_id, "phase1", push=False)
        return

    # ── Manual Message
    if data == "manual:refresh":
        if not pod.ensure_active_loaded():
            set_flash(chat_id, "⚠️ لم تسجّل الدخول.")
            await render_screen(chat_id, "manual_msg", push=False)
            return
        set_flash(chat_id, "🔄 جاري جلب المجموعات...")
        await render_screen(chat_id, "manual_msg", push=False)
        threads, err = pod.get_threads_cached(force=True)
        if err:
            set_flash(chat_id, f"❌ خطأ: {err}")
        else:
            set_flash(chat_id, f"✅ تم جلب {len(threads or [])} مجموعة.")
        await render_screen(chat_id, "manual_msg", push=False)
        return

    if data == "manual:add_group":
        _pending[chat_id] = {"mode": "manual_add_group"}
        await send_transient(chat_id,
            "➕ أرسل رابط المجموعة لإضافتها:")
        return

    if data == "manual:to_user":
        _pending[chat_id] = {"mode": "manual_dm_user"}
        await send_transient(chat_id,
            "📨 أرسل اسم المستخدم في إنستغرام (مثال: @username):")
        return

    if data.startswith("manual:sel:"):
        tid = data.split(":", 2)[2]
        _pending[chat_id] = {"mode": "manual_msg_text", "thread_id": tid}
        await send_transient(chat_id,
            "✍️ اكتب الرسالة التي تريد إرسالها للمجموعة:")
        return

    # ── Accounts
    if data.startswith("acc:sel:"):
        aid = data.split(":", 2)[2]
        ok, msg = pod._activate_account(aid)
        set_flash(chat_id, msg)
        await render_screen(chat_id, "accounts", push=False)
        return

    if data.startswith("acc:del:"):
        aid = data.split(":", 2)[2]
        ok, msg = pod.delete_account(aid, requester_tg_id=uid)
        set_flash(chat_id, msg)
        await render_screen(chat_id, "accounts", push=False)
        return

    if data == "acc:add_sessionid":
        _pending[chat_id] = {"mode": "add_acc_sessionid"}
        await send_transient(chat_id,
            "🍪 أرسل sessionid:")
        return

    if data == "acc:add_password":
        _pending[chat_id] = {"mode": "add_acc_userpass"}
        await send_transient(chat_id,
            "🔑 أرسل:\nusername\npassword")
        return

    # ── Admin Main
    if data == "admin:main":
        await render_screen(chat_id, "admin_main")
        return

    if data == "admin:accounts":
        await render_screen(chat_id, "admin_accounts")
        return

    if data == "admin:licenses":
        await render_screen(chat_id, "admin_licenses")
        return

    if data == "admin:users":
        await render_screen(chat_id, "admin_users")
        return

    if data == "admin:new_lic":
        _pending[chat_id] = {"mode": "admin_new_lic"}
        await send_transient(chat_id,
            "🔑 أرسل عدد الأيام (أو 'دائم' لصلاحية دائمة):")
        return

    if data == "admin:clean_lics":
        n = delete_unused_licenses()
        set_flash(chat_id, f"🧹 تم حذف {n} كود غير مستخدم.")
        await render_screen(chat_id, "admin_main", push=False)
        return

    if data == "admin:broadcast":
        _pending[chat_id] = {"mode": "admin_broadcast"}
        await send_transient(chat_id,
            "📢 أرسل الرسالة للإرسال الجماعي:")
        return

    if data == "admin:new_admin":
        await render_screen(chat_id, "admin_new_admin")
        return

    if data == "admin:new_readonly":
        await render_screen(chat_id, "admin_new_readonly")
        return

    if data == "admin:followers":
        await render_screen(chat_id, "admin_followers")
        return

    if data.startswith("admin:user:"):
        tid = data.split(":", 2)[2]
        text = admin_user_detail_text(tid)
        kb = admin_user_detail_kb(tid, readonly=readonly_view)
        try:
            await _app.bot.edit_message_text(
                chat_id=chat_id,
                message_id=_menu_msg_ids.get(chat_id),
                text=text[:4000],
                reply_markup=kb,
            )
        except Exception:
            m = await _app.bot.send_message(chat_id, text, reply_markup=kb)
            _menu_msg_ids[chat_id] = m.message_id
        return

    if data.startswith("admin:ext:"):
        parts = data.split(":")
        days = int(parts[2])
        tid = parts[3]
        ok, msg = extend_user_days(tid, days)
        set_flash(chat_id, msg)
        await render_screen(chat_id, "admin_users", push=False)
        return

    if data.startswith("admin:perm:"):
        tid = data.split(":", 2)[2]
        ok, msg = make_user_permanent(tid)
        set_flash(chat_id, msg)
        await render_screen(chat_id, "admin_users", push=False)
        return

    if data.startswith("admin:block:"):
        tid = data.split(":", 2)[2]
        ok, msg = block_user_license(tid, True)
        set_flash(chat_id, msg)
        await render_screen(chat_id, "admin_users", push=False)
        return

    if data.startswith("admin:unblock:"):
        tid = data.split(":", 2)[2]
        ok, msg = block_user_license(tid, False)
        set_flash(chat_id, msg)
        await render_screen(chat_id, "admin_users", push=False)
        return

    if data.startswith("admin:deluser:"):
        tid = data.split(":", 2)[2]
        ok, msg = delete_user_license(tid)
        set_flash(chat_id, msg)
        await render_screen(chat_id, "admin_users", push=False)
        return

    # ── Followers feature callbacks
    if data.startswith("flw:cnt:"):
        if not is_admin(uid):
            await q.answer("⛔ قراءة فقط", show_alert=True)
            return
        val = data.split(":", 2)[2]
        with _STATE_LOCK:
            accs = list(_ACCOUNTS_CACHE.values())
        n = len(accs)
        if val == "custom":
            _pending[chat_id] = {
                "mode": "flw_custom_count",
                "max": n,
            }
            await send_transient(chat_id,
                f"✏️ أرسل عدد الحسابات (1-{n}):")
            return
        try:
            cnt = int(val)
        except Exception:
            return
        if cnt < 1 or cnt > n:
            await q.answer(f"العدد يجب أن يكون بين 1 و {n}", show_alert=True)
            return
        _pending[chat_id] = {
            "mode": "flw_wait_username",
            "count": cnt,
        }
        await send_transient(chat_id,
            f"✅ عدد الحسابات: {cnt}\n"
            f"👤 الآن أرسل اسم المستخدم المستهدف (مثال: @username):")
        return

    # ── JSON
    if data == "json:export":
        data_full = _build_export_data(include_sessions=False)
        js = json.dumps(data_full, ensure_ascii=False, indent=2)
        buf = io.BytesIO(js.encode("utf-8"))
        buf.name = "bot_data.json"
        await _app.bot.send_document(chat_id, buf, caption="📤 تصدير JSON")
        return

    if data == "json:import":
        _pending[chat_id] = {"mode": "json_import"}
        await send_transient(chat_id,
            "📥 أرسل ملف JSON للاستيراد:")
        return


async def handle_license_cb(update, ctx, data, chat_id, uid):
    if data == "lic:enter":
        pending_license.add(chat_id)
        await send_transient(chat_id,
            "🔑 أرسل كود التفعيل:")
        return
    if data == "lic:contact":
        await send_transient(chat_id,
            f"💬 تواصل مع المسؤول: {OWNER_CONTACT}")
        return


async def handle_text(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    msg = update.message
    if not msg or not msg.text:
        return
    chat_id = msg.chat_id
    uid = msg.from_user.id
    record_tg_user(msg.from_user)
    text = msg.text.strip()

    # ── License input
    if chat_id in pending_license:
        pending_license.discard(chat_id)
        ok, msg_t = redeem_license(
            uid, text,
            username=msg.from_user.username or "",
            first_name=msg.from_user.first_name or "",
        )
        set_flash(chat_id, msg_t)
        await render_screen(chat_id, "main", push=False)
        return

    if not await guard_license(update):
        return

    pending = _pending.get(chat_id) or {}
    mode = pending.get("mode")

    # ── Add participant
    if mode == "add_part":
        _pending.pop(chat_id, None)
        ok, msg_t = pod.add_participant_manual(text)
        set_flash(chat_id, msg_t)
        await render_screen(chat_id, "parts", push=False)
        return

    # ── Add reel
    if mode == "add_reel":
        _pending.pop(chat_id, None)
        ok, msg_t = pod.add_reel_manual(text)
        set_flash(chat_id, msg_t)
        await render_screen(chat_id, "reels", push=False)
        return

    # ── Bulk list
    if mode == "bulk_list":
        _pending.pop(chat_id, None)
        names = _extract_usernames_from_text(text)
        added, skipped = pod.add_participants_bulk(names)
        set_flash(chat_id,
            f"✅ تم إضافة {len(added)} | ⏭️ تخطي {len(skipped)}")
        await render_screen(chat_id, "parts", push=False)
        return

    # ── Add group by link
    if mode == "add_group_link":
        _pending.pop(chat_id, None)
        m = THREAD_URL_RE.search(text)
        if not m:
            set_flash(chat_id, "❌ رابط غير صالح.")
            await render_screen(chat_id, "groups", push=False)
            return
        tid = m.group(1)
        ok, msg_t = pod.set_target_by_id(tid)
        set_flash(chat_id, msg_t)
        await render_screen(chat_id, "phase1", push=False)
        return

    # ── Manual add group
    if mode == "manual_add_group":
        _pending.pop(chat_id, None)
        m = THREAD_URL_RE.search(text)
        if not m:
            set_flash(chat_id, "❌ رابط غير صالح.")
            await render_screen(chat_id, "manual_msg", push=False)
            return
        tid = m.group(1)
        # حفظ المجموعة في القائمة
        pod.save_target(tid, f"thread-{tid}")
        set_flash(chat_id, f"✅ تمت إضافة المجموعة: thread-{tid}")
        await render_screen(chat_id, "manual_msg", push=False)
        return

    # ── Manual message text
    if mode == "manual_msg_text":
        _pending.pop(chat_id, None)
        tid = pending.get("thread_id")
        ok, msg_t = await pod.send_manual_message(tid, text)
        set_flash(chat_id, msg_t)
        await render_screen(chat_id, "manual_msg", push=False)
        return

    # ── Manual DM to user
    if mode == "manual_dm_user":
        _pending.pop(chat_id, None)
        if not pod.ensure_active_loaded():
            set_flash(chat_id, "⚠️ لم تسجّل الدخول.")
            await render_screen(chat_id, "manual_msg", push=False)
            return
        m = USERNAME_RE.match(text)
        if not m:
            set_flash(chat_id, "❌ اسم مستخدم غير صالح.")
            await render_screen(chat_id, "manual_msg", push=False)
            return
        target = m.group(1).lstrip("@")
        _pending[chat_id] = {
            "mode": "manual_dm_text",
            "target": target,
        }
        await send_transient(chat_id,
            f"✍️ اكتب الرسالة لإرسالها إلى @{target}:")
        return

    if mode == "manual_dm_text":
        _pending.pop(chat_id, None)
        target = pending.get("target")
        ok, msg_t = await retry_async(
            pod.ig.send_dm_to_user, target, text, label="manual_dm"
        )
        if ok:
            set_flash(chat_id, f"✅ تم إرسال الرسالة إلى @{target}")
        else:
            set_flash(chat_id, f"❌ فشل: {msg_t}")
        await render_screen(chat_id, "manual_msg", push=False)
        return

    # ── Add account via sessionid
    if mode == "add_acc_sessionid":
        _pending.pop(chat_id, None)
        ok, msg_t = pod.add_account_sessionid(
            text, added_by=str(uid), is_shared=1
        )
        set_flash(chat_id, msg_t)
        await render_screen(chat_id, "accounts", push=False)
        return

    # ── Add account via username+password
    if mode == "add_acc_userpass":
        _pending.pop(chat_id, None)
        lines = [l.strip() for l in text.splitlines() if l.strip()]
        if len(lines) < 2:
            set_flash(chat_id, "❌ أرسل username وpassword في سطرين.")
            await render_screen(chat_id, "accounts", push=False)
            return
        uname, pwd = lines[0], lines[1]
        ok, msg_t = pod.add_account_password(
            uname, pwd, added_by=str(uid), is_shared=1
        )
        set_flash(chat_id, msg_t)
        await render_screen(chat_id, "accounts", push=False)
        return

    # ── Admin: new license
    if mode == "admin_new_lic":
        _pending.pop(chat_id, None)
        if text.lower() in ("دائم", "permanent", "perm"):
            ok, res = create_license(0, True, created_by=str(uid))
        else:
            try:
                days = int(text.strip())
            except Exception:
                set_flash(chat_id, "❌ أرسل رقماً صحيحاً.")
                await render_screen(chat_id, "admin_main", push=False)
                return
            ok, res = create_license(days, False, created_by=str(uid))
        if ok:
            set_flash(chat_id, f"✅ تم إنشاء الكود:\n{res}")
        else:
            set_flash(chat_id, res)
        await render_screen(chat_id, "admin_main", push=False)
        return

    # ── Admin: broadcast
    if mode == "admin_broadcast":
        _pending.pop(chat_id, None)
        with _STATE_LOCK:
            users = list(_USERS_LICENSE_CACHE.keys())
        sent = 0
        for tid in users:
            try:
                await _app.bot.send_message(int(tid), text)
                sent += 1
                await asyncio.sleep(0.1)
            except Exception:
                pass
        set_flash(chat_id, f"📢 تم الإرسال إلى {sent} مستخدم.")
        await render_screen(chat_id, "admin_main", push=False)
        return

    # ── Admin: new full admin
    if mode == "admin_new_admin":
        _pending.pop(chat_id, None)
        try:
            target_uid = int(text.strip())
        except Exception:
            set_flash(chat_id, "❌ أرسل رقماً صحيحاً.")
            await render_screen(chat_id, "admin_main", push=False)
            return
        ok, msg_t = add_full_admin(target_uid)
        set_flash(chat_id, msg_t)
        await render_screen(chat_id, "admin_main", push=False)
        return

    # ── Admin: new readonly admin
    if mode == "admin_new_readonly":
        _pending.pop(chat_id, None)
        try:
            target_uid = int(text.strip())
        except Exception:
            set_flash(chat_id, "❌ أرسل رقماً صحيحاً.")
            await render_screen(chat_id, "admin_main", push=False)
            return
        ok, msg_t = add_readonly_admin(target_uid)
        set_flash(chat_id, msg_t)
        await render_screen(chat_id, "admin_main", push=False)
        return

    # ── Followers: custom count
    if mode == "flw_custom_count":
        _pending.pop(chat_id, None)
        try:
            cnt = int(text.strip())
            mx = pending.get("max", 1)
            if cnt < 1 or cnt > mx:
                set_flash(chat_id, f"❌ العدد بين 1 و {mx}.")
                await render_screen(chat_id, "admin_followers", push=False)
                return
        except Exception:
            set_flash(chat_id, "❌ أرسل رقماً صحيحاً.")
            await render_screen(chat_id, "admin_followers", push=False)
            return
        _pending[chat_id] = {
            "mode": "flw_wait_username",
            "count": cnt,
        }
        await send_transient(chat_id,
            f"✅ عدد الحسابات: {cnt}\n"
            f"👤 أرسل اسم المستخدم المستهدف:")
        return

    # ── Followers: wait username
    if mode == "flw_wait_username":
        _pending.pop(chat_id, None)
        if not is_admin(uid):
            set_flash(chat_id, "⛔ قراءة فقط")
            await render_screen(chat_id, "admin_followers", push=False)
            return
        m = USERNAME_RE.match(text)
        if not m:
            set_flash(chat_id, "❌ اسم مستخدم غير صالح.")
            await render_screen(chat_id, "admin_followers", push=False)
            return
        target = m.group(1).lstrip("@")
        cnt = pending.get("count", 1)
        await send_transient(chat_id,
            f"⏳ بدء المتابعة الجماعية: @{target} ({cnt} حساب)...")
        ok, result = await admin_bulk_follow(chat_id, target, cnt)
        set_flash(chat_id, result[:500])
        await render_screen(chat_id, "admin_main", push=False)
        return

    # ── JSON import
    if mode == "json_import":
        _pending.pop(chat_id, None)
        set_flash(chat_id, "⚠️ استخدم /start ثم أعد المحاولة.")
        await render_screen(chat_id, "admin_main", push=False)
        return

    # ── Add participant by direct message (when state is COLLECTING and no prompt)
    if pod and pod.state == State.COLLECTING:
        # إذا أرسل المستخدم @username
        m = USERNAME_AT_RE.match(text)
        if m:
            ok, msg_t = pod.add_participant_manual(m.group(1), user_id=str(uid))
            set_flash(chat_id, msg_t)
            await render_screen(chat_id, "phase2", push=False)
            return

    # Fallback
    await render_screen(chat_id, "main", push=False)


async def start_cmd(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    msg = update.message
    if not msg:
        return
    chat_id = msg.chat_id
    uid = msg.from_user.id
    record_tg_user(msg.from_user)
    _nav_stack[chat_id] = ["main"]
    if not await guard_license(update):
        return
    await render_screen(chat_id, "main", push=False, edit=False)


async def handle_document(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    msg = update.message
    if not msg or not msg.document:
        return
    chat_id = msg.chat_id
    pending = _pending.get(chat_id) or {}
    if pending.get("mode") != "json_import":
        return
    _pending.pop(chat_id, None)
    try:
        file = await msg.document.get_file()
        buf = io.BytesIO()
        await file.download_to_memory(buf)
        buf.seek(0)
        data = json.loads(buf.read().decode("utf-8"))
        _atomic_write_json(DATA_JSON_PATH, data)
        if DATA_JSON_BACKUP:
            _atomic_write_json(DATA_JSON_BACKUP, data)
        import_state_from_json()
        reload_all_caches()
        pod.reload_from_db()
        set_flash(chat_id, "✅ تم استيراد البيانات.")
    except Exception as e:
        set_flash(chat_id, f"❌ فشل: {e}")
    await render_screen(chat_id, "admin_main", push=False)


async def handle_callback_admin_extra(update, ctx):
    """معالجة إضافية لأزرار الإدارة المضافة."""
    pass


# ═══════════════════════════════════════════════════════════════
#  Main
# ═══════════════════════════════════════════════════════════════

def main():
    global _app, pod
    db_init()
    pod = PodManager(notify)
    _pod_ref = pod

    request = HTTPXRequest(read_timeout=60, connect_timeout=15)
    _app = (
        ApplicationBuilder()
        .token(TELEGRAM_TOKEN)
        .request(request)
        .build()
    )

    _app.add_handler(CommandHandler("start", start_cmd))
    _app.add_handler(CallbackQueryHandler(callback_handler))
    _app.add_handler(
        MessageHandler(filters.TEXT & ~filters.COMMAND, handle_text)
    )
    _app.add_handler(
        MessageHandler(filters.Document.ALL, handle_document)
    )

    logger.info("🚀 Starting bot...")
    _app.run_polling(allowed_updates=Update.ALL_TYPES)


if __name__ == "__main__":
    main()