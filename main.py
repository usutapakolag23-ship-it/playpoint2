# main.py — Pod Check Server (النسخة الكاملة)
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
#  أداة إنشاء الأزرار الملونة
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
        rows.append(
            [B("🛑 إنهاء الدورة", cb="act:stop_cycle", style="danger")]
        )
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
        print("[pg] initialized successfully")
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
                SET payload = EXCLUDED.payload,
                    updated_at = NOW()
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
        print("[pg] loaded newer state from PostgreSQL")
        return True
    else:
        pg_save(local_data)
        print("[pg] uploaded newer local state to PostgreSQL")
        return False


# ═══════════════════════════════════════════════════════════════
#  حفظ JSON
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
        parts = []
        reels = []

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
    t = threading.Thread(target=_persistence_loop, daemon=True)
    t.start()


def sync_json_now():
    _do_persist()


# ═══════════════════════════════════════════════════════════════
#  KV cache + الترخيص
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
    with _STATE_LOCK:
        if code in _LICENSES_CACHE:
            return False, f"⚠️ الكود موجود مسبقاً: {code}"
        _LICENSES_CACHE[code] = {
            "code": code,
            "days": int(days or 0),
            "permanent": bool(permanent),
            "used_by": "",
            "used_at": "",
            "created_at": datetime.now(timezone.utc).isoformat(),
            "created_by": str(created_by or ""),
        }
    mark_dirty()
    return True, code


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
    code = (code or "").strip().upper()
    if not code:
        return False, "❌ الكود فارغ."
    with _STATE_LOCK:
        lic = _LICENSES_CACHE.get(code)
        if not lic:
            return False, "❌ كود التفعيل غير موجود."
        if lic.get("used_by"):
            return False, "⚠️ هذا الكود مستخدم بالفعل."
        lic["used_by"] = str(tg_id)
        lic["used_at"] = datetime.now(timezone.utc).isoformat()

        now = datetime.now(timezone.utc)
        cur = _USERS_LICENSE_CACHE.get(str(tg_id))

        if lic.get("permanent"):
            perm = True
            exp_iso = ""
        else:
            perm = False
            days = max(1, int(lic.get("days", 0) or 0))
            if cur and cur.get("permanent"):
                perm = True
                exp_iso = ""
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


def get_all_users_snapshot():
    with _STATE_LOCK:
        return dict(_USERS_LICENSE_CACHE)


def get_all_licenses_snapshot():
    with _STATE_LOCK:
        return dict(_LICENSES_CACHE)


# ═══════════════════════════════════════════════════════════════
#  قاعدة البيانات المحلية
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
                        uname, sf,
                        a.get("created_at") or datetime.now(timezone.utc).isoformat(),
                        added_by, is_shared,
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
                    tid, t.get("title") or "",
                    t.get("added_at") or datetime.now(timezone.utc).isoformat(),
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
                    u, str(p.get("ig_user_id") or ""),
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
                    sc, r.get("url") or f"https://www.instagram.com/reel/{sc}/",
                    r.get("owner_ig") or "", r.get("added_at") or "",
                ),
            )

        for tid, ids in (data.get("seen") or {}).items():
            if not tid:
                continue
            c.execute(
                "INSERT INTO kv(k,v) VALUES(?,?) "
                "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                (f"seen_{tid}", json.dumps(ids if isinstance(ids, list) else [])),
            )

        conn.commit()
        conn.close()
        print("[json] state imported successfully")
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
            for r in conn.execute("SELECT * FROM targets ORDER BY added_at DESC").fetchall():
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
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT);
            CREATE TABLE IF NOT EXISTS participants (
                ig_username TEXT PRIMARY KEY COLLATE NOCASE,
                ig_user_id TEXT, joined_at TEXT, followed INTEGER DEFAULT 0);
            CREATE TABLE IF NOT EXISTS reels (
                shortcode TEXT PRIMARY KEY, url TEXT NOT NULL,
                owner_ig TEXT NOT NULL, added_at TEXT);
            CREATE TABLE IF NOT EXISTS accounts (
                id INTEGER PRIMARY KEY AUTOINCREMENT, username TEXT,
                session_file TEXT, created_at TEXT,
                added_by TEXT DEFAULT '', is_shared INTEGER DEFAULT 0);
            CREATE TABLE IF NOT EXISTS targets (
                thread_id TEXT PRIMARY KEY, title TEXT, added_at TEXT);
            CREATE TABLE IF NOT EXISTS licenses (
                code TEXT PRIMARY KEY, days INTEGER DEFAULT 0,
                permanent INTEGER DEFAULT 0, used_by TEXT DEFAULT '',
                used_at TEXT DEFAULT '', created_at TEXT DEFAULT '',
                created_by TEXT DEFAULT '');
            CREATE TABLE IF NOT EXISTS users_license (
                tg_id TEXT PRIMARY KEY, username TEXT DEFAULT '',
                first_name TEXT DEFAULT '', expires_at TEXT DEFAULT '',
                permanent INTEGER DEFAULT 0, activated_at TEXT DEFAULT '',
                active INTEGER DEFAULT 1);
        """)
        try:
            cols = {r[1] for r in conn.execute("PRAGMA table_info(accounts)").fetchall()}
            if "added_by" not in cols:
                conn.execute("ALTER TABLE accounts ADD COLUMN added_by TEXT DEFAULT ''")
            if "is_shared" not in cols:
                conn.execute("ALTER TABLE accounts ADD COLUMN is_shared INTEGER DEFAULT 0")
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
#  أدوات مساعدة
# ═══════════════════════════════════════════════════════════════

def make_progress_bar(current, total, width=10):
    if total <= 0:
        return "⚪ 0%"
    current = max(0, min(current, total))
    pct = int((current / total) * 100)
    filled = int((current / total) * width)
    bar = "█" * filled + "░" * (width - filled)
    return f"{bar} {pct}% ({current}/{total})"


USERNAME_RE = re.compile(r"^@?([A-Za-z0-9._]{1,30})$")
USERNAME_AT_RE = re.compile(r"^@([A-Za-z0-9._]{1,30})$")
THREAD_URL_RE = re.compile(r"instagram\.com/direct/t/(\d+)")
SHORTCODE_RE = re.compile(r"^[A-Za-z0-9_-]{5,30}$")

REEL_URL_RE = re.compile(
    r"(?:https?://)?(?:www\.|m\.)?instagram\.com/(?:reel|reels|p|tv)/([A-Za-z0-9_-]{5,30})",
    re.IGNORECASE,
)
RELATIVE_REEL_RE = re.compile(
    r"/(?:reel|reels|tv)/([A-Za-z0-9_-]{5,30})",
    re.IGNORECASE,
)

MEDIA_KEYS = {
    "clip", "media_share", "xma_share", "reel_share",
    "felix_share", "story_share", "raven_media",
    "direct_media_share", "media", "forwarded", "forward", "share",
}


def _get_reply_to_id(m):
    rtm = getattr(m, "reply_to_message", None)
    if rtm is not None:
        rid = getattr(rtm, "id", None)
        if rid:
            return str(rid)
        if isinstance(rtm, dict):
            rid = rtm.get("item_id") or rtm.get("id")
            if rid:
                return str(rid)
    try:
        d = _to_dict(m)
    except Exception:
        d = None
    if isinstance(d, dict):
        for key in ("reply_to_message", "replied_to_message", "reply_to"):
            rt = d.get(key)
            if isinstance(rt, dict):
                rid = rt.get("item_id") or rt.get("id")
                if rid:
                    return str(rid)
    return None


def extract_usernames_from_text(text):
    found, seen = [], set()
    for m in re.finditer(r"@([A-Za-z0-9._]{1,30})", text):
        u = m.group(1)
        if u.lower() not in seen:
            seen.add(u.lower())
            found.append(u)
    for line in text.split("\n"):
        line = line.strip()
        if not line:
            continue
        line = re.sub(r"^\d+\s*[\.\)\-:\s]+", "", line).strip()
        line = line.lstrip("@").strip()
        if line and re.match(r"^[A-Za-z0-9._]{1,30}$", line):
            if line.lower() not in seen:
                seen.add(line.lower())
                found.append(line)
    return found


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
            k in obj for k in (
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
    codes = []
    pks = []
    texts = []
    text = (getattr(m, "text", "") or "").strip()
    if text:
        texts.append(text)

    d = _to_dict(m)
    if d is not None:
        _deep_extract_reels(d, codes, pks)

    for attr in (
        "clip", "media_share", "xma_share",
        "reel_share", "felix_share", "story_share",
    ):
        obj = getattr(m, attr, None)
        if obj is not None:
            _deep_extract_reels(obj, codes, pks, context_media=True)

    codes_unique = list(dict.fromkeys(codes))
    pks_unique = list(dict.fromkeys(pks))
    return codes_unique, pks_unique, texts


def _has_share_payload(m):
    try:
        d = _to_dict(m)
        if not isinstance(d, dict):
            return False
        return any(d.get(k) for k in MEDIA_KEYS)
    except Exception:
        return False


# ═══════════════════════════════════════════════════════════════
#  IGClient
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
            private_transport="requests",
            max_attempts=1, delay_min=0, delay_max=0,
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
            return "إنستغرام رفض الطلب (استجابة فارغة). جرّب IG_PROXY أو جلسة جديدة."
        if "challenge" in low or "bloks" in low:
            return "APPROVAL_NEEDED: إنستغرام يطلب تحقق. وافق من الهاتف ثم أعد المحاولة."
        if "two-factor" in low or "2fa" in low:
            return "الحساب يتطلب 2FA. استخدم sessionid."
        if "login_required" in low or "login required" in low:
            return "انتهت صلاحية الجلسة. أعد إضافة الحساب."
        if "please wait" in low:
            return "تقييد مؤقت من إنستغرام. انتظر 5–15 دقيقة."
        if "timeout" in low or "timed out" in low:
            return "انتهت مهلة الاتصال بإنستغرام."
        if "badpassword" in low or "password" in low:
            return "كلمة المرور مرفوضة (أو حظر IP). جرب sessionid أو IG_PROXY."
        return f"فشل: {msg}"

    def _reset_local(self):
        self.logged_in = False
        self.me_username = None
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
        return True, "تم تسجيل الخروج وحذف الجلسة محلياً."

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
                    return True, f"تم تسجيل الدخول بنجاح إلى @{uname}"
                except ChallengeRequired:
                    return (False, "APPROVAL_NEEDED: إنستغرام يطلب تأكيد تسجيل الدخول من الهاتف.")
                except TwoFactorRequired:
                    return False, "الحساب يتطلب 2FA. استخدم sessionid."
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
                        return (False, "APPROVAL_NEEDED: sessionid يحتاج تأكيد من الهاتف.")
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
                    "users": [
                        u.username for u in (t.users or [])
                        if hasattr(u, "username")
                    ],
                })
            except Exception:
                continue
        return out, None

    def get_thread_by_id(self, thread_id):
        threads, err = self.list_threads(amount=100)
        if err:
            return None, err
        for t in threads:
            if t["id"] == str(thread_id):
                return t, None
        return None, "المجموعة غير موجودة."

    def send_to_thread(self, thread_id, text):
        with self._lock:
            try:
                self.client.direct_send(text, thread_ids=[thread_id])
                return True, None
            except Exception as e:
                return False, self._friendly_error(e)

    def send_to_thread_with_id(self, thread_id, text):
        """🆕 إرسال ويعيد ID الرسالة (لدعم الردود)."""
        with self._lock:
            try:
                msg = self.client.direct_send(text, thread_ids=[thread_id])
                mid = ""
                if msg is not None:
                    mid = str(getattr(msg, "id", "") or "")
                    if not mid and isinstance(msg, dict):
                        mid = str(msg.get("item_id") or msg.get("id") or "")
                return True, None, mid
            except Exception as e:
                return False, self._friendly_error(e), ""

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
                return None, "تم تقييد الطلبات، انتظر دقيقة."
            except MediaNotFound:
                return None, "الريل غير موجود."
            except Exception as e:
                return None, self._friendly_error(e)


# ═══════════════════════════════════════════════════════════════
#  States
# ═══════════════════════════════════════════════════════════════

class State:
    IDLE = "idle"
    LOGGED_IN = "logged_in"
    TARGET_SET = "target_set"
    COLLECTING = "collecting"
    COLLECTED = "collected"
    CONFIRMING = "confirming"
    FOLLOWING = "following"
    FOLLOWED = "followed"
    COLLECTING_REELS = "collecting_reels"
    CHECKING = "checking"
    LAST_CHANCE = "last_chance"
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

        self._prog_bot = None
        self._prog_chat_id = None
        self._prog_msg_id = None
        self._prog_last_ts = 0.0
        self._prog_last_pct = -1
        self._prog_title = ""
        self._prog_cur = 0
        self._prog_total = 0
        self._prog_lock = asyncio.Lock()

        # 🆕 حقول جديدة
        self._prompt_username_msg_id = None
        self._prompt_reel_msg_id = None
        self.operator_tg_id = None
        self._last_chance_sent = False
        self._last_chance_failed = {}

        self._init_accounts()

    def _load_mem_from_db(self):
        conn = sqlite3.connect(DB_PATH, timeout=5.0)
        conn.row_factory = sqlite3.Row
        try:
            with self._mem_lock:
                self._parts.clear()
                self._reels.clear()
                for r in conn.execute("SELECT * FROM participants ORDER BY joined_at ASC").fetchall():
                    d = dict(r)
                    if d.get("ig_username"):
                        self._parts[d["ig_username"].lower()] = d
                        if d.get("ig_user_id"):
                            self._uid_cache[str(d["ig_user_id"])] = d["ig_username"]
                for r in conn.execute("SELECT * FROM reels ORDER BY added_at ASC").fetchall():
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
            return (f"⏳ {self._prog_title}\n"
                    f"{make_progress_bar(self._prog_cur, self._prog_total)}")
        return ""

    async def start_progress(self, chat_id, title):
        self._prog_title = title
        self._prog_cur = 0
        self._prog_total = 1
        self._prog_last_ts = time.time()
        self._prog_last_pct = 0
        self.schedule_refresh_panels(seed_chat_id=chat_id)

    async def update_progress(self, title, current, total, force=False):
        self._prog_title = title
        self._prog_cur = current
        self._prog_total = total
        pct = 0 if total <= 0 else int((current / total) * 100)
        now = time.time()
        if (not force and current < total
                and pct - self._prog_last_pct < 5
                and now - self._prog_last_ts < 1.0):
            return
        self._prog_last_ts = now
        self._prog_last_pct = pct
        self.schedule_refresh_panels()

    async def finish_progress(self, text=""):
        self._prog_title = ""
        self._prog_cur = 0
        self._prog_total = 0
        self._prog_last_ts = 0.0
        self._prog_last_pct = -1
        self.schedule_refresh_panels()

    def _new_session_path(self):
        ts = int(time.time() * 1000)
        return os.path.join(SESSION_DIR, f"acc_{ts}.json")

    # ─── الحسابات ───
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
        if (self.active_account_id == aid and self.ig.is_logged_in()
                and self.ig.session_file == acc["session_file"]):
            return True, f"✅ الحساب النشط الآن: @{self.ig.me_username or acc['username']}"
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
            return True, f"✅ الحساب النشط الآن: @{uname}"
        kv_set("ig_username", acc["username"] or "")
        self.set_state(State.IDLE, record=not silent)
        return False, f"⚠️ جلسة @{acc['username']} منتهية؛ أعد الإضافة."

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
                "id": aid, "username": uname, "session_file": path,
                "created_at": datetime.now(timezone.utc).isoformat(),
                "added_by": str(added_by), "is_shared": int(is_shared),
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
                "id": aid, "username": uname, "session_file": path,
                "created_at": datetime.now(timezone.utc).isoformat(),
                "added_by": str(added_by), "is_shared": int(is_shared),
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

    # ─── المشاركون ───
    def add_participant_manual(self, raw_username, user_id=""):
        m = USERNAME_RE.match(raw_username.strip())
        if not m:
            return False, "اسم المستخدم غير صالح. أرسل مثل: @username"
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
        return True, f"✅ تم إضافة المشارك @{uname}"

    def remove_participant(self, uname):
        key = uname.lstrip("@").lower()
        with self._mem_lock:
            if key not in self._parts:
                return False, f"❌ @{uname} غير موجود."
            del self._parts[key]
        mark_dirty()
        return True, f"🗑️ تم حذف @{uname}"

    # ─── الريلز ───
    def remove_reel(self, sc):
        with self._mem_lock:
            if sc not in self._reels:
                return False, f"❌ الريل {sc} غير موجود."
            del self._reels[sc]
        mark_dirty()
        return True, f"🗑️ تم حذف الريل {sc}"

    def add_reel_manual(self, raw_text):
        text = raw_text.strip()
        m = REEL_URL_RE.search(text) or RELATIVE_REEL_RE.search(text)
        if m:
            sc = m.group(1)
        elif SHORTCODE_RE.match(text):
            sc = text
        else:
            return False, "❌ رابط أو كود ريل غير صالح. أرسل رابط ريل أو الكود فقط."

        url = f"https://www.instagram.com/reel/{sc}/"
        owner = "manual"

        if self.ensure_active_loaded():
            pk, err = self.ig.media_pk_from_url(url)
            if not err and pk:
                info, err2 = self.ig.media_code_from_pk(pk)
                if not err2 and info:
                    code2, owner2 = info
                    if code2:
                        sc = code2
                        url = f"https://www.instagram.com/reel/{sc}/"
                    if owner2:
                        owner = owner2

        with self._mem_lock:
            if sc in self._reels:
                return True, f"ℹ️ الريل {sc} موجود مسبقاً."
            self._reels[sc] = {
                "shortcode": sc,
                "url": url,
                "owner_ig": owner,
                "added_at": datetime.now(timezone.utc).isoformat(),
            }
        mark_dirty()
        return True, f"✅ تم إضافة الريل @{owner} ({sc})"

    # ─── لوحات ───
    def build_collect_panel(self):
        parts = self.snapshot_parts()
        collecting = self.state == State.COLLECTING
        confirming = self.state == State.CONFIRMING
        prog = self.get_progress_text()
        lines = [
            "📢 لوحة جمع المشاركين",
            f"• الحالة: " + (
                "🟢 جاري الجمع" if collecting else
                ("🟡 تأكيد القائمة" if confirming else "⚪ منتهي/جاهز للتحقق")
            ),
            f"• عدد المشاركين: {len(parts)}",
        ]
        if prog:
            lines.append("")
            lines.append(prog)
        lines.append("")
        lines.append(
            "👥 المشاركون (اضغط على الاسم لحذفه):"
            if parts else "لا يوجد مشاركون بعد."
        )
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
                B("📥 قائمة أسماء", cb="part:add_multi", style="primary"),
            ])
            rows.append([
                B("🛑 إنهاء الجمع", cb="act:finish_verify", style="danger"),
            ])
        elif confirming:
            rows.append([
                B("✅ تأكيد وإرسال", cb="act:confirm_list", style="success"),
            ])
            rows.append([
                B("➕ مشارك", cb="part:add", style="success"),
                B("📥 قائمة أسماء", cb="part:add_multi", style="primary"),
            ])
            rows.append([
                B("↩️ رجوع للجمع", cb="act:cancel_confirm", style="danger"),
            ])
        else:
            rows.append([
                B("➕ إضافة مشارك", cb="part:add", style="success"),
                B("📥 قائمة أسماء", cb="part:add_multi", style="primary"),
            ])
            rows.append([
                B("🔵 بدء التحقق", cb="act:tm", style="primary"),
            ])
        rows.append([
            B("🎬 الريلز", cb="nav:reels", style="primary"),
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
            "📸 لوحة الريلز",
            f"• الحالة: {'🟢 جاري استقبال الريلز' if collecting else '⚪ جاهز للفحص'}",
            f"• المشاركون: {counts['participants']} | الريلز: {len(reels)}",
        ]
        if prog:
            lines.append("")
            lines.append(prog)
        lines.append("")
        lines.append(
            "🎬 الريلز المستلمة (اضغط على الريل لحذفه):"
            if reels else "لا توجد ريلز بعد."
        )
        rows = []
        for idx, r in enumerate(reels[:60], 1):
            owner = r.get("owner_ig") or "?"
            sc = r.get("shortcode") or "?"
            lines.append(f"{idx}. @{owner} — {sc}")
        for idx, r in enumerate(reels[:40], 1):
            owner = r.get("owner_ig") or "?"
            sc = r.get("shortcode") or "?"
            short_sc = (sc[:18] + "…") if len(sc) > 18 else sc
            rows.append([B(
                f"🎬 {idx}. @{owner} ({short_sc})",
                cb=f"reel:rm:{sc}", style="danger",
            )])
        if len(reels) > 40:
            lines.append(f"… و{len(reels) - 40} ريل آخر.")

        rows.append([
            B("➕ إضافة ريل يدوياً", cb="reel:add", style="success"),
            B("⚡ 🎯 بدء الفحص", cb="act:check_reels", style="success"),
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
        chats = set(self._panels.keys())
        if seed_chat_id:
            chats.add(seed_chat_id)
        if not chats:
            return
        for chat_id in list(chats):
            try:
                stack = _nav_stack.get(chat_id) or ["main"]
                current = stack[-1]
                if current in ("parts", "reels", "confirm_list"):
                    await render_screen(chat_id, current, push=False)
            except Exception:
                pass

    # ─── المجموعات ───
    def list_targets(self):
        with _STATE_LOCK:
            items = [dict(v) for v in _TARGETS_CACHE.values()]
        items.sort(key=lambda x: x.get("added_at") or "", reverse=True)
        return items

    def get_threads_cached(self, force=False, amount=100):
        now = time.time()
        if (not force and self._threads_cache is not None
                and (now - self._threads_cache_ts) < THREADS_CACHE_TTL):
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
                        "added_at": old.get("added_at") or datetime.now(timezone.utc).isoformat(),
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
                "added_at": old.get("added_at") or datetime.now(timezone.utc).isoformat(),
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
        return True, f"✅ تم تحديد المجموعة: {title} (id={tid})"

    def set_target(self, arg):
        if not self.ensure_active_loaded():
            return False, "لم تسجّل الدخول."
        m = THREAD_URL_RE.search(arg)
        if m:
            thread_id = m.group(1)
            title = None
            if self._threads_cache:
                for t in self._threads_cache:
                    if str(t.get("id")) == str(thread_id):
                        title = t.get("title")
                        break
            if not title:
                t, err = self.ig.get_thread_by_id(thread_id)
                title = (t.get("title") if t else None) or f"thread-{thread_id}"
        else:
            threads, err = self.get_threads_cached(force=True)
            if err:
                return False, err
            match = next(
                (t for t in threads if t["title"].lower() == arg.lower()), None
            ) or next(
                (t for t in threads if arg.lower() in t["title"].lower()), None
            )
            if not match:
                return False, f"لم أجد '{arg}'. استخدم المجموعات."
            thread_id, title = match["id"], match["title"]
        self.save_target(thread_id, title)
        return True, f"✅ تم تحديد المجموعة: {title} (id={thread_id})"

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
        with _STATE_LOCK:
            for k in list(_KV_CACHE.keys()):
                if k.startswith("seen_") or k.startswith("activity_"):
                    _KV_CACHE.pop(k, None)
        self._prog_title = ""
        self._prog_cur = 0
        self._prog_total = 0
        self._prompt_username_msg_id = None
        self._prompt_reel_msg_id = None
        self._last_chance_sent = False
        self._last_chance_failed = {}
        self.operator_tg_id = None
        if self.ensure_active_loaded():
            self.set_state(State.LOGGED_IN, record=False)
        else:
            self.set_state(State.IDLE, record=False)
        mark_dirty()
        return True, "🛑 تم إنهاء الدورة وإرجاع الحالة الطبيعية (الحسابات والكوكيز محفوظة)."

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
        return True, "تم تسجيل الخروج وحذف جلسة الحساب النشط."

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

    # ─── إرسال رسالة يدوية ───
    async def send_manual_message(self, thread_id, text):
        if not self.ensure_active_loaded():
            return False, "⚠️ لم تسجل الدخول. أضف حساباً أولاً."
        if not thread_id:
            return False, "لم يتم تحديد مجموعة."
        ok, err = await retry_async(
            self.ig.send_to_thread, str(thread_id), text, label="manual_send"
        )
        if ok:
            return True, "✅ تم إرسال الرسالة إلى مجموعة إنستغرام بنجاح."
        return False, f"❌ فشل الإرسال: {err}"

    # ─── بدء الجمع ───
    async def start_collection(self, chat_id=None):
        if not self.ensure_active_loaded():
            return False, "لم تسجّل الدخول. أضف حساباً أولاً."
        if not self.target_thread_id:
            return False, "لم تحدد مجموعة. اختر مجموعة أولاً."
        if self.state == State.COLLECTING:
            return False, "⚠️ الجمع نشط بالفعل."

        self._cycle_cancel.clear()
        prev_state = self.state
        with self._mem_lock:
            self._parts.clear()
            self._reels.clear()
        mark_dirty()
        self.set_state(State.COLLECTING)
        self.operator_tg_id = chat_id
        self._prompt_username_msg_id = None
        self._prompt_reel_msg_id = None
        self._last_chance_sent = False
        self._last_chance_failed = {}

        prompt = (
            "📢 Pod — الجولة الأولى\n\n"
            "↩️ اضغط رد (Reply) على هذه الرسالة واكتب اسم المستخدم فقط:\n"
            "مثال: @username  أو  username\n"
            "⚠️ يُمنع كتابة أي كلمة أخرى.\n"
            "⏳ الجمع مستمر حتى يُغلق المشرف الجولة."
        )
        try:
            ok, err, mid = await asyncio.wait_for(
                asyncio.to_thread(
                    self.ig.send_to_thread_with_id,
                    self.target_thread_id, prompt,
                ),
                timeout=NET_TIMEOUT,
            )
        except Exception as e:
            ok, err, mid = False, str(e), ""

        if not ok:
            self.set_state(prev_state, record=False)
            return False, f"فشل إرسال الرسالة: {err}"
        self._prompt_username_msg_id = mid or None

        msgs, err = await retry_async(
            self.ig.get_thread_messages, self.target_thread_id,
            POLL_FETCH_AMOUNT, label="fetch_initial",
        )
        if not err and msgs:
            self._seen_ids = set()
            for m in msgs:
                mid_m = str(getattr(m, "id", None) or "")
                if mid_m:
                    self._seen_ids.add(mid_m)
            self._save_seen()

        kv_set(f"activity_{self.target_thread_id}", int(time.time()))
        self._start_poll()
        self.schedule_refresh_panels(seed_chat_id=chat_id)
        return True, "✅ تم بدء الجمع وإرسال رسالة إنستغرام."

    async def end_collection(self):
        if self.state != State.COLLECTING:
            return False, "لا يوجد جمع نشط."
        await self._finish_collection()
        return True, "✅ تم إنهاء الجمع — جاري التأكيد."

    async def _finish_collection(self):
        self._stop_poll()
        self.set_state(State.CONFIRMING)
        if self.operator_tg_id:
            self.schedule_refresh_panels(seed_chat_id=self.operator_tg_id)
        self.schedule_refresh_panels()

    async def confirm_list_and_send(self, chat_id=None):
        if self.state != State.CONFIRMING:
            return False, "ليست في مرحلة التأكيد."
        if not self.target_thread_id:
            return False, "لم تحدد مجموعة."
        parts = self.snapshot_parts()
        if not parts:
            return False, "لا يوجد مشاركون."

        names = [
            f"{i}. @{p['ig_username'].lstrip('@')}"
            for i, p in enumerate(parts, 1)
        ]
        header = (
            f"📋 قائمة الأسماء المشاركين\n"
            f"👥 العدد: {len(parts)}\n"
            "━━━━━━━━━━━━━━━━━━"
        )
        await self._send_chunked_to_ig(names, header)

        await self._send_reel_request()
        await asyncio.sleep(0.3)
        self.set_state(State.COLLECTING_REELS)
        self._start_poll()
        self.schedule_refresh_panels(seed_chat_id=chat_id)
        return True, "✅ تم إرسال القائمة وطلب الريلز."

    async def cancel_confirmation(self):
        if self.state != State.CONFIRMING:
            return False, "ليست في مرحلة التأكيد."
        self.set_state(State.COLLECTING)
        return True, "↩️ رجعنا لمرحلة الجمع."

    async def _send_chunked_to_ig(self, items, header, chunk_size=30):
        total = len(items)
        for i in range(0, total, chunk_size):
            chunk = items[i:i + chunk_size]
            if i == 0:
                text = header + "\n\n" + "\n".join(chunk)
            else:
                text = f"(تابع {i+1}-{i+len(chunk)})\n" + "\n".join(chunk)
            await retry_async(
                self.ig.send_to_thread, self.target_thread_id, text,
                label=f"chunk_{i}",
            )
            await asyncio.sleep(0.3)

    async def _send_reel_request(self):
        msg = (
            "🔔 تمت متابعتكم جميعًا.\n"
            "الرجاء قبول طلب المتابعة من هذا الحساب.\n\n"
            "📸 الآن اضغط رد (Reply) على هذه الرسالة وأرسل رابط ريل واحد فقط."
        )
        try:
            ok, err, mid = await asyncio.wait_for(
                asyncio.to_thread(
                    self.ig.send_to_thread_with_id,
                    self.target_thread_id, msg,
                ),
                timeout=NET_TIMEOUT,
            )
            if ok:
                self._prompt_reel_msg_id = mid or None
        except Exception:
            pass

    async def follow_all(self, chat_id=None):
        if not self.ensure_active_loaded():
            return False, "لم تسجّل الدخول."
        if self.state not in (State.COLLECTED, State.FOLLOWING, State.FOLLOWED):
            return False, f"الحالة لا تسمح بالمتابعة: {self.state}"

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
                return False, "🛑 تم إلغاء المتابعة."
            uid = p.get("ig_user_id")
            if not uid:
                uid, _ = await retry_async(
                    self.ig.user_id_from_username, p["ig_username"],
                    label=f"uid_{p['ig_username']}",
                )
            if not uid:
                fail_n += 1
                await self.update_progress(f"👥 متابعة @{p['ig_username']}", i, total)
                continue

            ok, _ = await retry_async(
                self.ig.follow_user, uid,
                label=f"follow_{p['ig_username']}",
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
            await self.update_progress(f"👥 متابعة @{p['ig_username']}", i, total)

        if self._cycle_cancel.is_set():
            return False, "🛑 تم إلغاء المتابعة."

        mark_dirty()
        await self.finish_progress()
        await self._send_reel_request()
        await asyncio.sleep(0.2)
        self.set_state(State.COLLECTING_REELS)
        self._start_poll()
        self.schedule_refresh_panels(seed_chat_id=chat_id)
        return True, (f"✅ نجح: {ok_n} | ❌ فشل: {fail_n}\n"
                      "الآن أرسل الريلز في المجموعة (رداً على رسالة الطلب).")

    # ─── الفحص ───
    async def check_all(self, chat_id=None):
        if not self.ensure_active_loaded():
            return False, "لم تسجّل الدخول."
        if self.state not in (
            State.COLLECTING_REELS, State.FOLLOWED,
            State.COLLECTED, State.LAST_CHANCE, State.REPORTED,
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
        await self.start_progress(chat_id, "⚡ بدء فحص الريلز السريع...")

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
                    self.ig.media_pk_from_url, r["url"],
                    label=f"pk_{sc}",
                )
                if err or not pk:
                    async with lock:
                        results[idx] = (owner, sc, set(), False, f"خطأ تحميل: {err}")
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
            return False, "🛑 تم إلغاء الفحص."

        # ─── بناء التقرير بالروابط الكاملة ───
        lines = [
            "📊 تقرير فحص الـ Pod",
            f"👥 المشاركون: {len(parts)} | 🎬 الريلز: {total_reels}",
        ]
        per_participant = {p["ig_username"]: {"total": 0, "passed": 0} for p in parts}
        likes_ok = 0
        checked_reels = 0
        for item in results:
            if item and not item[4]:
                checked_reels += 1
            if item and item[3]:
                likes_ok += 1
        lines.insert(2, f"👍 الإعجاب: {likes_ok}/{total_reels} | ✅ اكتمل الفحص 100%")
        lines.append("")

        failed_participants = {}
        for item in results:
            if not item:
                continue
            owner, sc, commenters, _like_ok, err = item
            reel_url = f"https://www.instagram.com/reel/{sc}/"
            if err:
                lines.append(f"⚠️ ريل @{owner}: {reel_url}\n   ({err})")
                lines.append("")
                continue
            lines.append(f"🎬 @{owner}: {reel_url}")
            for p in parts:
                u = p["ig_username"]
                if u.lower() in commenters:
                    lines.append(f"  ✅ @{u}")
                else:
                    lines.append(f"  ❌ @{u}")
                    failed_participants.setdefault(u, []).append(reel_url)
            lines.append("")

        lines.append("━" * 25)
        lines.append("📋 ملخص لكل مشارك")
        for p in parts:
            u = p["ig_username"]
            st = per_participant[u]
            if st["total"] == 0:
                continue
            icon = "✅" if st["passed"] == st["total"] else "❌"
            lines.append(f"{icon} @{u} — {st['passed']}/{st['total']} ريل")

        report_text = "\n".join(lines)

        # ─── حفظ التقرير لكل مستخدم ───
        tg_uid = chat_id or self.operator_tg_id
        if tg_uid:
            kv_set(f"last_report_{tg_uid}", report_text)
            kv_set(f"last_report_{tg_uid}_failed",
                   json.dumps(failed_participants, ensure_ascii=False))

        # ─── إرسال القائمة المرتبة إلى إنستغرام (على دفعات) ───
        if self.target_thread_id and per_participant:
            summary_lines = []
            for u, st in per_participant.items():
                if st["total"] == 0:
                    continue
                if st["passed"] == st["total"]:
                    summary_lines.append(f"@{u} ✅")
                else:
                    missed = st["total"] - st["passed"]
                    summary_lines.append(f"@{u} ❌-{missed}")
            header = (f"📋 قائمة المطبقين لشروط التعليقات\n"
                      f"🎬 الريلز المُرسلة: {total_reels}")
            if checked_reels != total_reels:
                header += f"\n✅ الريلز المفحوصة: {checked_reels}"
            await self._send_chunked_to_ig(summary_lines, header)

        await self.finish_progress()

        # ─── إشعار تلغرام بالتقرير مع الأزرار ───
        if tg_uid and _app is not None:
            try:
                kb_rows = []
                if failed_participants:
                    kb_rows.append([B(
                        "⏳ إرسال الفرصة الأخيرة",
                        cb="act:last_chance", style="danger",
                    )])
                kb_rows.append([B(
                    "🏁 إنهاء الدورة",
                    cb="act:finalize_cycle", style="success",
                )])
                kb_rows.append([
                    B("📊 تقريري", cb="nav:report", style="primary"),
                    B("🏠 الرئيسية", cb="nav:home", style="success"),
                ])
                await _app.bot.send_message(
                    tg_uid,
                    report_text[:3800],
                    reply_markup=InlineKeyboardMarkup(kb_rows),
                )
            except Exception:
                pass

        if failed_participants:
            self._last_chance_failed = failed_participants
            self._last_chance_sent = False
            self.set_state(State.LAST_CHANCE)
        else:
            self.set_state(State.REPORTED)
        self.schedule_refresh_panels()
        return True, report_text

    # ─── الفرصة الأخيرة ───
    async def send_last_chance(self, chat_id=None):
        if self.state != State.LAST_CHANCE:
            return False, "لا توجد فرصة أخيرة حالياً."
        if not self._last_chance_failed:
            return False, "لا يوجد فاشلون."
        if self._last_chance_sent:
            return False, "تم إرسال الفرصة الأخيرة بالفعل."

        blocks = []
        for u, urls in self._last_chance_failed.items():
            if not urls:
                continue
            block = [f"🔔 @{u} — الفرصة الأخيرة!"]
            block.append("📌 لم تكتب تعليقاً على:")
            for url in urls:
                block.append(f"  • {url}")
            block.append("⏳ الرجاء التعليق الآن قبل إغلاق الجولة.")
            blocks.append("\n".join(block))

        if blocks:
            combined = "\n\n━━━━━━━━━━━━━━━━━━\n\n".join(blocks)
            await self._send_chunked_to_ig([combined], "📢 إشعار الفرصة الأخيرة")
        self._last_chance_sent = True
        return True, "✅ تم إرسال الفرصة الأخيرة."

    async def recheck_last_chance(self, chat_id=None):
        if self.state not in (State.LAST_CHANCE, State.REPORTED):
            return False, "لا يمكن إعادة الفحص الآن."
        if not self.ensure_active_loaded():
            return False, "لم تسجّل الدخول."
        self.set_state(State.CHECKING)
        return await self.check_all(chat_id=chat_id)

    async def finalize_cycle_report(self, chat_id=None):
        if not self.ensure_active_loaded():
            return False, "لم تسجّل الدخول."
        parts = self.snapshot_parts()
        reels = self.snapshot_reels()

        # إعادة فحص أخيرة
        if reels and parts and self.state in (State.LAST_CHANCE, State.REPORTED):
            try:
                await self.check_all(chat_id=chat_id)
            except Exception:
                pass

        # التقرير النهائي
        summary = []
        for p in parts:
            u = p["ig_username"]
            if u in self._last_chance_failed and self._last_chance_failed[u]:
                missed = len(self._last_chance_failed[u])
                summary.append(f"@{u} ❌-{missed}")
            else:
                summary.append(f"@{u} ✅")
        if summary and self.target_thread_id:
            header = "🏁 القائمة النهائية بعد انتهاء الدورة"
            await self._send_chunked_to_ig(summary, header)

        self.set_state(State.REPORTED)
        self.schedule_refresh_panels()
        return True, "✅ تم إنهاء الدورة وإرسال التقرير النهائي."

    # ─── Poll ───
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
                    last_act = int(kv_get(
                        f"activity_{self.target_thread_id}", "0"
                    ) or 0)
                    if (last_act and time.time() - last_act
                            >= COLLECTION_INACTIVITY_MINUTES * 60):
                        await self._finish_collection()
                        break

                await asyncio.sleep(POLL_INTERVAL)
        except asyncio.CancelledError:
            pass
        except Exception as e:
            print(f"[poll] fatal: {e}")

    async def _handle_message(self, m):
        codes, pks, texts = _extract_reels_from_message(m)
        user_id = getattr(m, "user_id", None)
        if not user_id and isinstance(m, dict):
            user_id = m.get("user_id")
        if not user_id:
            return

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

        me = (self.ig.me_username or "").lower()
        if me and username.lower() == me:
            return

        reply_to = _get_reply_to_id(m)
        key = username.lower()
        with self._mem_lock:
            is_participant = key in self._parts

        # ═══ جمع الأسماء ═══
        if self.state == State.COLLECTING:
            if (reply_to and self._prompt_username_msg_id
                    and reply_to == self._prompt_username_msg_id):
                uname_to_add = None
                for t in texts:
                    tt = t.strip().lstrip("@").strip()
                    if tt and USERNAME_RE.match(tt):
                        uname_to_add = tt
                        break
                if not uname_to_add:
                    uname_to_add = username
                self.add_participant_manual(uname_to_add, user_id)
            else:
                for t in texts:
                    mm = USERNAME_AT_RE.match(t.strip())
                    if mm:
                        parsed = mm.group(1)
                        if parsed.lower() == username.lower() or is_participant:
                            self.add_participant_manual(username, user_id)
                            break
                        self.add_participant_manual(parsed, "")

        # ═══ جمع الريلز ═══
        if self.state in (
            State.COLLECTING_REELS, State.FOLLOWED,
            State.COLLECTED, State.CHECKING, State.LAST_CHANCE,
        ) and codes:
            if is_participant:
                is_reel_reply = (reply_to and self._prompt_reel_msg_id
                               and reply_to == self._prompt_reel_msg_id)
                if is_reel_reply or self.state in (
                    State.COLLECTING_REELS, State.FOLLOWED, State.COLLECTED
                ):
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
#  Telegram Layer
# ═══════════════════════════════════════════════════════════════

logging.basicConfig(
    format="%(asctime)s | %(levelname)s | %(message)s",
    level=logging.INFO,
)
logger = logging.getLogger("podbot")

_app = None
pod = None
pending_login = {}
pending_license = set()
pending_admin_action = {}


def is_admin(update):
    return (update.effective_user is not None
            and update.effective_user.id in _ADMINS_CACHE)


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
        text = ("⌛ انتهت صلاحية اشتراكك في البوت.\n"
                "للاستمرار، يرجى شراء كود تفعيل جديد من المسؤول.")
    elif reason == "blocked":
        text = ("🚫 تم إيقاف وصولك إلى البوت من قبل المسؤول.\n"
                "يرجى التواصل مع المسؤول.")
    else:
        text = ("🔐 البوت يحتاج إلى تفعيل.\n"
                "يرجى إدخال كود التفعيل، أو شراء كود من المسؤول.")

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
    rows.append([B("📊 معلومات ترخيصي", cb="lic:info", style="primary")])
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

    if screen == "main":
        base = "🤖 Pod Check Server\n\nاختر من الأزرار أدناه 👇"
        if prog_text:
            base += "\n\n" + prog_text
        text = with_flash(base)
        rows = [
            [B("👤 الحسابات", cb="nav:accounts", style="primary"),
             B("🔐 إضافة حساب", cb="nav:add_acc", style="success")],
            [B("📋 المجموعات", cb="nav:groups", style="primary"),
             B("🎯 المحفوظة", cb="nav:saved", style="primary")],
            [B("🚀 بدء الجمع", cb="act:select_group", style="success"),
             B("🛑 إنهاء الجمع", cb="act:finish_verify", style="danger")],
            [B("👥 متابعة + طلب ريلز", cb="act:tm", style="success"),
             B("🎬 لوحة الريلز", cb="nav:reels", style="primary")],
            [B("✉️ إرسال رسالة يدوية", cb="nav:manual_msg", style="primary"),
             B("⚡ 🎯 فحص وتقرير", cb="act:check_reels", style="success")],
            [B("📊 الحالة", cb="nav:status", style="primary"),
             B("👥 المشاركون", cb="nav:parts", style="primary")],
            [B("📄 آخر تقرير", cb="nav:report", style="primary"),
             B("💾 تصدير JSON", cb="json:export", style="primary")],
            [B("📥 استيراد JSON", cb="json:import", style="primary"),
             B("🛑 إنهاء الدورة", cb="act:stop_cycle", style="danger")],
            [B("🔑 معلومات ترخيصي", cb="lic:info", style="primary")],
        ]
        if owner_view:
            rows.append([B("👑 لوحة الإدارة", cb="nav:admin", style="success")])
        return text, InlineKeyboardMarkup(rows)

    if screen == "status":
        return with_flash(status_text()), InlineKeyboardMarkup(nav_rows())

    if screen == "report":
        last = kv_get(f"last_report_{chat_id}", "")
        text = with_flash(last if last else "📄 لا يوجد تقرير خاص بك بعد.")
        rows = list(nav_rows())
        failed_raw = kv_get(f"last_report_{chat_id}_failed", "{}")
        try:
            if json.loads(failed_raw) and pod.state == State.LAST_CHANCE:
                rows.insert(0, [
                    B("⏳ فرصة أخيرة", cb="act:last_chance", style="danger"),
                    B("🏁 إنهاء الدورة", cb="act:finalize_cycle", style="success"),
                ])
        except Exception:
            pass
        return text[:3800], InlineKeyboardMarkup(rows)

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
            lines.append("🌟 = حساب الفحص المشترك (متاح للجميع)")
            lines.append("")
        if not accs:
            lines.append("لا توجد حسابات بعد.")
        for a in accs:
            mark = "✅" if int(a["id"]) == pod.active_account_id else "⚪"
            uname = a.get("username") or f"acc#{a['id']}"
            is_shared = (int(a.get("is_shared", 0) or 0) == 1
                        or str(a.get("added_by") or "") == "")
            star = "🌟 " if is_shared else ""
            label = f"{star}{mark} @{uname}"
            if is_shared:
                label += " (حساب الفحص)"
            lines.append(f"{label} — id={a['id']}")
            row = [B(f"{mark} اختيار @{uname}",
                    cb=f"acc:use:{a['id']}", style="primary")]
            if owner_view:
                row.append(B("🔴 حذف", cb=f"acc:del:{a['id']}", style="danger"))
            else:
                added_by = str(a.get("added_by") or "")
                if not is_shared and added_by == str(uid):
                    row.append(B("🔴 حذف", cb=f"acc:del:{a['id']}", style="danger"))
            rows.append(row)
        rows.append([B("➕ إضافة حساب", cb="nav:add_acc", style="success")])
        rows.extend(nav_rows())
        return with_flash("\n".join(lines)[:3800]), InlineKeyboardMarkup(rows)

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

    if screen == "prompt_cookie":
        text = with_flash(
            "🍪 أرسل الآن قيمة sessionid فقط في رسالة:\n"
            "سيتم حذف رسالتك تلقائياً بعد المعالجة."
        )
        return text, InlineKeyboardMarkup(nav_rows())

    if screen == "prompt_pass_user":
        text = with_flash("🔐 أرسل اسم المستخدم / البريد / الهاتف الآن:")
        return text, InlineKeyboardMarkup(nav_rows())

    if screen == "prompt_pass_pass":
        uname = pending.get("username") or ""
        text = with_flash(f"🔐 أرسل كلمة المرور الآن للحساب @{uname}:")
        return text, InlineKeyboardMarkup(nav_rows())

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
                cb = f"grp:start:{tid}" if collect_mode else f"grp:use:{tid}"
                label = (f"🚀 {short}" if collect_mode else f"🎯 {short}")
                rows.append([B(label, cb=cb,
                              style="success" if collect_mode else "primary")])
        rows.append([
            B("🔄 تحديث", cb="grp:refresh", style="primary"),
            B("🔗 إضافة برابط/اسم", cb="grp:link", style="success"),
        ])
        rows.extend(nav_rows())
        return with_flash("\n".join(lines)[:3800]), InlineKeyboardMarkup(rows)

    if screen == "saved":
        targets = pod.list_targets()
        lines = (["🚀 اختر مجموعة لبدء الجمع:"] if collect_mode
                else ["🎯 المجموعات المحفوظة:"])
        if prog_text:
            lines.append(prog_text)
        rows = []
        if not targets:
            lines.append("لا توجد مجموعات محفوظة بعد.")
        for t in targets:
            tid = str(t.get("thread_id"))
            mark = "✅" if tid == str(pod.target_thread_id) else "⚪"
            title = t.get("title") or f"thread-{tid}"
            lines.append(f"{mark} {title} — id={tid}")
            short = (title[:24] + "…") if len(title) > 24 else title
            cb = f"grp:start:{tid}" if collect_mode else f"grp:use:{tid}"
            label = (f"🚀 {short}" if collect_mode else f"{mark} {short}")
            rows.append([B(label, cb=cb,
                          style="success" if collect_mode else "primary")])
        rows.append([B(
            "📋 جلب المجموعات",
            cb="grp:fetch_manual" if collect_mode else "grp:fetch",
            style="success",
        )])
        rows.extend(nav_rows())
        return with_flash("\n".join(lines)[:3800]), InlineKeyboardMarkup(rows)

    if screen == "parts":
        txt, kb = pod.build_collect_panel()
        return with_flash(txt), kb

    if screen == "confirm_list":
        parts = pod.snapshot_parts()
        lines = [
            "📋 تأكيد قائمة المشاركين",
            f"👥 العدد: {len(parts)}",
            "",
            "✏️ يمكنك حذف أي مشارك أو إضافة المزيد،",
            "ثم اضغط ✅ للتأكيد والإرسال إلى إنستغرام.",
            "",
        ]
        if not parts:
            lines.append("⚠️ لا يوجد مشاركون.")
        for i, p in enumerate(parts, 1):
            lines.append(f"{i}. @{p['ig_username']}")
        rows = []
        for p in parts[:40]:
            u = p["ig_username"]
            rows.append([B(f"🗑️ @{u}", cb=f"part:rm:{u}", style="danger")])
        rows.append([
            B("✅ تأكيد وإرسال", cb="act:confirm_list", style="success"),
            B("➕ مشارك", cb="part:add", style="primary"),
        ])
        rows.append([
            B("📥 قائمة أسماء", cb="part:add_multi", style="primary"),
            B("↩️ رجوع للجمع", cb="act:cancel_confirm", style="danger"),
        ])
        rows.extend(nav_rows())
        return with_flash("\n".join(lines)[:3800]), InlineKeyboardMarkup(rows)

    if screen == "prompt_part_multi":
        text = with_flash(
            "📥 أرسل قائمة الأسماء (رقمية أو غير رقمية):\n\n"
            "مثال:\n1. @user1\n2. user2\n@user3\nuser4\n\n"
            "سأستخرج كل الأسماء وأضيفها."
        )
        return text, InlineKeyboardMarkup(nav_rows())

    if screen == "reels":
        txt, kb = pod.build_reels_panel()
        return with_flash(txt), kb

    if screen == "prompt_part":
        text = with_flash("➕ أرسل الآن اسم مستخدم المشارك (مثال: @username):")
        return text, InlineKeyboardMarkup(nav_rows())

    if screen == "prompt_reel":
        text = with_flash("🎬 أرسل الآن رابط الريل أو الكود (shortcode) فقط:")
        return text, InlineKeyboardMarkup(nav_rows())

    if screen == "prompt_link":
        text = with_flash("🔗 أرسل الآن اسم المجموعة أو رابطها:")
        return text, InlineKeyboardMarkup(nav_rows())

    if screen == "manual_msg_select":
        targets = pod.list_targets()
        lines = ["✉️ اختر المجموعة لإرسال الرسالة إليها:"]
        rows = []
        if not targets:
            lines.append("لا توجد مجموعات محفوظة بعد.")
        for t in targets[:30]:
            tid = str(t.get("thread_id"))
            title = t.get("title") or f"thread-{tid}"
            short = (title[:24] + "…") if len(title) > 24 else title
            lines.append(f"• {title}")
            rows.append([B(f"✉️ {short}", cb=f"msg:grp:{tid}", style="primary")])
        rows.append([B("📋 جلب المجموعات",
                      cb="grp:fetch_manual", style="success")])
        rows.extend(nav_rows())
        return with_flash("\n".join(lines)[:3800]), InlineKeyboardMarkup(rows)

    if screen == "manual_msg_input":
        title = pending.get("title") or "?"
        text = with_flash(
            f"✍️ اكتب الآن نص الرسالة التي تريد إرسالها إلى:\n"
            f"📋 {title}\n\n"
            "أرسل النص كرسالة عادية (سيتم حذفها بعد الإرسال)."
        )
        return text, InlineKeyboardMarkup(nav_rows())

    if screen == "admin":
        return with_flash(admin_panel_text()), admin_panel_kb()

    if screen == "admin_users":
        return with_flash("👥 اختر مستخدماً:"), admin_user_actions_kb()

    if screen == "admin_user_detail":
        tid = (_pending.get(chat_id) or {}).get("admin_tid")
        if not tid:
            return "المستخدم غير موجود.", InlineKeyboardMarkup(nav_rows())
        return (with_flash(admin_user_detail_text(tid)),
                admin_user_detail_kb(tid))

    if screen == "admin_new_lic":
        kb = InlineKeyboardMarkup([
            [B("1 يوم", cb="adm:mk:1", style="primary"),
             B("3 أيام", cb="adm:mk:3", style="primary"),
             B("7 أيام", cb="adm:mk:7", style="primary")],
            [B("15 يوم", cb="adm:mk:15", style="primary"),
             B("30 يوم", cb="adm:mk:30", style="success"),
             B("90 يوم", cb="adm:mk:90", style="success")],
            [B("365 يوم", cb="adm:mk:365", style="success"),
             B("♾️ دائم", cb="adm:new_perm", style="success")],
            [B("✏️ عدد مخصص", cb="adm:new_custom", style="primary")],
        ] + nav_rows("nav:admin", "nav:home", include_stop=False))
        return with_flash("⏳ اختر مدة الصلاحية:"), kb

    # 🆕 شاشة العدد المخصص
    if screen == "admin_new_lic_custom":
        text = with_flash(
            "🎟️ إنشاء كود تفعيل بعدد أيام مخصص\n\n"
            "أرسل عدد الأيام كرقم صحيح موجب:\n"
            "مثال: 45"
        )
        return text, InlineKeyboardMarkup(
            nav_rows("nav:admin", "nav:home", include_stop=False)
        )

    if screen == "admin_list_lics":
        lics = get_all_licenses_snapshot()
        free = [l for l in lics.values() if not l.get("used_by")]
        if not free:
            txt = "لا توجد أكواد متاحة حالياً."
        else:
            lines = ["🎟️ الأكواد المتاحة للبيع:\n"]
            for l in free[-40:]:
                dur = ("♾️ دائم" if l.get("permanent")
                      else f"{l.get('days')} يوم")
                lines.append(f"• {l['code']} — {dur}")
            txt = "\n".join(lines)
        rows = [[B("🔄 تحديث", cb="adm:list_lics", style="primary")]]
        rows.extend(nav_rows("nav:admin", "nav:home", include_stop=False))
        return with_flash(txt), InlineKeyboardMarkup(rows)

    return with_flash("🏠 القائمة الرئيسية"), InlineKeyboardMarkup(
        [[B("🏠 الرئيسية", cb="nav:home", style="success")]]
    )


async def render_screen(chat_id, screen=None, push=True):
    if _app is None:
        return
    stack = _nav_stack.setdefault(chat_id, [])
    if screen is None:
        screen = stack[-1] if stack else "main"
    elif push:
        if not stack or stack[-1] != screen:
            stack.append(screen)

    text, kb = _get_screen_data(chat_id, screen)
    mid = _menu_msg_ids.get(chat_id)

    if mid:
        try:
            await _app.bot.edit_message_text(
                chat_id=chat_id, message_id=mid,
                text=text, reply_markup=kb,
            )
            return
        except Exception as e:
            if "not modified" in str(e).lower():
                return
            _menu_msg_ids.pop(chat_id, None)

    m = await _app.bot.send_message(chat_id, text, reply_markup=kb)
    _menu_msg_ids[chat_id] = m.message_id


async def nav_back_action(chat_id):
    _pending.pop(chat_id, None)
    stack = _nav_stack.setdefault(chat_id, [])
    if len(stack) > 1:
        stack.pop()
        await render_screen(chat_id, stack[-1], push=False)
    else:
        stack.clear()
        await cleanup_transient(chat_id)
        await render_screen(chat_id, "main", push=False)


async def nav_home_action(chat_id):
    _pending.pop(chat_id, None)
    _nav_stack[chat_id] = ["main"]
    await cleanup_transient(chat_id)
    await render_screen(chat_id, "main", push=False)


# ═══════════════════════════════════════════════════════════════
#  لوحة الإدارة
# ═══════════════════════════════════════════════════════════════

def status_text():
    counts = pod.get_counts()
    with _STATE_LOCK:
        acc_count = len(_ACCOUNTS_CACHE)
        tgt_count = len(_TARGETS_CACHE)
        tg_count = len(_TG_USERS_CACHE)
    ig_user = kv_get("ig_username", "") or pod.ig.me_username or "—"
    pg_status = "متصل ✅" if DATABASE_URL else "غير مفعل (محلي)"
    return (
        "📊 الحالة الحالية\n"
        f"• state: {pod.state}\n"
        f"• logged_in: {pod.ig.is_logged_in()}\n"
        f"• الحساب النشط: @{ig_user} (إجمالي: {acc_count})\n"
        f"• المجموعة النشطة: {pod.target_thread_title or '—'} "
        f"(id={pod.target_thread_id})\n"
        f"• المجموعات المحفوظة: {tgt_count}\n"
        f"• مستخدمو تيليجرام: {tg_count}\n"
        f"• المشاركون: {counts['participants']} "
        f"(متابَعون: {counts['followed']})\n"
        f"• الريلز: {counts['reels']}\n"
        f"• PostgreSQL: {pg_status}"
    )


def admin_panel_text():
    users = get_all_users_snapshot()
    lics = get_all_licenses_snapshot()
    now = datetime.now(timezone.utc)
    active = expired = perm = 0
    for tid, u in users.items():
        if int(u.get("active", 1) or 0) == 0:
            continue
        if u.get("permanent"):
            perm += 1
            active += 1
        else:
            exp = u.get("expires_at") or ""
            try:
                dt = datetime.fromisoformat(exp)
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                if dt > now:
                    active += 1
                else:
                    expired += 1
            except Exception:
                expired += 1
    used_codes = sum(1 for l in lics.values() if l.get("used_by"))
    free_codes = len(lics) - used_codes
    return (
        "👑 لوحة المالك / الإدارة\n\n"
        f"• إجمالي المستخدمين: {len(users)}\n"
        f"• نشط الآن: {active} (دائم: {perm})\n"
        f"• منتهي الصلاحية: {expired}\n"
        f"• أكواد مستخدمة: {used_codes}\n"
        f"• أكواد متاحة للبيع: {free_codes}\n\n"
        "اختر إجراءً:"
    )


def admin_panel_kb():
    return InlineKeyboardMarkup([
        [B("➕ إنشاء كود تفعيل", cb="adm:new_lic", style="success"),
         B("♾️ كود دائم", cb="adm:new_perm", style="success")],
        [B("📋 الأكواد المتاحة", cb="adm:list_lics", style="primary"),
         B("👥 المستخدمون", cb="adm:users", style="primary")],
        [B("📦 5 أكواد (30 يوم)", cb="adm:bulk5", style="primary"),
         B("✏️ كود مخصص", cb="adm:new_custom", style="primary")],
        [B("🗑️ حذف الأكواد غير المستخدمة",
          cb="adm:clean_lics", style="danger")],
    ] + nav_rows("nav:back", "nav:home", include_stop=False))


def admin_user_actions_kb():
    users = get_all_users_snapshot()
    now = datetime.now(timezone.utc)
    rows = []
    for tid, u in list(users.items())[:25]:
        name = (f"@{u['username']}" if u.get("username")
                else (u.get("first_name") or tid))
        if int(u.get("active", 1) or 0) == 0:
            badge = "🚫"
        elif u.get("permanent"):
            badge = "♾️"
        else:
            exp = u.get("expires_at") or ""
            try:
                dt = datetime.fromisoformat(exp)
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                badge = "🟢" if dt > now else "🔴"
            except Exception:
                badge = "🔴"
        rows.append([B(f"{badge} {name} ({tid})",
                      cb=f"adm:userinfo:{tid}", style="primary")])
    rows.append([B("🔄 تحديث", cb="adm:users", style="primary")])
    rows.extend(nav_rows("nav:admin", "nav:home", include_stop=False))
    return InlineKeyboardMarkup(rows)


def admin_user_detail_text(tid):
    users = get_all_users_snapshot()
    u = users.get(str(tid))
    if not u:
        return "المستخدم غير موجود."
    lines = [
        f"👤 مستخدم: {u.get('first_name') or '—'} "
        f"{('(@' + u['username'] + ')') if u.get('username') else ''}",
        f"🆔 ID: {tid}",
        f"📅 تاريخ التفعيل: {u.get('activated_at') or '—'}",
    ]
    if int(u.get("active", 1) or 0) == 0:
        lines.append("🚫 الحالة: محظور")
    elif u.get("permanent"):
        lines.append("♾️ الصلاحية: دائمة")
    else:
        exp = u.get("expires_at") or "—"
        lines.append(f"⌛ تاريخ الانتهاء: {exp}")
    return "\n".join(lines)


def admin_user_detail_kb(tid):
    return InlineKeyboardMarkup([
        [B("➕ تمديد 30 يوم", cb=f"adm:ext30:{tid}", style="success"),
         B("🔴 حذف المستخدم", cb=f"adm:deluser:{tid}", style="danger")],
        [B("🚫/✅ حظر أو فك الحظر", cb=f"adm:block:{tid}", style="primary")],
    ] + nav_rows("adm:users", "nav:home", include_stop=False))


# ═══════════════════════════════════════════════════════════════
#  Background tasks
# ═══════════════════════════════════════════════════════════════

async def bg_start_collection(chat_id):
    try:
        ok, msg = await pod.start_collection(chat_id=chat_id)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        if ok:
            _nav_stack[chat_id] = ["main", "parts"]
            await render_screen(chat_id, "parts", push=False)
        else:
            await render_screen(chat_id, "saved", push=False)
    except Exception as e:
        set_flash(chat_id, f"⚠️ خطأ في بدء الجمع: {e}")
        await render_screen(chat_id, "main", push=False)


async def bg_finish_verify(chat_id):
    try:
        ok, msg = await pod.end_collection()
        if not ok:
            set_flash(chat_id, "❌ " + msg)
            await render_screen(chat_id, "parts", push=False)
            return
        # 🆕 الانتقال لشاشة التأكيد
        set_flash(chat_id, "✅ تم إنهاء الجمع. راجع القائمة وأكّد الإرسال.")
        _nav_stack[chat_id] = ["main", "confirm_list"]
        await render_screen(chat_id, "confirm_list", push=False)
    except Exception as e:
        set_flash(chat_id, f"⚠️ خطأ: {e}")
        await render_screen(chat_id, "main", push=False)


async def bg_follow_all(chat_id):
    try:
        v_ok, v_msg = await pod.follow_all(chat_id=chat_id)
        set_flash(chat_id, ("✅ " if v_ok else "❌ ") + v_msg)
        _nav_stack[chat_id] = ["main", "reels"]
        await render_screen(chat_id, "reels", push=False)
    except Exception as e:
        set_flash(chat_id, f"⚠️ خطأ: {e}")
        await render_screen(chat_id, "main", push=False)


async def bg_check_reels(chat_id):
    try:
        ok, msg = await pod.check_all(chat_id=chat_id)
        if ok:
            set_flash(chat_id, "✅ تم الفحص — أُرسل التقرير.")
        else:
            set_flash(chat_id, "❌ " + msg)
        await render_screen(chat_id, "main", push=False)
    except Exception as e:
        set_flash(chat_id, f"⚠️ خطأ: {e}")
        await render_screen(chat_id, "main", push=False)


# ═══════════════════════════════════════════════════════════════
#  Handlers
# ═══════════════════════════════════════════════════════════════

async def handle_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not q:
        return
    try:
        await q.answer()
    except Exception:
        pass

    u = update.effective_user
    if u:
        record_tg_user(u)

    if not await guard_license(update):
        return

    chat_id = q.message.chat_id if q.message else u.id
    data = q.data or ""

    # ═══ التنقل ═══
    if data == "nav:back":
        await nav_back_action(chat_id); return
    if data == "nav:home":
        await nav_home_action(chat_id); return
    if data == "nav:status":
        await render_screen(chat_id, "status"); return
    if data == "nav:report":
        await render_screen(chat_id, "report"); return
    if data == "nav:accounts":
        await render_screen(chat_id, "accounts"); return
    if data == "nav:add_acc":
        await render_screen(chat_id, "add_account"); return
    if data == "nav:groups":
        _pending.setdefault(chat_id, {})["mode"] = "select"
        await render_screen(chat_id, "groups"); return
    if data == "nav:saved":
        _pending.setdefault(chat_id, {})["mode"] = "select"
        await render_screen(chat_id, "saved"); return
    if data == "nav:parts":
        await render_screen(chat_id, "parts"); return
    if data == "nav:reels":
        await render_screen(chat_id, "reels"); return
    if data == "nav:manual_msg":
        await render_screen(chat_id, "manual_msg_select"); return
    if data == "nav:admin":
        if not is_owner(u.id):
            return
        await render_screen(chat_id, "admin"); return

    # ═══ الأحداث ═══
    if data == "act:select_group":
        _pending.setdefault(chat_id, {})["mode"] = "collect"
        await render_screen(chat_id, "saved"); return

    if data == "act:stop_cycle":
        ok, msg = pod.stop_cycle()
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        await nav_home_action(chat_id); return

    if data == "act:finish_verify":
        set_flash(chat_id, "⏳ جاري إنهاء الجمع...")
        await render_screen(chat_id, "parts", push=False)
        asyncio.create_task(bg_finish_verify(chat_id))
        return

    if data == "act:tm":
        set_flash(chat_id, "⏳ جاري المتابعة...")
        await render_screen(chat_id, "main", push=False)
        asyncio.create_task(bg_follow_all(chat_id))
        return

    if data == "act:check_reels":
        set_flash(chat_id, "⏳ جاري الفحص...")
        await render_screen(chat_id, "main", push=False)
        asyncio.create_task(bg_check_reels(chat_id))
        return

    if data == "act:confirm_list":
        set_flash(chat_id, "⏳ جاري إرسال القائمة...")
        await render_screen(chat_id, "parts", push=False)
        ok, msg = await pod.confirm_list_and_send(chat_id=chat_id)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        _nav_stack[chat_id] = ["main", "reels"]
        await render_screen(chat_id, "reels", push=False)
        return

    if data == "act:cancel_confirm":
        ok, msg = await pod.cancel_confirmation()
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        await render_screen(chat_id, "parts", push=False)
        return

    if data == "act:last_chance":
        set_flash(chat_id, "⏳ جاري إرسال الفرصة الأخيرة...")
        await render_screen(chat_id, "main", push=False)
        ok, msg = await pod.send_last_chance(chat_id=chat_id)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        await render_screen(chat_id, "main", push=False)
        return

    if data == "act:finalize_cycle":
        set_flash(chat_id, "🏁 جاري إنهاء الدورة...")
        await render_screen(chat_id, "main", push=False)
        ok, msg = await pod.finalize_cycle_report(chat_id=chat_id)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        await render_screen(chat_id, "main", push=False)
        return

    # ═══ المشاركون ═══
    if data == "part:add":
        await render_screen(chat_id, "prompt_part"); return
    if data == "part:add_multi":
        _nav_stack.setdefault(chat_id, ["main"]).append("prompt_part_multi")
        await render_screen(chat_id, "prompt_part_multi", push=False)
        return
    if data.startswith("part:rm:"):
        uname = data.split(":", 2)[2]
        ok, msg = pod.remove_participant(uname)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        await render_screen(chat_id, None, push=False)
        return

    # ═══ الريلز ═══
    if data == "reel:add":
        await render_screen(chat_id, "prompt_reel"); return
    if data.startswith("reel:rm:"):
        sc = data.split(":", 2)[2]
        ok, msg = pod.remove_reel(sc)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        await render_screen(chat_id, "reels", push=False)
        return

    # ═══ المجموعات ═══
    if data == "grp:fetch":
        set_flash(chat_id, "⏳ جاري جلب المجموعات...")
        await render_screen(chat_id, "groups", push=False)
        threads, err = pod.get_threads_cached(force=True)
        if err:
            set_flash(chat_id, f"❌ {err}")
        else:
            set_flash(chat_id, f"✅ تم جلب {len(threads or [])} مجموعة.")
        await render_screen(chat_id, "groups", push=False)
        return
    if data == "grp:refresh":
        set_flash(chat_id, "🔄")
        threads, err = pod.get_threads_cached(force=True)
        if err:
            set_flash(chat_id, f"❌ {err}")
        else:
            set_flash(chat_id, f"✅ تم التحديث ({len(threads or [])})")
        await render_screen(chat_id, "groups", push=False)
        return
    if data == "grp:fetch_manual":
        threads, err = pod.get_threads_cached(force=True)
        if err:
            set_flash(chat_id, f"❌ {err}")
        else:
            set_flash(chat_id, f"✅ {len(threads or [])} مجموعة")
        await render_screen(chat_id, None, push=False)
        return
    if data == "grp:link":
        await render_screen(chat_id, "prompt_link"); return
    if data.startswith("grp:use:"):
        tid = data.split(":", 2)[2]
        ok, msg = pod.set_target_by_id(tid, thread_cache.get(tid))
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        await render_screen(chat_id, "saved", push=False)
        return
    if data.startswith("grp:start:"):
        tid = data.split(":", 2)[2]
        ok, msg = pod.set_target_by_id(tid, thread_cache.get(tid))
        if not ok:
            set_flash(chat_id, "❌ " + msg)
            await render_screen(chat_id, "saved", push=False)
            return
        set_flash(chat_id, "⏳ جاري بدء الجمع...")
        await render_screen(chat_id, "main", push=False)
        asyncio.create_task(bg_start_collection(chat_id))
        return

    # ═══ الحسابات ═══
    if data == "acc:add_cookie":
        await render_screen(chat_id, "prompt_cookie"); return
    if data == "acc:add_pass":
        pending_login[chat_id] = {"stage": "user"}
        await render_screen(chat_id, "prompt_pass_user"); return
    if data.startswith("acc:use:"):
        aid = data.split(":", 2)[2]
        ok, msg = pod._activate_account(int(aid))
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        await render_screen(chat_id, "accounts", push=False)
        return
    if data.startswith("acc:del:"):
        aid = data.split(":", 2)[2]
        ok, msg = pod.delete_account(int(aid), requester_tg_id=u.id)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        await render_screen(chat_id, "accounts", push=False)
        return

    # ═══ الترخيص ═══
    if data == "lic:enter":
        pending_license.add(chat_id)
        set_flash(chat_id, "🔑 أرسل الآن كود التفعيل في رسالة.")
        await render_screen(chat_id, "main", push=False)
        return
    if data == "lic:contact":
        set_flash(chat_id, f"💬 تواصل عبر: {OWNER_CONTACT}")
        await render_screen(chat_id, "main", push=False)
        return
    if data == "lic:info":
        st = user_license_status(u.id)
        info = st.get("info") or {}
        if st["allowed"] and st["reason"] == "owner":
            txt = "👑 أنت المالك — صلاحية دائمة."
        elif not st["allowed"]:
            txt = "🔐 لا يوجد تفعيل فعّال."
        elif info.get("permanent"):
            txt = (f"♾️ صلاحيتك دائمة.\n"
                   f"📅 التفعيل: {info.get('activated_at', '—')}")
        else:
            try:
                act = info.get("activated_at") or "—"
                exp = info.get("expires_at") or "—"
                dt = datetime.fromisoformat(exp)
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                left = dt - datetime.now(timezone.utc)
                days = max(0, left.days)
                txt = (f"📅 التفعيل: {act}\n"
                       f"⌛ ينتهي: {exp}\n"
                       f"🟢 متبقٍ: {days} يوم")
            except Exception:
                txt = f"📅 التفعيل: {info.get('activated_at', '—')}"
        set_flash(chat_id, txt)
        await render_screen(chat_id, "main", push=False)
        return

    # ═══ الإدارة ═══
    if data.startswith("adm:") and not is_owner(u.id):
        return

    if data == "adm:new_lic":
        _nav_stack.setdefault(chat_id, ["main"]).append("admin_new_lic")
        await render_screen(chat_id, "admin_new_lic", push=False)
        return

    if data.startswith("adm:mk:"):
        try:
            days = int(data.split(":", 2)[2])
        except Exception:
            return
        ok, result = create_license(days, False, created_by=u.id)
        if ok:
            set_flash(chat_id, f"✅ الكود: {result}\n⏳ {days} يوم")
        else:
            set_flash(chat_id, f"❌ {result}")
        _nav_stack[chat_id] = ["main", "admin"]
        await render_screen(chat_id, "admin", push=False)
        return

    if data == "adm:new_perm":
        ok, result = create_license(0, True, created_by=u.id)
        if ok:
            set_flash(chat_id, f"✅ كود دائم: {result}")
        else:
            set_flash(chat_id, f"❌ {result}")
        _nav_stack[chat_id] = ["main", "admin"]
        await render_screen(chat_id, "admin", push=False)
        return

    if data == "adm:bulk5":
        codes = []
        for _ in range(5):
            ok, result = create_license(30, False, created_by=u.id)
            if ok:
                codes.append(result)
        if codes:
            set_flash(chat_id, "✅ 5 أكواد (30 يوم):\n" + "\n".join(codes))
        else:
            set_flash(chat_id, "❌ فشل الإنشاء.")
        _nav_stack[chat_id] = ["main", "admin"]
        await render_screen(chat_id, "admin", push=False)
        return

    if data == "adm:new_custom":
        _nav_stack.setdefault(chat_id, ["main"]).append("admin_new_lic_custom")
        await render_screen(chat_id, "admin_new_lic_custom", push=False)
        return

    if data == "adm:clean_lics":
        removed = delete_unused_licenses()
        set_flash(chat_id, f"🗑️ تم حذف {removed} كود غير مستخدم.")
        await render_screen(chat_id, "admin", push=False)
        return

    if data == "adm:list_lics":
        _nav_stack.setdefault(chat_id, ["main"]).append("admin_list_lics")
        await render_screen(chat_id, "admin_list_lics", push=False)
        return

    if data == "adm:users":
        _nav_stack.setdefault(chat_id, ["main"]).append("admin_users")
        await render_screen(chat_id, "admin_users", push=False)
        return

    if data.startswith("adm:userinfo:"):
        tid = data.split(":", 2)[2]
        _pending.setdefault(chat_id, {})["admin_tid"] = tid
        _nav_stack.setdefault(chat_id, ["main"]).append("admin_user_detail")
        await render_screen(chat_id, "admin_user_detail", push=False)
        return

    if data.startswith("adm:ext30:"):
        tid = data.split(":", 2)[2]
        ok, msg = extend_user_days(tid, 30)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        await render_screen(chat_id, "admin_user_detail", push=False)
        return

    if data.startswith("adm:deluser:"):
        tid = data.split(":", 2)[2]
        ok, msg = delete_user_license(tid)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        _nav_stack[chat_id] = ["main", "admin", "admin_users"]
        await render_screen(chat_id, "admin_users", push=False)
        return

    if data.startswith("adm:block:"):
        tid = data.split(":", 2)[2]
        with _STATE_LOCK:
            u2 = _USERS_LICENSE_CACHE.get(str(tid))
            if not u2:
                set_flash(chat_id, "❌ المستخدم غير موجود.")
                await render_screen(chat_id, "admin_user_detail", push=False)
                return
            currently_blocked = int(u2.get("active", 1) or 0) == 0
        ok, msg = block_user_license(tid, not currently_blocked)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        await render_screen(chat_id, "admin_user_detail", push=False)
        return

    # ═══ JSON ═══
    if data == "json:export":
        try:
            data_exp = _build_export_data(include_sessions=False)
            text = json.dumps(data_exp, ensure_ascii=False, indent=2)
            if len(text) < 3800:
                set_flash(chat_id, "📄 التصدير:\n\n" + text[:3500])
                await render_screen(chat_id, "main", push=False)
            else:
                buf = io.BytesIO(text.encode("utf-8"))
                buf.name = "pod_export.json"
                await _app.bot.send_document(
                    chat_id=chat_id, document=buf,
                    caption="📄 تصدير الحالة",
                )
        except Exception as e:
            set_flash(chat_id, f"❌ فشل التصدير: {e}")
            await render_screen(chat_id, "main", push=False)
        return

    if data == "json:import":
        set_flash(chat_id, "📥 أرسل ملف JSON الآن.")
        await render_screen(chat_id, "main", push=False)
        return

    # ═══ رسالة يدوية ═══
    if data.startswith("msg:grp:"):
        tid = data.split(":", 2)[2]
        title = thread_cache.get(tid, f"thread-{tid}")
        _pending.setdefault(chat_id, {})["thread_id"] = tid
        _pending[chat_id]["title"] = title
        await render_screen(chat_id, "manual_msg_input", push=False)
        return


async def handle_text(update: Update, context: ContextTypes.DEFAULT_TYPE):
    u = update.effective_user
    msg = update.effective_message
    if not u or not msg:
        return
    record_tg_user(u)

    if not await guard_license(update):
        return

    chat_id = msg.chat_id
    text = (msg.text or "").strip()
    if not text:
        return

    # ═══ كود التفعيل ═══
    if chat_id in pending_license:
        pending_license.discard(chat_id)
        try:
            await msg.delete()
        except Exception:
            pass
        ok, res = redeem_license(u.id, text, u.username or "", u.first_name or "")
        set_flash(chat_id, ("✅ " if ok else "❌ ") + res)
        await render_screen(chat_id, "main", push=False)
        return

    # ═══ تسجيل الدخول بكلمة المرور ═══
    if chat_id in pending_login:
        st = pending_login[chat_id]
        stage = st.get("stage")
        if stage == "user":
            st["username"] = text
            st["stage"] = "pass"
            await render_screen(chat_id, "prompt_pass_pass"); return
        if stage == "pass":
            username = st.get("username") or ""
            pending_login.pop(chat_id, None)
            try:
                await msg.delete()
            except Exception:
                pass
            set_flash(chat_id, "⏳ جاري تسجيل الدخول...")
            await render_screen(chat_id, "main", push=False)
            ok, res = await asyncio.to_thread(
                pod.add_account_password, username, text,
                str(u.id), 1,
            )
            set_flash(chat_id, ("✅ " if ok else "❌ ") + res)
            await render_screen(chat_id, "accounts", push=False)
            return

    stack = _nav_stack.setdefault(chat_id, ["main"])
    screen = stack[-1] if stack else "main"

    # ═══ إدخال cookies ═══
    if screen == "prompt_cookie":
        try:
            await msg.delete()
        except Exception:
            pass
        set_flash(chat_id, "⏳ جاري تسجيل الدخول...")
        await render_screen(chat_id, "main", push=False)
        ok, res = await asyncio.to_thread(
            pod.add_account_sessionid, text, str(u.id), 1,
        )
        set_flash(chat_id, ("✅ " if ok else "❌ ") + res)
        await render_screen(chat_id, "accounts", push=False)
        return

    # ═══ إضافة مشارك ═══
    if screen == "prompt_part":
        ok, res = pod.add_participant_manual(text, "")
        set_flash(chat_id, ("✅ " if ok else "❌ ") + res)
        await render_screen(chat_id, "parts", push=False)
        return

    # ═══ إضافة قائمة أسماء ═══
    if screen == "prompt_part_multi":
        usernames = extract_usernames_from_text(text)
        if not usernames:
            set_flash(chat_id, "❌ لم أجد أسماء صالحة.")
            await render_screen(chat_id, "prompt_part_multi", push=False)
            return
        added = 0
        for un in usernames:
            ok, _ = pod.add_participant_manual(un, "")
            if ok:
                added += 1
        set_flash(chat_id, f"✅ تمت إضافة {added} مشارك (من {len(usernames)}).")
        _nav_stack[chat_id] = ["main", "parts"]
        await render_screen(chat_id, "parts", push=False)
        return

    # ═══ إضافة ريل ═══
    if screen == "prompt_reel":
        ok, res = pod.add_reel_manual(text)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + res)
        await render_screen(chat_id, "reels", push=False)
        return

    # ═══ إضافة مجموعة برابط/اسم ═══
    if screen == "prompt_link":
        ok, res = pod.set_target(text)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + res)
        _nav_stack[chat_id] = ["main", "saved"]
        await render_screen(chat_id, "saved", push=False)
        return

    # ═══ إرسال رسالة يدوية ═══
    if screen == "manual_msg_input":
        tid = (_pending.get(chat_id) or {}).get("thread_id")
        if not tid:
            set_flash(chat_id, "❌ لم يتم تحديد مجموعة.")
            await render_screen(chat_id, "manual_msg_select", push=False)
            return
        try:
            await msg.delete()
        except Exception:
            pass
        set_flash(chat_id, "⏳ جاري الإرسال...")
        await render_screen(chat_id, "main", push=False)
        ok, res = await pod.send_manual_message(tid, text)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + res)
        await render_screen(chat_id, "main", push=False)
        return

    # ═══ العدد المخصص للأكواد ═══
    if screen == "admin_new_lic_custom":
        if not text.isdigit():
            set_flash(chat_id, "❌ أرسل رقماً صحيحاً موجباً.")
            await render_screen(chat_id, "admin_new_lic_custom", push=False)
            return
        days = int(text)
        if days < 1 or days > 9999:
            set_flash(chat_id, "❌ العدد يجب أن يكون بين 1 و 9999.")
            await render_screen(chat_id, "admin_new_lic_custom", push=False)
            return
        ok, result = create_license(days, False, created_by=u.id)
        if ok:
            set_flash(chat_id, f"✅ تم إنشاء الكود: {result}\n⏳ {days} يوم")
        else:
            set_flash(chat_id, f"❌ {result}")
        _nav_stack[chat_id] = ["main", "admin"]
        await render_screen(chat_id, "admin", push=False)
        return


async def handle_document(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """📥 استيراد JSON"""
    u = update.effective_user
    msg = update.effective_message
    if not u or not msg or not is_owner(u.id):
        return
    if not msg.document:
        return
    if not (msg.document.file_name or "").lower().endswith(".json"):
        return
    try:
        f = await msg.document.get_file()
        buf = io.BytesIO()
        await f.download_to_memory(out=buf)
        raw = buf.getvalue().decode("utf-8")
        data = json.loads(raw)
        if not isinstance(data, dict):
            raise ValueError("JSON غير صالح")
        _atomic_write_json(DATA_JSON_BACKUP, data)
        _atomic_write_json(DATA_JSON_PATH, data)
        import_state_from_json()
        reload_all_caches()
        pod.reload_from_db()
        set_flash(msg.chat_id, "✅ تم استيراد الحالة بنجاح.")
        await render_screen(msg.chat_id, "main", push=False)
    except Exception as e:
        set_flash(msg.chat_id, f"❌ فشل الاستيراد: {e}")
        await render_screen(msg.chat_id, "main", push=False)


async def handle_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    u = update.effective_user
    if not u:
        return
    record_tg_user(u)
    if not await guard_license(update):
        return
    chat_id = update.effective_chat.id
    _nav_stack[chat_id] = ["main"]
    await render_screen(chat_id, "main", push=False)


# ═══════════════════════════════════════════════════════════════
#  Main
# ═══════════════════════════════════════════════════════════════

async def _post_init(app):
    global _app, pod
    _app = app
    if pod is None:
        pod = PodManager(notify)
        global _pod_ref
        _pod_ref = pod
    pod.load_session_if_exists()
    logger.info("[bot] post-init done")


def main():
    global _app, pod, _pod_ref

    db_init()

    async def _notify(text):
        logger.info(f"[notify] {text}")

    pod = PodManager(_notify)
    _pod_ref = pod

    request = HTTPXRequest(connection_pool_size=16, read_timeout=30)
    app = (
        ApplicationBuilder()
        .token(TELEGRAM_TOKEN)
        .request(request)
        .post_init(_post_init)
        .build()
    )
    _app = app

    app.add_handler(CommandHandler("start", handle_command))
    app.add_handler(CallbackQueryHandler(handle_callback))
    app.add_handler(
        MessageHandler(filters.Document.ALL, handle_document)
    )
    app.add_handler(
        MessageHandler(filters.TEXT & ~filters.COMMAND, handle_text)
    )

    logger.info("[bot] starting polling...")
    app.run_polling(drop_pending_updates=True)


if __name__ == "__main__":
    main()