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

# PostgreSQL (Railway DATABASE_URL)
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

# حالة التنقل والقائمة الثابتة
_nav_stack = {}
_menu_msg_ids = {}
_transient = {}
_pending = {}
_flash = {}
thread_cache = {}


# ═══════════════════════════════════════════════════════════════
#  PostgreSQL طبقة الحفظ السحابي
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
    """يحمّل أحدث نسخة: يقارن بين PostgreSQL والملف المحلي."""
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
#  حفظ JSON في الخلفية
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

        # حفظ كامل (مع الجلسات) في PostgreSQL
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


def create_license(days, permanent, code=""):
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
            "created_by": "",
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
#  قاعدة البيانات المحلية والاستيراد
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
                sf = os.path.join(
                    SESSION_DIR, f"acc_{ts}_{uname or 'acc'}.json"
                )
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
            CREATE TABLE IF NOT EXISTS kv (
                k TEXT PRIMARY KEY,
                v TEXT
            );
            CREATE TABLE IF NOT EXISTS participants (
                ig_username TEXT PRIMARY KEY COLLATE NOCASE,
                ig_user_id TEXT,
                joined_at TEXT,
                followed INTEGER DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS reels (
                shortcode TEXT PRIMARY KEY,
                url TEXT NOT NULL,
                owner_ig TEXT NOT NULL,
                added_at TEXT
            );
            CREATE TABLE IF NOT EXISTS accounts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                username TEXT,
                session_file TEXT,
                created_at TEXT,
                added_by TEXT DEFAULT '',
                is_shared INTEGER DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS targets (
                thread_id TEXT PRIMARY KEY,
                title TEXT,
                added_at TEXT
            );
            CREATE TABLE IF NOT EXISTS licenses (
                code TEXT PRIMARY KEY,
                days INTEGER DEFAULT 0,
                permanent INTEGER DEFAULT 0,
                used_by TEXT DEFAULT '',
                used_at TEXT DEFAULT '',
                created_at TEXT DEFAULT '',
                created_by TEXT DEFAULT ''
            );
            CREATE TABLE IF NOT EXISTS users_license (
                tg_id TEXT PRIMARY KEY,
                username TEXT DEFAULT '',
                first_name TEXT DEFAULT '',
                expires_at TEXT DEFAULT '',
                permanent INTEGER DEFAULT 0,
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
#  شريط التقدم ومستخرج الريلز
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
    "clip",
    "media_share",
    "xma_share",
    "reel_share",
    "felix_share",
    "story_share",
    "raven_media",
    "direct_media_share",
    "media",
    "forwarded",
    "forward",
    "share",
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
                "video_versions",
                "image_versions",
                "media_type",
                "original_width",
                "carousel_media",
                "clip",
                "media_share",
                "xma_share",
                "reel_share",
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
        "clip",
        "media_share",
        "xma_share",
        "reel_share",
        "felix_share",
        "story_share",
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
#  غلاف إنستغرام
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
            max_attempts=1,
            delay_min=0,
            delay_max=0,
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
                    return (
                        False,
                        "APPROVAL_NEEDED: إنستغرام يطلب تأكيد تسجيل الدخول من الهاتف.",
                    )
                except TwoFactorRequired:
                    return False, "الحساب يتطلب 2FA. استخدم sessionid."
                except Exception as e:
                    last_err = e
            return False, (
                self._friendly_error(last_err) if last_err else "فشل"
            )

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
                        return (
                            False,
                            "APPROVAL_NEEDED: sessionid يحتاج تأكيد من الهاتف.",
                        )
                    except Exception as e:
                        last_err = e
            return False, (
                self._friendly_error(last_err) if last_err else "فشل"
            )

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
                out.append(
                    {
                        "id": str(t.id),
                        "title": getattr(t, "thread_title", "") or "",
                        "users": [
                            u.username
                            for u in (t.users or [])
                            if hasattr(u, "username")
                        ],
                    }
                )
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
#  منطق الـ Pod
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
        if (
            not force
            and current < total
            and pct - self._prog_last_pct < 5
            and now - self._prog_last_ts < 1.0
        ):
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

    # ───────────── الحسابات ─────────────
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
            return True, (
                f"✅ الحساب النشط الآن: @{self.ig.me_username or acc['username']}"
            )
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

    # ───────────── المشاركون ─────────────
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

    # ───────────── الريلز ─────────────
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

    # ───────────── لوحات القوائم ─────────────
    def build_collect_panel(self):
        parts = self.snapshot_parts()
        collecting = self.state == State.COLLECTING
        prog = self.get_progress_text()
        lines = [
            "📢 لوحة جمع المشاركين",
            f"• الحالة: {'🟢 جاري الجمع' if collecting else '⚪ منتهي/جاهز للتحقق'}",
            f"• عدد المشاركين: {len(parts)}",
        ]
        if prog:
            lines.append("")
            lines.append(prog)
        lines.append("")
        lines.append(
            "👥 المشاركون (اضغط على الاسم لحذفه):"
            if parts
            else "لا يوجد مشاركون بعد."
        )
        for p in parts[:60]:
            lines.append(f"• @{p['ig_username']}")
        if len(parts) > 60:
            lines.append(f"… و{len(parts) - 60} آخرون.")

        rows = []
        row = []
        for p in parts[:40]:
            u = p["ig_username"]
            row.append(
                B(f"👤 @{u}", cb=f"part:rm:{u}", style="danger")
            )
            if len(row) == 2:
                rows.append(row)
                row = []
        if row:
            rows.append(row)

        if collecting:
            rows.append(
                [
                    B("➕ إضافة مشارك", cb="part:add", style="success"),
                    B("🛑 إنهاء الجمع", cb="act:finish_verify", style="danger"),
                ]
            )
        else:
            rows.append(
                [
                    B("➕ إضافة مشارك", cb="part:add", style="success"),
                    B("🔵 بدء التحقق", cb="act:tm", style="primary"),
                ]
            )
        rows.append(
            [
                B("🎬 الريلز", cb="nav:reels", style="primary"),
                B("📊 الحالة", cb="nav:status", style="primary"),
            ]
        )
        rows.append(
            [
                B("🛑 إنهاء الدورة", cb="act:stop_cycle", style="danger"),
            ]
        )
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
            if reels
            else "لا توجد ريلز بعد."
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
            rows.append(
                [
                    B(
                        f"🎬 {idx}. @{owner} ({short_sc})",
                        cb=f"reel:rm:{sc}",
                        style="danger",
                    )
                ]
            )
        if len(reels) > 40:
            lines.append(f"… و{len(reels) - 40} ريل آخر.")

        rows.append(
            [
                B("➕ إضافة ريل يدوياً", cb="reel:add", style="success"),
                B("⚡ 🎯 بدء الفحص", cb="act:check_reels", style="success"),
            ]
        )
        rows.append(
            [
                B("👥 المشاركون", cb="nav:parts", style="primary"),
                B("📊 الحالة", cb="nav:status", style="primary"),
            ]
        )
        rows.append(
            [
                B("🛑 إنهاء الدورة", cb="act:stop_cycle", style="danger"),
            ]
        )
        rows.extend(nav_rows())
        return "\n".join(lines)[:3800], InlineKeyboardMarkup(rows)

    def _current_panel(self):
        if self.state in (
            State.COLLECTING_REELS,
            State.CHECKING,
            State.REPORTED,
        ):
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
        # إذا كان المستخدم على الشاشة الثابتة الرئيسية نحدّثها أيضاً
        chats = set(self._panels.keys())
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

    # ───────────── المجموعات ─────────────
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
                (t for t in threads if t["title"].lower() == arg.lower()),
                None,
            ) or next(
                (t for t in threads if arg.lower() in t["title"].lower()),
                None,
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
        """إيقاف الدورة الحالية وإرجاع الحالة الطبيعية دون حذف الحسابات/الكوكيز."""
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

    # ───────────── الرسالة اليدوية ─────────────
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

    # ───────────── بدء الجمع ─────────────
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

        prompt = (
            "📢 Pod — الجولة الأولى\n\n"
            "✍️ اكتب اسم المستخدم الخاص بك مع علامة @ فقط في رسالة منفصلة:\n"
            "مثال: @username\n"
            "⚠️ يُمنع كتابة أي كلمة أو نص آخر، ويجب أن يبدأ بـ @.\n"
            "⏳ الجمع مستمر حتى يُغلق المشرف الجولة."
        )
        ok, err = await retry_async(
            self.ig.send_to_thread,
            self.target_thread_id,
            prompt,
            label="send_prompt",
        )
        if not ok:
            self.set_state(prev_state, record=False)
            return False, f"فشل إرسال الرسالة: {err}"

        msgs, err = await retry_async(
            self.ig.get_thread_messages,
            self.target_thread_id,
            POLL_FETCH_AMOUNT,
            label="fetch_initial",
        )
        if not err and msgs:
            self._seen_ids = set()
            for m in msgs:
                mid = str(getattr(m, "id", None) or "")
                if mid:
                    self._seen_ids.add(mid)
            self._save_seen()

        kv_set(f"activity_{self.target_thread_id}", int(time.time()))
        self._start_poll()
        self.schedule_refresh_panels(seed_chat_id=chat_id)
        return True, "✅ تم بدء الجمع وإرسال رسالة إنستغرام."

    async def end_collection(self):
        if self.state != State.COLLECTING:
            return False, "لا يوجد جمع نشط."
        await self._finish_collection()
        return True, "✅ تم إنهاء الجمع وإرسال قائمة الأسماء."

    async def _finish_collection(self):
        self._stop_poll()
        self.set_state(State.COLLECTED)

        parts = self.snapshot_parts()
        if parts:
            body = "\n".join(
                f"{i}. @{p['ig_username'].lstrip('@')}"
                for i, p in enumerate(parts, 1)
            )
        else:
            body = "(لا يوجد مشاركون)"
        names_msg = f"📋 قائمة الأسماء المشاركين\n\n{body}"

        if self.target_thread_id:
            await retry_async(
                self.ig.send_to_thread,
                self.target_thread_id,
                names_msg,
                label="send_names_list",
            )

        self.schedule_refresh_panels()
        # لا نرسل إشعارات مزعجة؛ النتيجة تظهر في القائمة

    async def follow_all(self, chat_id=None):
        if not self.ensure_active_loaded():
            return False, "لم تسجّل الدخول."
        if self.state not in (
            State.COLLECTED,
            State.FOLLOWING,
            State.FOLLOWED,
        ):
            return False, f"الحالة لا تسمح بالمتابعة: {self.state}"

        self._cycle_cancel.clear()
        self.set_state(State.FOLLOWING)
        parts = [
            p for p in self.snapshot_parts() if not p.get("followed")
        ]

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
                    self.ig.user_id_from_username,
                    p["ig_username"],
                    label=f"uid_{p['ig_username']}",
                )
            if not uid:
                fail_n += 1
                await self.update_progress(
                    f"👥 متابعة @{p['ig_username']}", i, total
                )
                continue

            ok, _ = await retry_async(
                self.ig.follow_user,
                uid,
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
            await self.update_progress(
                f"👥 متابعة @{p['ig_username']}", i, total
            )

        if self._cycle_cancel.is_set():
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
            f"✅ نجح: {ok_n} | ❌ فشل: {fail_n}\n"
            "الآن أرسل الريلز في المجموعة.",
        )

    async def _send_reel_request(self):
        msg = (
            "🔔 تمت متابعتكم جميعًا.\n"
            "الرجاء قبول طلب المتابعة من هذا الحساب.\n\n"
            "📸 الآن أرسلوا رابط ريل واحد فقط لكل مشارك في رسائل منفصلة."
        )
        await retry_async(
            self.ig.send_to_thread,
            self.target_thread_id,
            msg,
            label="send_reel_request",
        )

    # ───────────── الفحص المتوازي السريع ─────────────
    async def check_all(self, chat_id=None):
        if not self.ensure_active_loaded():
            return False, "لم تسجّل الدخول."
        if self.state not in (
            State.COLLECTING_REELS,
            State.FOLLOWED,
            State.COLLECTED,
            State.REPORTED,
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
                    self.ig.media_pk_from_url,
                    r["url"],
                    label=f"pk_{sc}",
                )
                if err or not pk:
                    async with lock:
                        results[idx] = (
                            owner,
                            sc,
                            set(),
                            False,
                            f"خطأ تحميل: {err}",
                        )
                        done_count += 1
                        await self.update_progress(
                            f"⚡ فحص الريلز: @{owner} ({sc})",
                            done_count,
                            total_reels,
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
                        results[idx] = (
                            owner,
                            sc,
                            set(),
                            bool(like_ok),
                            f"خطأ تعليقات: {cerr}",
                        )
                        done_count += 1
                        await self.update_progress(
                            f"⚡ فحص الريلز: @{owner} ({sc})",
                            done_count,
                            total_reels,
                        )
                    return

                commenters = set()
                for c in comments:
                    try:
                        commenters.add(c.user.username.lower())
                    except Exception:
                        pass

                async with lock:
                    results[idx] = (
                        owner,
                        sc,
                        commenters,
                        bool(like_ok),
                        None,
                    )
                    done_count += 1
                    await self.update_progress(
                        f"⚡ فحص الريلز: @{owner} ({sc})",
                        done_count,
                        total_reels,
                    )

        await asyncio.gather(*[worker(i, r) for i, r in enumerate(reels)])

        if self._cycle_cancel.is_set():
            return False, "🛑 تم إلغاء الفحص."

        lines = [
            "📊 تقرير فحص الـ Pod",
            f"👥 المشاركون: {len(parts)} | 🎬 الريلز: {total_reels}",
        ]
        per_participant = {
            p["ig_username"]: {"total": 0, "passed": 0} for p in parts
        }
        likes_ok = 0
        checked_reels = 0
        for item in results:
            if item and not item[4]:
                checked_reels += 1
            if item and item[3]:
                likes_ok += 1
        lines.insert(
            2,
            f"👍 الإعجاب: {likes_ok}/{total_reels} | ✅ اكتمل الفحص 100%",
        )
        lines.append("")

        for item in results:
            if not item:
                continue
            owner, sc, commenters, _like_ok, err = item
            if err:
                lines.append(f"⚠️ ريل @{owner} ({sc}): {err}")
                lines.append("")
                continue
            lines.append(f"🎬 ريل @{owner} — {sc}")
            for p in parts:
                u = p["ig_username"]
                per_participant[u]["total"] += 1
                if u.lower() in commenters:
                    lines.append(f"  ✅ @{u}")
                    per_participant[u]["passed"] += 1
                else:
                    lines.append(f"  ❌ @{u}")
            lines.append("")

        lines.append("━" * 25)
        lines.append("📋 ملخص لكل مشارك")
        for u, st in per_participant.items():
            if st["total"] == 0:
                continue
            icon = "✅" if st["passed"] == st["total"] else "❌"
            lines.append(f"{icon} @{u} — {st['passed']}/{st['total']} ريل")

        # إرسال القائمة المرتبة إلى مجموعة إنستغرام
        if self.target_thread_id and per_participant:
            summary_rows = []
            for u, st in per_participant.items():
                if st["total"] == 0:
                    continue
                if st["passed"] == st["total"]:
                    summary_rows.append((0, 0, u.lower(), f"@{u} ✅"))
                else:
                    missed = st["total"] - st["passed"]
                    summary_rows.append(
                        (1, missed, u.lower(), f"@{u} ❌-{missed}")
                    )
            if summary_rows:
                summary_rows.sort(key=lambda x: (x[0], x[1], x[2]))
                summary_lines = [r[3] for r in summary_rows]
                header = (
                    "📋 قائمة المطبقين لشروط التعليقات\n"
                    f"🎬 الريلز المُرسلة: {total_reels}"
                )
                if checked_reels != total_reels:
                    header += f"\n✅ الريلز المفحوصة: {checked_reels}"
                summary_text = header + "\n\n" + "\n".join(summary_lines)
                await retry_async(
                    self.ig.send_to_thread,
                    self.target_thread_id,
                    summary_text,
                    label="send_check_summary",
                )

        await self.finish_progress()
        self.set_state(State.REPORTED)
        self.schedule_refresh_panels()
        return True, "\n".join(lines)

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
                if (
                    str(p.get("ig_user_id")) == uid
                    and p.get("ig_username")
                ):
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
                if self.state not in (
                    State.COLLECTING,
                    State.COLLECTING_REELS,
                ):
                    break

                msgs, err = await retry_async(
                    self.ig.get_thread_messages,
                    self.target_thread_id,
                    POLL_FETCH_AMOUNT,
                    label="poll",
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
                        f"activity_{self.target_thread_id}",
                        int(time.time()),
                    )
                    # تحديث اللوحة فقط دون إرسال رسائل
                    self.schedule_refresh_panels()

                if (
                    COLLECTION_INACTIVITY_MINUTES > 0
                    and self.state == State.COLLECTING
                ):
                    last_act = int(
                        kv_get(
                            f"activity_{self.target_thread_id}", "0"
                        )
                        or 0
                    )
                    if (
                        last_act
                        and time.time() - last_act
                        >= COLLECTION_INACTIVITY_MINUTES * 60
                    ):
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

        if not codes and pks:
            for pk in pks:
                info, err = await retry_async(
                    self.ig.media_code_from_pk, pk, label="pk_to_code"
                )
                if not err and info:
                    code2, owner2 = info
                    if code2:
                        codes.append(code2)

        key = username.lower()
        with self._mem_lock:
            is_participant = key in self._parts

        if self.state in (
            State.COLLECTING,
            State.COLLECTED,
            State.FOLLOWING,
            State.FOLLOWED,
            State.COLLECTING_REELS,
        ):
            for t in texts:
                mm = USERNAME_AT_RE.match(t)
                if mm:
                    parsed = mm.group(1)
                    if parsed.lower() == username.lower() or is_participant:
                        self.add_participant_manual(username, user_id)
                    # لا نرسل تنبيهات اسم مختلف؛ نتجاهل بصمت

        if (
            self.state
            in (
                State.COLLECTING,
                State.COLLECTED,
                State.FOLLOWING,
                State.FOLLOWED,
                State.COLLECTING_REELS,
            )
            and codes
        ):
            for sc in codes:
                url = f"https://www.instagram.com/reel/{sc}/"
                if not is_participant:
                    continue
                with self._mem_lock:
                    if sc in self._reels:
                        continue
                    self._reels[sc] = {
                        "shortcode": sc,
                        "url": url,
                        "owner_ig": username,
                        "added_at": datetime.now(
                            timezone.utc
                        ).isoformat(),
                    }
                mark_dirty()


# ═══════════════════════════════════════════════════════════════
#  نظام القائمة الثابتة والتنقل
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
    return (
        update.effective_user is not None
        and update.effective_user.id in _ADMINS_CACHE
    )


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
        text = (
            "⌛ انتهت صلاحية اشتراكك في البوت.\n"
            "للاستمرار في الاستخدام، يرجى شراء كود تفعيل جديد من المسؤول."
        )
    elif reason == "blocked":
        text = (
            "🚫 تم إيقاف وصولك إلى البوت من قبل المسؤول.\n"
            "يرجى التواصل مع المسؤول."
        )
    else:
        text = (
            "🔐 البوت يحتاج إلى تفعيل.\n"
            "يرجى إدخال كود التفعيل، أو شراء كود من المسؤول."
        )

    kb = contact_menu()
    try:
        if update.callback_query:
            await update.callback_query.message.reply_text(
                text, reply_markup=kb
            )
        elif update.effective_message:
            await update.effective_message.reply_text(text, reply_markup=kb)
    except Exception:
        pass
    return False


async def notify(text):
    # تعطيل إشعارات الدردشة المزعجة؛ كل شيء في القائمة
    logger.info(f"[notify] {text}")


def contact_menu(extra_rows=None):
    rows = []
    if OWNER_CONTACT:
        if OWNER_CONTACT.startswith("@"):
            rows.append(
                [
                    B(
                        f"💬 تواصل مع المسؤول {OWNER_CONTACT}",
                        url=f"https://t.me/{OWNER_CONTACT.lstrip('@')}",
                        style="primary",
                    )
                ]
            )
        else:
            rows.append(
                [
                    B(
                        f"💬 تواصل مع المسؤول {OWNER_CONTACT}",
                        cb="lic:contact",
                        style="primary",
                    )
                ]
            )
    rows.append(
        [B("🔑 لدي كود تفعيل", cb="lic:enter", style="success")]
    )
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
    # رسالة مؤقتة نادرة تُحذف تلقائياً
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
                    await _app.bot.delete_message(chat_id=chat_id, message_id=m.message_id)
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
            [
                B("👤 الحسابات", cb="nav:accounts", style="primary"),
                B("🔐 إضافة حساب", cb="nav:add_acc", style="success"),
            ],
            [
                B("📋 المجموعات", cb="nav:groups", style="primary"),
                B("🎯 المحفوظة", cb="nav:saved", style="primary"),
            ],
            [
                B("🚀 بدء الجمع", cb="act:select_group", style="success"),
                B("🛑 إنهاء الجمع", cb="act:finish_verify", style="danger"),
            ],
            [
                B("👥 متابعة + طلب ريلز", cb="act:tm", style="success"),
                B("🎬 لوحة الريلز", cb="nav:reels", style="primary"),
            ],
            [
                B("✉️ إرسال رسالة يدوية", cb="nav:manual_msg", style="primary"),
                B("⚡ 🎯 فحص وتقرير", cb="act:check_reels", style="success"),
            ],
            [
                B("📊 الحالة", cb="nav:status", style="primary"),
                B("👥 المشاركون", cb="nav:parts", style="primary"),
            ],
            [
                B("📄 آخر تقرير", cb="nav:report", style="primary"),
                B("💾 تصدير JSON", cb="json:export", style="primary"),
            ],
            [
                B("📥 استيراد JSON", cb="json:import", style="primary"),
                B("🛑 إنهاء الدورة", cb="act:stop_cycle", style="danger"),
            ],
        ]
        if owner_view:
            rows.append(
                [B("👑 لوحة الإدارة", cb="nav:admin", style="success")]
            )
        return text, InlineKeyboardMarkup(rows)

    if screen == "status":
        text = with_flash(status_text())
        return text, InlineKeyboardMarkup(nav_rows())

    if screen == "report":
        last = kv_get("last_report", "")
        text = with_flash(last if last else "📄 لا يوجد تقرير بعد.")
        return text[:3800], InlineKeyboardMarkup(nav_rows())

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
            is_shared = (
                int(a.get("is_shared", 0) or 0) == 1
                or str(a.get("added_by") or "") == ""
            )
            star = "🌟 " if is_shared else ""
            label = f"{star}{mark} @{uname}"
            if is_shared:
                label += " (حساب الفحص)"
            lines.append(f"{label} — id={a['id']}")
            row = [
                B(
                    f"{mark} اختيار @{uname}",
                    cb=f"acc:use:{a['id']}",
                    style="primary",
                )
            ]
            if owner_view:
                row.append(
                    B("🔴 حذف", cb=f"acc:del:{a['id']}", style="danger")
                )
            else:
                added_by = str(a.get("added_by") or "")
                if not is_shared and added_by == str(uid):
                    row.append(
                        B(
                            "🔴 حذف",
                            cb=f"acc:del:{a['id']}",
                            style="danger",
                        )
                    )
            rows.append(row)
        rows.append(
            [B("➕ إضافة حساب", cb="nav:add_acc", style="success")]
        )
        rows.extend(nav_rows())
        return with_flash("\n".join(lines)[:3800]), InlineKeyboardMarkup(rows)

    if screen == "add_account":
        text = with_flash("🔐 اختر طريقة إضافة الحساب:")
        rows = [
            [
                B(
                    "🍪 تسجيل بالكوكيز (sessionid)",
                    cb="acc:add_cookie",
                    style="success",
                )
            ],
            [
                B(
                    "🔐 تسجيل بالاسم وكلمة المرور",
                    cb="acc:add_pass",
                    style="primary",
                )
            ],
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
        text = with_flash(
            "🔐 أرسل اسم المستخدم / البريد / الهاتف الآن:"
        )
        return text, InlineKeyboardMarkup(nav_rows())

    if screen == "prompt_pass_pass":
        uname = pending.get("username") or ""
        text = with_flash(
            f"🔐 أرسل كلمة المرور الآن للحساب @{uname}:"
        )
        return text, InlineKeyboardMarkup(nav_rows())

    if screen == "groups":
        rows = []
        lines = (
            ["🚀 اختر مجموعة لبدء الجمع:"]
            if collect_mode
            else ["📋 اختر مجموعة:"]
        )
        if prog_text:
            lines.append(prog_text)
        threads = pod._threads_cache or []
        if not threads:
            lines.append("لم يتم جلب المجموعات بعد.")
            rows.append(
                [B("🔄 جلب المجموعات", cb="grp:fetch", style="success")]
            )
        else:
            thread_cache.clear()
            for t in threads[:30]:
                title = t["title"] or "(بدون اسم)"
                tid = str(t["id"])
                thread_cache[tid] = title
                lines.append(
                    f"• {title} — {len(t['users'])} عضو — id={tid}"
                )
                short = (title[:24] + "…") if len(title) > 24 else title
                cb = (
                    f"grp:start:{tid}"
                    if collect_mode
                    else f"grp:use:{tid}"
                )
                label = (
                    f"🚀 {short}" if collect_mode else f"🎯 {short}"
                )
                rows.append(
                    [
                        B(
                            label,
                            cb=cb,
                            style="success" if collect_mode else "primary",
                        )
                    ]
                )
        rows.append(
            [
                B("🔄 تحديث", cb="grp:refresh", style="primary"),
                B("🔗 إضافة برابط/اسم", cb="grp:link", style="success"),
            ]
        )
        rows.extend(nav_rows())
        return with_flash("\n".join(lines)[:3800]), InlineKeyboardMarkup(rows)

    if screen == "saved":
        targets = pod.list_targets()
        lines = (
            ["🚀 اختر مجموعة لبدء الجمع:"]
            if collect_mode
            else ["🎯 المجموعات المحفوظة:"]
        )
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
            label = (
                f"🚀 {short}" if collect_mode else f"{mark} {short}"
            )
            rows.append(
                [
                    B(
                        label,
                        cb=cb,
                        style="success" if collect_mode else "primary",
                    )
                ]
            )
        rows.append(
            [
                B(
                    "📋 جلب المجموعات",
                    cb="grp:fetch_manual" if collect_mode else "grp:fetch",
                    style="success",
                ),
            ]
        )
        rows.extend(nav_rows())
        return with_flash("\n".join(lines)[:3800]), InlineKeyboardMarkup(rows)

    if screen == "parts":
        txt, kb = pod.build_collect_panel()
        return with_flash(txt), kb

    if screen == "reels":
        txt, kb = pod.build_reels_panel()
        return with_flash(txt), kb

    if screen == "prompt_part":
        text = with_flash(
            "➕ أرسل الآن اسم مستخدم المشارك (مثال: @username):"
        )
        return text, InlineKeyboardMarkup(nav_rows())

    if screen == "prompt_reel":
        text = with_flash(
            "🎬 أرسل الآن رابط الريل أو الكود (shortcode) فقط:"
        )
        return text, InlineKeyboardMarkup(nav_rows())

    if screen == "prompt_link":
        text = with_flash(
            "🔗 أرسل الآن اسم المجموعة أو رابطها:"
        )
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
            rows.append(
                [
                    B(
                        f"✉️ {short}",
                        cb=f"msg:grp:{tid}",
                        style="primary",
                    )
                ]
            )
        rows.append(
            [
                B(
                    "📋 جلب المجموعات",
                    cb="grp:fetch_manual",
                    style="success",
                )
            ]
        )
        rows.extend(nav_rows())
        return with_flash("\n".join(lines)[:3800]), InlineKeyboardMarkup(rows)

    if screen == "manual_msg_input":
        title = pending.get("title") or "?"
        text = with_flash(
            f"✍️ اكتب الآن نص الرسالة التي تريد إرسالها إلى:\n"
            f"📋 {title}\n\n"
            "أرسل النص كرسالة عادية في المحادثة (سيتم حذفها بعد الإرسال)."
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
        return (
            with_flash(admin_user_detail_text(tid)),
            admin_user_detail_kb(tid),
        )

    if screen == "admin_new_lic":
        kb = InlineKeyboardMarkup(
            [
                [
                    B("1 يوم", cb="adm:mk:1", style="primary"),
                    B("3 أيام", cb="adm:mk:3", style="primary"),
                    B("7 أيام", cb="adm:mk:7", style="primary"),
                ],
                [
                    B("15 يوم", cb="adm:mk:15", style="primary"),
                    B("30 يوم", cb="adm:mk:30", style="success"),
                    B("90 يوم", cb="adm:mk:90", style="success"),
                ],
                [
                    B("365 يوم", cb="adm:mk:365", style="success"),
                    B("♾️ دائم", cb="adm:new_perm", style="success"),
                ],
            ]
            + nav_rows("nav:admin", "nav:home", include_stop=False)
        )
        return with_flash("⏳ اختر مدة الصلاحية:"), kb

    if screen == "admin_list_lics":
        lics = get_all_licenses_snapshot()
        free = [l for l in lics.values() if not l.get("used_by")]
        if not free:
            txt = "لا توجد أكواد متاحة حالياً."
        else:
            lines = ["🎟️ الأكواد المتاحة للبيع:\n"]
            for l in free[-40:]:
                dur = (
                    "♾️ دائم"
                    if l.get("permanent")
                    else f"{l.get('days')} يوم"
                )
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
                chat_id=chat_id,
                message_id=mid,
                text=text,
                reply_markup=kb,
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
#  لوحة الإدارة (المالك)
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
    return InlineKeyboardMarkup(
        [
            [
                B("➕ إنشاء كود تفعيل", cb="adm:new_lic", style="success"),
                B("♾️ كود دائم", cb="adm:new_perm", style="success"),
            ],
            [
                B("📋 الأكواد المتاحة", cb="adm:list_lics", style="primary"),
                B("👥 المستخدمون", cb="adm:users", style="primary"),
            ],
            [
                B("📦 5 أكواد (30 يوم)", cb="adm:bulk5", style="primary"),
                B("✏️ كود مخصص", cb="adm:new_custom", style="primary"),
            ],
            [
                B(
                    "🗑️ حذف الأكواد غير المستخدمة",
                    cb="adm:clean_lics",
                    style="danger",
                )
            ],
        ]
        + nav_rows("nav:back", "nav:home", include_stop=False)
    )


def admin_user_actions_kb():
    users = get_all_users_snapshot()
    now = datetime.now(timezone.utc)
    rows = []
    for tid, u in list(users.items())[:25]:
        name = (
            f"@{u['username']}"
            if u.get("username")
            else (u.get("first_name") or tid)
        )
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
        rows.append(
            [
                B(
                    f"{badge} {name} ({tid})",
                    cb=f"adm:userinfo:{tid}",
                    style="primary",
                )
            ]
        )
    rows.append(
        [
            B("🔄 تحديث", cb="adm:users", style="primary"),
        ]
    )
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
    return InlineKeyboardMarkup(
        [
            [
                B(
                    "➕ تمديد 30 يوم",
                    cb=f"adm:ext30:{tid}",
                    style="success",
                ),
                B(
                    "🔴 حذف المستخدم",
                    cb=f"adm:deluser:{tid}",
                    style="danger",
                ),
            ],
            [
                B(
                    "🚫/✅ حظر أو فك الحظر",
                    cb=f"adm:block:{tid}",
                    style="primary",
                )
            ],
        ]
        + nav_rows("adm:users", "nav:home", include_stop=False)
    )


# ═══════════════════════════════════════════════════════════════
#  المهام الخلفية (تعمل بهدوء وتحدّث اللوحة فقط)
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
        set_flash(chat_id, "✅ تم إنهاء الجمع، جاري المتابعة...")
        _nav_stack[chat_id] = ["main", "parts"]
        await render_screen(chat_id, "parts", push=False)
        v_ok, v_msg = await pod.follow_all(chat_id=chat_id)
        set_flash(chat_id, ("✅ " if v_ok else "❌ ") + v_msg)
        await render_screen(chat_id, "main", push=False)
    except Exception as e:
        set_flash(chat_id, f"⚠️ خطأ في التحقق: {e}")
        await render_screen(chat_id, "main", push=False)


async def bg_follow_all(chat_id):
    try:
        ok, msg = await pod.follow_all(chat_id=chat_id)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        await render_screen(chat_id, "main", push=False)
    except Exception as e:
        set_flash(chat_id, f"⚠️ خطأ في المتابعة: {e}")
        await render_screen(chat_id, "main", push=False)


async def bg_check_reels(chat_id):
    try:
        ok, msg = await pod.check_all(chat_id=chat_id)
        if not ok:
            set_flash(chat_id, f"❌ {msg}")
            await render_screen(chat_id, "main", push=False)
            return
        kv_set("last_report", msg)
        set_flash(
            chat_id,
            "✅ اكتمل الفحص! اضغط 📄 آخر تقرير لعرضه، وتم إرسال القائمة لمجموعة إنستغرام.",
        )
        _nav_stack[chat_id] = ["main"]
        await render_screen(chat_id, "main", push=False)
    except Exception as e:
        set_flash(chat_id, f"⚠️ خطأ في الفحص: {e}")
        await render_screen(chat_id, "main", push=False)


# ═══════════════════════════════════════════════════════════════
#  الأوامر
# ═══════════════════════════════════════════════════════════════

async def _delete_user_msg(update):
    try:
        if update.message:
            await update.message.delete()
    except Exception:
        pass


async def cmd_start(update, context):
    u = update.effective_user
    if u is None:
        return
    chat_id = update.effective_chat.id
    record_tg_user(u)
    pending_login.pop(u.id, None)
    _pending.pop(chat_id, None)
    await _delete_user_msg(update)

    if not is_owner(u.id):
        if not await guard_license(update):
            return

    await cleanup_transient(chat_id)
    _nav_stack[chat_id] = ["main"]
    await render_screen(chat_id, "main", push=False)


async def cmd_admin(update, context):
    u = update.effective_user
    chat_id = update.effective_chat.id
    if u is None or not is_owner(u.id):
        return
    await _delete_user_msg(update)
    await cleanup_transient(chat_id)
    _nav_stack[chat_id] = ["main", "admin"]
    await render_screen(chat_id, "admin", push=False)


async def cmd_activate(update, context):
    u = update.effective_user
    if u is None:
        return
    if is_owner(u.id):
        await _delete_user_msg(update)
        return
    if not context.args:
        chat_id = update.effective_chat.id
        pending_license.add(u.id)
        set_flash(chat_id, "🔑 أرسل الآن كود التفعيل في رسالة (ستُحذف تلقائياً):")
        await _delete_user_msg(update)
        await render_screen(chat_id, "main", push=False)
        return
    ok, msg = redeem_license(
        u.id, " ".join(context.args), u.username or "", u.first_name or ""
    )
    await _delete_user_msg(update)
    chat_id = update.effective_chat.id
    set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
    _nav_stack[chat_id] = ["main"]
    await render_screen(chat_id, "main", push=False)


async def cmd_myinfo(update, context):
    u = update.effective_user
    if u is None:
        return
    chat_id = update.effective_chat.id
    await _delete_user_msg(update)
    if is_owner(u.id):
        set_flash(chat_id, "👑 أنت مالك البوت (صلاحية دائمة).")
        await render_screen(chat_id, "main", push=False)
        return
    st = user_license_status(u.id)
    if not st["info"]:
        set_flash(chat_id, "🔐 لا يوجد لديك تفعيل بعد.")
        await render_screen(chat_id, "main", push=False)
        return
    info = st["info"]
    if info.get("permanent"):
        txt = "♾️ صلاحيتك دائمة."
    else:
        txt = f"⌛ صلاحيتك تنتهي في: {info.get('expires_at') or '—'}"
    set_flash(chat_id, f"🧾 معلومات حسابك:\n{txt}")
    await render_screen(chat_id, "main", push=False)


async def cmd_status(update, context):
    if not await guard_license(update):
        return
    await _delete_user_msg(update)
    chat_id = update.effective_chat.id
    await render_screen(chat_id, "status", push=True)


async def cmd_report(update, context):
    if not await guard_license(update):
        return
    await _delete_user_msg(update)
    chat_id = update.effective_chat.id
    await render_screen(chat_id, "report", push=True)


async def cmd_reset(update, context):
    if not await guard_license(update):
        return
    await _delete_user_msg(update)
    chat_id = update.effective_chat.id
    pod.stop_cycle()
    pending_login.clear()
    _pending.pop(chat_id, None)
    await cleanup_transient(chat_id)
    set_flash(chat_id, "🛑 تم إنهاء الدورة وإرجاع الحالة الطبيعية.")
    _nav_stack[chat_id] = ["main"]
    await render_screen(chat_id, "main", push=False)


async def cmd_check(update, context):
    if not await guard_license(update):
        return
    await _delete_user_msg(update)
    chat_id = update.effective_chat.id
    if not pod.ensure_active_loaded():
        set_flash(chat_id, "⚠️ سجّل الدخول أولاً عبر 🔐 إضافة حساب.")
        await render_screen(chat_id, "main", push=False)
        return
    _pending[chat_id] = {"mode": "collect"}
    _nav_stack[chat_id] = ["main", "saved"]
    await render_screen(chat_id, "saved", push=False)


async def cmd_done(update, context):
    if not await guard_license(update):
        return
    await _delete_user_msg(update)
    chat_id = update.effective_chat.id
    asyncio.create_task(bg_finish_verify(chat_id))


async def cmd_tm(update, context):
    if not await guard_license(update):
        return
    await _delete_user_msg(update)
    chat_id = update.effective_chat.id
    asyncio.create_task(bg_follow_all(chat_id))


async def cmd_tm1(update, context):
    if not await guard_license(update):
        return
    await _delete_user_msg(update)
    chat_id = update.effective_chat.id
    asyncio.create_task(bg_check_reels(chat_id))


async def cmd_sessionid(update, context):
    if not await guard_license(update):
        return
    chat_id = update.effective_chat.id
    await _delete_user_msg(update)
    if not context.args:
        _pending[chat_id] = {"stage": "acc_cookie"}
        _nav_stack[chat_id] = ["main", "add_account", "prompt_cookie"]
        await render_screen(chat_id, "prompt_cookie", push=False)
        return
    sid = " ".join(context.args)
    await _do_add_sessionid(update, sid)


async def _do_add_sessionid(update, sid):
    u = update.effective_user
    chat_id = update.effective_chat.id
    uid = u.id if u else 0
    shared = 1 if is_owner(uid) else 0
    ok, msg = await asyncio.wait_for(
        asyncio.to_thread(pod.add_account_sessionid, sid, str(uid), shared),
        timeout=LOGIN_TIMEOUT,
    ) if True else (False, "f")
    if not ok and msg.startswith("APPROVAL_NEEDED"):
        set_flash(chat_id, "🔔 تأكيد مطلوب من الهاتف — وافق في إنستغرام ثم أعد الإضافة.")
    else:
        if ok and shared:
            msg += "\n🌟 هذا الحساب أصبح حساب الفحص المشترك."
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
    _nav_stack[chat_id] = ["main", "accounts"]
    await render_screen(chat_id, "accounts", push=False)


async def _do_add_password(update, username, password):
    u = update.effective_user
    chat_id = update.effective_chat.id
    uid = u.id if u else 0
    shared = 1 if is_owner(uid) else 0
    ok, msg = await asyncio.wait_for(
        asyncio.to_thread(
            pod.add_account_password, username, password, str(uid), shared
        ),
        timeout=LOGIN_TIMEOUT,
    )
    if not ok and msg.startswith("APPROVAL_NEEDED"):
        set_flash(chat_id, "🔔 تأكيد مطلوب من الهاتف — وافق في إنستغرام ثم أعد الإضافة.")
    else:
        if ok and shared:
            msg += "\n🌟 هذا الحساب أصبح حساب الفحص المشترك."
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
    _nav_stack[chat_id] = ["main", "accounts"]
    await render_screen(chat_id, "accounts", push=False)


async def cmd_exportjson(update, context):
    if not await guard_license(update):
        return
    await _delete_user_msg(update)
    data = await asyncio.to_thread(_build_export_data, True)
    buf = io.BytesIO(
        json.dumps(data, ensure_ascii=False, indent=2).encode("utf-8")
    )
    chat_id = update.effective_chat.id
    m = await update.message.reply_document(
        document=buf,
        filename="bot_data.json",
        caption="💾 نسخة JSON كاملة (مع الجلسات).",
    )
    _transient.setdefault(chat_id, []).append(m.message_id)


async def handle_document(update, context):
    if not await guard_license(update):
        return
    chat_id = update.effective_chat.id
    doc = update.message.document
    if not doc or not (doc.file_name or "").lower().endswith(".json"):
        return
    try:
        tg_file = await context.bot.get_file(doc.file_id)
        tmp_path = DATA_JSON_PATH + ".incoming"
        await tg_file.download_to_drive(tmp_path)
        data = _read_json_file(tmp_path)
        if not isinstance(data, dict):
            set_flash(chat_id, "❌ الملف ليس JSON صالحاً.")
        else:
            _atomic_write_json(DATA_JSON_PATH, data)
            if DATA_JSON_BACKUP:
                _atomic_write_json(DATA_JSON_BACKUP, data)
            await asyncio.to_thread(import_state_from_json)
            await asyncio.to_thread(reload_all_caches)
            pod.reload_from_db()
            await asyncio.to_thread(pod._init_accounts)
            pod.load_session_if_exists()
            mark_dirty()
            set_flash(chat_id, "✅ تم استيراد JSON وتحديث كل البيانات.")
        await _delete_user_msg(update)
        await render_screen(chat_id, "main", push=False)
    except Exception as e:
        set_flash(chat_id, f"❌ فشل الاستيراد: {e}")
        await render_screen(chat_id, "main", push=False)


# ═══════════════════════════════════════════════════════════════
#  استقبال النصوص (الإدخال اليدوي) مع حذف رسالة المستخدم فوراً
# ═══════════════════════════════════════════════════════════════

async def handle_text(update, context):
    u = update.effective_user
    if u is None:
        return
    chat_id = update.effective_chat.id
    uid = u.id
    text = (update.message.text or "").strip()

    record_tg_user(u)

    # حذف رسالة المستخدم فوراً للحفاظ على نظافة المحادثة
    await _delete_user_msg(update)

    if not is_owner(uid):
        if not user_license_status(uid)["allowed"]:
            if text.upper().startswith("POD-") or (
                len(text) >= 8 and "-" in text
            ):
                ok, msg = redeem_license(
                    uid, text, u.username or "", u.first_name or ""
                )
                set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
                _nav_stack[chat_id] = ["main"]
                await render_screen(chat_id, "main", push=False)
                return
            await guard_license(update)
            return

    if uid in pending_license:
        pending_license.discard(uid)
        ok, msg = redeem_license(
            uid, text, u.username or "", u.first_name or ""
        )
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        _nav_stack[chat_id] = ["main"]
        await render_screen(chat_id, "main", push=False)
        return

    if uid in pending_admin_action and is_owner(uid):
        action = pending_admin_action.pop(uid)
        if action == "custom_lic":
            parts = text.split()
            code = parts[0]
            days = 30
            if len(parts) > 1 and parts[1].isdigit():
                days = int(parts[1])
            ok, res = create_license(days, False, code)
            set_flash(
                chat_id,
                f"✅ الكود: {res}\n⏳ لمدة {days} يوم" if ok else f"❌ {res}",
            )
            await render_screen(chat_id, "admin", push=False)
            return
        if action == "custom_perm":
            ok, res = create_license(0, True, text)
            set_flash(chat_id, f"✅ الكود الدائم: {res}" if ok else f"❌ {res}")
            await render_screen(chat_id, "admin", push=False)
            return

    p = _pending.get(chat_id)
    if p:
        stage = p.get("stage")

        if stage == "acc_cookie":
            _pending.pop(chat_id, None)
            await _do_add_sessionid(update, text)
            return

        if stage == "acc_pass_user":
            p["username"] = text
            p["stage"] = "acc_pass_pass"
            await render_screen(chat_id, "prompt_pass_pass", push=False)
            return

        if stage == "acc_pass_pass":
            username = p.get("username")
            _pending.pop(chat_id, None)
            await _do_add_password(update, username, text)
            return

        if stage == "manual_part":
            _pending.pop(chat_id, None)
            m = USERNAME_RE.match(text)
            if not m:
                set_flash(chat_id, "❌ اسم المستخدم غير صالح.")
                await render_screen(chat_id, "parts", push=False)
                return
            uname = m.group(1).lstrip("@")
            uid_ig = ""
            if pod.ensure_active_loaded():
                uid_ig, _ = await retry_async(
                    pod.ig.user_id_from_username, uname, label="manual_uid"
                )
            ok, msg = await asyncio.to_thread(
                pod.add_participant_manual, uname, uid_ig or ""
            )
            set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
            await render_screen(chat_id, "parts", push=False)
            return

        if stage == "manual_reel":
            _pending.pop(chat_id, None)
            ok, msg = await asyncio.to_thread(pod.add_reel_manual, text)
            set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
            await render_screen(chat_id, "reels", push=False)
            return

        if stage == "grp_link":
            _pending.pop(chat_id, None)
            ok, msg = await retry_async(pod.set_target, text, label="set_target")
            if msg is None:
                ok, msg = False, "فشل تحديد المجموعة."
            set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
            await render_screen(chat_id, "saved", push=False)
            return

        if stage == "manual_msg_text":
            thread_id = p.get("thread_id")
            title = p.get("title") or thread_id
            _pending.pop(chat_id, None)
            ok, msg = await pod.send_manual_message(thread_id, text)
            set_flash(
                chat_id,
                f"📋 المجموعة: {title}\n" + ("✅ " if ok else "❌ ") + msg,
            )
            _nav_stack[chat_id] = ["main"]
            await render_screen(chat_id, "main", push=False)
            return

    if uid in pending_login:
        stage = pending_login[uid]["stage"]
        if stage == "acc_cookie":
            del pending_login[uid]
            await _do_add_sessionid(update, text)
            return
        if stage == "acc_pass_user":
            pending_login[uid]["username"] = text
            pending_login[uid]["stage"] = "acc_pass_pass"
            set_flash(chat_id, "أرسل كلمة المرور الآن:")
            await render_screen(chat_id, "main", push=False)
            return
        if stage == "acc_pass_pass":
            username = pending_login[uid]["username"]
            del pending_login[uid]
            await _do_add_password(update, username, text)
            return


# ═══════════════════════════════════════════════════════════════
#  معالجة ضغطات الأزرار
# ═══════════════════════════════════════════════════════════════

async def on_callback(update, context):
    query = update.callback_query
    u = update.effective_user
    if u is None:
        return
    await query.answer()

    data = query.data or ""
    uid = u.id
    chat_id = query.message.chat_id

    if data == "lic:enter":
        pending_license.add(uid)
        set_flash(chat_id, "🔑 أرسل الآن كود التفعيل في رسالة (ستُحذف تلقائياً):")
        await render_screen(chat_id, "main", push=False)
        return

    if data == "lic:contact":
        set_flash(chat_id, f"💬 تواصل مع المسؤول: {OWNER_CONTACT}")
        await render_screen(chat_id, "main", push=False)
        return

    if not await guard_license(update):
        return

    record_tg_user(u)

    # ───── إنهاء الدورة (متاح في كل المراحل) ─────
    if data == "act:stop_cycle":
        pod.stop_cycle()
        pending_login.clear()
        _pending.pop(chat_id, None)
        await cleanup_transient(chat_id)
        set_flash(chat_id, "🛑 تم إنهاء الدورة وإرجاع الحالة الطبيعية (الكوكيز والحسابات محفوظة).")
        _nav_stack[chat_id] = ["main"]
        await render_screen(chat_id, "main", push=False)
        return

    # ───── التنقل ─────
    if data == "nav:home":
        await nav_home_action(chat_id)
        return

    if data == "nav:back":
        await nav_back_action(chat_id)
        return

    if data == "nav:accounts":
        await render_screen(chat_id, "accounts")
        return

    if data == "nav:add_acc":
        await render_screen(chat_id, "add_account")
        return

    if data == "nav:groups":
        await render_screen(chat_id, "groups")
        return

    if data == "nav:saved":
        await render_screen(chat_id, "saved")
        return

    if data == "nav:parts":
        await render_screen(chat_id, "parts")
        return

    if data == "nav:reels":
        await render_screen(chat_id, "reels")
        return

    if data == "nav:status":
        await render_screen(chat_id, "status")
        return

    if data == "nav:report":
        await render_screen(chat_id, "report")
        return

    if data == "nav:manual_msg":
        await render_screen(chat_id, "manual_msg_select")
        return

    if data == "nav:admin":
        if not is_owner(uid):
            await query.answer("هذا الزر للمالك فقط.", show_alert=True)
            return
        await render_screen(chat_id, "admin")
        return

    # ───── الحسابات ─────
    if data == "acc:add_cookie":
        _pending[chat_id] = {"stage": "acc_cookie"}
        await render_screen(chat_id, "prompt_cookie")
        return

    if data == "acc:add_pass":
        _pending[chat_id] = {"stage": "acc_pass_user"}
        await render_screen(chat_id, "prompt_pass_user")
        return

    if data.startswith("acc:use:"):
        try:
            aid = int(data.split(":", 2)[2])
        except Exception:
            set_flash(chat_id, "❌ رقم حساب غير صالح.")
            await render_screen(chat_id, "accounts", push=False)
            return
        visible = pod.list_accounts(uid)
        if not any(int(a["id"]) == aid for a in visible):
            set_flash(chat_id, "❌ هذا الحساب غير متاح لك.")
            await render_screen(chat_id, "accounts", push=False)
            return
        ok, msg = await asyncio.to_thread(pod._activate_account, aid)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        await render_screen(chat_id, "accounts", push=False)
        return

    if data.startswith("acc:del:"):
        try:
            aid = int(data.split(":", 2)[2])
        except Exception:
            set_flash(chat_id, "❌ رقم حساب غير صالح.")
            await render_screen(chat_id, "accounts", push=False)
            return
        ok, msg = await asyncio.to_thread(pod.delete_account, aid, uid)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        await render_screen(chat_id, "accounts", push=False)
        return

    # ───── المجموعات ─────
    if data in ("grp:fetch", "grp:refresh"):
        if not pod.ensure_active_loaded():
            set_flash(chat_id, "⚠️ سجّل الدخول أولاً.")
            await render_screen(chat_id, "groups", push=False)
            return
        threads, err = await retry_async(
            pod.get_threads_cached, True, 100, label="threads"
        )
        if err or threads is None:
            set_flash(chat_id, f"❌ تعذر الجلب: {err}")
        else:
            set_flash(chat_id, f"✅ تم جلب {len(threads)} مجموعة.")
        await render_screen(chat_id, "groups", push=False)
        return

    if data == "grp:fetch_manual":
        if not pod.ensure_active_loaded():
            set_flash(chat_id, "⚠️ سجّل الدخول أولاً.")
            await render_screen(chat_id, "manual_msg_select", push=False)
            return
        threads, err = await retry_async(
            pod.get_threads_cached, True, 100, label="threads"
        )
        if err or threads is None:
            set_flash(chat_id, f"❌ تعذر الجلب: {err}")
        else:
            set_flash(chat_id, f"✅ تم جلب {len(threads)} مجموعة.")
        screen_to_render = (
            "groups"
            if (_pending.get(chat_id) or {}).get("mode") == "collect"
            else "manual_msg_select"
        )
        await render_screen(chat_id, screen_to_render, push=False)
        return

    if data == "grp:link":
        _pending[chat_id] = {"stage": "grp_link"}
        await render_screen(chat_id, "prompt_link")
        return

    if data.startswith("grp:use:"):
        tid = data.split(":", 2)[2]
        _pending.pop(chat_id, None)
        title = thread_cache.get(tid)
        if not title:
            t, err = await retry_async(
                pod.ig.get_thread_by_id, tid, label="tgt"
            )
            if not err and t:
                title = t.get("title") or f"thread-{tid}"
        ok, msg = await asyncio.to_thread(pod.set_target_by_id, tid, title)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        await render_screen(chat_id, "saved", push=False)
        return

    # ───── بدء الجمع باختيار مجموعة ─────
    if data == "act:select_group":
        if not pod.ensure_active_loaded():
            set_flash(chat_id, "⚠️ سجّل الدخول أولاً عبر 🔐 إضافة حساب.")
            await render_screen(chat_id, "main", push=False)
            return
        _pending[chat_id] = {"mode": "collect"}
        await render_screen(chat_id, "saved")
        return

    if data.startswith("grp:start:"):
        tid = data.split(":", 2)[2]
        _pending.pop(chat_id, None)
        title = thread_cache.get(tid)
        if not title:
            for t in pod.list_targets():
                if str(t.get("thread_id")) == tid:
                    title = t.get("title")
                    break
        ok, msg = await asyncio.to_thread(pod.set_target_by_id, tid, title)
        if not ok:
            set_flash(chat_id, f"❌ {msg}")
            await render_screen(chat_id, "saved", push=False)
            return
        set_flash(chat_id, f"✅ {msg}\n⏳ جاري بدء الجمع...")
        _nav_stack[chat_id] = ["main", "saved"]
        await render_screen(chat_id, "saved", push=False)
        asyncio.create_task(bg_start_collection(chat_id))
        return

    # ───── المشاركون ─────
    if data == "part:add":
        _pending[chat_id] = {"stage": "manual_part"}
        await render_screen(chat_id, "prompt_part")
        return

    if data.startswith("part:rm:"):
        uname = data.split(":", 2)[2]
        ok, msg = await asyncio.to_thread(pod.remove_participant, uname)
        set_flash(chat_id, msg)
        await render_screen(chat_id, "parts", push=False)
        return

    # ───── الريلز ─────
    if data == "reel:add":
        _pending[chat_id] = {"stage": "manual_reel"}
        await render_screen(chat_id, "prompt_reel")
        return

    if data.startswith("reel:rm:"):
        sc = data.split(":", 2)[2]
        ok, msg = await asyncio.to_thread(pod.remove_reel, sc)
        set_flash(chat_id, msg)
        await render_screen(chat_id, "reels", push=False)
        return

    # ───── الرسالة اليدوية ─────
    if data.startswith("msg:grp:"):
        tid = data.split(":", 2)[2]
        title = thread_cache.get(tid)
        if not title:
            for t in pod.list_targets():
                if str(t.get("thread_id")) == tid:
                    title = t.get("title")
                    break
        _pending[chat_id] = {
            "stage": "manual_msg_text",
            "thread_id": tid,
            "title": title or tid,
        }
        await render_screen(chat_id, "manual_msg_input")
        return

    if data == "msg:cancel":
        _pending.pop(chat_id, None)
        await nav_back_action(chat_id)
        return

    # ───── JSON ─────
    if data == "json:export":
        data_export = await asyncio.to_thread(_build_export_data, True)
        buf = io.BytesIO(
            json.dumps(data_export, ensure_ascii=False, indent=2).encode("utf-8")
        )
        m = await query.message.reply_document(
            document=buf,
            filename="bot_data.json",
            caption="💾 نسخة JSON كاملة (مع الجلسات).",
        )
        _transient.setdefault(chat_id, []).append(m.message_id)
        return

    if data == "json:import":
        set_flash(chat_id, "📥 أرسل الآن ملف bot_data.json كمستند لاستيراده.")
        await render_screen(chat_id, "main", push=False)
        return

    # ───── أوامر الجولة ─────
    if data in ("act:finish_verify", "act:done"):
        set_flash(chat_id, "⏳ جاري إنهاء الجمع وبدء التحقق...")
        await render_screen(chat_id, "parts", push=False)
        asyncio.create_task(bg_finish_verify(chat_id))
        return

    if data == "act:tm":
        set_flash(chat_id, "⏳ جاري المتابعة وطلب الريلز...")
        await render_screen(chat_id, "parts", push=False)
        asyncio.create_task(bg_follow_all(chat_id))
        return

    if data in ("act:check_reels", "act:tm1"):
        set_flash(chat_id, "⚡ جاري بدء فحص الريلز...")
        await render_screen(chat_id, "reels", push=False)
        asyncio.create_task(bg_check_reels(chat_id))
        return

    if data == "act:status":
        await render_screen(chat_id, "status")
        return

    if data == "act:report":
        await render_screen(chat_id, "report")
        return

    if data == "act:reset":
        pod.stop_cycle()
        pending_login.clear()
        _pending.pop(chat_id, None)
        await cleanup_transient(chat_id)
        set_flash(chat_id, "🛑 تمت إعادة تعيين الدورة وإرجاع الحالة الطبيعية.")
        _nav_stack[chat_id] = ["main"]
        await render_screen(chat_id, "main", push=False)
        return

    # ───── لوحة الإدارة ─────
    if data.startswith("adm:"):
        if not is_owner(uid):
            await query.answer("هذا الزر للمالك فقط.", show_alert=True)
            return

        if data == "adm:new_lic":
            await render_screen(chat_id, "admin_new_lic")
            return

        if data == "adm:new_perm":
            ok, res = create_license(0, True)
            set_flash(chat_id, f"✅ كود دائم: {res}" if ok else f"❌ {res}")
            await render_screen(chat_id, "admin", push=False)
            return

        if data == "adm:new_custom":
            pending_admin_action[uid] = "custom_lic"
            set_flash(
                chat_id,
                "✏️ أرسل الكود المخصص ثم مسافة ثم المدة بالأيام.\nمثال: VIP2024 30",
            )
            await render_screen(chat_id, "admin", push=False)
            return

        if data == "adm:bulk5":
            codes = []
            for _ in range(5):
                ok, c = create_license(30, False)
                if ok:
                    codes.append(c)
            set_flash(chat_id, "📦 أكواد (30 يوم):\n\n" + "\n".join(codes))
            await render_screen(chat_id, "admin", push=False)
            return

        if data == "adm:clean_lics":
            n = delete_unused_licenses()
            set_flash(chat_id, f"🗑️ تم حذف {n} كود غير مستخدم.")
            await render_screen(chat_id, "admin", push=False)
            return

        if data.startswith("adm:mk:"):
            try:
                days = int(data.split(":")[2])
            except Exception:
                set_flash(chat_id, "❌ مدة غير صالحة.")
                await render_screen(chat_id, "admin_new_lic", push=False)
                return
            ok, res = create_license(days, False)
            set_flash(
                chat_id,
                f"✅ الكود: {res}\n⏳ لمدة {days} يوم" if ok else f"❌ {res}",
            )
            await render_screen(chat_id, "admin_new_lic", push=False)
            return

        if data == "adm:list_lics":
            await render_screen(chat_id, "admin_list_lics")
            return

        if data == "adm:users":
            await render_screen(chat_id, "admin_users")
            return

        if data.startswith("adm:userinfo:"):
            tid = data.split(":")[2]
            _pending[chat_id] = {"admin_tid": tid}
            await render_screen(chat_id, "admin_user_detail", push=False)
            return

        if data.startswith("adm:ext30:"):
            tid = data.split(":")[2]
            ok, msg = extend_user_days(int(tid), 30)
            set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
            await render_screen(chat_id, "admin_user_detail", push=False)
            return

        if data.startswith("adm:deluser:"):
            tid = data.split(":")[2]
            ok, msg = delete_user_license(int(tid))
            set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
            try:
                await _app.bot.send_message(
                    int(tid),
                    "🚫 تم إلغاء وصولك إلى البوت من قبل المسؤول.",
                )
            except Exception:
                pass
            await render_screen(chat_id, "admin_users", push=False)
            return

        if data.startswith("adm:block:"):
            tid = data.split(":")[2]
            users = get_all_users_snapshot()
            uobj = users.get(str(tid)) or {}
            currently_active = int(uobj.get("active", 1) or 0) == 1
            ok, msg = block_user_license(int(tid), currently_active)
            set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
            await render_screen(chat_id, "admin_user_detail", push=False)
            return


# ═══════════════════════════════════════════════════════════════
#  الأخطاء والتشغيل
# ═══════════════════════════════════════════════════════════════

async def on_error(update: object, context: ContextTypes.DEFAULT_TYPE):
    logger.error("Handler error", exc_info=context.error)


async def _post_init(_application):
    global pod
    try:
        loop = asyncio.get_running_loop()
        loop.set_default_executor(
            concurrent.futures.ThreadPoolExecutor(
                max_workers=32, thread_name_prefix="pod-worker"
            )
        )
    except Exception:
        pass
    try:
        if pod.load_session_if_exists():
            logger.info(f"Session loaded: @{pod.ig.me_username}")
        if pod.state == State.COLLECTING:
            pod._start_poll()
        elif pod.state == State.COLLECTING_REELS:
            pod._start_poll()
        if pod._panels:
            pod.schedule_refresh_panels()
    except Exception as e:
        logger.error(f"post_init warning: {e}")


def main():
    global _app, pod, _pod_ref
    db_init()
    pod = PodManager(notify)
    _pod_ref = pod

    req = HTTPXRequest(
        connection_pool_size=64,
        connect_timeout=15.0,
        read_timeout=30.0,
        write_timeout=30.0,
        pool_timeout=15.0,
    )
    get_updates_req = HTTPXRequest(
        connection_pool_size=8,
        connect_timeout=15.0,
        read_timeout=40.0,
        write_timeout=20.0,
        pool_timeout=15.0,
    )

    _app = (
        ApplicationBuilder()
        .token(TELEGRAM_TOKEN)
        .request(req)
        .get_updates_request(get_updates_req)
        .concurrent_updates(True)
        .post_init(_post_init)
        .build()
    )
    _app.add_error_handler(on_error)
    _app.add_handler(CommandHandler("start", cmd_start))
    _app.add_handler(CommandHandler("help", cmd_start))
    _app.add_handler(CommandHandler("admin", cmd_admin))
    _app.add_handler(CommandHandler("activate", cmd_activate))
    _app.add_handler(CommandHandler("myinfo", cmd_myinfo))
    _app.add_handler(CommandHandler("check", cmd_check))
    _app.add_handler(CommandHandler("done", cmd_done))
    _app.add_handler(CommandHandler("tm", cmd_tm))
    _app.add_handler(CommandHandler("tm1", cmd_tm1))
    _app.add_handler(CommandHandler("report", cmd_report))
    _app.add_handler(CommandHandler("status", cmd_status))
    _app.add_handler(CommandHandler("reset", cmd_reset))
    _app.add_handler(CommandHandler("sessionid", cmd_sessionid))
    _app.add_handler(CommandHandler("exportjson", cmd_exportjson))
    _app.add_handler(CallbackQueryHandler(on_callback))
    _app.add_handler(MessageHandler(filters.Document.ALL, handle_document))
    _app.add_handler(
        MessageHandler(filters.TEXT & ~filters.COMMAND, handle_text)
    )
    print("✅ Bot running (Clean menu + Stop cycle + PostgreSQL + Auto delete)")
    _app.run_polling(drop_pending_updates=True)


if __name__ == "__main__":
    main()