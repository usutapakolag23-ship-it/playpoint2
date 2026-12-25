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
#  أدوات الأزرار والتنقل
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
    int(x) for x in os.getenv("ADMIN_IDS", "111111111").split(",") if x.strip()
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

# ─── حالة المستخدمين والعزل ───
_pods = {}
_pod_ref = None
_nav_stack = {}
_menu_msg_ids = {}
_transient = {}
_pending = {}
_flash = {}
thread_cache = {}

# توافق خلفي
pending_login = {}
pending_license = set()
pending_admin_action = {}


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


def iter_all_pods():
    return list(_pods.values())


def _rows(cur):
    try:
        return [dict(r) for r in cur.fetchall()]
    except Exception:
        return []


# ─── Proxy للتوافق الخلفي ───

class _PodRefProxy:
    def snapshot_parts(self):
        result = []
        for p in iter_all_pods():
            for part in p.snapshot_parts():
                row = dict(part)
                row["owner_chat_id"] = str(p.chat_id)
                result.append(row)
        return result

    def snapshot_reels(self):
        result = []
        for p in iter_all_pods():
            for r in p.snapshot_reels():
                row = dict(r)
                row["owner_chat_id"] = str(p.chat_id)
                result.append(row)
        return result


_pod_ref = _PodRefProxy()


def _build_export_data(include_sessions=False):
    with _STATE_LOCK:
        kv_copy = dict(_KV_CACHE)
        admins = sorted(_ADMINS_CACHE)
        tg_users = dict(_TG_USERS_CACHE)
        licenses_copy = dict(_LICENSES_CACHE)
        users_lic = dict(_USERS_LICENSE_CACHE)
        accounts_copy = [dict(v) for v in _ACCOUNTS_CACHE.values()]
        targets_copy = [dict(v) for v in _TARGETS_CACHE.values()]

    # ─── تجميع participants/reels من كل الـ pods ───
    all_parts = []
    all_reels = []
    for p in iter_all_pods():
        owner = str(p.chat_id)
        try:
            for part in p.snapshot_parts():
                row = dict(part)
                row["owner_chat_id"] = owner
                all_parts.append(row)
            for r in p.snapshot_reels():
                row = dict(r)
                row["owner_chat_id"] = owner
                all_reels.append(row)
        except Exception:
            pass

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

    active_aid = kv_copy.get("active_account_id") or None
    try:
        active_aid = int(active_aid) if active_aid else None
    except Exception:
        active_aid = None

    return {
        "saved_at": datetime.now(timezone.utc).isoformat(),
        "version": 2,
        "admins": admins,
        "telegram_users": tg_users,
        "licenses": list(licenses_copy.values()),
        "users_licenses": users_lic,
        "accounts": accounts_out,
        "active_account_id": active_aid,
        "targets": targets_copy,
        "ig_username": kv_copy.get("ig_username", ""),
        "participants": all_parts,
        "reels": all_reels,
        "kv": kv_copy,
    }


def _do_persist():
    # 1) sync كل pod إلى KV
    for p in iter_all_pods():
        try:
            p._save_mem_to_kv()
        except Exception:
            pass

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

            # ─── حفظ participants/reels من كل الـ pods ───
            conn.execute("DELETE FROM participants")
            conn.execute("DELETE FROM reels")
            for p in iter_all_pods():
                owner = str(p.chat_id)
                try:
                    for part in p.snapshot_parts():
                        try:
                            conn.execute(
                                "INSERT OR REPLACE INTO participants"
                                "(owner_chat_id, ig_username, ig_user_id, joined_at, followed) "
                                "VALUES(?,?,?,?,?)",
                                (
                                    owner,
                                    part.get("ig_username", ""),
                                    str(part.get("ig_user_id") or ""),
                                    part.get("joined_at") or "",
                                    int(part.get("followed") or 0),
                                ),
                            )
                        except Exception:
                            pass
                    for r in p.snapshot_reels():
                        try:
                            conn.execute(
                                "INSERT OR REPLACE INTO reels"
                                "(owner_chat_id, shortcode, url, owner_ig, added_at) "
                                "VALUES(?,?,?,?,?)",
                                (
                                    owner,
                                    r.get("shortcode", ""),
                                    r.get("url") or "",
                                    r.get("owner_ig") or "",
                                    r.get("added_at") or "",
                                ),
                            )
                        except Exception:
                            pass
                except Exception:
                    pass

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
#  KV + الترخيص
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
    return True, f"✅ تم التفعيل! صلاحيتك صالحة لمدة {int(lic.get('days', 0))} يوم."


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
#  قاعدة البيانات والترحيل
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


def _migrate_legacy_tables(conn):
    """يرحل جداول participants/reels القديمة لتشمل owner_chat_id."""
    default_owner = str(ENV_ADMIN_IDS[0]) if ENV_ADMIN_IDS else ""

    # ─── participants ───
    try:
        cols = {r[1] for r in conn.execute("PRAGMA table_info(participants)").fetchall()}
        if cols and "owner_chat_id" not in cols:
            old = [dict(r) for r in conn.execute("SELECT * FROM participants").fetchall()]
            conn.execute("DROP TABLE IF EXISTS participants_old")
            conn.execute("ALTER TABLE participants RENAME TO participants_old")
            conn.execute("""
                CREATE TABLE participants (
                    owner_chat_id TEXT NOT NULL,
                    ig_username TEXT NOT NULL,
                    ig_user_id TEXT,
                    joined_at TEXT,
                    followed INTEGER DEFAULT 0,
                    PRIMARY KEY (owner_chat_id, ig_username)
                )
            """)
            if default_owner and old:
                for row in old:
                    try:
                        conn.execute(
                            "INSERT OR REPLACE INTO participants "
                            "(owner_chat_id, ig_username, ig_user_id, joined_at, followed) "
                            "VALUES(?,?,?,?,?)",
                            (
                                default_owner,
                                row.get("ig_username", ""),
                                str(row.get("ig_user_id") or ""),
                                row.get("joined_at") or "",
                                int(row.get("followed") or 0),
                            ),
                        )
                    except Exception:
                        pass
            conn.execute("DROP TABLE participants_old")
            print(f"[db] migrated participants: {len(old)} rows → owner {default_owner}")
    except Exception as e:
        print(f"[db] migrate participants warning: {e}")

    # ─── reels ───
    try:
        cols = {r[1] for r in conn.execute("PRAGMA table_info(reels)").fetchall()}
        if cols and "owner_chat_id" not in cols:
            old = [dict(r) for r in conn.execute("SELECT * FROM reels").fetchall()]
            conn.execute("DROP TABLE IF EXISTS reels_old")
            conn.execute("ALTER TABLE reels RENAME TO reels_old")
            conn.execute("""
                CREATE TABLE reels (
                    owner_chat_id TEXT NOT NULL,
                    shortcode TEXT NOT NULL,
                    url TEXT NOT NULL,
                    owner_ig TEXT NOT NULL,
                    added_at TEXT,
                    PRIMARY KEY (owner_chat_id, shortcode)
                )
            """)
            if default_owner and old:
                for row in old:
                    try:
                        conn.execute(
                            "INSERT OR REPLACE INTO reels "
                            "(owner_chat_id, shortcode, url, owner_ig, added_at) "
                            "VALUES(?,?,?,?,?)",
                            (
                                default_owner,
                                row.get("shortcode", ""),
                                row.get("url") or "",
                                row.get("owner_ig") or "",
                                row.get("added_at") or "",
                            ),
                        )
                    except Exception:
                        pass
            conn.execute("DROP TABLE reels_old")
            print(f"[db] migrated reels: {len(old)} rows → owner {default_owner}")
    except Exception as e:
        print(f"[db] migrate reels warning: {e}")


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

        # ─── KV dump ───
        kv_dump = data.get("kv")
        if isinstance(kv_dump, dict) and kv_dump:
            for k, v in kv_dump.items():
                c.execute(
                    "INSERT INTO kv(k,v) VALUES(?,?) "
                    "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                    (str(k), str(v)),
                )

        # ─── الترحيل القديم ───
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
                (tid, t.get("title") or "",
                 t.get("added_at") or datetime.now(timezone.utc).isoformat()),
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

        # ─── participants/reels بالـ owner_chat_id ───
        default_owner = str(ENV_ADMIN_IDS[0]) if ENV_ADMIN_IDS else ""
        for p in data.get("participants") or []:
            owner = str(p.get("owner_chat_id") or default_owner)
            if not owner:
                continue
            try:
                c.execute(
                    "INSERT OR REPLACE INTO participants"
                    "(owner_chat_id, ig_username, ig_user_id, joined_at, followed) "
                    "VALUES(?,?,?,?,?)",
                    (
                        owner,
                        p.get("ig_username", ""),
                        str(p.get("ig_user_id") or ""),
                        p.get("joined_at") or "",
                        int(p.get("followed") or 0),
                    ),
                )
            except Exception:
                pass
        for r in data.get("reels") or []:
            owner = str(r.get("owner_chat_id") or default_owner)
            if not owner:
                continue
            try:
                c.execute(
                    "INSERT OR REPLACE INTO reels"
                    "(owner_chat_id, shortcode, url, owner_ig, added_at) "
                    "VALUES(?,?,?,?,?)",
                    (
                        owner,
                        r.get("shortcode", ""),
                        r.get("url") or "",
                        r.get("owner_ig") or "",
                        r.get("added_at") or "",
                    ),
                )
            except Exception:
                pass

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
                [dict(r) for r in conn.execute("SELECT * FROM licenses").fetchall()]
            )
            _USERS_LICENSE_CACHE = _user_lic_from_rows(
                [dict(r) for r in conn.execute("SELECT * FROM users_license").fetchall()]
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
                owner_chat_id TEXT NOT NULL,
                ig_username TEXT NOT NULL,
                ig_user_id TEXT,
                joined_at TEXT,
                followed INTEGER DEFAULT 0,
                PRIMARY KEY (owner_chat_id, ig_username)
            );
            CREATE TABLE IF NOT EXISTS reels (
                owner_chat_id TEXT NOT NULL,
                shortcode TEXT NOT NULL,
                url TEXT NOT NULL,
                owner_ig TEXT NOT NULL,
                added_at TEXT,
                PRIMARY KEY (owner_chat_id, shortcode)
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
        """)
        # ─── الترحيل ───
        _migrate_legacy_tables(conn)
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
#  أدوات نصية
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
AT_TOKEN_RE = re.compile(r"@([A-Za-z0-9._]{1,30})")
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
    "clip", "media_share", "xma_share", "reel_share", "felix_share",
    "story_share", "raven_media", "direct_media_share", "media",
    "forwarded", "forward", "share",
}


def parse_username_list(text):
    """يستخرج كل أسماء المستخدمين من نص."""
    text = (text or "").strip()
    if not text:
        return []
    out, seen = [], set()
    ats = AT_TOKEN_RE.findall(text)
    if ats:
        for u in ats:
            lu = u.lower()
            if lu not in seen:
                seen.add(lu)
                out.append(u)
        return out
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        line = re.sub(r"^\s*\d+\s*[\.\)\-\:]\s*", "", line)
        line = re.sub(r"^\s*[\-\*\•·]\s*", "", line)
        line = line.strip()
        m = USERNAME_RE.match(line)
        if m:
            u = m.group(1)
            lu = u.lower()
            if lu not in seen:
                seen.add(lu)
                out.append(u)
    return out


def chunk_lines(lines, max_lines=30, max_chars=3800):
    chunks, cur, cur_len = [], [], 0
    for line in lines:
        add = len(line) + (1 if cur else 0)
        if len(cur) >= max_lines or cur_len + add > max_chars:
            if cur:
                chunks.append("\n".join(cur))
            cur, cur_len = [line], len(line)
        else:
            cur.append(line)
            cur_len += add
    if cur:
        chunks.append("\n".join(cur))
    return chunks


def get_reply_to_id(m):
    """محاولة استخراج ID الرسالة المُردود عليها."""
    for attr in ("replied_to_message", "reply_to", "replied_to", "reply_to_message"):
        v = getattr(m, attr, None)
        if v:
            if hasattr(v, "id"):
                return str(v.id)
            if isinstance(v, dict):
                rid = v.get("id") or v.get("item_id") or v.get("message_id")
                if rid:
                    return str(rid)
            if isinstance(v, (str, int)):
                return str(v)
    d = _to_dict(m)
    if isinstance(d, dict):
        for k in ("replied_to_message", "reply_to", "replied_to", "reply_to_message"):
            v = d.get(k)
            if isinstance(v, dict):
                rid = v.get("id") or v.get("item_id") or v.get("message_id")
                if rid:
                    return str(rid)
            elif v:
                return str(v)
    return None


def get_pod(chat_id):
    chat_id = int(chat_id)
    if chat_id not in _pods:
        _pods[chat_id] = PodManager(notify, chat_id=chat_id)
    return _pods[chat_id]


# ═══════════════════════════════════════════════════════════════
#  استخراج الريلز من الرسائل
# ═══════════════════════════════════════════════════════════════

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
                "original_width", "carousel_media", "clip", "media_share",
                "xma_share", "reel_share",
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
    for attr in ("clip", "media_share", "xma_share", "reel_share", "felix_share", "story_share"):
        obj = getattr(m, attr, None)
        if obj is not None:
            _deep_extract_reels(obj, codes, pks, context_media=True)
    return list(dict.fromkeys(codes)), list(dict.fromkeys(pks)), texts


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
        self._last_sent_id = None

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
        if "badpassword" in low or "password" in low:
            return "كلمة المرور مرفوضة. جرب sessionid أو IG_PROXY."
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
                    return False, "APPROVAL_NEEDED: إنستغرام يطلب تأكيد من الهاتف."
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
                    "users": [u.username for u in (t.users or []) if hasattr(u, "username")],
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
                resp = self.client.direct_send(text, thread_ids=[thread_id])
                mid = None
                if resp is not None:
                    if hasattr(resp, "id"):
                        mid = resp.id
                    elif isinstance(resp, dict):
                        mid = resp.get("message_id") or resp.get("id")
                    elif hasattr(resp, "message_id"):
                        mid = resp.message_id
                self._last_sent_id = str(mid) if mid else None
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
#  الحالات
# ═══════════════════════════════════════════════════════════════

class State:
    IDLE = "idle"
    LOGGED_IN = "logged_in"
    TARGET_SET = "target_set"
    COLLECTING = "collecting"
    COLLECTED_CONFIRM = "collected_confirm"
    COLLECTED = "collected"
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
#  PodManager — معزول لكل مستخدم
# ═══════════════════════════════════════════════════════════════

class PodManager:
    def __init__(self, notify, chat_id):
        self.notify = notify
        self.chat_id = int(chat_id)

        self.state = self._get("state", State.IDLE)
        self.target_thread_id = self._get("target_thread_id")
        self.target_thread_title = self._get("target_thread_title")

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
        self.prompt_msg_ids = set()
        self._load_mem_from_kv()

        self._panels = {}
        try:
            raw_panels = json.loads(self._get("panels", "{}") or "{}")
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

    # ─── KV معزول ───
    def _k(self, key):
        return f"u{self.chat_id}:{key}"

    def _get(self, key, default=None):
        return kv_get(self._k(key), default)

    def _set(self, key, val):
        return kv_set(self._k(key), val)

    def _load_mem_from_kv(self):
        raw_parts = self._get("parts_json", "[]")
        raw_reels = self._get("reels_json", "[]")
        try:
            parts = json.loads(raw_parts or "[]")
        except Exception:
            parts = []
        try:
            reels = json.loads(raw_reels or "[]")
        except Exception:
            reels = []

        # ─── fallback لجدول DB إذا KV فارغ ───
        if not parts and not reels:
            try:
                conn = sqlite3.connect(DB_PATH, timeout=5.0)
                conn.row_factory = sqlite3.Row
                owner = str(self.chat_id)
                parts = [dict(r) for r in conn.execute(
                    "SELECT * FROM participants WHERE owner_chat_id=?", (owner,)
                ).fetchall()]
                reels = [dict(r) for r in conn.execute(
                    "SELECT * FROM reels WHERE owner_chat_id=?", (owner,)
                ).fetchall()]
                conn.close()
            except Exception:
                pass

        with self._mem_lock:
            self._parts.clear()
            self._reels.clear()
            for p in parts:
                if p.get("ig_username"):
                    self._parts[p["ig_username"].lower()] = p
                    if p.get("ig_user_id"):
                        self._uid_cache[str(p["ig_user_id"])] = p["ig_username"]
            for r in reels:
                if r.get("shortcode"):
                    self._reels[r["shortcode"]] = r

    def _save_mem_to_kv(self):
        with self._mem_lock:
            parts = [dict(v) for v in self._parts.values()]
            reels = [dict(v) for v in self._reels.values()]
        with _STATE_LOCK:
            _KV_CACHE[self._k("parts_json")] = json.dumps(parts, ensure_ascii=False)
            _KV_CACHE[self._k("reels_json")] = json.dumps(reels, ensure_ascii=False)
        mark_dirty()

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
            return f"⏳ {self._prog_title}\n{make_progress_bar(self._prog_cur, self._prog_total)}"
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
                and pct - self._prog_last_pct < 5 and now - self._prog_last_ts < 1.0):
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
        return os.path.join(SESSION_DIR, f"acc_{ts}_{secrets.token_hex(3)}.json")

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
            return False, "اسم المستخدم غير صالح."
        uname = m.group(1).lstrip("@")
        key = uname.lower()
        with self._mem_lock:
            if key in self._parts:
                if user_id and not self._parts[key].get("ig_user_id"):
                    self._parts[key]["ig_user_id"] = str(user_id)
                return True, f"ℹ️ @{uname} موجود مسبقاً."
            self._parts[key] = {
                "ig_username": uname,
                "ig_user_id": str(user_id or ""),
                "joined_at": datetime.now(timezone.utc).isoformat(),
                "followed": 0,
            }
            if user_id:
                self._uid_cache[str(user_id)] = uname
        self._save_mem_to_kv()
        return True, f"✅ تم إضافة @{uname}"

    def remove_participant(self, uname):
        key = uname.lstrip("@").lower()
        with self._mem_lock:
            if key not in self._parts:
                return False, f"❌ @{uname} غير موجود."
            del self._parts[key]
        self._save_mem_to_kv()
        return True, f"🗑️ تم حذف @{uname}"

    def remove_reel(self, sc):
        with self._mem_lock:
            if sc not in self._reels:
                return False, f"❌ الريل {sc} غير موجود."
            del self._reels[sc]
        self._save_mem_to_kv()
        return True, f"🗑️ تم حذف الريل {sc}"

    def add_reel_manual(self, raw_text, owner_username=None):
        text = raw_text.strip()
        m = REEL_URL_RE.search(text) or RELATIVE_REEL_RE.search(text)
        if m:
            sc = m.group(1)
        elif SHORTCODE_RE.match(text):
            sc = text
        else:
            return False, "❌ رابط أو كود ريل غير صالح."
        url = f"https://www.instagram.com/reel/{sc}/"
        owner = owner_username or "manual"
        if not owner_username and self.ensure_active_loaded():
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
                "shortcode": sc, "url": url, "owner_ig": owner,
                "added_at": datetime.now(timezone.utc).isoformat(),
            }
        self._save_mem_to_kv()
        return True, f"✅ تم إضافة الريل @{owner} ({sc})"

    # ─── اللوحات ───
    def build_collect_panel(self):
        parts = self.snapshot_parts()
        collecting = self.state == State.COLLECTING
        awaiting = self.state == State.COLLECTED_CONFIRM
        prog = self.get_progress_text()
        lines = [
            "📢 لوحة جمع المشاركين",
            "• الحالة: " + (
                "🟢 جاري الجمع" if collecting
                else ("🟡 بانتظار تأكيد القائمة" if awaiting else "⚪ منتهي/جاهز للتحقق")
            ),
            f"• عدد المشاركين: {len(parts)}",
        ]
        if prog:
            lines.append("")
            lines.append(prog)
        lines.append("")
        lines.append("👥 المشاركون (اضغط على الاسم لحذفه):" if parts else "لا يوجد مشاركون بعد.")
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
        rows.append([
            B("➕ إضافة مشارك", cb="part:add", style="success"),
            B("📥 لصق قائمة", cb="part:batch", style="success"),
        ])
        if awaiting:
            rows.append([B("✅ تأكيد وإرسال القائمة", cb="act:confirm_names", style="success")])
        elif collecting:
            rows.append([B("🛑 إنهاء الجمع", cb="act:finish_verify", style="danger")])
        else:
            rows.append([B("🔵 بدء التحقق", cb="act:tm", style="primary")])
        rows.append([
            B("🎬 الريلز", cb="nav:reels", style="primary"),
            B("📊 الحالة", cb="nav:status", style="primary"),
        ])
        rows.append([B("🛑 إنهاء الدورة", cb="act:stop_cycle", style="danger")])
        rows.extend(nav_rows())
        return "\n".join(lines)[:3800], InlineKeyboardMarkup(rows)

    def build_reels_panel(self):
        reels = self.snapshot_reels()
        counts = self.get_counts()
        collecting = self.state == State.COLLECTING_REELS
        lc = self.state == State.LAST_CHANCE
        prog = self.get_progress_text()
        lines = [
            "📸 لوحة الريلز",
            "• الحالة: " + (
                "🟢 جاري استقبال الريلز" if collecting
                else ("⚠️ فرصة أخيرة نشطة" if lc else "⚪ جاهز للفحص")
            ),
            f"• المشاركون: {counts['participants']} | الريلز: {len(reels)}",
        ]
        if prog:
            lines.append("")
            lines.append(prog)
        lines.append("")
        lines.append("🎬 الريلز المستلمة (اضغط على الريل لحذفه):" if reels else "لا توجد ريلز بعد.")
        rows = []
        for idx, r in enumerate(reels[:60], 1):
            owner = r.get("owner_ig") or "?"
            sc = r.get("shortcode") or "?"
            lines.append(f"{idx}. @{owner} — {sc}")
        for idx, r in enumerate(reels[:40], 1):
            owner = r.get("owner_ig") or "?"
            sc = r.get("shortcode") or "?"
            short_sc = (sc[:18] + "…") if len(sc) > 18 else sc
            rows.append([B(f"🎬 {idx}. @{owner} ({short_sc})", cb=f"reel:rm:{sc}", style="danger")])
        if len(reels) > 40:
            lines.append(f"… و{len(reels) - 40} ريل آخر.")
        rows.append([
            B("➕ إضافة ريل يدوياً", cb="reel:add", style="success"),
            B("⚡ 🎯 بدء الفحص", cb="act:check_reels", style="success"),
        ])
        if lc:
            rows.append([B("🔁 إعادة فحص الفرصة الأخيرة", cb="act:recheck_lc", style="primary")])
        rows.append([
            B("👥 المشاركون", cb="nav:parts", style="primary"),
            B("📊 الحالة", cb="nav:status", style="primary"),
        ])
        rows.append([B("🛑 إنهاء الدورة", cb="act:stop_cycle", style="danger")])
        rows.extend(nav_rows())
        return "\n".join(lines)[:3800], InlineKeyboardMarkup(rows)

    def _current_panel(self):
        if self.state in (State.COLLECTING_REELS, State.CHECKING, State.REPORTED, State.LAST_CHANCE):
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
                if current in ("parts", "reels", "confirm_names"):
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
                        "thread_id": tid, "title": t.get("title") or "",
                        "added_at": old.get("added_at") or datetime.now(timezone.utc).isoformat(),
                    }
            mark_dirty()
        return threads, err

    def save_target(self, thread_id, title):
        tid = str(thread_id)
        with _STATE_LOCK:
            old = _TARGETS_CACHE.get(tid) or {}
            _TARGETS_CACHE[tid] = {
                "thread_id": tid, "title": title or "",
                "added_at": old.get("added_at") or datetime.now(timezone.utc).isoformat(),
            }
        self.target_thread_id = tid
        self.target_thread_title = title or f"thread-{tid}"
        self._set("target_thread_id", self.target_thread_id)
        self._set("target_thread_title", self.target_thread_title)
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
            match = next((t for t in threads if t["title"].lower() == arg.lower()), None)
            if not match:
                match = next((t for t in threads if arg.lower() in t["title"].lower()), None)
            if not match:
                return False, f"لم أجد '{arg}'."
            thread_id, title = match["id"], match["title"]
        self.save_target(thread_id, title)
        return True, f"✅ تم تحديد المجموعة: {title}"

    def _push_history(self, prev_state):
        raw = self._get("state_history", "[]")
        try:
            hist = json.loads(raw)
        except Exception:
            hist = []
        hist.append(prev_state)
        hist = hist[-20:]
        self._set("state_history", json.dumps(hist))

    def set_state(self, s, record=True):
        if record and s != self.state:
            self._push_history(self.state)
        if s != self.state:
            self.state = s
            self._set("state", s)

    async def go_back(self):
        raw = self._get("state_history", "[]")
        try:
            hist = json.loads(raw)
        except Exception:
            hist = []
        if not hist:
            return False, "لا يوجد خطوة سابقة."
        prev = hist.pop()
        self._set("state_history", json.dumps(hist))
        self.state = prev
        self._set("state", prev)
        if prev == State.COLLECTING:
            self._start_poll()
        elif prev not in (State.COLLECTING, State.COLLECTING_REELS):
            self._stop_poll()
        self.schedule_refresh_panels()
        return True, "⬅️ تم الرجوع."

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
        self._save_mem_to_kv()
        self._set("state_history", "[]")
        self._seen_ids.clear()
        self.prompt_msg_ids.clear()
        with _STATE_LOCK:
            prefix = f"u{self.chat_id}:"
            for k in list(_KV_CACHE.keys()):
                if k.startswith(prefix) and (
                    ":seen_" in k or ":activity_" in k
                ):
                    _KV_CACHE.pop(k, None)
        self._prog_title = ""
        self._prog_cur = 0
        self._prog_total = 0
        if self.ensure_active_loaded():
            self.set_state(State.LOGGED_IN, record=False)
        else:
            self.set_state(State.IDLE, record=False)
        mark_dirty()
        return True, "🛑 تم إنهاء الدورة (الحسابات محفوظة)."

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
        raw = self._get(f"seen_{self.target_thread_id}", "[]")
        try:
            self._seen_ids = set(json.loads(raw))
        except Exception:
            self._seen_ids = set()

    def _save_seen(self):
        lst = list(self._seen_ids)[-3000:]
        self._seen_ids = set(lst)
        self._set(f"seen_{self.target_thread_id}", json.dumps(lst))

    async def send_manual_message(self, thread_id, text):
        if not self.ensure_active_loaded():
            return False, "⚠️ لم تسجل الدخول."
        if not thread_id:
            return False, "لم يتم تحديد مجموعة."
        ok, err = await retry_async(
            self.ig.send_to_thread, str(thread_id), text, label="manual_send"
        )
        if ok:
            return True, "✅ تم الإرسال."
        return False, f"❌ فشل: {err}"

    # ─── بدء الجمع ───
    async def start_collection(self, chat_id=None):
        if not self.ensure_active_loaded():
            return False, "لم تسجّل الدخول."
        if not self.target_thread_id:
            return False, "لم تحدد مجموعة."
        if self.state == State.COLLECTING:
            return False, "⚠️ الجمع نشط بالفعل."

        self._cycle_cancel.clear()
        self.prompt_msg_ids.clear()
        prev_state = self.state
        with self._mem_lock:
            self._parts.clear()
            self._reels.clear()
        self._save_mem_to_kv()
        self.set_state(State.COLLECTING)

        prompt = (
            "📢 Pod — الجولة الأولى\n\n"
            "✍️ اكتب اسم المستخدم الخاص بك مع علامة @ فقط في رسالة منفصلة:\n"
            "مثال: @username\n"
            "⚠️ يُمنع كتابة أي كلمة أو نص آخر.\n"
            "⏳ الجمع مستمر حتى يُغلق المشرف الجولة."
        )
        ok, err = await retry_async(
            self.ig.send_to_thread, self.target_thread_id, prompt, label="send_prompt"
        )
        if not ok:
            self.set_state(prev_state, record=False)
            return False, f"فشل إرسال الرسالة: {err}"
        if getattr(self.ig, "_last_sent_id", None):
            self.prompt_msg_ids.add(str(self.ig._last_sent_id))

        msgs, err = await retry_async(
            self.ig.get_thread_messages, self.target_thread_id,
            POLL_FETCH_AMOUNT, label="fetch_initial",
        )
        if not err and msgs:
            self._seen_ids = set()
            for m in msgs:
                mid = str(getattr(m, "id", None) or "")
                if mid:
                    self._seen_ids.add(mid)
            self._save_seen()

        self._set(f"activity_{self.target_thread_id}", int(time.time()))
        self._start_poll()
        self.schedule_refresh_panels(seed_chat_id=chat_id)
        return True, "✅ بدأ الجمع."

    async def end_collection(self):
        if self.state != State.COLLECTING:
            return False, "لا يوجد جمع نشط."
        self._stop_poll()
        self.set_state(State.COLLECTED_CONFIRM)
        self.schedule_refresh_panels()
        return True, "📋 راجع القائمة ثم اضغط تأكيد."

    async def confirm_and_send_names(self, chat_id=None):
        if self.state != State.COLLECTED_CONFIRM:
            return False, "لا يوجد تأكيد معلّق."
        parts = self.snapshot_parts()
        if not parts:
            self.set_state(State.COLLECTED)
            return False, "لا يوجد مشاركون."

        lines = [
            f"{i}. @{p['ig_username'].lstrip('@')}"
            for i, p in enumerate(parts, 1)
        ]
        chunks = chunk_lines(lines, max_lines=30)
        for idx, ch in enumerate(chunks, 1):
            header = (
                f"📋 قائمة أسماء المشاركين ({idx}/{len(chunks)})\n\n"
                if len(chunks) > 1
                else "📋 قائمة أسماء المشاركين\n\n"
            )
            await retry_async(
                self.ig.send_to_thread, self.target_thread_id,
                header + ch, label=f"send_names_{idx}",
            )
            await asyncio.sleep(0.4)
        self.set_state(State.COLLECTED)
        self.schedule_refresh_panels(seed_chat_id=chat_id)
        return True, f"✅ أُرسلت القائمة ({len(chunks)} رسالة)."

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
                self._save_mem_to_kv()
            await self.update_progress(f"👥 متابعة @{p['ig_username']}", i, total)

        if self._cycle_cancel.is_set():
            return False, "🛑 تم إلغاء المتابعة."

        self._save_mem_to_kv()
        await self.finish_progress()
        await self._send_reel_request()
        await asyncio.sleep(0.2)
        self.set_state(State.COLLECTING_REELS)
        self._start_poll()
        self.schedule_refresh_panels(seed_chat_id=chat_id)
        return True, f"✅ نجح: {ok_n} | ❌ فشل: {fail_n}\nأرسلوا الريلز."

    async def _send_reel_request(self):
        msg = (
            "🔔 تمت متابعتكم جميعًا.\n"
            "الرجاء قبول طلب المتابعة من هذا الحساب.\n\n"
            "📸 الآن أرسلوا رابط ريل واحد فقط لكل مشارك.\n"
            "⚠️ يجب الرد (Reply) على هذه الرسالة برابط الريل الخاص بكم."
        )
        await retry_async(
            self.ig.send_to_thread, self.target_thread_id, msg, label="send_reel_request"
        )
        if getattr(self.ig, "_last_sent_id", None):
            self.prompt_msg_ids.add(str(self.ig._last_sent_id))

    # ─── الفحص ───
    async def check_all(self, chat_id=None):
        if not self.ensure_active_loaded():
            return False, "لم تسجّل الدخول."
        if self.state not in (
            State.COLLECTING_REELS, State.FOLLOWED, State.COLLECTED,
            State.REPORTED, State.LAST_CHANCE,
        ):
            return False, f"الحالة لا تسمح: {self.state}"

        self._cycle_cancel.clear()
        self._stop_poll()
        self.set_state(State.CHECKING)

        parts = self.snapshot_parts()
        reels = self.snapshot_reels()
        if not reels:
            self.set_state(State.REPORTED)
            return False, "لا توجد ريلز."
        if not parts:
            self.set_state(State.REPORTED)
            return False, "لا يوجد مشاركون."

        total_reels = len(reels)
        await self.start_progress(chat_id, "⚡ بدء الفحص...")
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
                        results[idx] = (owner, sc, set(), False, f"خطأ تحميل: {err}")
                        done_count += 1
                        await self.update_progress(
                            f"⚡ فحص @{owner} ({sc})", done_count, total_reels
                        )
                    return
                like_ok, _ = await retry_async(self.ig.like_media, pk, label=f"like_{sc}")
                comments, cerr = await retry_async(
                    self.ig.get_comments, pk, label=f"comments_{sc}"
                )
                if cerr or comments is None:
                    async with lock:
                        results[idx] = (owner, sc, set(), bool(like_ok), f"خطأ تعليقات: {cerr}")
                        done_count += 1
                        await self.update_progress(
                            f"⚡ فحص @{owner} ({sc})", done_count, total_reels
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
                        f"⚡ فحص @{owner} ({sc})", done_count, total_reels
                    )

        await asyncio.gather(*[worker(i, r) for i, r in enumerate(reels)])

        if self._cycle_cancel.is_set():
            return False, "🛑 تم إلغاء الفحص."

        # ─── بناء التقرير ───
        per_participant = {p["ig_username"]: {"total": 0, "passed": 0} for p in parts}
        likes_ok = 0
        checked_reels = 0
        for item in results:
            if item and not item[4]:
                checked_reels += 1
            if item and item[3]:
                likes_ok += 1

        tg_lines = [
            "📊 تقرير فحص الـ Pod",
            f"👥 المشاركون: {len(parts)} | 🎬 الريلز: {total_reels}",
            f"👍 الإعجاب: {likes_ok}/{total_reels} | ✅ مفحوصة: {checked_reels}/{total_reels}",
            "",
        ]
        for item in results:
            if not item:
                continue
            owner, sc, commenters, _like, err = item
            url = f"https://www.instagram.com/reel/{sc}/"
            if err:
                tg_lines.append(f"⚠️ @{owner} — {url}")
                tg_lines.append(f"   خطأ: {err}")
                tg_lines.append("")
                continue
            tg_lines.append(f"🎬 @{owner} — {url}")
            for p in parts:
                u = p["ig_username"]
                per_participant[u]["total"] += 1
                if u.lower() in commenters:
                    tg_lines.append(f"  ✅ @{u}")
                    per_participant[u]["passed"] += 1
                else:
                    tg_lines.append(f"  ❌ @{u}")
            tg_lines.append("")

        tg_lines.append("━" * 25)
        tg_lines.append("📋 ملخص لكل مشارك")
        failed_users = []
        for u, st in per_participant.items():
            if st["total"] == 0:
                continue
            if st["passed"] == st["total"]:
                tg_lines.append(f"✅ @{u} — {st['passed']}/{st['total']} ريل")
            else:
                missed = st["total"] - st["passed"]
                tg_lines.append(f"❌ @{u} — {st['passed']}/{st['total']} (ناقص {missed})")
                failed_users.append((u, missed))

        # ─── إرسال التقرير إلى تلغرام (مُجزّأ) ───
        if self.chat_id:
            for ch in chunk_lines(tg_lines, max_lines=60, max_chars=3800):
                try:
                    await _app.bot.send_message(chat_id=self.chat_id, text=ch[:4000])
                except Exception:
                    pass
                await asyncio.sleep(0.2)

        # ─── قائمة مُجزّأة إلى إنستغرام ───
        if self.target_thread_id and per_participant:
            summary_rows = []
            for u, st in per_participant.items():
                if st["total"] == 0:
                    continue
                if st["passed"] == st["total"]:
                    summary_rows.append((0, 0, u.lower(), f"@{u} ✅"))
                else:
                    missed = st["total"] - st["passed"]
                    summary_rows.append((1, missed, u.lower(), f"@{u} ❌-{missed}"))
            if summary_rows:
                summary_rows.sort(key=lambda x: (x[0], x[1], x[2]))
                body_lines = [r[3] for r in summary_rows]
                header = (
                    "📋 قائمة المطبقين لشروط التعليقات\n"
                    f"🎬 الريلز المُرسلة: {total_reels}"
                )
                if checked_reels != total_reels:
                    header += f"\n✅ الريلز المفحوصة: {checked_reels}"
                chunks = chunk_lines(body_lines, max_lines=30)
                for idx, ch in enumerate(chunks, 1):
                    pref = (
                        f"{header} ({idx}/{len(chunks)})\n\n"
                        if len(chunks) > 1 else header + "\n\n"
                    )
                    await retry_async(
                        self.ig.send_to_thread, self.target_thread_id,
                        pref + ch, label=f"send_summary_{idx}",
                    )
                    await asyncio.sleep(0.4)

        # ─── فرصة أخيرة ───
        if failed_users:
            lc_lines = ["⚠️ الفرصة الأخيرة\n"]
            for u, _missed in failed_users:
                missed_reels = []
                for item in results:
                    if not item:
                        continue
                    owner, sc, commenters, _like, err = item
                    if err:
                        continue
                    if u.lower() not in commenters:
                        missed_reels.append(f"https://www.instagram.com/reel/{sc}/")
                if missed_reels:
                    lc_lines.append(f"👤 @{u} — الريلز التي لم تعلق عليها:")
                    for url in missed_reels:
                        lc_lines.append(f"  • {url}")
                    lc_lines.append("")
            lc_lines.append("يرجى التعليق على الريلز أعلاه خلال هذه الفرصة الأخيرة.")
            for ch in chunk_lines(lc_lines, max_lines=30, max_chars=3800):
                await retry_async(
                    self.ig.send_to_thread, self.target_thread_id,
                    ch, label="send_last_chance",
                )
                await asyncio.sleep(0.4)
            self.set_state(State.LAST_CHANCE)
            if self.chat_id:
                try:
                    await _app.bot.send_message(
                        chat_id=self.chat_id,
                        text=(
                            f"⚠️ أُرسلت الفرصة الأخيرة إلى {len(failed_users)} مستخدم.\n"
                            "استخدم زر [إعادة فحص الفرصة الأخيرة] بعد أن يعلقوا،\n"
                            "أو [إنهاء الدورة] لتثبيت النتيجة."
                        ),
                    )
                except Exception:
                    pass
        else:
            self.set_state(State.REPORTED)

        full_report = "\n".join(tg_lines)
        self._set("last_report", full_report)

        await self.finish_progress()
        self.schedule_refresh_panels()
        return True, "✅ تم الفحص وإرسال التقرير."

    async def recheck_last_chance(self, chat_id=None):
        if self.state != State.LAST_CHANCE:
            return False, "لا توجد فرصة أخيرة نشطة."
        return await self.check_all(chat_id=chat_id)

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
                    self._set(f"activity_{self.target_thread_id}", int(time.time()))
                    self._save_mem_to_kv()
                    self.schedule_refresh_panels()
                if (COLLECTION_INACTIVITY_MINUTES > 0
                        and self.state == State.COLLECTING):
                    last_act = int(self._get(f"activity_{self.target_thread_id}", "0") or 0)
                    if last_act and time.time() - last_act >= COLLECTION_INACTIVITY_MINUTES * 60:
                        await self.end_collection()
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
        reply_to = get_reply_to_id(m)
        replied_to_bot = bool(reply_to and reply_to in self.prompt_msg_ids)

        # ═══ إضافة المشاركين ═══
        if self.state in (
            State.COLLECTING, State.COLLECTED_CONFIRM, State.COLLECTED,
            State.FOLLOWING, State.FOLLOWED, State.COLLECTING_REELS,
        ):
            joined = False
            for raw in texts:
                text = (raw or "").strip()
                if not text:
                    continue
                if replied_to_bot:
                    ok, _ = self.add_participant_manual(username, user_id)
                    if ok:
                        joined = True
                    continue
                ats = AT_TOKEN_RE.findall(text)
                if ats:
                    for u in ats:
                        uid_for = user_id if u.lower() == username.lower() else ""
                        ok, _ = self.add_participant_manual(u, uid_for)
                        if ok:
                            joined = True
                    continue
                mm = USERNAME_RE.match(text)
                if mm and mm.group(1).lower() == username.lower():
                    ok, _ = self.add_participant_manual(username, user_id)
                    if ok:
                        joined = True
            if joined:
                self._save_mem_to_kv()
                self.schedule_refresh_panels()

        # ═══ إضافة الريلز ═══
        if self.state in (
            State.COLLECTING, State.COLLECTED_CONFIRM, State.COLLECTED,
            State.FOLLOWING, State.FOLLOWED, State.COLLECTING_REELS,
        ) and codes:
            owner_username = None
            if replied_to_bot:
                owner_username = username
            elif is_participant:
                owner_username = username
            if owner_username:
                added_any = False
                for sc in codes:
                    url = f"https://www.instagram.com/reel/{sc}/"
                    with self._mem_lock:
                        if sc in self._reels:
                            continue
                        self._reels[sc] = {
                            "shortcode": sc,
                            "url": url,
                            "owner_ig": owner_username,
                            "added_at": datetime.now(timezone.utc).isoformat(),
                        }
                    added_any = True
                if added_any:
                    self._save_mem_to_kv()
                    self.schedule_refresh_panels()


# ═══════════════════════════════════════════════════════════════
#  القائمة والتنقل
# ═══════════════════════════════════════════════════════════════

logging.basicConfig(
    format="%(asctime)s | %(levelname)s | %(message)s",
    level=logging.INFO,
)
logger = logging.getLogger("podbot")
_app = None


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
        text = "⌛ انتهت صلاحية اشتراكك.\nتواصل مع المسؤول."
    elif reason == "blocked":
        text = "🚫 تم إيقاف وصولك.\nتواصل مع المسؤول."
    else:
        text = "🔐 البوت يحتاج إلى تفعيل.\nأدخل كود التفعيل أو اشترِ كوداً."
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
            rows.append([B(f"💬 تواصل {OWNER_CONTACT}",
                           url=f"https://t.me/{OWNER_CONTACT.lstrip('@')}",
                           style="primary")])
        else:
            rows.append([B(f"💬 تواصل {OWNER_CONTACT}", cb="lic:contact", style="primary")])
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


def _get_screen_data(chat_id, screen, user_id=None):
    uid = user_id or chat_id
    owner_view = is_owner(uid)
    p = get_pod(chat_id)
    pending = _pending.get(chat_id) or {}
    collect_mode = pending.get("mode") == "collect"
    prog_text = p.get_progress_text() if p else ""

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
            [B("🎫 تفعيل حسابي", cb="lic:info", style="success")],
        ]
        if owner_view:
            rows.append([B("👑 لوحة الإدارة", cb="nav:admin", style="success")])
        return text, InlineKeyboardMarkup(rows)

    if screen == "status":
        text = with_flash(status_text(chat_id))
        return text, InlineKeyboardMarkup(nav_rows())

    if screen == "report":
        last = p._get("last_report", "")
        text = with_flash(last if last else "📄 لا يوجد تقرير بعد.")
        return text[:3800], InlineKeyboardMarkup(nav_rows())

    if screen == "license_info":
        lic_uid = pending.get("lic_uid") or uid
        if is_owner(lic_uid):
            text = "👑 أنت المالك — صلاحية دائمة."
        else:
            st = user_license_status(lic_uid)
            if st["allowed"]:
                info = st["info"] or {}
                if info.get("permanent"):
                    text = "🎫 صلاحيتك: ♾️ دائمة."
                else:
                    exp = info.get("expires_at") or ""
                    try:
                        dt = datetime.fromisoformat(exp)
                        if dt.tzinfo is None:
                            dt = dt.replace(tzinfo=timezone.utc)
                        now = datetime.now(timezone.utc)
                        rem = dt - now
                        days = max(0, rem.days)
                        hours = max(0, rem.seconds // 3600)
                        text = (
                            f"🎫 صلاحيتك نشطة.\n"
                            f"📅 تاريخ الانتهاء: {exp}\n"
                            f"⏳ المتبقي: {days} يوم و {hours} ساعة."
                        )
                    except Exception:
                        text = "🎫 صلاحيتك نشطة."
            else:
                reason = st["reason"]
                text = {
                    "expired": "⌛ انتهت صلاحيتك.",
                    "blocked": "🚫 حسابك محظور.",
                }.get(reason, "🔐 لم يتم التفعيل بعد.")
        return with_flash(text), InlineKeyboardMarkup(nav_rows())

    if screen == "accounts":
        accs = p.list_accounts(uid)
        lines = ["👤 الحسابات المضافة:"]
        rows = []
        has_shared = any(
            int(a.get("is_shared", 0) or 0) == 1
            or str(a.get("added_by") or "") == "" for a in accs
        )
        if has_shared:
            lines.append("🌟 = حساب الفحص المشترك")
            lines.append("")
        if not accs:
            lines.append("لا توجد حسابات بعد.")
        for a in accs:
            mark = "✅" if int(a["id"]) == p.active_account_id else "⚪"
            uname = a.get("username") or f"acc#{a['id']}"
            is_shared = (int(a.get("is_shared", 0) or 0) == 1
                         or str(a.get("added_by") or "") == "")
            star = "🌟 " if is_shared else ""
            label = f"{star}{mark} @{uname}"
            lines.append(f"{label} — id={a['id']}")
            row = [B(f"{mark} اختيار @{uname}", cb=f"acc:use:{a['id']}", style="primary")]
            if owner_view or (not is_shared and str(a.get("added_by") or "") == str(uid)):
                row.append(B("🔴 حذف", cb=f"acc:del:{a['id']}", style="danger"))
            rows.append(row)
        rows.append([B("➕ إضافة حساب", cb="nav:add_acc", style="success")])
        rows.extend(nav_rows())
        return with_flash("\n".join(lines)[:3800]), InlineKeyboardMarkup(rows)

    if screen == "add_account":
        text = with_flash("🔐 اختر طريقة إضافة الحساب:")
        rows = [
            [B("🍪 تسجيل بالكوكيز (sessionid)", cb="acc:add_cookie", style="success")],
            [B("🔐 تسجيل بالاسم وكلمة المرور", cb="acc:add_pass", style="primary")],
        ]
        rows.extend(nav_rows())
        return text, InlineKeyboardMarkup(rows)

    if screen == "prompt_cookie":
        text = with_flash(
            "🍪 أرسل الآن قيمة sessionid فقط:\nسيتم حذف رسالتك تلقائياً."
        )
        return text, InlineKeyboardMarkup(nav_rows())

    if screen == "prompt_pass_user":
        text = with_flash("🔐 أرسل اسم المستخدم / البريد / الهاتف:")
        return text, InlineKeyboardMarkup(nav_rows())

    if screen == "prompt_pass_pass":
        uname = pending.get("username") or ""
        text = with_flash(f"🔐 أرسل كلمة المرور للحساب @{uname}:")
        return text, InlineKeyboardMarkup(nav_rows())

    if screen == "groups":
        rows = []
        lines = ["🚀 اختر مجموعة لبدء الجمع:"] if collect_mode else ["📋 اختر مجموعة:"]
        if prog_text:
            lines.append(prog_text)
        threads = p._threads_cache or []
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
                label = f"🚀 {short}" if collect_mode else f"🎯 {short}"
                rows.append([B(label, cb=cb,
                               style="success" if collect_mode else "primary")])
        rows.append([B("🔄 تحديث", cb="grp:refresh", style="primary"),
                     B("🔗 إضافة برابط/اسم", cb="grp:link", style="success")])
        rows.extend(nav_rows())
        return with_flash("\n".join(lines)[:3800]), InlineKeyboardMarkup(rows)

    if screen == "saved":
        targets = p.list_targets()
        lines = ["🚀 اختر مجموعة لبدء الجمع:"] if collect_mode else ["🎯 المجموعات المحفوظة:"]
        if prog_text:
            lines.append(prog_text)
        rows = []
        if not targets:
            lines.append("لا توجد مجموعات محفوظة.")
        for t in targets:
            tid = str(t.get("thread_id"))
            mark = "✅" if tid == str(p.target_thread_id) else "⚪"
            title = t.get("title") or f"thread-{tid}"
            lines.append(f"{mark} {title} — id={tid}")
            short = (title[:24] + "…") if len(title) > 24 else title
            cb = f"grp:start:{tid}" if collect_mode else f"grp:use:{tid}"
            label = f"🚀 {short}" if collect_mode else f"{mark} {short}"
            rows.append([B(label, cb=cb,
                           style="success" if collect_mode else "primary")])
        rows.append([B("📋 جلب المجموعات",
                       cb="grp:fetch_manual" if collect_mode else "grp:fetch",
                       style="success")])
        rows.extend(nav_rows())
        return with_flash("\n".join(lines)[:3800]), InlineKeyboardMarkup(rows)

    if screen == "parts":
        txt, kb = p.build_collect_panel()
        return with_flash(txt), kb

    if screen == "reels":
        txt, kb = p.build_reels_panel()
        return with_flash(txt), kb

    if screen == "prompt_part":
        text = with_flash("➕ أرسل اسم المستخدم (مثال: @username):")
        return text, InlineKeyboardMarkup(nav_rows())

    if screen == "prompt_batch":
        text = with_flash(
            "📥 أرسل قائمة أسماء المستخدمين:\n"
            "• مرقمة أو غير مرقمة\n"
            "• مع @ أو بدونها\n"
            "• كل اسم في سطر منفصل\n\n"
            "مثال:\n1. @ahmed\n2. @sara\n3. @omar"
        )
        return text, InlineKeyboardMarkup(nav_rows())

    if screen == "prompt_reel":
        text = with_flash("🎬 أرسل رابط الريل أو الكود فقط:")
        return text, InlineKeyboardMarkup(nav_rows())

    if screen == "prompt_reel_owner":
        text = with_flash("🎬 أرسل اسم مستخدم صاحب الريل (مثال: @username):")
        return text, InlineKeyboardMarkup(nav_rows())

    if screen == "prompt_link":
        text = with_flash("🔗 أرسل اسم المجموعة أو رابطها:")
        return text, InlineKeyboardMarkup(nav_rows())

    if screen == "manual_msg_select":
        targets = p.list_targets()
        lines = ["✉️ اختر المجموعة لإرسال الرسالة:"]
        rows = []
        if not targets:
            lines.append("لا توجد مجموعات محفوظة.")
        for t in targets[:30]:
            tid = str(t.get("thread_id"))
            title = t.get("title") or f"thread-{tid}"
            short = (title[:24] + "…") if len(title) > 24 else title
            lines.append(f"• {title}")
            rows.append([B(f"✉️ {short}", cb=f"msg:grp:{tid}", style="primary")])
        rows.append([B("📋 جلب المجموعات", cb="grp:fetch_manual", style="success")])
        rows.extend(nav_rows())
        return with_flash("\n".join(lines)[:3800]), InlineKeyboardMarkup(rows)

    if screen == "manual_msg_input":
        title = pending.get("title") or "?"
        text = with_flash(
            f"✍️ اكتب نص الرسالة لإرسالها إلى:\n📋 {title}\n\n"
            "أرسل النص كرسالة عادية."
        )
        return text, InlineKeyboardMarkup(nav_rows())

    if screen == "confirm_names":
        parts = p.snapshot_parts()
        lines = ["📋 مراجعة قائمة المشاركين قبل الإرسال:\n",
                 f"• عدد المشاركين: {len(parts)}", ""]
        for i, pa in enumerate(parts[:60], 1):
            lines.append(f"{i}. @{pa['ig_username']}")
        if len(parts) > 60:
            lines.append(f"… و{len(parts) - 60} آخرون")
        lines.append("")
        lines.append("✅ اضغط تأكيد للإرسال، أو عدّل قبل التأكيد.")
        rows = [
            [B("✅ تأكيد وإرسال القائمة", cb="act:confirm_names", style="success")],
            [B("➕ إضافة مشارك", cb="part:add", style="success"),
             B("📥 لصق قائمة", cb="part:batch", style="success")],
        ]
        rows.extend(nav_rows())
        return with_flash("\n".join(lines)[:3800]), InlineKeyboardMarkup(rows)

    if screen == "admin":
        return with_flash(admin_panel_text()), admin_panel_kb()

    if screen == "admin_users":
        return with_flash("👥 اختر مستخدماً:"), admin_user_actions_kb()

    if screen == "admin_user_detail":
        tid = (_pending.get(chat_id) or {}).get("admin_tid")
        if not tid:
            return "المستخدم غير موجود.", InlineKeyboardMarkup(nav_rows())
        return with_flash(admin_user_detail_text(tid)), admin_user_detail_kb(tid)

    if screen == "admin_new_lic":
        kb = InlineKeyboardMarkup(
            [
                [B("1 يوم", cb="adm:mk:1", style="primary"),
                 B("3 أيام", cb="adm:mk:3", style="primary"),
                 B("7 أيام", cb="adm:mk:7", style="primary")],
                [B("15 يوم", cb="adm:mk:15", style="primary"),
                 B("30 يوم", cb="adm:mk:30", style="success"),
                 B("90 يوم", cb="adm:mk:90", style="success")],
                [B("365 يوم", cb="adm:mk:365", style="success"),
                 B("♾️ دائم", cb="adm:new_perm", style="success")],
            ] + nav_rows("nav:admin", "nav:home", include_stop=False)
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
                dur = "♾️ دائم" if l.get("permanent") else f"{l.get('days')} يوم"
                lines.append(f"• {l['code']} — {dur}")
            txt = "\n".join(lines)
        rows = [[B("🔄 تحديث", cb="adm:list_lics", style="primary")]]
        rows.extend(nav_rows("nav:admin", "nav:home", include_stop=False))
        return with_flash(txt), InlineKeyboardMarkup(rows)

    return with_flash("🏠 الرئيسية"), InlineKeyboardMarkup(
        [[B("🏠 الرئيسية", cb="nav:home", style="success")]]
    )


async def render_screen(chat_id, screen=None, push=True, user_id=None):
    if _app is None:
        return
    stack = _nav_stack.setdefault(chat_id, [])
    if screen is None:
        screen = stack[-1] if stack else "main"
    elif push:
        if not stack or stack[-1] != screen:
            stack.append(screen)
    text, kb = _get_screen_data(chat_id, screen, user_id=user_id)
    mid = _menu_msg_ids.get(chat_id)
    if mid:
        try:
            await _app.bot.edit_message_text(
                chat_id=chat_id, message_id=mid, text=text, reply_markup=kb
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

def status_text(chat_id):
    p = get_pod(chat_id)
    counts = p.get_counts()
    with _STATE_LOCK:
        acc_count = len(_ACCOUNTS_CACHE)
        tgt_count = len(_TARGETS_CACHE)
        tg_count = len(_TG_USERS_CACHE)
    ig_user = kv_get("ig_username", "") or (p.ig.me_username if p else "") or "—"
    pg_status = "متصل ✅" if DATABASE_URL else "غير مفعل (محلي)"
    return (
        "📊 الحالة الحالية\n"
        f"• state: {p.state}\n"
        f"• logged_in: {p.ig.is_logged_in()}\n"
        f"• الحساب النشط: @{ig_user} (إجمالي: {acc_count})\n"
        f"• المجموعة النشطة: {p.target_thread_title or '—'} (id={p.target_thread_id})\n"
        f"• المجموعات المحفوظة: {tgt_count}\n"
        f"• مستخدمو تيليجرام: {tg_count}\n"
        f"• المشاركون: {counts['participants']} (متابَعون: {counts['followed']})\n"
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
            [B("➕ إنشاء كود تفعيل", cb="adm:new_lic", style="success"),
             B("♾️ كود دائم", cb="adm:new_perm", style="success")],
            [B("📋 الأكواد المتاحة", cb="adm:list_lics", style="primary"),
             B("👥 المستخدمون", cb="adm:users", style="primary")],
            [B("📦 5 أكواد (30 يوم)", cb="adm:bulk5", style="primary"),
             B("✏️ كود مخصص", cb="adm:new_custom", style="primary")],
            [B("🗑️ حذف الأكواد غير المستخدمة", cb="adm:clean_lics", style="danger")],
        ] + nav_rows("nav:back", "nav:home", include_stop=False)
    )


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
        f"👤 {u.get('first_name') or '—'}"
        f"{(' (@' + u['username'] + ')') if u.get('username') else ''}",
        f"🆔 ID: {tid}",
        f"📅 التفعيل: {u.get('activated_at') or '—'}",
    ]
    if int(u.get("active", 1) or 0) == 0:
        lines.append("🚫 الحالة: محظور")
    elif u.get("permanent"):
        lines.append("♾️ الصلاحية: دائمة")
    else:
        lines.append(f"⌛ الانتهاء: {u.get('expires_at') or '—'}")
    return "\n".join(lines)


def admin_user_detail_kb(tid):
    return InlineKeyboardMarkup(
        [
            [B("➕ تمديد 30 يوم", cb=f"adm:ext30:{tid}", style="success"),
             B("🔴 حذف المستخدم", cb=f"adm:deluser:{tid}", style="danger")],
            [B("🚫/✅ حظر أو فك", cb=f"adm:block:{tid}", style="primary")],
        ] + nav_rows("adm:users", "nav:home", include_stop=False)
    )


# ═══════════════════════════════════════════════════════════════
#  المهام الخلفية
# ═══════════════════════════════════════════════════════════════

async def bg_start_collection(chat_id):
    try:
        p = get_pod(chat_id)
        ok, msg = await p.start_collection(chat_id=chat_id)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        if ok:
            _nav_stack[chat_id] = ["main", "parts"]
            await render_screen(chat_id, "parts", push=False)
        else:
            await render_screen(chat_id, "saved", push=False)
    except Exception as e:
        set_flash(chat_id, f"⚠️ خطأ: {e}")
        await render_screen(chat_id, "main", push=False)


async def bg_finish_collection(chat_id):
    try:
        p = get_pod(chat_id)
        ok, msg = await p.end_collection()
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        if ok:
            _nav_stack[chat_id] = ["main", "confirm_names"]
            await render_screen(chat_id, "confirm_names", push=False)
        else:
            await render_screen(chat_id, "parts", push=False)
    except Exception as e:
        set_flash(chat_id, f"⚠️ خطأ: {e}")
        await render_screen(chat_id, "main", push=False)


async def bg_confirm_names(chat_id):
    try:
        p = get_pod(chat_id)
        ok, msg = await p.confirm_and_send_names(chat_id=chat_id)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        if not ok:
            await render_screen(chat_id, "confirm_names", push=False)
            return
        v_ok, v_msg = await p.follow_all(chat_id=chat_id)
        set_flash(chat_id, ("✅ " if v_ok else "❌ ") + v_msg)
        _nav_stack[chat_id] = ["main"]
        await render_screen(chat_id, "main", push=False)
    except Exception as e:
        set_flash(chat_id, f"⚠️ خطأ: {e}")
        await render_screen(chat_id, "main", push=False)


async def bg_follow_all(chat_id):
    try:
        p = get_pod(chat_id)
        ok, msg = await p.follow_all(chat_id=chat_id)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        await render_screen(chat_id, "main", push=False)
    except Exception as e:
        set_flash(chat_id, f"⚠️ خطأ: {e}")
        await render_screen(chat_id, "main", push=False)


async def bg_check_reels(chat_id):
    try:
        p = get_pod(chat_id)
        if p.state == State.COLLECTED_CONFIRM:
            set_flash(chat_id, "⚠️ راجع القائمة واضغط تأكيد أولاً.")
            await render_screen(chat_id, "confirm_names", push=False)
            return
        ok, msg = await p.check_all(chat_id=chat_id)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        await render_screen(chat_id, "reels", push=False)
    except Exception as e:
        set_flash(chat_id, f"⚠️ خطأ: {e}")
        await render_screen(chat_id, "main", push=False)


async def bg_recheck_lc(chat_id):
    try:
        p = get_pod(chat_id)
        ok, msg = await p.recheck_last_chance(chat_id=chat_id)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        await render_screen(chat_id, "reels", push=False)
    except Exception as e:
        set_flash(chat_id, f"⚠️ خطأ: {e}")
        await render_screen(chat_id, "main", push=False)


# ═══════════════════════════════════════════════════════════════
#  معالجات التلغرام
# ═══════════════════════════════════════════════════════════════

async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    record_tg_user(update.effective_user)
    if not await guard_license(update):
        return
    chat_id = update.effective_chat.id
    user_id = update.effective_user.id
    _nav_stack[chat_id] = ["main"]
    _pending.pop(chat_id, None)
    try:
        if update.message:
            m = await update.message.reply_text("...")
            _menu_msg_ids[chat_id] = m.message_id
    except Exception:
        pass
    await render_screen(chat_id, "main", push=False, user_id=user_id)


async def cmd_license(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    _pending[chat_id] = {"screen": "prompt_license"}
    await update.message.reply_text("🔑 أرسل كود التفعيل:")
    _nav_stack[chat_id] = ["main"]


async def on_text(update: Update, context: ContextTypes.DEFAULT_TYPE):
    record_tg_user(update.effective_user)
    chat_id = update.effective_chat.id
    user_id = update.effective_user.id
    text = (update.message.text or "").strip()
    p = get_pod(chat_id)
    pending = _pending.get(chat_id) or {}
    screen = pending.get("screen")

    # ─── كود ترخيص ───
    if screen in ("prompt_license", "lic:enter"):
        ok, msg = redeem_license(
            user_id, text,
            username=update.effective_user.username or "",
            first_name=update.effective_user.first_name or "",
        )
        _pending.pop(chat_id, None)
        await update.message.reply_text(("✅ " if ok else "❌ ") + msg)
        if ok:
            _nav_stack[chat_id] = ["main"]
            await render_screen(chat_id, "main", push=False, user_id=user_id)
        return

    if not await guard_license(update):
        return

    if screen == "prompt_cookie":
        _pending.pop(chat_id, None)
        try:
            await update.message.delete()
        except Exception:
            pass
        ok, msg = p.add_account_sessionid(text, added_by=str(user_id), is_shared=0)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        _nav_stack[chat_id] = ["main", "accounts"]
        await render_screen(chat_id, "accounts", push=False, user_id=user_id)
        return

    if screen == "prompt_pass_user":
        _pending[chat_id] = {"screen": "prompt_pass_pass", "username": text}
        await render_screen(chat_id, "prompt_pass_pass", push=False, user_id=user_id)
        return

    if screen == "prompt_pass_pass":
        uname = pending.get("username", "")
        _pending.pop(chat_id, None)
        try:
            await update.message.delete()
        except Exception:
            pass
        ok, msg = p.add_account_password(uname, text, added_by=str(user_id), is_shared=0)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        _nav_stack[chat_id] = ["main", "accounts"]
        await render_screen(chat_id, "accounts", push=False, user_id=user_id)
        return

    if screen == "prompt_part":
        _pending.pop(chat_id, None)
        ok, msg = p.add_participant_manual(text)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        _nav_stack[chat_id] = ["main", "parts"]
        await render_screen(chat_id, "parts", push=False, user_id=user_id)
        return

    if screen == "prompt_batch":
        _pending.pop(chat_id, None)
        usernames = parse_username_list(text)
        if not usernames:
            set_flash(chat_id, "❌ لم أجد أسماء مستخدمين صالحة.")
            await render_screen(chat_id, "parts", push=False, user_id=user_id)
            return
        added = 0
        for u in usernames:
            ok, _ = p.add_participant_manual(u)
            if ok:
                added += 1
        set_flash(chat_id, f"✅ أُضيف {added} من {len(usernames)} اسم.")
        target = "confirm_names" if p.state == State.COLLECTED_CONFIRM else "parts"
        _nav_stack[chat_id] = ["main", target]
        await render_screen(chat_id, target, push=False, user_id=user_id)
        return

    if screen == "prompt_reel":
        _pending[chat_id] = {"screen": "prompt_reel_owner", "reel": text}
        await render_screen(chat_id, "prompt_reel_owner", push=False, user_id=user_id)
        return

    if screen == "prompt_reel_owner":
        reel_text = pending.get("reel", "")
        _pending.pop(chat_id, None)
        owner = text.lstrip("@").strip()
        ok, msg = p.add_reel_manual(reel_text, owner_username=owner or None)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        _nav_stack[chat_id] = ["main", "reels"]
        await render_screen(chat_id, "reels", push=False, user_id=user_id)
        return

    if screen == "prompt_link":
        _pending.pop(chat_id, None)
        ok, msg = p.set_target(text)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        _nav_stack[chat_id] = ["main"]
        await render_screen(chat_id, "main", push=False, user_id=user_id)
        return

    if screen == "manual_msg_input":
        tid = pending.get("thread_id")
        _pending.pop(chat_id, None)
        try:
            await update.message.delete()
        except Exception:
            pass
        ok, msg = await p.send_manual_message(tid, text)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        _nav_stack[chat_id] = ["main"]
        await render_screen(chat_id, "main", push=False, user_id=user_id)
        return


async def on_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    chat_id = update.effective_chat.id
    user_id = update.effective_user.id
    data = query.data or ""
    record_tg_user(update.effective_user)

    if data == "lic:enter":
        _pending[chat_id] = {"screen": "prompt_license"}
        try:
            await query.message.reply_text("🔑 أرسل كود التفعيل:")
        except Exception:
            pass
        return

    if not await guard_license(update):
        return

    p = get_pod(chat_id)

    if data == "nav:home":
        await nav_home_action(chat_id)
        return
    if data == "nav:back":
        await nav_back_action(chat_id)
        return
    if data == "nav:status":
        await render_screen(chat_id, "status", push=True, user_id=user_id)
        return
    if data == "nav:report":
        await render_screen(chat_id, "report", push=True, user_id=user_id)
        return
    if data == "nav:parts":
        await render_screen(chat_id, "parts", push=True, user_id=user_id)
        return
    if data == "nav:reels":
        await render_screen(chat_id, "reels", push=True, user_id=user_id)
        return
    if data == "nav:accounts":
        await render_screen(chat_id, "accounts", push=True, user_id=user_id)
        return
    if data == "nav:add_acc":
        await render_screen(chat_id, "add_account", push=True, user_id=user_id)
        return
    if data == "nav:groups":
        _pending[chat_id] = {"mode": "select"}
        await render_screen(chat_id, "groups", push=True, user_id=user_id)
        return
    if data == "nav:saved":
        await render_screen(chat_id, "saved", push=True, user_id=user_id)
        return
    if data == "nav:manual_msg":
        await render_screen(chat_id, "manual_msg_select", push=True, user_id=user_id)
        return
    if data == "nav:admin":
        if not is_owner(user_id):
            return
        await render_screen(chat_id, "admin", push=True, user_id=user_id)
        return
    if data == "lic:info":
        _pending[chat_id] = {"lic_uid": user_id}
        await render_screen(chat_id, "license_info", push=True, user_id=user_id)
        return

    if data == "acc:add_cookie":
        _pending[chat_id] = {"screen": "prompt_cookie"}
        await render_screen(chat_id, "prompt_cookie", push=True, user_id=user_id)
        return
    if data == "acc:add_pass":
        _pending[chat_id] = {"screen": "prompt_pass_user"}
        await render_screen(chat_id, "prompt_pass_user", push=True, user_id=user_id)
        return
    if data.startswith("acc:use:"):
        aid = int(data.split(":")[2])
        ok, msg = p._activate_account(aid)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        await render_screen(chat_id, "accounts", push=False, user_id=user_id)
        return
    if data.startswith("acc:del:"):
        aid = int(data.split(":")[2])
        ok, msg = p.delete_account(aid, requester_tg_id=user_id)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        await render_screen(chat_id, "accounts", push=False, user_id=user_id)
        return

    if data in ("grp:fetch", "grp:refresh"):
        await query.message.reply_text("⏳ جاري جلب المجموعات...")
        threads, err = await asyncio.to_thread(p.get_threads_cached, True)
        if err:
            set_flash(chat_id, f"❌ {err}")
        await render_screen(chat_id, "groups", push=False, user_id=user_id)
        return
    if data == "grp:fetch_manual":
        await query.message.reply_text("⏳ جاري جلب المجموعات...")
        threads, err = await asyncio.to_thread(p.get_threads_cached, True)
        if err:
            set_flash(chat_id, f"❌ {err}")
        await render_screen(chat_id, "manual_msg_select", push=False, user_id=user_id)
        return
    if data == "grp:link":
        _pending[chat_id] = {"screen": "prompt_link"}
        await render_screen(chat_id, "prompt_link", push=True, user_id=user_id)
        return
    if data.startswith("grp:use:") or data.startswith("grp:start:"):
        tid = data.split(":", 2)[2]
        title = thread_cache.get(tid)
        ok, msg = p.set_target_by_id(tid, title)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        if data.startswith("grp:start:"):
            _pending.pop(chat_id, None)
            _nav_stack[chat_id] = ["main"]
            await render_screen(chat_id, "main", push=False, user_id=user_id)
            await bg_start_collection(chat_id)
        else:
            _nav_stack[chat_id] = ["main"]
            await render_screen(chat_id, "main", push=False, user_id=user_id)
        return

    if data == "part:add":
        _pending[chat_id] = {"screen": "prompt_part"}
        await render_screen(chat_id, "prompt_part", push=True, user_id=user_id)
        return
    if data == "part:batch":
        _pending[chat_id] = {"screen": "prompt_batch"}
        await render_screen(chat_id, "prompt_batch", push=True, user_id=user_id)
        return
    if data.startswith("part:rm:"):
        u = data.split(":", 2)[2]
        ok, msg = p.remove_participant(u)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        target = "confirm_names" if p.state == State.COLLECTED_CONFIRM else "parts"
        await render_screen(chat_id, target, push=False, user_id=user_id)
        return

    if data == "reel:add":
        _pending[chat_id] = {"screen": "prompt_reel"}
        await render_screen(chat_id, "prompt_reel", push=True, user_id=user_id)
        return
    if data.startswith("reel:rm:"):
        sc = data.split(":", 2)[2]
        ok, msg = p.remove_reel(sc)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        await render_screen(chat_id, "reels", push=False, user_id=user_id)
        return

    if data == "act:select_group":
        _pending[chat_id] = {"mode": "collect"}
        await render_screen(chat_id, "saved", push=True, user_id=user_id)
        return
    if data in ("act:tm", "act:finish_verify"):
        await bg_finish_collection(chat_id)
        return
    if data == "act:confirm_names":
        await bg_confirm_names(chat_id)
        return
    if data == "act:check_reels":
        await bg_check_reels(chat_id)
        return
    if data == "act:recheck_lc":
        await bg_recheck_lc(chat_id)
        return
    if data == "act:stop_cycle":
        ok, msg = p.stop_cycle()
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        _nav_stack[chat_id] = ["main"]
        await render_screen(chat_id, "main", push=False, user_id=user_id)
        return

    if data.startswith("msg:grp:"):
        tid = data.split(":", 2)[2]
        title = thread_cache.get(tid, "")
        if not title:
            with _STATE_LOCK:
                r = _TARGETS_CACHE.get(tid)
                if r:
                    title = r.get("title") or tid
        _pending[chat_id] = {
            "screen": "manual_msg_input", "thread_id": tid, "title": title
        }
        await render_screen(chat_id, "manual_msg_input", push=True, user_id=user_id)
        return

    if data == "json:export":
        try:
            with open(DATA_JSON_PATH, "rb") as f:
                await query.message.reply_document(
                    document=f, filename="bot_data.json",
                    caption="💾 تصدير بيانات البوت"
                )
        except Exception as e:
            set_flash(chat_id, f"❌ فشل التصدير: {e}")
            await render_screen(chat_id, "main", push=False, user_id=user_id)
        return
    if data == "json:import":
        set_flash(chat_id, "📥 أرسل ملف JSON للاستيراد:")
        await render_screen(chat_id, "main", push=False, user_id=user_id)
        return

    # ─── الإدارة ───
    if not is_owner(user_id):
        return
    if data == "adm:new_lic":
        await render_screen(chat_id, "admin_new_lic", push=True, user_id=user_id)
        return
    if data == "adm:new_perm":
        ok, code = create_license(0, True)
        set_flash(chat_id, f"♾️ كود دائم: `{code}`" if ok else f"❌ {code}")
        await render_screen(chat_id, "admin", push=False, user_id=user_id)
        return
    if data.startswith("adm:mk:"):
        days = int(data.split(":")[2])
        ok, code = create_license(days, False)
        set_flash(chat_id, f"✅ كود ({days} يوم): `{code}`" if ok else f"❌ {code}")
        await render_screen(chat_id, "admin", push=False, user_id=user_id)
        return
    if data == "adm:bulk5":
        codes = []
        for _ in range(5):
            ok, code = create_license(30, False)
            if ok:
                codes.append(code)
        set_flash(chat_id, "✅ 5 أكواد:\n" + "\n".join(f"`{c}`" for c in codes))
        await render_screen(chat_id, "admin", push=False, user_id=user_id)
        return
    if data == "adm:new_custom":
        _pending[chat_id] = {"screen": "prompt_custom_code"}
        set_flash(chat_id, "✏️ أرسل الكود المخصص:")
        await render_screen(chat_id, "admin", push=False, user_id=user_id)
        return
    if data == "adm:list_lics":
        await render_screen(chat_id, "admin_list_lics", push=True, user_id=user_id)
        return
    if data == "adm:clean_lics":
        n = delete_unused_licenses()
        set_flash(chat_id, f"🗑️ حُذف {n} كود غير مستخدم.")
        await render_screen(chat_id, "admin", push=False, user_id=user_id)
        return
    if data == "adm:users":
        await render_screen(chat_id, "admin_users", push=True, user_id=user_id)
        return
    if data.startswith("adm:userinfo:"):
        tid = data.split(":")[2]
        _pending[chat_id] = {"admin_tid": tid}
        await render_screen(chat_id, "admin_user_detail", push=True, user_id=user_id)
        return
    if data.startswith("adm:ext30:"):
        tid = data.split(":")[2]
        ok, msg = extend_user_days(tid, 30)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        _pending[chat_id] = {"admin_tid": tid}
        await render_screen(chat_id, "admin_user_detail", push=False, user_id=user_id)
        return
    if data.startswith("adm:deluser:"):
        tid = data.split(":")[2]
        ok, msg = delete_user_license(tid)
        set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        await render_screen(chat_id, "admin_users", push=False, user_id=user_id)
        return
    if data.startswith("adm:block:"):
        tid = data.split(":")[2]
        users = get_all_users_snapshot()
        u = users.get(str(tid))
        if u:
            block = int(u.get("active", 1) or 0) == 1
            ok, msg = block_user_license(tid, block)
            set_flash(chat_id, ("✅ " if ok else "❌ ") + msg)
        _pending[chat_id] = {"admin_tid": tid}
        await render_screen(chat_id, "admin_user_detail", push=False, user_id=user_id)
        return


async def on_document(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    user_id = update.effective_user.id
    if not is_owner(user_id):
        return
    if not await guard_license(update):
        return
    doc = update.message.document
    if not doc:
        return
    try:
        f = await doc.get_file()
        data = await f.download_as_bytearray()
        obj = json.loads(bytes(data).decode("utf-8"))
        _atomic_write_json(DATA_JSON_PATH, obj)
        if DATA_JSON_BACKUP:
            _atomic_write_json(DATA_JSON_BACKUP, obj)
        import_state_from_json()
        reload_all_caches()
        for pid in list(_pods.keys()):
            _pods[pid]._load_mem_from_kv()
        set_flash(chat_id, "✅ تم استيراد البيانات.")
        await render_screen(chat_id, "main", push=False, user_id=user_id)
    except Exception as e:
        set_flash(chat_id, f"❌ فشل الاستيراد: {e}")
        await render_screen(chat_id, "main", push=False, user_id=user_id)


# ═══════════════════════════════════════════════════════════════
#  Main
# ═══════════════════════════════════════════════════════════════

def main():
    global _app
    db_init()
    _app = (
        ApplicationBuilder()
        .token(TELEGRAM_TOKEN)
        .request(HTTPXRequest(read_timeout=30, write_timeout=30, connect_timeout=20))
        .build()
    )
    _app.add_handler(CommandHandler("start", cmd_start))
    _app.add_handler(CommandHandler("license", cmd_license))
    _app.add_handler(CallbackQueryHandler(on_callback))
    _app.add_handler(MessageHandler(filters.Document.ALL, on_document))
    _app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, on_text))
    print("[bot] starting...")
    _app.run_polling(allowed_updates=Update.ALL_TYPES)


if __name__ == "__main__":
    main()