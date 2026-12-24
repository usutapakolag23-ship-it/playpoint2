import asyncio
import json
import logging
import os
import re
import sqlite3
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from urllib.parse import unquote

from instagrapi import Client
from instagrapi.exceptions import (
    ChallengeRequired, LoginRequired, PleaseWaitFewMinutes,
    MediaNotFound, TwoFactorRequired
)
from telegram import (
    Update, InlineKeyboardButton, InlineKeyboardMarkup
)
from telegram.ext import (
    ApplicationBuilder, CommandHandler, MessageHandler,
    CallbackQueryHandler, filters, ContextTypes
)


# ═══════════════════════════════════════════════════════════════
#  الإعدادات
# ═══════════════════════════════════════════════════════════════

TELEGRAM_TOKEN = os.getenv("TELEGRAM_TOKEN", "123456:ABC-DEF...")
ENV_ADMIN_IDS = [
    int(x) for x in os.getenv("ADMIN_IDS", "111111111").split(",")
    if x.strip()
]

DB_PATH = os.getenv("DB_PATH", "/data/pod.db")
SESSION_FILE = os.getenv("SESSION_FILE", "/data/ig_session.json")
SESSION_DIR = os.getenv("SESSION_DIR", "/data/ig_sessions")

# ملف JSON المرفوع مع البوت + نسخة على Volume
DATA_JSON_PATH = os.getenv("DATA_JSON_PATH", "/app/bot_data.json")
DATA_JSON_BACKUP = os.getenv("DATA_JSON_BACKUP", "/data/bot_data.json")

IG_PROXY = os.getenv("IG_PROXY", "").strip()

COLLECTION_INACTIVITY_MINUTES = int(os.getenv("COLLECTION_INACTIVITY_MINUTES", "0"))
POLL_INTERVAL = int(os.getenv("POLL_INTERVAL", "10"))
POLL_FETCH_AMOUNT = int(os.getenv("POLL_FETCH_AMOUNT", "50"))

IG_DELAY_MIN = float(os.getenv("IG_DELAY_MIN", "0.2"))
IG_DELAY_MAX = float(os.getenv("IG_DELAY_MAX", "0.5"))

MAX_RETRIES = int(os.getenv("MAX_RETRIES", "2"))
LOGIN_TIMEOUT = int(os.getenv("LOGIN_TIMEOUT", "35"))
NET_TIMEOUT = int(os.getenv("NET_TIMEOUT", "18"))
THREADS_CACHE_TTL = int(os.getenv("THREADS_CACHE_TTL", "120"))

_JSON_LOCK = threading.Lock()


# ═══════════════════════════════════════════════════════════════
#  أدوات JSON + قاعدة البيانات
# ═══════════════════════════════════════════════════════════════

def _ensure_dir(p):
    d = os.path.dirname(p) or "."
    os.makedirs(d, exist_ok=True)


def _atomic_write_json(path, data):
    try:
        _ensure_dir(path)
        tmp = f"{path}.tmp.{os.getpid()}"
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


def _rows(cur):
    try:
        return [dict(r) for r in cur.fetchall()]
    except Exception:
        return []


def _export_state_from_conn(conn):
    """تصدير كامل الحالة إلى bot_data.json من نفس الاتصال."""
    try:
        conn.row_factory = sqlite3.Row
        c = conn.cursor()
        kv = {r["k"]: r["v"] for r in c.execute("SELECT k,v FROM kv").fetchall()}
        participants = _rows(c.execute("SELECT * FROM participants ORDER BY joined_at"))
        reels = _rows(c.execute("SELECT * FROM reels ORDER BY added_at"))
        targets = _rows(c.execute("SELECT * FROM targets ORDER BY added_at DESC"))
        accounts_rows = _rows(c.execute("SELECT * FROM accounts ORDER BY id"))

        accounts_out = []
        for a in accounts_rows:
            entry = {
                "id": a.get("id"),
                "username": a.get("username") or "",
                "session_file": a.get("session_file") or "",
                "created_at": a.get("created_at") or "",
            }
            sf = entry["session_file"]
            if sf and os.path.exists(sf):
                sd = _read_json_file(sf)
                if sd is not None:
                    entry["session"] = sd
            accounts_out.append(entry)

        seen = {}
        for k, v in kv.items():
            if k.startswith("seen_"):
                tid = k[len("seen_"):]
                try:
                    seen[tid] = json.loads(v)
                except Exception:
                    seen[tid] = []

        try:
            extra_admins = json.loads(kv.get("extra_admins", "[]"))
        except Exception:
            extra_admins = []
        try:
            tg_users = json.loads(kv.get("telegram_users", "{}"))
        except Exception:
            tg_users = {}
        try:
            hist = json.loads(kv.get("state_history", "[]"))
        except Exception:
            hist = []

        active_aid = kv.get("active_account_id") or None
        try:
            active_aid = int(active_aid) if active_aid else None
        except Exception:
            active_aid = None

        data = {
            "saved_at": datetime.now(timezone.utc).isoformat(),
            "admins": sorted(set(
                list(ENV_ADMIN_IDS) + [int(x) for x in extra_admins if str(x).isdigit()]
            )),
            "telegram_users": tg_users,
            "accounts": accounts_out,
            "active_account_id": active_aid,
            "targets": targets,
            "active_target": {
                "thread_id": kv.get("target_thread_id") or None,
                "title": kv.get("target_thread_title") or "",
            },
            "state": kv.get("state", "idle"),
            "state_history": hist,
            "participants": participants,
            "reels": reels,
            "seen": seen,
            "last_report": kv.get("last_report", ""),
            "ig_username": kv.get("ig_username", ""),
        }

        _atomic_write_json(DATA_JSON_PATH, data)
        if DATA_JSON_BACKUP and DATA_JSON_BACKUP != DATA_JSON_PATH:
            _atomic_write_json(DATA_JSON_BACKUP, data)
    except Exception as e:
        print(f"[json] export warning: {e}")


def sync_json_now():
    try:
        conn = sqlite3.connect(DB_PATH, timeout=30.0)
        conn.row_factory = sqlite3.Row
        _export_state_from_conn(conn)
        conn.close()
    except Exception as e:
        print(f"[json] sync warning: {e}")


def import_state_from_json():
    """يقرأ النسخة الحية /data أولاً ثم الملف المرفوع مع المشروع /app."""
    data = None
    if DATA_JSON_BACKUP and os.path.exists(DATA_JSON_BACKUP):
        data = _read_json_file(DATA_JSON_BACKUP)
    if not data:
        data = _read_json_file(DATA_JSON_PATH)
    if not data or not isinstance(data, dict):
        return False
    try:
        conn = sqlite3.connect(DB_PATH, timeout=30.0)
        conn.row_factory = sqlite3.Row
        c = conn.cursor()

        # Admins
        admins = data.get("admins") or []
        extra = [
            int(a) for a in admins
            if str(a).isdigit() and int(a) not in ENV_ADMIN_IDS
        ]
        if extra:
            c.execute(
                "INSERT INTO kv(k,v) VALUES('extra_admins',?) "
                "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                (json.dumps(extra),)
            )

        # Telegram users
        tg_users = data.get("telegram_users")
        if isinstance(tg_users, dict) and tg_users:
            c.execute(
                "INSERT INTO kv(k,v) VALUES('telegram_users',?) "
                "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                (json.dumps(tg_users, ensure_ascii=False),)
            )

        # Accounts + sessions
        existing = {
            (r["username"] or ""): r["id"]
            for r in c.execute("SELECT id,username FROM accounts").fetchall()
        }
        active_json_id = data.get("active_account_id")
        new_active_id = None

        for a in data.get("accounts") or []:
            uname = a.get("username") or ""
            sf = a.get("session_file") or ""
            if not sf:
                ts = int(time.time() * 1000)
                sf = os.path.join(SESSION_DIR, f"acc_{ts}_{uname or 'acc'}.json")
            # كتابة الجلسة المدمجة
            if isinstance(a.get("session"), dict):
                _atomic_write_json(sf, a["session"])
            if uname in existing:
                aid = existing[uname]
                c.execute(
                    "UPDATE accounts SET session_file=?, username=? WHERE id=?",
                    (sf, uname, aid)
                )
            else:
                cur = c.execute(
                    "INSERT INTO accounts(username, session_file, created_at) VALUES(?,?,?)",
                    (uname, sf, a.get("created_at") or datetime.now(timezone.utc).isoformat())
                )
                aid = cur.lastrowid
                existing[uname] = aid
            if active_json_id and str(active_json_id) == str(a.get("id")):
                new_active_id = aid

        if new_active_id:
            c.execute(
                "INSERT INTO kv(k,v) VALUES('active_account_id',?) "
                "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                (str(new_active_id),)
            )
        elif active_json_id:
            c.execute(
                "INSERT INTO kv(k,v) VALUES('active_account_id',?) "
                "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                (str(active_json_id),)
            )

        # Targets
        for t in data.get("targets") or []:
            tid = str(t.get("thread_id") or "")
            if not tid:
                continue
            c.execute(
                "INSERT INTO targets(thread_id,title,added_at) VALUES(?,?,?) "
                "ON CONFLICT(thread_id) DO UPDATE SET title=excluded.title",
                (tid, t.get("title") or "", t.get("added_at") or datetime.now(timezone.utc).isoformat())
            )

        at = data.get("active_target") or {}
        if at.get("thread_id"):
            for k, v in [
                ("target_thread_id", str(at["thread_id"])),
                ("target_thread_title", at.get("title") or ""),
            ]:
                c.execute(
                    "INSERT INTO kv(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                    (k, v)
                )

        # KV state
        for k, v in [
            ("state", data.get("state") or "idle"),
            ("state_history", json.dumps(data.get("state_history") or [])),
            ("last_report", data.get("last_report") or ""),
            ("ig_username", data.get("ig_username") or ""),
        ]:
            c.execute(
                "INSERT INTO kv(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                (k, str(v))
            )

        # Participants & reels
        for p in data.get("participants") or []:
            u = p.get("ig_username")
            if not u:
                continue
            c.execute(
                "INSERT OR IGNORE INTO participants(ig_username, ig_user_id, joined_at, followed) "
                "VALUES(?,?,?,?)",
                (u, str(p.get("ig_user_id") or ""), p.get("joined_at") or "",
                 int(p.get("followed") or 0))
            )
        for r in data.get("reels") or []:
            sc = r.get("shortcode")
            if not sc:
                continue
            c.execute(
                "INSERT OR IGNORE INTO reels(shortcode, url, owner_ig, added_at) VALUES(?,?,?,?)",
                (sc, r.get("url") or f"https://www.instagram.com/reel/{sc}/",
                 r.get("owner_ig") or "", r.get("added_at") or "")
            )

        # seen
        for tid, ids in (data.get("seen") or {}).items():
            if not tid:
                continue
            c.execute(
                "INSERT INTO kv(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                (f"seen_{tid}", json.dumps(ids if isinstance(ids, list) else []))
            )

        conn.commit()
        conn.close()
        print("[json] state imported successfully")
        return True
    except Exception as e:
        print(f"[json] import warning: {e}")
        return False


@contextmanager
def db():
    conn = sqlite3.connect(DB_PATH, timeout=30.0)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA busy_timeout=30000")
        conn.execute("PRAGMA journal_mode=WAL")
    except Exception:
        pass
    before = conn.total_changes
    try:
        yield conn
        conn.commit()
        if conn.total_changes > before:
            _export_state_from_conn(conn)
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def db_init():
    _ensure_dir(DB_PATH)
    os.makedirs(SESSION_DIR, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=30.0)
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS kv (
            k TEXT PRIMARY KEY,
            v TEXT
        );
        CREATE TABLE IF NOT EXISTS participants (
            ig_username TEXT PRIMARY KEY COLLATE NOCASE,
            ig_user_id  TEXT,
            joined_at   TEXT,
            followed    INTEGER DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS reels (
            shortcode TEXT PRIMARY KEY,
            url       TEXT NOT NULL,
            owner_ig  TEXT NOT NULL,
            added_at  TEXT
        );
        CREATE TABLE IF NOT EXISTS accounts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            username TEXT,
            session_file TEXT,
            created_at TEXT
        );
        CREATE TABLE IF NOT EXISTS targets (
            thread_id TEXT PRIMARY KEY,
            title TEXT,
            added_at TEXT
        );
    """)
    conn.commit()
    conn.close()

    # استيراد من JSON إن وُجد (Volume أولاً ثم المرفوع مع المشروع)
    import_state_from_json()
    # إن لم يوجد JSON بعد، نصدره من القاعدة الحالية
    if not os.path.exists(DATA_JSON_PATH) and not os.path.exists(DATA_JSON_BACKUP):
        sync_json_now()


def kv_get(k, default=None):
    conn = sqlite3.connect(DB_PATH, timeout=30.0)
    conn.row_factory = sqlite3.Row
    try:
        r = conn.execute("SELECT v FROM kv WHERE k=?", (k,)).fetchone()
        return r["v"] if r else default
    finally:
        conn.close()


def kv_set(k, v):
    sv = str(v)
    with db() as conn:
        r = conn.execute("SELECT v FROM kv WHERE k=?", (k,)).fetchone()
        if r and str(r["v"]) == sv:
            return
        conn.execute(
            "INSERT INTO kv(k,v) VALUES(?,?) "
            "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
            (k, sv)
        )


def get_admin_ids():
    ids = set(ENV_ADMIN_IDS)
    try:
        raw = kv_get("extra_admins", "[]")
        for x in json.loads(raw):
            try:
                ids.add(int(x))
            except Exception:
                pass
    except Exception:
        pass
    return ids


def record_tg_user(update: Update):
    try:
        u = update.effective_user
        if not u:
            return
        raw = kv_get("telegram_users", "{}")
        users = json.loads(raw) if raw else {}
        key = str(u.id)
        old = users.get(key) or {}
        uname = u.username or ""
        fname = u.first_name or ""
        now = datetime.now(timezone.utc).isoformat()
        changed = (
            old.get("username") != uname or
            old.get("first_name") != fname or
            not old.get("last_seen")
        )
        if changed:
            users[key] = {
                "id": u.id,
                "username": uname,
                "first_name": fname,
                "last_seen": now,
            }
            kv_set("telegram_users", json.dumps(users, ensure_ascii=False))
    except Exception:
        pass


# ═══════════════════════════════════════════════════════════════
#  غلاف إنستغرام
# ═══════════════════════════════════════════════════════════════

def _new_client(use_requests=False):
    c = Client()
    c.delay_range = [IG_DELAY_MIN, IG_DELAY_MAX]
    try:
        c.request_timeout = 12
    except Exception:
        pass
    try:
        c.set_retry_config(max_attempts=1, delay_min=0, delay_max=0)
    except Exception:
        pass
    if use_requests:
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
            return "❌ الجلسة ملغاة من إنستغرام (User logged out). أضف حساباً بجلسة جديدة."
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
        self._reset_local()
        if os.path.exists(self.session_file):
            try:
                os.remove(self.session_file)
            except Exception:
                pass
        sync_json_now()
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

            has_auth = bool(data.get("cookies")) or bool(
                (data.get("authorization_data") or {}).get("ds_user_id")
            ) or bool(data.get("uuids"))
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
        sync_json_now()

    def _validate_session(self):
        info = self.client.account_info()
        if not info or not getattr(info, "username", None):
            raise LoginRequired("Session validation failed")
        return info.username

    def login(self, username, password, force=False):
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
        for use_req in (False, True):
            try:
                self.client = _new_client(use_requests=use_req)
                self._apply_device()
                self.client.login(username, password)
                uname = self._validate_session()
                self.me_username = uname
                self._save_session()
                self.logged_in = True
                return True, f"تم تسجيل الدخول بنجاح إلى @{uname}"
            except ChallengeRequired:
                return False, "APPROVAL_NEEDED: إنستغرام يطلب تأكيد تسجيل الدخول من الهاتف."
            except TwoFactorRequired:
                return False, "الحساب يتطلب 2FA. استخدم sessionid."
            except Exception as e:
                last_err = e
        return False, self._friendly_error(last_err) if last_err else "فشل"

    def login_sessionid(self, sessionid, force=True):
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
        for use_req in (False, True):
            for sid in candidates:
                try:
                    self.client = _new_client(use_requests=use_req)
                    self._apply_device()
                    self.client.login_by_sessionid(sid)
                    uname = self._validate_session()
                    self.me_username = uname
                    self._save_session()
                    self.logged_in = True
                    return True, f"تم الدخول عبر sessionid إلى @{uname}"
                except ChallengeRequired:
                    return False, "APPROVAL_NEEDED: sessionid يحتاج تأكيد من الهاتف."
                except Exception as e:
                    last_err = e
        return False, self._friendly_error(last_err) if last_err else "فشل"

    def is_logged_in(self):
        return bool(self.logged_in)

    def list_threads(self, amount=50):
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

    def get_thread_by_id(self, thread_id):
        threads, err = self.list_threads(amount=100)
        if err:
            return None, err
        for t in threads:
            if t["id"] == str(thread_id):
                return t, None
        return None, "المجموعة غير موجودة."

    def send_to_thread(self, thread_id, text):
        try:
            self.client.direct_send(text, thread_ids=[thread_id])
            return True, None
        except Exception as e:
            return False, self._friendly_error(e)

    def get_thread_messages(self, thread_id, amount=30):
        try:
            msgs = self.client.direct_messages(thread_id, amount=amount)
            return msgs, None
        except LoginRequired:
            self.logged_in = False
            return None, "انتهت صلاحية الجلسة."
        except Exception as e:
            return None, self._friendly_error(e)

    def user_id_from_username(self, username):
        try:
            return self.client.user_id_from_username(username), None
        except Exception as e:
            return None, self._friendly_error(e)

    def username_from_user_id(self, user_id):
        try:
            return self.client.username_from_user_id(user_id), None
        except Exception as e:
            return None, self._friendly_error(e)

    def follow_user(self, user_id):
        try:
            self.client.user_follow(user_id)
            return True, None
        except Exception as e:
            return False, self._friendly_error(e)

    def media_pk_from_url(self, url):
        try:
            return self.client.media_pk_from_url(url), None
        except Exception as e:
            return None, self._friendly_error(e)

    def like_media(self, media_pk):
        try:
            self.client.media_like(media_pk)
            return True, None
        except Exception as e:
            return False, self._friendly_error(e)

    def get_comments(self, media_pk):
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
#  منطق الـ Pod + الحسابات + المجموعات
# ═══════════════════════════════════════════════════════════════

USERNAME_RE = re.compile(r"^@?([A-Za-z0-9._]{1,30})$")
REEL_RE = re.compile(
    r"https?://(?:www\.)?instagram\.com/(?:reel|reels|p|tv)/([A-Za-z0-9_-]+)"
)
THREAD_URL_RE = re.compile(r"instagram\.com/direct/t/(\d+)")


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
                asyncio.to_thread(fn, *args, **kwargs),
                timeout=NET_TIMEOUT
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
            await asyncio.sleep(min(6, (i + 1) * 2))
    return None, last_err or f"{label}: فشل"


class PodManager:
    def __init__(self, notify):
        self.notify = notify
        self.state = kv_get("state", State.IDLE)
        self.target_thread_id = kv_get("target_thread_id")
        self.target_thread_title = kv_get("target_thread_title")
        self.poll_task = None
        self._stopping = False
        self._seen_ids: set = set()
        self.active_account_id = None
        self.ig = IGClient(SESSION_FILE)
        self._threads_cache = None
        self._threads_cache_ts = 0.0
        self._init_accounts()

    # ---------- الحسابات ----------
    def _new_session_path(self):
        ts = int(time.time() * 1000)
        return os.path.join(SESSION_DIR, f"acc_{ts}.json")

    def list_accounts(self):
        with db() as conn:
            return conn.execute("SELECT * FROM accounts ORDER BY id").fetchall()

    def get_account(self, aid):
        with db() as conn:
            return conn.execute(
                "SELECT * FROM accounts WHERE id=?", (aid,)
            ).fetchone()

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

    def add_account_sessionid(self, sid):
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
        with db() as conn:
            cur = conn.execute(
                "INSERT INTO accounts(username, session_file, created_at) VALUES(?,?,?)",
                (uname, path, datetime.now(timezone.utc).isoformat())
            )
            aid = cur.lastrowid
        self._stop_poll()
        # الإبقاء على العميل الحيّ المسجل دخوله (يمنع مشكلة "سجل الدخول" لاحقاً)
        self.ig = ig
        self.active_account_id = aid
        kv_set("active_account_id", aid)
        kv_set("ig_username", uname)
        self._threads_cache = None
        self._threads_cache_ts = 0.0
        self.set_state(State.LOGGED_IN, record=False)
        sync_json_now()
        return True, msg

    def add_account_password(self, username, password):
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
        with db() as conn:
            cur = conn.execute(
                "INSERT INTO accounts(username, session_file, created_at) VALUES(?,?,?)",
                (uname, path, datetime.now(timezone.utc).isoformat())
            )
            aid = cur.lastrowid
        self._stop_poll()
        self.ig = ig
        self.active_account_id = aid
        kv_set("active_account_id", aid)
        kv_set("ig_username", uname)
        self._threads_cache = None
        self._threads_cache_ts = 0.0
        self.set_state(State.LOGGED_IN, record=False)
        sync_json_now()
        return True, msg

    def delete_account(self, aid):
        acc = self.get_account(aid)
        if not acc:
            return False, "الحساب غير موجود."
        try:
            if acc["session_file"] and os.path.exists(acc["session_file"]):
                os.remove(acc["session_file"])
        except Exception:
            pass
        with db() as conn:
            conn.execute("DELETE FROM accounts WHERE id=?", (aid,))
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
        sync_json_now()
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

    # ---------- المجموعات + كاش + حفظ تلقائي ----------
    def list_targets(self):
        with db() as conn:
            return conn.execute(
                "SELECT * FROM targets ORDER BY added_at DESC"
            ).fetchall()

    def get_threads_cached(self, force=False, amount=100):
        now = time.time()
        if (not force and self._threads_cache is not None
                and (now - self._threads_cache_ts) < THREADS_CACHE_TTL):
            return self._threads_cache, None
        threads, err = self.ig.list_threads(amount=amount)
        if not err and threads is not None:
            self._threads_cache = threads
            self._threads_cache_ts = now
            # حفظ كل المجموعات تلقائياً في DB/JSON
            try:
                with db() as conn:
                    for t in threads:
                        tid = str(t.get("id") or "")
                        if not tid:
                            continue
                        conn.execute(
                            "INSERT INTO targets(thread_id, title, added_at) VALUES(?,?,?) "
                            "ON CONFLICT(thread_id) DO UPDATE SET title=excluded.title",
                            (tid, t.get("title") or "", datetime.now(timezone.utc).isoformat())
                        )
            except Exception as e:
                print(f"[targets] autosave warning: {e}")
        return threads, err

    def save_target(self, thread_id, title):
        with db() as conn:
            conn.execute(
                "INSERT INTO targets(thread_id, title, added_at) VALUES(?,?,?) "
                "ON CONFLICT(thread_id) DO UPDATE SET title=excluded.title",
                (str(thread_id), title or "",
                 datetime.now(timezone.utc).isoformat())
            )
        self.target_thread_id = str(thread_id)
        self.target_thread_title = title or f"thread-{thread_id}"
        kv_set("target_thread_id", self.target_thread_id)
        kv_set("target_thread_title", self.target_thread_title)
        self.set_state(State.TARGET_SET)

    def set_target_by_id(self, thread_id, title=None):
        if not self.ensure_active_loaded():
            return False, "لم تسجّل الدخول."
        if not title:
            if self._threads_cache:
                for t in self._threads_cache:
                    if str(t.get("id")) == str(thread_id):
                        title = t.get("title")
                        break
            if not title:
                with db() as conn:
                    r = conn.execute(
                        "SELECT title FROM targets WHERE thread_id=?",
                        (str(thread_id),)
                    ).fetchone()
                    title = r["title"] if r else f"thread-{thread_id}"
        self.save_target(thread_id, title)
        return True, f"✅ تم تحديد المجموعة: {title} (id={thread_id})"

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
                return False, f"لم أجد '{arg}'. استخدم 📋 المجموعات."
            thread_id, title = match["id"], match["title"]
        self.save_target(thread_id, title)
        return True, f"تم تحديد المجموعة: {title} (id={thread_id})"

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
        return True, f"⬅️ تم الرجوع إلى: {prev}"

    def reset(self):
        self._stop_poll()
        kv_set("state_history", "[]")
        self._seen_ids = set()
        with db() as conn:
            conn.execute("DELETE FROM participants")
            conn.execute("DELETE FROM reels")
            conn.execute("DELETE FROM kv WHERE k LIKE 'seen_%' OR k LIKE 'activity_%'")
        if self.ensure_active_loaded():
            self.set_state(State.LOGGED_IN, record=False)
        else:
            self.set_state(State.IDLE, record=False)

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

    async def start_collection(self):
        if not self.ensure_active_loaded():
            return False, "لم تسجّل الدخول. أضف حساباً أولاً."
        if not self.target_thread_id:
            return False, "لم تحدد مجموعة. استخدم 📋 المجموعات."

        with db() as conn:
            conn.execute("DELETE FROM participants")
            conn.execute("DELETE FROM reels")

        prompt = (
            "📢 Pod — الجولة الأولى\n\n"
            "كل شخص يكتب اسم المستخدم الخاص به في رسالة منفصلة.\n"
            "الصيغة: @username (أو username فقط)\n"
            "⚠️ بدون أي كلمة أو نص آخر في نفس الرسالة.\n"
            "⏳ الجمع مستمر حتى يُغلق المشرف الجولة."
        )
        ok, err = await retry_async(
            self.ig.send_to_thread, self.target_thread_id, prompt,
            label="send_prompt"
        )
        if not ok:
            return False, f"فشل إرسال الرسالة: {err}"

        msgs, err = await retry_async(
            self.ig.get_thread_messages, self.target_thread_id,
            POLL_FETCH_AMOUNT, label="fetch_initial"
        )
        if not err and msgs:
            self._seen_ids = {str(m.id) for m in msgs}
            self._save_seen()

        kv_set(f"activity_{self.target_thread_id}", int(time.time()))
        self.set_state(State.COLLECTING)
        self._start_poll()
        return True, "بدأ الجمع. اضغط 🛑 إنهاء الجمع عند الانتهاء."

    async def end_collection(self):
        if self.state != State.COLLECTING:
            return False, "لا يوجد جمع نشط."
        await self._finish_collection()
        return True, "تم إنهاء الجمع."

    async def _finish_collection(self):
        self._stop_poll()
        self.set_state(State.COLLECTED)
        with db() as conn:
            count = conn.execute(
                "SELECT COUNT(*) c FROM participants"
            ).fetchone()["c"]
        await self.notify(
            f"⏰ انتهى جمع الأسماء.\n👥 المشاركون: {count}\n"
            "الخطوة التالية: 👥 متابعة + طلب ريلز"
        )

    async def follow_all(self):
        if not self.ensure_active_loaded():
            return False, "لم تسجّل الدخول."
        if self.state not in (
            State.COLLECTED, State.FOLLOWING, State.FOLLOWED
        ):
            return False, f"الحالة لا تسمح بالمتابعة: {self.state}"

        self.set_state(State.FOLLOWING)
        with db() as conn:
            parts = conn.execute(
                "SELECT * FROM participants WHERE followed=0"
            ).fetchall()

        if not parts:
            await self._send_reel_request()
            await asyncio.sleep(1)
            self.set_state(State.COLLECTING_REELS)
            self._start_poll()
            return True, "الجميع متابَعون. طُلبت الريلز."

        total = len(parts)
        ok_n = fail_n = 0
        for i, p in enumerate(parts, 1):
            uid = p["ig_user_id"]
            if not uid:
                uid, _ = await retry_async(
                    self.ig.user_id_from_username, p["ig_username"],
                    label=f"uid_{p['ig_username']}"
                )
                if uid:
                    with db() as conn:
                        conn.execute(
                            "UPDATE participants SET ig_user_id=? WHERE ig_username=?",
                            (str(uid), p["ig_username"])
                        )
            if not uid:
                fail_n += 1
                continue
            ok, _ = await retry_async(
                self.ig.follow_user, uid, label=f"follow_{p['ig_username']}"
            )
            if ok:
                ok_n += 1
                with db() as conn:
                    conn.execute(
                        "UPDATE participants SET followed=1 WHERE ig_username=?",
                        (p["ig_username"],)
                    )
            else:
                fail_n += 1
            if i % 25 == 0:
                await self.notify(
                    f"🔄 تقدّم المتابعة: {i}/{total} (نجاح {ok_n}، فشل {fail_n})"
                )

        await self._send_reel_request()
        await asyncio.sleep(1)
        self.set_state(State.COLLECTING_REELS)
        self._start_poll()
        return True, (
            f"✅ نجح: {ok_n} | ❌ فشل: {fail_n}\n"
            "الآن اطلب قبول المتابعة وأرسل الريلز."
        )

    async def _send_reel_request(self):
        msg = (
            "🔔 تمت متابعتكم جميعًا.\n"
            "الرجاء قبول طلب المتابعة من هذا الحساب.\n\n"
            "📸 الآن أرسلوا رابط ريل واحد فقط لكل مشارك في رسائل منفصلة."
        )
        await retry_async(
            self.ig.send_to_thread, self.target_thread_id, msg,
            label="send_reel_request"
        )

    async def check_all(self):
        if not self.ensure_active_loaded():
            return False, "لم تسجّل الدخول."
        if self.state not in (
            State.COLLECTING_REELS, State.FOLLOWED, State.COLLECTED
        ):
            return False, f"الحالة لا تسمح بالفحص: {self.state}"

        self._stop_poll()
        self.set_state(State.CHECKING)

        with db() as conn:
            reels = conn.execute(
                "SELECT * FROM reels ORDER BY added_at"
            ).fetchall()
            parts = conn.execute(
                "SELECT * FROM participants ORDER BY joined_at"
            ).fetchall()

        if not reels:
            self.set_state(State.REPORTED)
            return False, "لا توجد ريلز."
        if not parts:
            self.set_state(State.REPORTED)
            return False, "لا يوجد مشاركون."

        total_reels = len(reels)
        likes_ok = likes_fail = 0
        for i, r in enumerate(reels, 1):
            pk, err = await retry_async(
                self.ig.media_pk_from_url, r["url"],
                label=f"pk_{r['shortcode']}"
            )
            if err or not pk:
                likes_fail += 1
                continue
            ok, _ = await retry_async(
                self.ig.like_media, pk, label=f"like_{r['shortcode']}"
            )
            if ok:
                likes_ok += 1
            else:
                likes_fail += 1
            await asyncio.sleep(1)
            if i % 20 == 0:
                await self.notify(f"👍 إعجاب: {i}/{total_reels}")

        lines = [
            "📊 تقرير فحص الـ Pod",
            f"👥 المشاركون: {len(parts)} | 🎬 الريلز: {total_reels} | "
            f"👍 إعجاب: {likes_ok}/{total_reels}",
            "",
        ]
        per_participant = {
            p["ig_username"]: {"total": 0, "passed": 0} for p in parts
        }

        for i, r in enumerate(reels, 1):
            pk, err = await retry_async(
                self.ig.media_pk_from_url, r["url"],
                label=f"pk_{r['shortcode']}"
            )
            if err or not pk:
                lines.append(f"⚠️ خطأ تحميل {r['shortcode']}: {err}")
                continue
            comments, err = await retry_async(
                self.ig.get_comments, pk, label=f"comments_{r['shortcode']}"
            )
            if err or comments is None:
                lines.append(f"⚠️ خطأ تعليقات {r['shortcode']}: {err}")
                continue

            commenters = set()
            for c in comments:
                try:
                    commenters.add(c.user.username.lower())
                except Exception:
                    pass

            lines.append(f"🎬 ريل @{r['owner_ig']} — {r['shortcode']}")
            for p in parts:
                u = p["ig_username"]
                per_participant[u]["total"] += 1
                if u.lower() in commenters:
                    lines.append(f"  ✅ @{u}")
                    per_participant[u]["passed"] += 1
                else:
                    lines.append(f"  ❌ @{u}")
            lines.append("")
            await asyncio.sleep(1)
            if i % 10 == 0:
                await self.notify(f"🔍 فحص التعليقات: {i}/{total_reels}")

        lines.append("━" * 25)
        lines.append("📋 ملخص لكل مشارك")
        for u, st in per_participant.items():
            if st["total"] == 0:
                continue
            icon = "✅" if st["passed"] == st["total"] else "❌"
            lines.append(f"{icon} @{u} — {st['passed']}/{st['total']} ريل")

        self.set_state(State.REPORTED)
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

    async def _poll_loop(self):
        self._load_seen()
        try:
            while not self._stopping:
                if self.state not in (State.COLLECTING, State.COLLECTING_REELS):
                    break

                msgs, err = await retry_async(
                    self.ig.get_thread_messages, self.target_thread_id,
                    POLL_FETCH_AMOUNT, label="poll"
                )
                if err:
                    await asyncio.sleep(POLL_INTERVAL * 2)
                    continue

                before_count = self._count_participants()
                changed_seen = False
                for m in reversed(msgs or []):
                    mid = str(m.id)
                    if mid in self._seen_ids:
                        continue
                    self._seen_ids.add(mid)
                    changed_seen = True
                    await self._handle_message(m)
                if changed_seen:
                    self._save_seen()

                after_count = self._count_participants()
                if after_count > before_count:
                    kv_set(f"activity_{self.target_thread_id}", int(time.time()))
                    await self.notify(f"✅ مشارك جديد: الإجمالي {after_count}")

                if (COLLECTION_INACTIVITY_MINUTES > 0
                        and self.state == State.COLLECTING):
                    last_act = int(kv_get(
                        f"activity_{self.target_thread_id}", "0"
                    ) or 0)
                    if last_act and (time.time() - last_act
                                     >= COLLECTION_INACTIVITY_MINUTES * 60):
                        await self._finish_collection()
                        break

                await asyncio.sleep(POLL_INTERVAL)
        except asyncio.CancelledError:
            pass
        except Exception as e:
            print(f"[poll] fatal: {e}")

    def _count_participants(self):
        with db() as conn:
            return conn.execute(
                "SELECT COUNT(*) c FROM participants"
            ).fetchone()["c"]

    def _extract_codes_and_texts(self, m):
        texts = []
        text = (getattr(m, "text", "") or "").strip()
        if text:
            texts.append(text)

        for attr in ("clip", "media_share", "xma_share", "story_share"):
            obj = getattr(m, attr, None)
            if obj is None:
                continue
            code = None
            if isinstance(obj, dict):
                code = obj.get("code") or obj.get("shortcode")
                if not code and isinstance(obj.get("media"), dict):
                    code = obj["media"].get("code") or obj["media"].get("shortcode")
            else:
                code = getattr(obj, "code", None) or getattr(obj, "shortcode", None)
                if not code and hasattr(obj, "media"):
                    med = getattr(obj, "media", None)
                    if med:
                        code = (getattr(med, "code", None)
                                or getattr(med, "shortcode", None))
            if code:
                texts.append(f"https://www.instagram.com/reel/{code}/")

        link = getattr(m, "link", None)
        if link:
            if isinstance(link, dict):
                for k in ("url", "text", "link_url"):
                    v = link.get(k)
                    if v:
                        texts.append(str(v))
            else:
                texts.append(str(link))
        return texts

    async def _handle_message(self, m):
        texts = self._extract_codes_and_texts(m)
        if not texts:
            return
        user_id = getattr(m, "user_id", None)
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
            username, _ = await retry_async(
                self.ig.username_from_user_id, user_id, label="uid_to_name"
            )
        if not username:
            return

        me = (self.ig.me_username or "").lower()
        if me and username.lower() == me:
            return

        with db() as conn:
            is_participant = conn.execute(
                "SELECT 1 FROM participants WHERE ig_username=? COLLATE NOCASE",
                (username,)
            ).fetchone() is not None

        if self.state in (State.COLLECTING, State.COLLECTED, State.FOLLOWING,
                          State.FOLLOWED, State.COLLECTING_REELS):
            for t in texts:
                mm = USERNAME_RE.match(t)
                if mm:
                    parsed = mm.group(1)
                    if parsed.lower() == username.lower() or is_participant:
                        with db() as conn:
                            cur = conn.execute(
                                "INSERT OR IGNORE INTO participants"
                                "(ig_username, ig_user_id, joined_at) VALUES(?,?,?)",
                                (username, str(user_id),
                                 datetime.now(timezone.utc).isoformat())
                            )
                        if cur.rowcount:
                            await self.notify(f"✅ مشارك جديد: @{username}")
                    else:
                        await self.notify(
                            f"⚠️ @{username} كتب اسمًا مختلفًا: «{parsed}» — تُجوهل."
                        )

        if self.state in (State.COLLECTING, State.COLLECTED, State.FOLLOWING,
                          State.FOLLOWED, State.COLLECTING_REELS):
            for t in texts:
                for match in REEL_RE.finditer(t):
                    sc = match.group(1)
                    url = f"https://www.instagram.com/reel/{sc}/"
                    if not is_participant:
                        await self.notify(
                            f"⚠️ @{username} أرسل ريل لكنه غير مسجّل — تُجوهل."
                        )
                        continue
                    with db() as conn:
                        cur = conn.execute(
                            "INSERT OR IGNORE INTO reels"
                            "(shortcode, url, owner_ig, added_at) VALUES(?,?,?,?)",
                            (sc, url, username,
                             datetime.now(timezone.utc).isoformat())
                        )
                    if cur.rowcount:
                        await self.notify(f"✅ ريل @{username}: {sc}")


# ═══════════════════════════════════════════════════════════════
#  الأزرار داخل المحادثة فقط (Inline)
# ═══════════════════════════════════════════════════════════════

def inline_main_menu():
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("👤 الحسابات", callback_data="acc:list"),
            InlineKeyboardButton("🔐 إضافة حساب", callback_data="acc:menu"),
        ],
        [
            InlineKeyboardButton("📋 المجموعات", callback_data="grp:fetch"),
            InlineKeyboardButton("🎯 المحفوظة", callback_data="grp:saved"),
        ],
        [
            InlineKeyboardButton("🔗 إضافة مجموعة برابط/اسم", callback_data="grp:link"),
        ],
        [
            InlineKeyboardButton("🟢 🚀 بدء الجمع", callback_data="act:check"),
            InlineKeyboardButton("🔴 🛑 إنهاء الجمع", callback_data="act:done"),
        ],
        [
            InlineKeyboardButton("🟢 👥 متابعة + طلب ريلز", callback_data="act:tm"),
            InlineKeyboardButton("🔵 🎯 فحص وتقرير", callback_data="act:tm1"),
        ],
        [
            InlineKeyboardButton("⚪ 📊 الحالة", callback_data="act:status"),
            InlineKeyboardButton("⚪ 📄 آخر تقرير", callback_data="act:report"),
        ],
        [
            InlineKeyboardButton("💾 تصدير JSON", callback_data="json:export"),
            InlineKeyboardButton("📥 استيراد JSON", callback_data="json:import"),
        ],
        [
            InlineKeyboardButton("🟡 ⬅️ رجوع", callback_data="act:back"),
            InlineKeyboardButton("🔴 🗑️ إعادة تعيين", callback_data="act:reset"),
        ],
    ])


def after_action_menu(include_back=True):
    row1 = [
        InlineKeyboardButton("⚪ 📊 الحالة", callback_data="act:status"),
        InlineKeyboardButton("⚪ 📄 آخر تقرير", callback_data="act:report"),
    ]
    row2 = []
    if include_back:
        row2.append(InlineKeyboardButton("🟡 ⬅️ رجوع", callback_data="act:back"))
    row2.append(InlineKeyboardButton("🔴 🗑️ إعادة تعيين", callback_data="act:reset"))
    row3 = [
        InlineKeyboardButton("💾 تصدير JSON", callback_data="json:export"),
        InlineKeyboardButton("🏠 القائمة الرئيسية", callback_data="menu:main"),
    ]
    return InlineKeyboardMarkup([row1, row2, row3])


def back_only_menu():
    return InlineKeyboardMarkup([[
        InlineKeyboardButton("🟡 ⬅️ رجوع / إلغاء", callback_data="act:back")
    ]])


def main_menu_kb_row():
    return [InlineKeyboardButton("🏠 القائمة الرئيسية", callback_data="menu:main")]


# ═══════════════════════════════════════════════════════════════
#  بوت تيليجرام
# ═══════════════════════════════════════════════════════════════

logging.basicConfig(
    format="%(asctime)s | %(levelname)s | %(message)s",
    level=logging.INFO
)
logger = logging.getLogger("podbot")

_app = None
pod = None
pending_login = {}
thread_cache = {}


def is_admin(update: Update) -> bool:
    if update.effective_user is None:
        return False
    return update.effective_user.id in get_admin_ids()


async def notify(text: str):
    if _app is None:
        return
    for admin_id in get_admin_ids():
        try:
            await _app.bot.send_message(admin_id, text)
        except Exception as e:
            logger.warning(f"notify failed: {e}")


def status_text() -> str:
    with db() as conn:
        p_count = conn.execute("SELECT COUNT(*) c FROM participants").fetchone()["c"]
        r_count = conn.execute("SELECT COUNT(*) c FROM reels").fetchone()["c"]
        f_count = conn.execute(
            "SELECT COUNT(*) c FROM participants WHERE followed=1"
        ).fetchone()["c"]
    acc_count = len(pod.list_accounts())
    tgt_count = len(pod.list_targets())
    try:
        tg_count = len(json.loads(kv_get("telegram_users", "{}") or "{}"))
    except Exception:
        tg_count = 0
    ig_user = kv_get("ig_username", "") or pod.ig.me_username or "—"
    return (
        "📊 الحالة الحالية\n"
        f"• state: {pod.state}\n"
        f"• logged_in: {pod.ig.is_logged_in()}\n"
        f"• الحساب النشط: @{ig_user} (إجمالي: {acc_count})\n"
        f"• المجموعة النشطة: {pod.target_thread_title or '—'} "
        f"(id={pod.target_thread_id})\n"
        f"• المجموعات المحفوظة: {tgt_count}\n"
        f"• مستخدمو تيليجرام المحفوظون: {tg_count}\n"
        f"• المشاركون: {p_count}\n"
        f"• متابَعون: {f_count}/{p_count}\n"
        f"• الريلز: {r_count}\n"
        f"• JSON: {DATA_JSON_PATH}"
    )


async def show_add_account_menu(update: Update):
    msg = update.effective_message
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("🍪 تسجيل بالكوكيز (sessionid)",
                              callback_data="acc:add_cookie")],
        [InlineKeyboardButton("🔐 تسجيل بالاسم وكلمة المرور",
                              callback_data="acc:add_pass")],
        [InlineKeyboardButton("🟡 ⬅️ رجوع", callback_data="act:back")],
    ])
    await msg.reply_text("🔐 اختر طريقة إضافة الحساب:", reply_markup=kb)


async def show_accounts_menu(update: Update):
    msg = update.effective_message
    accs = pod.list_accounts()
    lines = ["👤 الحسابات المضافة:"]
    rows = []
    if not accs:
        lines.append("لا توجد حسابات بعد. اضغط ➕ إضافة حساب.")
    for a in accs:
        mark = "✅" if a["id"] == pod.active_account_id else "⚪"
        uname = a["username"] or f"acc#{a['id']}"
        lines.append(f"{mark} @{uname} — id={a['id']}")
        rows.append([
            InlineKeyboardButton(f"{mark} اختيار @{uname}",
                                 callback_data=f"acc:use:{a['id']}"),
            InlineKeyboardButton("🔴 حذف",
                                 callback_data=f"acc:del:{a['id']}"),
        ])
    rows.append([
        InlineKeyboardButton("➕ إضافة حساب", callback_data="acc:menu"),
        InlineKeyboardButton("🟡 ⬅️ رجوع", callback_data="act:back"),
    ])
    rows.append(main_menu_kb_row())
    await msg.reply_text("\n".join(lines)[:3800],
                         reply_markup=InlineKeyboardMarkup(rows))


async def show_threads_menu(update: Update, force_refresh=False):
    msg = update.effective_message
    if not pod.ensure_active_loaded():
        await msg.reply_text(
            "سجّل الدخول أولاً عبر 🔐 إضافة حساب.",
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("🔐 إضافة حساب", callback_data="acc:menu")],
                [InlineKeyboardButton("🟡 ⬅️ رجوع", callback_data="act:back")],
            ])
        )
        return

    # إذا يوجد كاش حديث نعرض فوراً دون انتظار
    now = time.time()
    if (not force_refresh and pod._threads_cache is not None
            and (now - pod._threads_cache_ts) < THREADS_CACHE_TTL):
        threads = pod._threads_cache
        err = None
    else:
        await msg.reply_text("⏳ جاري جلب المجموعات من إنستغرام...")
        threads, err = await retry_async(
            pod.get_threads_cached, force_refresh, 100, label="threads"
        )

    if err or threads is None:
        # عند الفشل نعرض المحفوظات حتى لا يضيع المستخدم
        saved = pod.list_targets()
        rows = []
        for t in saved:
            title = t["title"] or f"thread-{t['thread_id']}"
            short = (title[:24] + "…") if len(title) > 24 else title
            rows.append([InlineKeyboardButton(
                f"🎯 {short}", callback_data=f"grp:use:{t['thread_id']}"
            )])
        rows.append([
            InlineKeyboardButton("🔄 إعادة المحاولة", callback_data="grp:fetch"),
            InlineKeyboardButton("🟡 ⬅️ رجوع", callback_data="act:back"),
        ])
        await msg.reply_text(
            f"❌ تعذر جلب المجموعات: {err}\n"
            f"عدد المحفوظات المتاح: {len(saved)}",
            reply_markup=InlineKeyboardMarkup(rows)
        )
        return

    thread_cache.clear()
    lines = ["📋 اختر مجموعة من الأزرار:"]
    rows = []
    for t in threads:
        title = t["title"] or "(بدون اسم)"
        thread_cache[str(t["id"])] = title
        lines.append(f"• {title} — {len(t['users'])} عضو — id={t['id']}")
        short = (title[:24] + "…") if len(title) > 24 else title
        rows.append([
            InlineKeyboardButton(f"🎯 {short}",
                                 callback_data=f"grp:use:{t['id']}")
        ])
    rows.append([
        InlineKeyboardButton("🔄 تحديث", callback_data="grp:refresh"),
        InlineKeyboardButton("🔗 إضافة برابط/اسم", callback_data="grp:link"),
    ])
    rows.append([
        InlineKeyboardButton("🎯 المحفوظة", callback_data="grp:saved"),
        InlineKeyboardButton("🟡 ⬅️ رجوع", callback_data="act:back"),
    ])
    rows.append(main_menu_kb_row())
    await msg.reply_text("\n".join(lines)[:3800],
                         reply_markup=InlineKeyboardMarkup(rows))


async def show_saved_targets_menu(update: Update):
    msg = update.effective_message
    targets = pod.list_targets()
    lines = ["🎯 المجموعات المحفوظة:"]
    rows = []
    if not targets:
        lines.append("لا توجد مجموعات محفوظة بعد.")
    for t in targets:
        mark = "✅" if str(t["thread_id"]) == str(pod.target_thread_id) else "⚪"
        title = t["title"] or f"thread-{t['thread_id']}"
        lines.append(f"{mark} {title} — id={t['thread_id']}")
        short = (title[:24] + "…") if len(title) > 24 else title
        rows.append([
            InlineKeyboardButton(f"{mark} {short}",
                                 callback_data=f"grp:use:{t['thread_id']}")
        ])
    rows.append([
        InlineKeyboardButton("📋 جلب المجموعات", callback_data="grp:fetch"),
        InlineKeyboardButton("🔗 إضافة برابط/اسم", callback_data="grp:link"),
    ])
    rows.append([
        InlineKeyboardButton("🟡 ⬅️ رجوع", callback_data="act:back"),
        InlineKeyboardButton("🏠 القائمة الرئيسية", callback_data="menu:main"),
    ])
    await msg.reply_text("\n".join(lines)[:3800],
                         reply_markup=InlineKeyboardMarkup(rows))


# ---------- أوامر ----------
async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update):
        return
    uid = update.effective_user.id
    pending_login.pop(uid, None)
    record_tg_user(update)
    # رد فوري بدون أي عمليات شبكية
    await update.message.reply_text(
        "🤖 **Pod Check Server**\n"
        "اختر من الأزرار داخل المحادثة 👇",
        reply_markup=inline_main_menu()
    )


async def cmd_accounts(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update):
        return
    await show_accounts_menu(update)


async def cmd_add_account(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update):
        return
    await show_add_account_menu(update)


async def cmd_groups(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update):
        return
    await show_threads_menu(update)


async def cmd_saved_targets(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update):
        return
    await show_saved_targets_menu(update)


async def cmd_exportjson(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update):
        return
    sync_json_now()
    if not os.path.exists(DATA_JSON_PATH):
        await update.message.reply_text("❌ ملف JSON غير موجود.")
        return
    with open(DATA_JSON_PATH, "rb") as f:
        await update.message.reply_document(
            document=f,
            filename="bot_data.json",
            caption="💾 نسخة JSON من التقدم والحسابات والمجموعات."
        )


async def handle_document(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update):
        return
    doc = update.message.document
    if not doc or not (doc.file_name or "").lower().endswith(".json"):
        return
    await update.message.reply_text("⏳ جاري استيراد JSON...")
    try:
        tg_file = await context.bot.get_file(doc.file_id)
        tmp_path = DATA_JSON_PATH + ".incoming"
        await tg_file.download_to_drive(tmp_path)
        data = _read_json_file(tmp_path)
        if not isinstance(data, dict):
            await update.message.reply_text("❌ الملف ليس JSON صالحاً.")
            return
        _atomic_write_json(DATA_JSON_PATH, data)
        if DATA_JSON_BACKUP:
            _atomic_write_json(DATA_JSON_BACKUP, data)
        import_state_from_json()
        pod._init_accounts()
        pod.load_session_if_exists()
        await update.message.reply_text(
            "✅ تم استيراد JSON وتحديث الحسابات والمجموعات والتقدم.",
            reply_markup=inline_main_menu()
        )
    except Exception as e:
        await update.message.reply_text(f"❌ فشل الاستيراد: {e}")


async def cmd_logout(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update):
        return
    pending_login.pop(update.effective_user.id, None)
    ok, msg = pod.logout()
    await update.message.reply_text("✅ " + msg, reply_markup=inline_main_menu())


async def cmd_login(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update):
        return
    pending_login[update.effective_user.id] = {"stage": "acc_pass_user"}
    await update.message.reply_text(
        "🔐 تسجيل حساب جديد.\nأرسل اسم المستخدم الآن:",
        reply_markup=back_only_menu()
    )


async def cmd_sessionid(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update):
        return
    uid = update.effective_user.id
    if not context.args:
        pending_login[uid] = {"stage": "acc_cookie"}
        await update.message.reply_text(
            "🍪 أرسل الآن قيمة `sessionid` فقط:",
            reply_markup=back_only_menu()
        )
        return
    sid = " ".join(context.args)
    await _do_add_sessionid(update, sid)


async def _do_add_sessionid(update: Update, sid: str):
    await update.effective_message.reply_text("⏳ جاري التحقق من الجلسة...")
    try:
        ok, msg = await asyncio.wait_for(
            asyncio.to_thread(pod.add_account_sessionid, sid),
            timeout=LOGIN_TIMEOUT
        )
    except asyncio.TimeoutError:
        ok, msg = False, "انتهت مهلة الدخول. جرب لاحقاً أو أضف IG_PROXY."
    if not ok and msg.startswith("APPROVAL_NEEDED"):
        await update.effective_message.reply_text(
            "🔔 تأكيد مطلوب من الهاتف — وافق في إنستغرام ثم أعد الإضافة.",
            reply_markup=after_action_menu()
        )
        return
    await update.effective_message.reply_text(
        ("✅ " if ok else "❌ ") + msg,
        reply_markup=after_action_menu()
    )


async def _do_add_password(update: Update, username: str, password: str):
    await update.effective_message.reply_text("⏳ جاري تسجيل الدخول...")
    try:
        ok, msg = await asyncio.wait_for(
            asyncio.to_thread(pod.add_account_password, username, password),
            timeout=LOGIN_TIMEOUT
        )
    except asyncio.TimeoutError:
        ok, msg = False, "انتهت مهلة الدخول. جرب لاحقاً أو أضف IG_PROXY."
    if not ok and msg.startswith("APPROVAL_NEEDED"):
        await update.effective_message.reply_text(
            "🔔 تأكيد مطلوب من الهاتف — وافق في إنستغرام ثم أعد الإضافة.",
            reply_markup=after_action_menu()
        )
        return
    await update.effective_message.reply_text(
        ("✅ " if ok else "❌ ") + msg,
        reply_markup=after_action_menu()
    )


async def cmd_check(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update):
        return
    ok, msg = await pod.start_collection()
    kb = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("🔴 🛑 إنهاء الجمع", callback_data="act:done"),
            InlineKeyboardButton("⚪ 📊 الحالة", callback_data="act:status"),
        ],
        [InlineKeyboardButton("🟡 ⬅️ رجوع", callback_data="act:back")],
        main_menu_kb_row(),
    ]) if ok else after_action_menu()
    await update.message.reply_text(("✅ " if ok else "❌ ") + msg, reply_markup=kb)


async def cmd_done(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update):
        return
    ok, msg = await pod.end_collection()
    kb = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("🟢 👥 متابعة + طلب ريلز",
                                 callback_data="act:tm"),
            InlineKeyboardButton("⚪ 📊 الحالة", callback_data="act:status"),
        ],
        [InlineKeyboardButton("🟡 ⬅️ رجوع", callback_data="act:back")],
        main_menu_kb_row(),
    ]) if ok else after_action_menu()
    await update.message.reply_text(("✅ " if ok else "❌ ") + msg, reply_markup=kb)


async def cmd_tm(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update):
        return
    await update.message.reply_text("⏳ جاري المتابعة...")
    ok, msg = await pod.follow_all()
    kb = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("🔵 🎯 فحص وتقرير", callback_data="act:tm1"),
            InlineKeyboardButton("⚪ 📊 الحالة", callback_data="act:status"),
        ],
        [InlineKeyboardButton("🟡 ⬅️ رجوع", callback_data="act:back")],
        main_menu_kb_row(),
    ]) if ok else after_action_menu()
    await update.message.reply_text(("✅ " if ok else "❌ ") + msg, reply_markup=kb)


async def cmd_tm1(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update):
        return
    await update.message.reply_text("⏳ فحص قيد التنفيذ...")
    ok, msg = await pod.check_all()
    if not ok:
        await update.message.reply_text(f"❌ {msg}",
                                        reply_markup=after_action_menu())
        return
    kv_set("last_report", msg)
    parts = [msg[i:i+3800] for i in range(0, len(msg), 3800)]
    for i, p in enumerate(parts):
        kb = after_action_menu() if i == len(parts) - 1 else None
        await update.message.reply_text(p, reply_markup=kb)


async def cmd_report(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update):
        return
    last = kv_get("last_report", "")
    if not last:
        await update.message.reply_text(
            "لا يوجد تقرير بعد.",
            reply_markup=after_action_menu()
        )
        return
    parts = [last[i:i+3800] for i in range(0, len(last), 3800)]
    for i, p in enumerate(parts):
        kb = after_action_menu() if i == len(parts) - 1 else None
        await update.message.reply_text(p, reply_markup=kb)


async def cmd_status(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update):
        return
    await update.message.reply_text(status_text(), reply_markup=after_action_menu())


async def cmd_reset(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update):
        return
    pod.reset()
    pending_login.clear()
    await update.message.reply_text(
        "✅ تمت إعادة تعيين الجولة (الحسابات والمجموعات محفوظة في JSON).",
        reply_markup=inline_main_menu()
    )


async def handle_text(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update):
        return
    record_tg_user(update)
    uid = update.effective_user.id
    text = (update.message.text or "").strip()

    if uid not in pending_login:
        await update.message.reply_text(
            "استخدم الأزرار داخل الرسالة أو /start للقائمة.",
            reply_markup=inline_main_menu()
        )
        return

    stage = pending_login[uid]["stage"]

    if stage == "acc_cookie":
        del pending_login[uid]
        await _do_add_sessionid(update, text)
        return

    if stage == "acc_pass_user":
        pending_login[uid]["username"] = text
        pending_login[uid]["stage"] = "acc_pass_pass"
        await update.message.reply_text(
            "أرسل كلمة المرور الآن:",
            reply_markup=back_only_menu()
        )
        return

    if stage == "acc_pass_pass":
        username = pending_login[uid]["username"]
        password = text
        del pending_login[uid]
        await _do_add_password(update, username, password)
        return

    if stage == "grp_link":
        del pending_login[uid]
        ok, msg = await retry_async(pod.set_target, text, label="set_target")
        if msg is None:
            ok, msg = False, "فشل تحديد المجموعة."
        await update.message.reply_text(
            ("✅ " if ok else "❌ ") + msg,
            reply_markup=after_action_menu()
        )
        return


async def on_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not is_admin(update):
        await query.answer("غير مصرح.", show_alert=True)
        return
    await query.answer()  # رد فوري
    record_tg_user(update)
    data = query.data or ""
    uid = update.effective_user.id

    if data == "menu:main":
        pending_login.pop(uid, None)
        await query.message.reply_text(
            "🏠 القائمة الرئيسية:",
            reply_markup=inline_main_menu()
        )
        return

    # ---------- JSON ----------
    if data == "json:export":
        sync_json_now()
        if os.path.exists(DATA_JSON_PATH):
            with open(DATA_JSON_PATH, "rb") as f:
                await query.message.reply_document(
                    document=f,
                    filename="bot_data.json",
                    caption="💾 نسخة JSON من التقدم."
                )
        else:
            await query.message.reply_text("❌ ملف JSON غير موجود.")
        return

    if data == "json:import":
        await query.message.reply_text(
            "📥 أرسل الآن ملف `bot_data.json` كمستند (Document) لاستيراده.",
            reply_markup=back_only_menu()
        )
        return

    # ---------- الحسابات ----------
    if data == "acc:menu":
        await show_add_account_menu(update)
        return
    if data == "acc:list":
        await show_accounts_menu(update)
        return
    if data == "acc:add_cookie":
        pending_login[uid] = {"stage": "acc_cookie"}
        await query.message.reply_text(
            "🍪 أرسل الآن قيمة `sessionid` فقط:",
            reply_markup=back_only_menu()
        )
        return
    if data == "acc:add_pass":
        pending_login[uid] = {"stage": "acc_pass_user"}
        await query.message.reply_text(
            "أرسل اسم المستخدم / البريد / الهاتف:",
            reply_markup=back_only_menu()
        )
        return
    if data.startswith("acc:use:"):
        try:
            aid = int(data.split(":", 2)[2])
        except Exception:
            await query.message.reply_text("❌ رقم حساب غير صالح.")
            return
        ok, msg = await asyncio.to_thread(pod._activate_account, aid)
        await query.message.reply_text(
            ("✅ " if ok else "❌ ") + msg,
            reply_markup=after_action_menu()
        )
        return
    if data.startswith("acc:del:"):
        try:
            aid = int(data.split(":", 2)[2])
        except Exception:
            await query.message.reply_text("❌ رقم حساب غير صالح.")
            return
        ok, msg = await asyncio.to_thread(pod.delete_account, aid)
        await query.message.reply_text(("✅ " if ok else "❌ ") + msg)
        await show_accounts_menu(update)
        return

    # ---------- المجموعات ----------
    if data == "grp:fetch":
        await show_threads_menu(update, force_refresh=False)
        return
    if data == "grp:refresh":
        await show_threads_menu(update, force_refresh=True)
        return
    if data == "grp:saved":
        await show_saved_targets_menu(update)
        return
    if data == "grp:link":
        pending_login[uid] = {"stage": "grp_link"}
        await query.message.reply_text(
            "🔗 أرسل الآن اسم المجموعة أو رابطها كرسالة عادية:",
            reply_markup=back_only_menu()
        )
        return
    if data.startswith("grp:use:"):
        tid = data.split(":", 2)[2]
        title = thread_cache.get(tid)
        if not title and pod._threads_cache:
            for t in pod._threads_cache:
                if str(t.get("id")) == str(tid):
                    title = t.get("title")
                    break
        if not title:
            t, err = await retry_async(pod.ig.get_thread_by_id, tid, label="tgt")
            if not err and t:
                title = t.get("title") or f"thread-{tid}"
        ok, msg = await asyncio.to_thread(pod.set_target_by_id, tid, title)
        await query.message.reply_text(
            ("✅ " if ok else "❌ ") + msg,
            reply_markup=after_action_menu()
        )
        return

    # ---------- الجولة ----------
    if data == "act:check":
        ok, msg = await pod.start_collection()
        kb = InlineKeyboardMarkup([
            [
                InlineKeyboardButton("🔴 🛑 إنهاء الجمع", callback_data="act:done"),
                InlineKeyboardButton("⚪ 📊 الحالة", callback_data="act:status"),
            ],
            [InlineKeyboardButton("🟡 ⬅️ رجوع", callback_data="act:back")],
            main_menu_kb_row(),
        ]) if ok else after_action_menu()
        await query.message.reply_text(
            ("✅ " if ok else "❌ ") + msg,
            reply_markup=kb
        )
        return

    if data == "act:done":
        ok, msg = await pod.end_collection()
        kb = InlineKeyboardMarkup([
            [
                InlineKeyboardButton("🟢 👥 متابعة + طلب ريلز",
                                     callback_data="act:tm"),
                InlineKeyboardButton("⚪ 📊 الحالة", callback_data="act:status"),
            ],
            [InlineKeyboardButton("🟡 ⬅️ رجوع", callback_data="act:back")],
            main_menu_kb_row(),
        ]) if ok else after_action_menu()
        await query.message.reply_text(
            ("✅ " if ok else "❌ ") + msg,
            reply_markup=kb
        )
        return

    if data == "act:tm":
        await query.message.reply_text("⏳ جاري المتابعة...")
        ok, msg = await pod.follow_all()
        kb = InlineKeyboardMarkup([
            [
                InlineKeyboardButton("🔵 🎯 فحص وتقرير", callback_data="act:tm1"),
                InlineKeyboardButton("⚪ 📊 الحالة", callback_data="act:status"),
            ],
            [InlineKeyboardButton("🟡 ⬅️ رجوع", callback_data="act:back")],
            main_menu_kb_row(),
        ]) if ok else after_action_menu()
        await query.message.reply_text(
            ("✅ " if ok else "❌ ") + msg,
            reply_markup=kb
        )
        return

    if data == "act:tm1":
        await query.message.reply_text("⏳ فحص قيد التنفيذ...")
        ok, msg = await pod.check_all()
        if not ok:
            await query.message.reply_text(
                f"❌ {msg}",
                reply_markup=after_action_menu()
            )
            return
        kv_set("last_report", msg)
        parts = [msg[i:i+3800] for i in range(0, len(msg), 3800)]
        for i, p in enumerate(parts):
            kb = after_action_menu() if i == len(parts) - 1 else None
            await query.message.reply_text(p, reply_markup=kb)
        return

    if data == "act:status":
        await query.message.reply_text(status_text(),
                                       reply_markup=after_action_menu())
        return

    if data == "act:report":
        last = kv_get("last_report", "")
        if not last:
            await query.message.reply_text(
                "لا يوجد تقرير بعد.",
                reply_markup=after_action_menu()
            )
            return
        parts = [last[i:i+3800] for i in range(0, len(last), 3800)]
        for i, p in enumerate(parts):
            kb = after_action_menu() if i == len(parts) - 1 else None
            await query.message.reply_text(p, reply_markup=kb)
        return

    if data == "act:back":
        if uid in pending_login:
            stage = pending_login[uid].get("stage")
            if stage == "acc_pass_pass":
                pending_login[uid]["stage"] = "acc_pass_user"
                await query.message.reply_text(
                    "⬅️ تم الرجوع إلى إدخال اسم المستخدم.",
                    reply_markup=back_only_menu()
                )
                return
            del pending_login[uid]
            await query.message.reply_text(
                "✅ تم إلغاء العملية.",
                reply_markup=inline_main_menu()
            )
            return
        ok, msg = await pod.go_back()
        await query.message.reply_text(
            ("✅ " if ok else "❌ ") + msg,
            reply_markup=inline_main_menu()
        )
        return

    if data == "act:reset":
        pod.reset()
        pending_login.clear()
        await query.message.reply_text(
            "✅ تمت إعادة تعيين الجولة.",
            reply_markup=inline_main_menu()
        )
        return


async def on_error(update: object, context: ContextTypes.DEFAULT_TYPE):
    logger.error("Handler error", exc_info=context.error)
    try:
        if isinstance(update, Update) and update.effective_message:
            await update.effective_message.reply_text(
                "⚠️ حدث خطأ غير متوقع أثناء تنفيذ العملية."
            )
    except Exception:
        pass


async def _post_init(_application):
    global pod
    if pod.load_session_if_exists():
        logger.info(f"Session loaded: @{pod.ig.me_username}")
    if pod.state == State.COLLECTING:
        pod._start_poll()
        logger.info("Resumed collection.")
    elif pod.state == State.COLLECTING_REELS:
        pod._start_poll()
        logger.info("Resumed reels collection.")


def main():
    global _app, pod
    db_init()
    pod = PodManager(notify)
    _app = (
        ApplicationBuilder()
        .token(TELEGRAM_TOKEN)
        .concurrent_updates(True)
        .connect_timeout(10)
        .read_timeout(10)
        .write_timeout(10)
        .pool_timeout(4)
        .post_init(_post_init)
        .build()
    )
    _app.add_error_handler(on_error)
    _app.add_handler(CommandHandler("start", cmd_start))
    _app.add_handler(CommandHandler("help", cmd_start))
    _app.add_handler(CommandHandler("accounts", cmd_accounts))
    _app.add_handler(CommandHandler("addaccount", cmd_add_account))
    _app.add_handler(CommandHandler("groups", cmd_groups))
    _app.add_handler(CommandHandler("savedtargets", cmd_saved_targets))
    _app.add_handler(CommandHandler("login", cmd_login))
    _app.add_handler(CommandHandler("logout", cmd_logout))
    _app.add_handler(CommandHandler("sessionid", cmd_sessionid))
    _app.add_handler(CommandHandler("threads", cmd_groups))
    _app.add_handler(CommandHandler("target", lambda u, c: cmd_groups(u, c)))
    _app.add_handler(CommandHandler("check", cmd_check))
    _app.add_handler(CommandHandler("done", cmd_done))
    _app.add_handler(CommandHandler("tm", cmd_tm))
    _app.add_handler(CommandHandler("tm1", cmd_tm1))
    _app.add_handler(CommandHandler("report", cmd_report))
    _app.add_handler(CommandHandler("status", cmd_status))
    _app.add_handler(CommandHandler("reset", cmd_reset))
    _app.add_handler(CommandHandler("exportjson", cmd_exportjson))
    _app.add_handler(CallbackQueryHandler(on_callback))
    _app.add_handler(MessageHandler(filters.Document.ALL, handle_document))
    _app.add_handler(
        MessageHandler(filters.TEXT & ~filters.COMMAND, handle_text)
    )
    print("✅ Bot running (fast /start + reliable groups + JSON persistence)")
    _app.run_polling(drop_pending_updates=True)


if __name__ == "__main__":
    main()