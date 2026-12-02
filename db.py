"""SQLite storage (WAL mode). Queries are sub-millisecond, so they run inline on the event loop."""
import copy
import json
import os
import sqlite3
import time

import hashlib

from defaults import DEFAULTS, DEFAULT_TEXTS, DEFAULT_TUTORIALS, DEFAULT_BUTTONS

SCHEMA = """
CREATE TABLE IF NOT EXISTS settings(k TEXT PRIMARY KEY, v TEXT);
CREATE TABLE IF NOT EXISTS users(
  id INTEGER PRIMARY KEY, username TEXT, first_name TEXT, phone TEXT,
  balance INTEGER DEFAULT 0, banned INTEGER DEFAULT 0, ref_by INTEGER, ref_earned INTEGER DEFAULT 0,
  is_reseller INTEGER DEFAULT 0, reseller_discount INTEGER DEFAULT 0, test_used INTEGER DEFAULT 0,
  state TEXT DEFAULT '', created INTEGER, last_seen INTEGER);
CREATE INDEX IF NOT EXISTS ix_users_ref ON users(ref_by);
CREATE TABLE IF NOT EXISTS servers(
  id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT, type TEXT, url TEXT, username TEXT, password TEXT,
  extra TEXT DEFAULT '{}', capacity INTEGER DEFAULT 0, active INTEGER DEFAULT 1, created INTEGER);
CREATE TABLE IF NOT EXISTS plans(
  id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT, category TEXT DEFAULT '', volume_gb REAL DEFAULT 0,
  days INTEGER DEFAULT 30, users_limit INTEGER DEFAULT 1, price INTEGER DEFAULT 0, server_id INTEGER,
  active INTEGER DEFAULT 1, sort INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS services(
  id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, plan_id INTEGER, plan_name TEXT, server_id INTEGER,
  name TEXT, remote TEXT DEFAULT '{}', link TEXT, volume_gb REAL, expire_at INTEGER, price INTEGER DEFAULT 0,
  status TEXT DEFAULT 'active', notified INTEGER DEFAULT 0, created INTEGER);
CREATE INDEX IF NOT EXISTS ix_svc_user ON services(user_id);
CREATE INDEX IF NOT EXISTS ix_svc_status ON services(status, expire_at);
CREATE TABLE IF NOT EXISTS orders(
  id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, kind TEXT, plan_id INTEGER, plan_name TEXT,
  service_id INTEGER, base_amount INTEGER DEFAULT 0, amount INTEGER DEFAULT 0, discount_code TEXT,
  method TEXT, status TEXT DEFAULT 'draft', receipt TEXT, receipt_type TEXT, card TEXT, admin_msgs TEXT DEFAULT '[]',
  note TEXT, created INTEGER, handled_by TEXT, handled_at INTEGER);
CREATE INDEX IF NOT EXISTS ix_orders_status ON orders(status);
CREATE INDEX IF NOT EXISTS ix_orders_user ON orders(user_id);
CREATE TABLE IF NOT EXISTS payments(
  id INTEGER PRIMARY KEY AUTOINCREMENT, order_id INTEGER, user_id INTEGER, gateway TEXT DEFAULT 'zibal',
  track_id TEXT UNIQUE, amount INTEGER DEFAULT 0, status TEXT DEFAULT 'created', ref_number TEXT DEFAULT '',
  card TEXT DEFAULT '', paid_at TEXT DEFAULT '', note TEXT DEFAULT '', created INTEGER, updated INTEGER);
CREATE INDEX IF NOT EXISTS ix_pay_order ON payments(order_id);
CREATE INDEX IF NOT EXISTS ix_pay_status ON payments(status, created);
CREATE TABLE IF NOT EXISTS discounts(
  code TEXT PRIMARY KEY, percent INTEGER, max_uses INTEGER DEFAULT 0, used INTEGER DEFAULT 0,
  active INTEGER DEFAULT 1, expire_at INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS cards(
  id INTEGER PRIMARY KEY AUTOINCREMENT, number TEXT, owner TEXT, bank TEXT, active INTEGER DEFAULT 1);
CREATE TABLE IF NOT EXISTS tickets(
  id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, subject TEXT, status TEXT DEFAULT 'open',
  created INTEGER, updated INTEGER);
CREATE TABLE IF NOT EXISTS ticket_msgs(
  id INTEGER PRIMARY KEY AUTOINCREMENT, ticket_id INTEGER, sender TEXT, text TEXT, created INTEGER);
CREATE INDEX IF NOT EXISTS ix_tmsg ON ticket_msgs(ticket_id);
CREATE TABLE IF NOT EXISTS stock(
  id INTEGER PRIMARY KEY AUTOINCREMENT, server_id INTEGER, config TEXT, used_by INTEGER, used_at INTEGER);
CREATE INDEX IF NOT EXISTS ix_stock ON stock(server_id, used_by);
CREATE TABLE IF NOT EXISTS logs(id INTEGER PRIMARY KEY AUTOINCREMENT, text TEXT, created INTEGER);
"""


# fingerprints of the v10 default texts: saved copies that were never edited are dropped on upgrade,
# so existing installs get the new wording while customised texts stay untouched
OLD_DEFAULT_TEXTS = {"welcome": "8fb7eb4e1f3b8102", "banned": "b6ecbc381ef0d389", "maintenance": "7e5e0bd84678d8fe", "join": "79535353fedcab98", "phone": "6e4aeb8e2faec855", "buy": "08ffca6975f509ce", "rules": "5b06cfb0427cc82c", "pay_card": "05d08c37cfdb67bd", "receipt_ok": "35c08aa247eb7086", "delivered": "0d329eaf5822ba11", "renewed": "7e2fd071a9f42bbc", "charged": "ac40c50ce5b9d4cf", "rejected": "4fcf1af4eae4dc4c", "wallet": "4174cdd0202fbc06", "charge_ask": "24ca995539b019ac", "ref": "3bf7808a4f527420", "help": "e22ab55239199348", "help_android": "574d71cff2252577", "help_ios": "61ad313fb2ca6a88", "help_windows": "d5761327494e71dd", "help_mac": "3dde416d9baf2ac9", "support": "ff7149aa2364f6a6", "ticket_ask": "adeeca8790bb8b77", "ticket_ok": "42f99e214701fcf1", "vol_alert": "ee541e99c1301fdc", "test_used": "7be4d2abed95b759", "no_service": "a317f1affcca2e8a", "expire_alert": "7c16204220b7a3fe"}

# v11 default texts (rewritten wording, reverted in v12)
V11_DEFAULT_TEXTS = {'welcome': 'c9d6fda4cb34d090', 'banned': '33e94de68d66be04', 'maintenance': 'e67e4b2b793533a1', 'join': '43ad4920decef7eb', 'phone': '665cb7da2fbd6b39', 'buy': 'e75a905ce134f987', 'rules': '5ca7355a656a24c8', 'pay_card': '870ab42b311ba1a7', 'receipt_ok': 'd14cd0f5fc1b6fbf', 'delivered': 'bf3c11e7fb57d948', 'renewed': 'e5355cfd428deccb', 'charged': 'bfda6c1d3b1aa1e5', 'rejected': '9555dfc985b6252c', 'wallet': 'a09b99ecb7dbbcfb', 'charge_ask': '2242204cc8874924', 'ref': '527567188b40feaf', 'help': '9611e981cdf4cd8f', 'support': '8fdd90b8c472943b', 'ticket_ask': '84cc2cd1572f1ae9', 'ticket_ok': '78229877cc8ba5fa', 'vol_alert': '3464e550aae98db0', 'test_used': '4c6b66869f61ceee', 'no_service': 'c17426d9514d75a5', 'expire_alert': '88b7c03e7e13fb7d'}


def _fp(v):
    return hashlib.sha1(str(v).encode()).hexdigest()[:16]


class DB:
    def __init__(self, path):
        d = os.path.dirname(path)
        if d:
            os.makedirs(d, exist_ok=True)
        self.path = path
        self.c = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self.c.row_factory = sqlite3.Row
        for p in ("journal_mode=WAL", "synchronous=NORMAL", "busy_timeout=5000", "cache_size=-32000", "temp_store=MEMORY"):
            self.c.execute("PRAGMA " + p)
        self.prepare()

    def prepare(self):
        """Creates / upgrades tables and loads the settings cache (also used after restoring a backup)."""
        self.c.executescript(SCHEMA)
        for t, col in (("orders", "retries INTEGER DEFAULT 0"), ("orders", "retry_at INTEGER DEFAULT 0"),
                       ("orders", "disc_claimed INTEGER DEFAULT 0"), ("services", "vol_alert INTEGER DEFAULT 0"),
                       ("orders", "track_id TEXT DEFAULT ''")):
            try:
                self.c.execute(f"ALTER TABLE {t} ADD COLUMN {col}")
            except sqlite3.OperationalError as e:
                if "duplicate column" not in str(e).lower():
                    raise  # a real migration failure must stop startup, not hide until orders break
        self.c.execute("CREATE INDEX IF NOT EXISTS ix_orders_retry ON orders(retry_at, status)")
        self._s = {}
        for r in self.c.execute("SELECT k, v FROM settings"):
            try:
                self._s[r["k"]] = json.loads(r["v"])
            except ValueError:
                pass
        self._migrate()

    def _migrate(self):
        tx = self._s.get("texts")
        if isinstance(tx, dict):
            if "tutorials" not in self._s:
                # carry customised per-device guides of older versions into the new tutorials list
                tuts = copy.deepcopy(DEFAULT_TUTORIALS)
                for t in tuts:
                    v = tx.get("help_" + t["id"])
                    if v and _fp(v) != OLD_DEFAULT_TEXTS.get("help_" + t["id"]):
                        t["text"] = v
                self.set("tutorials", tuts)
            clean = {k: v for k, v in tx.items()
                     if not k.startswith("help_") and v and _fp(v) not in (OLD_DEFAULT_TEXTS.get(k), V11_DEFAULT_TEXTS.get(k))}
            if clean != tx:
                self.set("texts", clean)
        bs = self._s.get("buttons")
        if isinstance(bs, list):
            # labels left at an old default (v10 help label or the v11 emoji labels) follow the current defaults
            stock = {"help": {"آموزش اتصال", "📚 آموزش‌ها"}, "buy": {"🛒 خرید سرویس"}, "services": {"📦 سرویس‌های من"},
                     "renew": {"🔁 تمدید سرویس"}, "wallet": {"👛 کیف پول"}, "test": {"🎁 اکانت تست"},
                     "ref": {"👥 دعوت از دوستان"}, "support": {"🎧 پشتیبانی"}}
            cur = {b["id"]: b["text"] for b in DEFAULT_BUTTONS}
            nb = [dict(b, text=cur[b["id"]]) if isinstance(b, dict) and b.get("type") == "sys" and b.get("text") in stock.get(b.get("id"), ()) else b for b in bs]
            if nb != bs:
                self.set("buttons", nb)

    def restore(self, src_path):
        """Replaces all data with a backup file after checking that it really is a bot database."""
        src = sqlite3.connect(src_path)
        try:
            ok = src.execute("PRAGMA quick_check").fetchone()[0] == "ok"
            names = {r[0] for r in src.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            if not ok or not {"settings", "users", "orders", "services", "servers"} <= names:
                raise ValueError("این فایل، بکاپ معتبر این ربات نیست")
            need = {"users": {"id", "balance"}, "orders": {"id", "user_id", "status", "amount"},
                    "services": {"id", "user_id", "server_id", "remote"}, "servers": {"id", "type", "url"}}
            for tb, cols in need.items():
                have = {r[1] for r in src.execute(f"PRAGMA table_info({tb})")}
                if not cols <= have:
                    raise ValueError("این فایل، بکاپ معتبر این ربات نیست")
            src.backup(self.c)
        except sqlite3.DatabaseError:
            raise ValueError("فایل بکاپ خراب است یا دیتابیس نیست")
        finally:
            src.close()
        self.prepare()

    # ---- queries
    def one(self, q, *p):
        r = self.c.execute(q, p).fetchone()
        return dict(r) if r else None

    def all(self, q, *p):
        return [dict(r) for r in self.c.execute(q, p).fetchall()]

    def val(self, q, *p):
        r = self.c.execute(q, p).fetchone()
        return r[0] if r else None

    def run(self, q, *p):
        return self.c.execute(q, p).lastrowid

    def exec(self, q, *p):
        return self.c.execute(q, p).rowcount

    def tx(self, steps):
        """Runs several statements as one atomic transaction; steps is a function that receives a cursor."""
        self.c.execute("BEGIN IMMEDIATE")
        try:
            r = steps(self.c)
        except BaseException:
            self.c.execute("ROLLBACK")
            raise
        self.c.execute("COMMIT" if r else "ROLLBACK")
        return r

    # ---- settings (cached in memory)
    def get(self, k, default=None):
        if k in self._s:
            v = self._s[k]
            if k == "texts":
                merged = dict(DEFAULT_TEXTS)
                merged.update(v or {})
                return merged
            if isinstance(v, dict) and isinstance(DEFAULTS.get(k), dict):
                merged = copy.deepcopy(DEFAULTS[k])
                merged.update(v)
                return merged
            return v
        if k in DEFAULTS:
            return copy.deepcopy(DEFAULTS[k])
        return default

    def set(self, k, v):
        self._s[k] = v
        self.c.execute(
            "INSERT INTO settings(k, v) VALUES(?, ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v",
            (k, json.dumps(v, ensure_ascii=False)),
        )

    def log(self, text):
        self.c.execute("INSERT INTO logs(text, created) VALUES(?, ?)", (text, int(time.time())))

    def backup(self, dest):
        bk = sqlite3.connect(dest)
        with bk:
            self.c.backup(bk)
        bk.close()
