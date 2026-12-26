#!/usr/bin/env python3
"""
app.py — Craftland Bulk Player backend (infinite matches + serves index.html)

    Serve UI
    ────────
    GET  /                → index.html
    GET  /app             → index.html  (alias)

    Auth
    ────
    POST /api/register    {username, password}         → {token, user}
    POST /api/login       {username, password}         → {token, user}
    POST /api/logout
    GET  /api/me                                       → {user}

    Matches
    ───────
    POST /api/accounts/upload    JSON body or multipart     → {count}
    POST /api/matches/start      {map_code, accounts?}      → {ok, ...}
    POST /api/matches/stop                                  → {ok}
    GET  /api/stats                                         → {playing, finished, ...}

    Logs
    ────
    GET  /api/logs/history                                  → {logs:[...]}
    GET  /api/logs               (SSE)                      → text/event-stream

    Health
    ──────
    GET  /api/health                                        → {ok:true}

    Infinite matches: matches_per_account = 10^9
    Between matches: restart_delay = 4.0 s
    Batch size     : 200 accounts per batch

    Requires (same folder): bulk_runner.py, main.py, RishuXMaJor.py,
                            RishuxImp.py, craftland.py, index.html
"""

import json
import os
import queue
import re
import secrets
import sqlite3
import time
from collections import deque
from functools import wraps
from threading import RLock
from typing import Optional

from flask import (
    Flask, request, jsonify, g, make_response, send_from_directory,
)
from werkzeug.security import generate_password_hash, check_password_hash
from itsdangerous import URLSafeTimedSerializer, BadSignature, SignatureExpired

from bulk_runner import BulkMatchManager, extract_accounts
from craftland import DEFAULT_MAP

# ────────────────────────────────────────────────────────────────
#  Config
# ────────────────────────────────────────────────────────────────
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
INDEX_HTML = "index.html"

DB_PATH       = os.environ.get("CRAFTLAND_DB", "craftland.db")
TOKEN_MAX_AGE = 30 * 24 * 3600          # 30 days
COOKIE_NAME   = "craftland_auth"
MAX_FAILED    = 5                       # failed logins before lockout
LOCKOUT_SECS  = 900                     # 15 min

INFINITE_MATCHES      = 10 ** 9
DEFAULT_RESTART_DELAY = 4.0
DEFAULT_BATCH_SIZE    = 200


# ────────────────────────────────────────────────────────────────
#  DB init + persistent secret (tokens survive restarts)
# ────────────────────────────────────────────────────────────────
def _init_db_and_secret() -> str:
    con = sqlite3.connect(DB_PATH)
    con.execute("""CREATE TABLE IF NOT EXISTS users (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        username TEXT UNIQUE NOT NULL,
        password_hash TEXT NOT NULL,
        created_at INTEGER NOT NULL)""")
    con.execute("""CREATE TABLE IF NOT EXISTS config (
        key TEXT PRIMARY KEY, value TEXT NOT NULL)""")
    row = con.execute("SELECT value FROM config WHERE key='secret_key'").fetchone()
    if row:
        secret = row[0]
    else:
        secret = secrets.token_urlsafe(48)
        con.execute("INSERT INTO config (key, value) VALUES ('secret_key', ?)", (secret,))
        con.commit()
    con.close()
    return secret


SECRET_KEY = os.environ.get("CRAFTLAND_SECRET") or _init_db_and_secret()
serializer = URLSafeTimedSerializer(SECRET_KEY)


# ────────────────────────────────────────────────────────────────
#  Streaming manager (history + pub/sub for SSE fan-out)
# ────────────────────────────────────────────────────────────────
class StreamingBulkManager(BulkMatchManager):
    def __init__(self, *a, **kw):
        super().__init__(*a, **kw)
        self._history: deque = deque(maxlen=2000)
        self._subs_lock = RLock()
        self._subs: list = []

    def log(self, msg: str):
        line = f"[{time.strftime('%H:%M:%S')}] {msg}"
        self._history.append(line)
        with self._subs_lock:
            dead = []
            for q in self._subs:
                try:
                    q.put_nowait(line)
                except queue.Full:
                    dead.append(q)
            for q in dead:
                try:
                    self._subs.remove(q)
                except ValueError:
                    pass

    def subscribe(self):
        q = queue.Queue(maxsize=2000)
        with self._subs_lock:
            self._subs.append(q)
        return q

    def unsubscribe(self, q):
        with self._subs_lock:
            try:
                self._subs.remove(q)
            except ValueError:
                pass

    def history(self):
        return list(self._history)

    def stats(self):
        s = super().stats()
        s["restart_delay"]       = self.restart_delay
        s["matches_per_account"] = self.matches_per_account
        s["infinite"]            = self.matches_per_account >= 10 ** 8
        return s


_managers: dict = {}
_managers_lock = RLock()


def get_manager(user_id: int) -> StreamingBulkManager:
    with _managers_lock:
        if user_id not in _managers:
            _managers[user_id] = StreamingBulkManager(
                batch_size=DEFAULT_BATCH_SIZE,
                matches_per_account=INFINITE_MATCHES,
                map_code=DEFAULT_MAP,
                restart_delay=DEFAULT_RESTART_DELAY,
            )
        return _managers[user_id]


# ────────────────────────────────────────────────────────────────
#  Flask app
# ────────────────────────────────────────────────────────────────
app = Flask(__name__)


# ────────────────────────────────────────────────────────────────
#  DB helpers
# ────────────────────────────────────────────────────────────────
def get_db():
    if "db" not in g:
        g.db = sqlite3.connect(DB_PATH)
        g.db.row_factory = sqlite3.Row
    return g.db


@app.teardown_appcontext
def _close_db(_exc):
    db = g.pop("db", None)
    if db is not None:
        db.close()


# ────────────────────────────────────────────────────────────────
#  Auth helpers
# ────────────────────────────────────────────────────────────────
def create_token(uid: int) -> str:
    return serializer.dumps({"uid": int(uid)})


def verify_token(token: str) -> Optional[int]:
    try:
        return int(serializer.loads(token, max_age=TOKEN_MAX_AGE).get("uid"))
    except (BadSignature, SignatureExpired):
        return None


def current_user():
    if "user" in g:
        return g.user
    token = None
    auth = request.headers.get("Authorization", "")
    if auth.startswith("Bearer "):
        token = auth[7:].strip()
    if not token:
        token = request.cookies.get(COOKIE_NAME)
    if not token:
        g.user = None
        return None
    uid = verify_token(token)
    if not uid:
        g.user = None
        return None
    row = get_db().execute(
        "SELECT id, username, created_at FROM users WHERE id = ?", (uid,)
    ).fetchone()
    g.user = dict(row) if row else None
    return g.user


def login_required(f):
    @wraps(f)
    def wrapper(*args, **kwargs):
        if not current_user():
            return jsonify({"error": "authentication required"}), 401
        return f(*args, **kwargs)
    return wrapper


# ────────────────────────────────────────────────────────────────
#  Login rate limiting
# ────────────────────────────────────────────────────────────────
_attempts: dict = {}
_attempts_lock = RLock()


def is_locked_out(username: str) -> bool:
    now = time.time()
    with _attempts_lock:
        fails = [t for t, ok in _attempts.get(username, [])
                 if not ok and now - t < LOCKOUT_SECS]
        return len(fails) >= MAX_FAILED


def record_attempt(username: str, success: bool):
    with _attempts_lock:
        lst = _attempts.get(username, [])
        lst.append((time.time(), success))
        if success:
            lst = [(t, ok) for t, ok in lst if ok]
        _attempts[username] = lst[-20:]


def _set_cookie(resp, token: str):
    resp.set_cookie(
        COOKIE_NAME, token, max_age=TOKEN_MAX_AGE,
        httponly=True, samesite="Lax", path="/",
    )


# ────────────────────────────────────────────────────────────────
#  Auth routes
# ────────────────────────────────────────────────────────────────
@app.route("/api/register", methods=["POST"])
def register():
    data = request.get_json(silent=True) or {}
    username = (data.get("username") or "").strip()
    password = data.get("password") or ""

    if not username or not password:
        return jsonify({"error": "username and password required"}), 400
    if not (3 <= len(username) <= 32):
        return jsonify({"error": "username must be 3-32 chars"}), 400
    if not all(c.isalnum() or c in "_-." for c in username):
        return jsonify({"error": "username may only contain letters, digits, _, -, ."}), 400
    if len(password) < 6:
        return jsonify({"error": "password must be at least 6 chars"}), 400

    db = get_db()
    if db.execute("SELECT 1 FROM users WHERE username=?", (username,)).fetchone():
        return jsonify({"error": "username already taken"}), 409

    cur = db.execute(
        "INSERT INTO users (username, password_hash, created_at) VALUES (?,?,?)",
        (username, generate_password_hash(password), int(time.time())),
    )
    db.commit()
    uid = cur.lastrowid
    token = create_token(uid)
    resp = make_response(jsonify({
        "ok": True, "token": token,
        "user": {"id": uid, "username": username},
    }))
    _set_cookie(resp, token)
    return resp


@app.route("/api/login", methods=["POST"])
def login():
    data = request.get_json(silent=True) or {}
    username = (data.get("username") or "").strip()
    password = data.get("password") or ""
    if not username or not password:
        return jsonify({"error": "username and password required"}), 400
    if is_locked_out(username):
        return jsonify({"error": "too many failed attempts"}), 429

    row = get_db().execute(
        "SELECT id, username, password_hash FROM users WHERE username=?", (username,)
    ).fetchone()
    if not row or not check_password_hash(row["password_hash"], password):
        record_attempt(username, False)
        return jsonify({"error": "invalid username or password"}), 401

    record_attempt(username, True)
    token = create_token(row["id"])
    resp = make_response(jsonify({
        "ok": True, "token": token,
        "user": {"id": row["id"], "username": row["username"]},
    }))
    _set_cookie(resp, token)
    return resp


@app.route("/api/logout", methods=["POST"])
def logout():
    resp = make_response(jsonify({"ok": True}))
    resp.delete_cookie(COOKIE_NAME, path="/")
    return resp


@app.route("/api/me", methods=["GET"])
@login_required
def me():
    u = current_user()
    return jsonify({"user": {"id": u["id"], "username": u["username"]}})


# ────────────────────────────────────────────────────────────────
#  Account upload
# ────────────────────────────────────────────────────────────────
@app.route("/api/accounts/upload", methods=["POST"])
@login_required
def upload_accounts():
    u = current_user()
    with _managers_lock:
        manager = get_manager(u["id"])
        if manager.running:
            return jsonify({"error": "a run is already in progress"}), 400

    if request.is_json:
        data = request.get_json(silent=True)
    elif "file" in request.files:
        try:
            data = json.load(request.files["file"])
        except Exception as e:
            return jsonify({"error": f"invalid JSON file: {e}"}), 400
    else:
        return jsonify({"error": "send JSON body or multipart file"}), 400

    if data is None:
        return jsonify({"error": "invalid JSON"}), 400

    accounts = extract_accounts(data)
    if not accounts:
        return jsonify({"error": "no accounts found in payload"}), 400

    manager.accounts = accounts
    manager.playing = 0
    manager.finished = 0
    manager.log(f"Loaded {len(accounts)} accounts")
    return jsonify({"ok": True, "count": len(accounts)})


# ────────────────────────────────────────────────────────────────
#  Start / stop
# ────────────────────────────────────────────────────────────────
@app.route("/api/matches/start", methods=["POST"])
@login_required
def start_matches():
    u = current_user()
    data = request.get_json(silent=True) or {}

    map_code = (data.get("map_code") or "").strip()
    map_code = re.sub(r"(?i)^#?FREEFIRE", "", map_code).split("/")[0].strip()
    if not re.fullmatch(r"[0-9A-Za-z]{36}", map_code):
        return jsonify({
            "error": "map_code must be 36 chars (#FREEFIRE optional)"
        }), 400

    with _managers_lock:
        manager = get_manager(u["id"])
        if manager.running:
            return jsonify({"error": "already running"}), 400

        if "accounts" in data and data["accounts"]:
            accounts = extract_accounts(data["accounts"])
            if not accounts:
                return jsonify({"error": "no valid accounts in payload"}), 400
            manager.accounts = accounts

        if not manager.accounts:
            return jsonify({"error": "upload accounts first"}), 400

        if "restart_delay" in data:
            try:
                manager.restart_delay = max(0.0, float(data["restart_delay"]))
            except (TypeError, ValueError):
                pass

        manager.start(manager.accounts, map_code=map_code)

    return jsonify({
        "ok": True,
        "map_code": map_code,
        "accounts": len(manager.accounts),
        "restart_delay": manager.restart_delay,
        "matches_per_account": "infinite",
    })


@app.route("/api/matches/stop", methods=["POST"])
@login_required
def stop_matches():
    get_manager(current_user()["id"]).stop()
    return jsonify({"ok": True})


@app.route("/api/stats", methods=["GET"])
@login_required
def stats():
    return jsonify(get_manager(current_user()["id"]).stats())


# ────────────────────────────────────────────────────────────────
#  Logs
# ────────────────────────────────────────────────────────────────
@app.route("/api/logs/history", methods=["GET"])
@login_required
def logs_history():
    return jsonify({"logs": get_manager(current_user()["id"]).history()})


@app.route("/api/logs", methods=["GET"])
@login_required
def logs():
    manager = get_manager(current_user()["id"])
    q = manager.subscribe()
    history = manager.history()

    def stream():
        try:
            for line in history:
                yield f"data: {line}\n\n"
            while True:
                try:
                    yield f"data: {q.get(timeout=15)}\n\n"
                except queue.Empty:
                    yield ": keepalive\n\n"
        finally:
            manager.unsubscribe(q)

    return app.response_class(stream(), mimetype="text/event-stream")


# ────────────────────────────────────────────────────────────────
#  Health + UI
# ────────────────────────────────────────────────────────────────
@app.route("/api/health")
def health():
    return jsonify({"ok": True})


@app.route("/")
@app.route("/app")
def serve_ui():
    """Serve index.html from the same folder as app.py."""
    return send_from_directory(BASE_DIR, INDEX_HTML)


# ────────────────────────────────────────────────────────────────
#  Error handlers — API paths always return JSON,
#  unknown paths fall back to index.html (so the browser gets a UI).
# ────────────────────────────────────────────────────────────────
@app.errorhandler(400)
@app.errorhandler(401)
@app.errorhandler(403)
@app.errorhandler(404)
@app.errorhandler(405)
@app.errorhandler(500)
def _json_errors(e):
    code = getattr(e, "code", 500)
    desc = getattr(e, "description", str(e))

    if request.path.startswith("/api/"):
        return jsonify({"error": desc, "code": code}), code

    try:
        return send_from_directory(BASE_DIR, INDEX_HTML), code
    except Exception:
        return desc, code


# ────────────────────────────────────────────────────────────────
#  Entry
# ────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    print(f" → UI      : http://localhost:5000/")
    print(f" → API     : http://localhost:5000/api/*")
    print(f" → Index   : {os.path.join(BASE_DIR, INDEX_HTML)}")
    if not os.path.isfile(os.path.join(BASE_DIR, INDEX_HTML)):
        print("   [!] index.html not found — create it next to app.py")
    app.run(host="0.0.0.0", port=5000, threaded=True)