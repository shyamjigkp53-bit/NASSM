#!/usr/bin/env python3
"""
bulk_runner.py — Parallel bulk match player for Craftland (mode 53)

Per-match flow (no CMD 99 gate):
    OAuth → MajorLogin → GetLoginData
      → TCP connect + send match-start (0e14)
      → wait for UDP info frame (0300 / 0e00)
      → close TCP, start UDP ping via M.udp_session
      → stays alive, sending UDP pings, until CMD 103 (match finished)
        sets match_stop — M.udp_session() handles that stop internally.

Match-finished detection
─────────────────────────
CMD 103 arriving means the match is finished: M.udp_session() sets its
match_stop event right when CMD 103 is received, which immediately stops
that match's UDP ping loop (see main.py). Nothing here sends another UDP
ping for a match once CMD 103 has been seen for it.

Overlapping / infinite match scheduling
────────────────────────────────────────
Each match's full pipeline (OAuth..UDP session) runs as its own
background task. As soon as an account actually JOINS a match (cmd
99/176/849 — reported via M.udp_session's on_event("joined") hook, NOT
when the match finishes), this worker waits `restart_delay` (4s by
default) and then starts the NEXT match's pipeline as another, fully
independent background task — it does not wait for the previous match
to finish. The previous match's own UDP session keeps running, and
keeps sending UDP pings, entirely on its own, until ITS OWN CMD 103
arrives (or it times out). This repeats indefinitely:

    joined match #1 → wait 4s → start match #2 (match #1 still pinging)
    joined match #2 → wait 4s → start match #3 (match #1, #2 still pinging)
    ...

Each match stops pinging independently, whenever its own CMD 103 shows
up, however many matches are already running for that account.

UDP traffic capture
───────────────────
sys.stdout is wrapped with ContextualStdout so every print() that
M.udp_session() emits is routed to that account's console via a
contextvar (per-asyncio-task isolated). Explicit lifecycle logs are
also emitted so the console is never silent.
"""

import asyncio
import contextvars
import json
import queue
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from inspect import signature

from RishuXMaJor import (
    oauth, major_login, get_login_data, tcp_open_and_auth,
    tcp_heartbeat_loop, parse_proto, first, to_str, to_int,
    ok, info, warn, err,
)
from RishuxImp import TCP_HEARTBEAT_INTERVAL
import main as M

from craftland import (
    match_start_plain, find_udp_info, big_ints, room_match_id,
    DEFAULT_MAP, DEFAULT_CLIENT_VERSION, _dicts,
)

# ── Constants ───────────────────────────────────────────────────
DISCONNECT_OPCODES = ("0b00", "0c00", "1e00")

DEFAULT_UDP_INFO_TIMEOUT = 30.0   # how long to wait for UDP info frame
DEFAULT_RESTART_DELAY    = 4.0
DEFAULT_BATCH_SIZE       = 200
DEFAULT_MATCHES_PER_ACC  = 300


# ================================================================
# Context-aware stdout capture for UDP traffic
# ================================================================
_ORIGINAL_STDOUT = sys.stdout
_current_udp_log: "contextvars.ContextVar" = contextvars.ContextVar(
    "current_udp_log", default=None
)
_current_udp_buf: "contextvars.ContextVar" = contextvars.ContextVar(
    "current_udp_buf", default=None
)


class ContextualStdout:
    def write(self, s):
        log_fn = _current_udp_log.get()
        if log_fn is None:
            return _ORIGINAL_STDOUT.write(s)

        buf = _current_udp_buf.get() or ""
        buf += s
        while "\n" in buf:
            line, buf = buf.split("\n", 1)
            if line.strip():
                try:
                    log_fn(line)
                except Exception:
                    pass
        _current_udp_buf.set(buf)
        return len(s)

    def flush(self):
        log_fn = _current_udp_log.get()
        if log_fn is None:
            return _ORIGINAL_STDOUT.flush()
        buf = _current_udp_buf.get() or ""
        if buf.strip():
            try:
                log_fn(buf.strip())
            except Exception:
                pass
        _current_udp_buf.set("")

    def __getattr__(self, name):
        return getattr(_ORIGINAL_STDOUT, name)


if not isinstance(sys.stdout, ContextualStdout):
    sys.stdout = ContextualStdout()


# ================================================================
# Manager
# ================================================================
class BulkMatchManager:
    def __init__(
        self,
        batch_size: int = DEFAULT_BATCH_SIZE,
        matches_per_account: int = DEFAULT_MATCHES_PER_ACC,
        map_code: str = DEFAULT_MAP,
        udp_info_timeout: float = DEFAULT_UDP_INFO_TIMEOUT,
        restart_delay: float = DEFAULT_RESTART_DELAY,
    ):
        self.batch_size = batch_size
        self.matches_per_account = matches_per_account
        self.map_code = map_code
        self.udp_info_timeout = udp_info_timeout
        self.restart_delay = restart_delay

        self.running = False
        self.accounts: list = []
        self.playing = 0
        self.finished = 0
        self.current_batch = 0
        self.total_batches = 0
        self._log_q: "queue.Queue[str]" = queue.Queue()
        self._thread = None

    def set_map_code(self, code: str):
        self.map_code = code

    # ── logging ────────────────────────────────────────────────
    def log(self, msg: str):
        ts = time.strftime("%H:%M:%S")
        self._log_q.put(f"[{ts}] {msg}")

    def log_stream(self):
        while True:
            try:
                line = self._log_q.get(timeout=1.0)
                yield f"data: {line}\n\n"
            except queue.Empty:
                yield ": keepalive\n\n"

    # ── stats ──────────────────────────────────────────────────
    def stats(self) -> dict:
        return {
            "playing":       self.playing,
            "finished":      self.finished,
            "accounts":      len(self.accounts),
            "running":       self.running,
            "map_code":      self.map_code,
            "current_batch": self.current_batch,
            "total_batches": self.total_batches,
        }

    # ── lifecycle ──────────────────────────────────────────────
    def start(self, accounts: list, map_code: str = None):
        if self.running:
            raise RuntimeError("already running")
        if map_code:
            self.map_code = map_code
        self.accounts = accounts
        self.playing = 0
        self.finished = 0
        self.current_batch = 0
        self.total_batches = 0
        self.running = True
        self._thread = threading.Thread(target=self._run_sync, daemon=True)
        self._thread.start()

    def stop(self):
        self.running = False
        self.log("Stop requested — waiting for current matches to finish...")

    def _run_sync(self):
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            loop.run_until_complete(self._run())
        except Exception as e:
            self.log(f"FATAL: {e}")
        finally:
            loop.close()
            self.running = False

    # ── orchestration ──────────────────────────────────────────
    async def _run(self):
        total = len(self.accounts)
        self.total_batches = (total + self.batch_size - 1) // self.batch_size
        self.log(
            f"Starting: {total} accounts in {self.total_batches} "
            f"batch(es) of {self.batch_size}  map=#FREEFIRE{self.map_code}"
        )

        for bi in range(self.total_batches):
            if not self.running:
                break
            self.current_batch = bi + 1
            start = bi * self.batch_size
            batch = self.accounts[start:start + self.batch_size]
            self.log(
                f"=== Batch {self.current_batch}/{self.total_batches} "
                f"({len(batch)} accounts) ==="
            )
            await self._run_batch(batch)
            self.log(f"=== Batch {self.current_batch} complete ===")

        self.log("ALL BATCHES COMPLETE")
        self.running = False

    async def _run_batch(self, batch: list):
        workers = min(max(len(batch), 1), 256)
        executor = ThreadPoolExecutor(max_workers=workers)
        tasks = []
        for idx, acc in enumerate(batch):
            uid = _extract(acc, ("uid", "UID", "id", "ID", "account_id", "user_id"))
            pw  = _extract(acc, ("password", "PASSWORD", "pass", "PASS",
                                 "pw", "PW", "pwd", "PWD"))
            if not uid or not pw:
                self.log(f"[batch] skip invalid account #{idx}")
                continue
            tasks.append(self._account_worker(uid, pw, idx, executor))
        await asyncio.gather(*tasks, return_exceptions=True)
        executor.shutdown(wait=False)

    # ── per-account worker ─────────────────────────────────────
    async def _account_worker(self, uid, pw, idx, executor):
        """
        Infinite, OVERLAPPING match loop for one account.

        Each match's full pipeline (OAuth → ... → UDP session) runs as
        its own background task via _run_one_match(). As soon as the
        account actually JOINS a match (cmd 99/176/849 — reported through
        M.udp_session's on_event("joined") hook), this worker waits
        `restart_delay` (4s by default) and starts the NEXT match's
        pipeline as another independent background task — it does NOT
        wait for the current match to finish. The current match's UDP
        session keeps running, and keeps sending UDP pings, entirely on
        its own, until ITS OWN CMD 103 (match finished) arrives (handled
        internally by M.udp_session / its match_stop event) or it times
        out. This repeats indefinitely while self.running stays true and
        fewer than self.matches_per_account matches have *finished*.

        If a match's pipeline ends on its own before ever joining (TCP
        auth failure, no UDP info, disconnect, ...), there is nothing to
        overlap with, so the next attempt is scheduled right away
        (after the same restart_delay) instead of waiting on a join that
        will never come.
        """
        finished_count = 0
        started_count = 0
        live_tasks: set = set()

        while finished_count < self.matches_per_account and self.running:
            started_count += 1
            match_no = started_count
            joined_evt = asyncio.Event()

            async def _run_and_count(match_no=match_no, joined_evt=joined_evt):
                nonlocal finished_count
                self.playing += 1
                try:
                    result = await self._run_one_match(
                        uid, pw, idx, match_no, executor, joined_evt
                    )
                    if result == "finished":
                        finished_count += 1
                        self.finished += 1
                        self.log(f"[{idx}.{match_no}] ✅ Match finished "
                                 f"({finished_count}/{self.matches_per_account})")
                    elif result == "no_udp_info":
                        self.log(f"[{idx}.{match_no}] ⚠ No UDP info — gave up on this attempt")
                    else:
                        self.log(f"[{idx}.{match_no}] ↻ Session ended: {result}")
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    self.log(f"[{idx}.{match_no}] ✖ Error: {e}")
                finally:
                    self.playing = max(0, self.playing - 1)

            t = asyncio.create_task(_run_and_count())
            live_tasks.add(t)
            t.add_done_callback(live_tasks.discard)

            # Wait for EITHER this match to report "joined" (normal case —
            # the next match then starts 4s after joining, while this one
            # keeps pinging in the background) OR for it to end on its own
            # first (failed before ever joining — nothing to overlap with).
            joined_wait = asyncio.ensure_future(joined_evt.wait())
            try:
                await asyncio.wait({joined_wait, t}, return_when=asyncio.FIRST_COMPLETED)
            finally:
                if not joined_wait.done():
                    joined_wait.cancel()

            if not self.running:
                break
            await asyncio.sleep(self.restart_delay)

        # Let every still-live match session (still sending UDP pings,
        # each waiting on its own CMD 103) wind down before this account
        # worker returns, so a batch doesn't exit while matches are live.
        if live_tasks:
            await asyncio.gather(*live_tasks, return_exceptions=True)

    # ── single-match flow ──────────────────────────────────────
    async def _run_one_match(self, uid, pw, idx, match_no, executor, joined_evt):
        tag = f"{idx}.{match_no}"
        loop = asyncio.get_event_loop()

        # 1. OAuth
        oid, at = await loop.run_in_executor(executor, oauth, uid, pw)

        # 2. MajorLogin
        jwt, sk, siv, acc_id, srv_t, kts = await loop.run_in_executor(
            executor, major_login, oid, at, "4"
        )

        # 3. GetLoginData
        gld = await loop.run_in_executor(executor, get_login_data, jwt, oid, "4")
        online   = gld["online"]
        region   = gld["region"]
        nickname = gld.get("nickname")

        # 4. Build match-start
        ms = match_start_plain(acc_id, self.map_code)

        # 5. TCP + match-start
        writer, fr = await tcp_open_and_auth(
            online, sk, siv, jwt, acc_id, kts, region, ms,
            start_opcode="0e14",
        )
        if not writer:
            return "tcp_auth_failed"

        stop           = asyncio.Event()
        match_finished = asyncio.Event()
        hb = asyncio.create_task(
            tcp_heartbeat_loop(writer, sk, siv, stop, TCP_HEARTBEAT_INTERVAL)
        )

        found    = None
        room_mid = 0

        try:
            # 6. Wait for UDP info frame
            deadline = time.time() + self.udp_info_timeout
            while time.time() < deadline and self.running:
                if found:
                    break
                fm = await fr.next_frame(timeout=2)
                if not fm:
                    continue
                op, payload = fm

                if op.hex() in DISCONNECT_OPCODES:
                    return "disconnected"

                found = find_udp_info(payload, self.map_code)
                room_mid = room_mid or room_match_id(payload)

            if not found:
                return "no_udp_info"

            # 7. Close TCP, start UDP ping
            self.log(f"[{tag}] ⏹ TCP closed → starting UDP ping")
            stop.set()
            hb.cancel()
            try:
                writer.close()
            except Exception:
                pass

            match_id = found.get("match_id", 0) or room_mid
            if not match_id:
                return "no_match_id"

            host, port = M.parse_addr(found["server"])
            port = port or 10018

            # cmd 103 (match finished) is handled internally by
            # M.udp_session: it sets match_finished the instant CMD 103
            # arrives, which immediately stops that match's UDP ping loop
            # (no ping is sent for this match again after that). The
            # on_event("joined") hook below is how this worker learns the
            # account has joined — WITHOUT waiting for the match to end —
            # so the next match can be scheduled 4s later while this one
            # keeps pinging in the background.
            def _on_event(ev, _evt=joined_evt):
                if ev == "joined":
                    _evt.set()

            kwargs = dict(
                host=host, port=port,
                key_hex=found["udp_key"], token="",
                player_id=int(acc_id), match_id=int(match_id),
                mask=found["mask"], variant53=True,
                extra448={
                    "device_fingerprint": self.map_code,
                    **({"player_name": nickname} if nickname else {}),
                },
            )
            _udp_params = signature(M.udp_session).parameters
            if "match_stop" in _udp_params:
                kwargs["match_stop"] = match_finished
            if "tcp_stop" in _udp_params:
                kwargs["tcp_stop"] = stop
            if "on_event" in _udp_params:
                kwargs["on_event"] = _on_event
            else:
                # No on_event hook in this main.py build — fall back to
                # treating "started pinging" as "joined" so the next match
                # still gets scheduled ~4s later instead of only after
                # this one fully ends (which could be minutes away).
                joined_evt.set()

            # ── UDP traffic capture ────────────────────────────
            self.log(
                f"[{tag}] 🔵 UDP session  server={host}:{port}  "
                f"key={found['udp_key'][:8]}…  mask={found['mask']}  "
                f"match_id={match_id}"
            )

            token = _current_udp_log.set(
                lambda m, _t=tag: self.log(f"[{_t}] 🔵 UDP: {m}")
            )
            _current_udp_buf.set("")
            try:
                await M.udp_session(**kwargs)
            finally:
                _current_udp_log.reset(token)
                _current_udp_buf.set("")
                # Make sure the next match isn't left waiting forever on a
                # join that is never coming (e.g. udp_session returned
                # "nojoin"/"retry" without ever emitting "joined").
                joined_evt.set()

            if match_finished.is_set():
                self.log(f"[{tag}] 🔵 UDP: CMD 103 received — match finished, "
                         f"no more UDP pings for this match")
                return "finished"
            self.log(f"[{tag}] 🔵 UDP: session ended without CMD 103")
            return "udp_ended"

        finally:
            # BUGFIX: `hb` (the pre-UDP TCP heartbeat) is already cancelled
            # in step 7 above on every normal run, well before this
            # `finally` executes (often minutes earlier, once the UDP
            # session - which can run for the whole match - has started).
            # Awaiting an already-cancelled task here raises
            # asyncio.CancelledError, which in Python 3.8+ is a
            # BaseException, NOT an Exception — so the old
            # `except Exception: hb.cancel()` never caught it. That
            # CancelledError then propagated out of this `finally` block,
            # which silently REPLACES this function's `return "finished"`
            # (or any other result) with the exception instead: the match
            # had genuinely finished (CMD 103 arrived), but the caller
            # never saw "finished" — it saw an uncaught CancelledError.
            # This is why match-finished detection could appear to fail
            # even though CMD 103 was received correctly. Catching
            # CancelledError here as well fixes that.
            stop.set()
            try:
                await asyncio.wait_for(hb, timeout=2)
            except (Exception, asyncio.CancelledError):
                hb.cancel()
            try:
                writer.close()
            except Exception:
                pass


# ================================================================
# Helpers
# ================================================================
def _extract(acc: dict, keys):
    for k in keys:
        if k in acc and acc[k]:
            return str(acc[k])
    return None


def extract_accounts(data):
    if isinstance(data, list):
        return [a for a in data if isinstance(a, dict)]
    if isinstance(data, dict):
        for key in ("accounts", "users", "data", "list", "items"):
            if key in data and isinstance(data[key], list):
                return [a for a in data[key] if isinstance(a, dict)]
        if any(k in data for k in ("uid", "UID", "password", "PASSWORD")):
            return [data]
    return []