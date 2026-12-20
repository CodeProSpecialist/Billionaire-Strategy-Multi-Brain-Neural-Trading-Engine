"""
web_guard.py -- brute-force and denial-of-service protection for servers
built on Python's http.server (ThreadingHTTPServer + BaseHTTPRequestHandler).

Standard library only. Gives a small Python web server the same defences an
Apache install normally gets from mod_reqtimeout, mod_evasive / mod_qos,
LimitRequestBody, MaxRequestWorkers and fail2ban:

  * Connection caps     -- total open connections and per-IP open connections
                           are capped; extra connections are closed at accept()
                           before a thread is spent on them  (MaxRequestWorkers,
                           mod_qos QS_SrvMaxConnPerIP)
  * Slowloris guard     -- every socket gets a read/write timeout and the TLS
                           handshake runs in the worker thread with its own
                           timeout, never in the accept thread  (mod_reqtimeout)
  * Request rate limit  -- token bucket per IP; an IP that keeps hammering
                           after being told 429 is banned for a while
                           (mod_evasive)
  * Body size limit     -- negative or oversized Content-Length is refused
                           with 413 before any body is read  (LimitRequestBody)
  * Password lockout    -- per-IP lockout that doubles on every repeat
                           (15 min, 30, 60 ... capped at 24 h) plus a per-user
                           lockout so a botnet spreading guesses over many IPs
                           is stopped too. IPs that have signed in successfully
                           before are exempt from the per-user lock, so an
                           attacker cannot lock the owner out  (fail2ban)
  * Hash-flood guard    -- only a few slow password hashes (scrypt / PBKDF2)
                           may run at once; extra attempts are refused at once
                           instead of eating every CPU core
  * Security headers    -- nosniff, frame-deny, referrer policy, a CSP that
                           blocks framing / plugins / base-tag tricks, and
                           HSTS when the site is HTTPS  (mod_headers)

Every table is size-capped and pruned, so the guard itself cannot be used to
run the machine out of memory.

Usage:

    from web_guard import WebGuard, GuardedServerMixin, GuardedHandlerMixin

    class Server(GuardedServerMixin, ThreadingHTTPServer): ...
    class Handler(GuardedHandlerMixin, BaseHTTPRequestHandler): ...

    server = Server(addr, Handler)
    server.guard = WebGuard()

and around the password check:

    wait = guard.login_locked(ip, user)
    if wait: -> answer 429, do NOT check the password
    with guard.hash_slot() as ok:
        if not ok: -> answer 503 (too many sign-ins at once)
        good = check_password(...)
    guard.login_ok(ip, user) if good else guard.login_failed(ip, user)
"""

import contextlib
import os
import ssl
import threading
import time

__all__ = ["WebGuard", "GuardedServerMixin", "GuardedHandlerMixin", "harden_tls"]


def _env_int(name, default):
    try:
        return int(os.environ.get(name, default))
    except (TypeError, ValueError):
        return default


class WebGuard:
    """All the counters. One instance per server; thread safe."""

    def __init__(self,
                 max_connections=_env_int("WEB_GUARD_MAX_CONNECTIONS", 128),
                 max_conn_per_ip=_env_int("WEB_GUARD_MAX_CONN_PER_IP", 24),
                 rate_per_sec=_env_int("WEB_GUARD_RATE_PER_SEC", 20),
                 burst=_env_int("WEB_GUARD_BURST", 80),
                 abuse_strikes=200,
                 ban_seconds=600,
                 ip_max_failures=5,
                 ip_lockout_seconds=900,
                 user_max_failures=10,
                 user_lockout_seconds=900,
                 max_lockout_seconds=86400,
                 failure_memory_seconds=86400,
                 concurrent_hashes=max(2, min(4, os.cpu_count() or 2)),
                 table_cap=50000,
                 trusted_ips=()):
        self.max_connections = max_connections
        self.max_conn_per_ip = max_conn_per_ip
        self.rate = float(rate_per_sec)
        self.burst = float(burst)
        self.abuse_strikes = abuse_strikes
        self.ban_seconds = ban_seconds
        self.ip_max_failures = ip_max_failures
        self.ip_lockout_seconds = ip_lockout_seconds
        self.user_max_failures = user_max_failures
        self.user_lockout_seconds = user_lockout_seconds
        self.max_lockout_seconds = max_lockout_seconds
        self.failure_memory = failure_memory_seconds
        self.table_cap = table_cap
        # Loopback is never banned or rate limited: it is the machine itself.
        self.trusted = {"127.0.0.1", "::1", "localhost"} | set(trusted_ips)

        self._lock = threading.Lock()
        self._open_total = 0
        self._open = {}         # ip -> open connections
        self._bucket = {}       # ip -> [tokens, last time, strikes]
        self._banned = {}       # ip -> banned until
        self._ip_fail = {}      # ip -> [failures, locked until, lockouts so far, last failure]
        self._user_fail = {}    # user -> same
        self._known_good = {}   # ip -> last successful sign-in
        self._hash_slots = threading.BoundedSemaphore(concurrent_hashes)
        self._last_prune = time.time()

    # ---- housekeeping -----------------------------------------------------

    def _prune(self, now):
        if now - self._last_prune < 30 and not self._too_big():
            return
        self._last_prune = now
        self._banned = {k: v for k, v in self._banned.items() if v > now}
        self._bucket = {k: v for k, v in self._bucket.items()
                        if now - v[1] < 300}
        for table in (self._ip_fail, self._user_fail):
            for k in [k for k, v in table.items()
                      if v[1] <= now and now - v[3] > self.failure_memory]:
                del table[k]
        self._known_good = {k: v for k, v in self._known_good.items()
                            if now - v < 30 * 86400}
        # Still too big (a real flood of addresses): drop the oldest.
        for table, age in ((self._bucket, lambda v: v[1]),
                           (self._ip_fail, lambda v: v[3]),
                           (self._user_fail, lambda v: v[3]),
                           (self._known_good, lambda v: v)):
            if len(table) > self.table_cap:
                keep = sorted(table.items(), key=lambda kv: age(kv[1]),
                              reverse=True)[: self.table_cap // 2]
                table.clear()
                table.update(keep)
        if len(self._banned) > self.table_cap:
            keep = sorted(self._banned.items(), key=lambda kv: kv[1],
                          reverse=True)[: self.table_cap]
            self._banned = dict(keep)

    def _too_big(self):
        return any(len(t) > self.table_cap for t in
                   (self._bucket, self._ip_fail, self._user_fail,
                    self._banned, self._known_good))

    # ---- connections ------------------------------------------------------

    def conn_open(self, ip):
        """Call when a connection is accepted. False = close it now."""
        now = time.time()
        with self._lock:
            self._prune(now)
            if ip not in self.trusted and self._banned.get(ip, 0) > now:
                return False
            if self._open_total >= self.max_connections:
                return False
            n = self._open.get(ip, 0)
            if ip not in self.trusted and n >= self.max_conn_per_ip:
                return False
            self._open[ip] = n + 1
            self._open_total += 1
            return True

    def conn_close(self, ip):
        with self._lock:
            n = self._open.get(ip, 0) - 1
            if n > 0:
                self._open[ip] = n
            else:
                self._open.pop(ip, None)
            self._open_total = max(0, self._open_total - 1)

    # ---- request rate -----------------------------------------------------

    def allow(self, ip):
        """Token bucket per IP. False = answer 429."""
        if ip in self.trusted:
            return True
        now = time.time()
        with self._lock:
            b = self._bucket.get(ip)
            if b is None:
                b = self._bucket[ip] = [self.burst, now, 0]
            b[0] = min(self.burst, b[0] + (now - b[1]) * self.rate)
            b[1] = now
            if b[0] >= 1:
                b[0] -= 1
                b[2] = max(0, b[2] - 1)
                return True
            b[2] += 1
            if b[2] >= self.abuse_strikes:   # kept hammering after 429s
                self._banned[ip] = now + self.ban_seconds
                b[2] = 0
            return False

    def is_banned(self, ip):
        with self._lock:
            return ip not in self.trusted and self._banned.get(ip, 0) > time.time()

    # ---- passwords ----------------------------------------------------------

    @staticmethod
    def _norm_user(user):
        return (str(user or "").strip().lower())[:128] or None

    def login_locked(self, ip, user=None):
        """Seconds until this IP / user may try a password again (0 = now)."""
        now = time.time()
        user = self._norm_user(user)
        with self._lock:
            wait = 0
            e = self._ip_fail.get(ip)
            if e and e[1] > now:
                wait = e[1] - now
            if user and ip not in self._known_good:
                e = self._user_fail.get(user)
                if e and e[1] > now:
                    wait = max(wait, e[1] - now)
            return int(wait + 0.999)

    def _bump(self, table, key, limit, base, now):
        e = table.get(key)
        if e is None or (e[1] <= now and now - e[3] > self.failure_memory):
            e = table[key] = [0, 0.0, 0, now]
        e[0] += 1
        e[3] = now
        if e[0] >= limit:
            # Each lockout is twice the last: 15 min, 30, 60, ... max 24 h.
            secs = min(self.max_lockout_seconds, base * (2 ** e[2]))
            e[1] = now + secs
            e[2] += 1
            e[0] = 0

    def login_failed(self, ip, user=None):
        now = time.time()
        user = self._norm_user(user)
        with self._lock:
            self._prune(now)
            # Loopback is NOT exempt here: behind a tunnel or proxy every
            # visitor looks like 127.0.0.1.
            self._bump(self._ip_fail, ip, self.ip_max_failures,
                       self.ip_lockout_seconds, now)
            if user:
                self._bump(self._user_fail, user, self.user_max_failures,
                           self.user_lockout_seconds, now)

    def login_ok(self, ip, user=None):
        now = time.time()
        user = self._norm_user(user)
        with self._lock:
            self._ip_fail.pop(ip, None)
            self._known_good[ip] = now
            if user:
                e = self._user_fail.get(user)
                if e and e[1] <= now:     # an active lock stays for other IPs
                    self._user_fail.pop(user, None)

    @contextlib.contextmanager
    def hash_slot(self, wait=2.0):
        """Run a slow password hash only if a slot frees up within `wait` s."""
        got = self._hash_slots.acquire(timeout=wait)
        try:
            yield got
        finally:
            if got:
                self._hash_slots.release()

    # ---- headers --------------------------------------------------------------

    @staticmethod
    def security_headers(https=False):
        h = [
            ("X-Content-Type-Options", "nosniff"),
            ("X-Frame-Options", "DENY"),
            ("Referrer-Policy", "same-origin"),
            ("Cross-Origin-Opener-Policy", "same-origin"),
            ("Permissions-Policy",
             "camera=(), microphone=(), geolocation=(), payment=(), usb=()"),
            # Leaves the page's own scripts and styles alone; blocks framing,
            # plugins, <base> hijacking and forms posting to other sites.
            ("Content-Security-Policy",
             "frame-ancestors 'none'; object-src 'none'; base-uri 'self'; "
             "form-action 'self'"),
        ]
        if https:
            h.append(("Strict-Transport-Security", "max-age=31536000"))
        return h


class GuardedServerMixin:
    """
    Put before ThreadingHTTPServer:  class S(GuardedServerMixin, ThreadingHTTPServer)

    Set `server.guard = WebGuard()`. If `server.ssl_context` (or
    `tls_context`) is set, accepted sockets are wrapped in TLS inside the
    worker thread with a handshake timeout, so a silent client can never
    stall the accept loop.
    """

    guard = None
    daemon_threads = True
    request_queue_size = 128
    handshake_timeout = 10
    socket_timeout = 30

    def _guard(self):
        if self.guard is None:
            self.guard = WebGuard()
        return self.guard

    def _tls(self):
        return getattr(self, "ssl_context", None) or getattr(self, "tls_context", None)

    def process_request(self, request, client_address):
        ip = client_address[0] if client_address else "?"
        if not self._guard().conn_open(ip):
            self._drop(request)
            return
        t = threading.Thread(target=self._guarded_thread,
                             args=(request, client_address), daemon=True)
        try:
            t.start()
        except RuntimeError:            # out of threads: refuse, don't crash
            self.guard.conn_close(ip)
            self._drop(request)

    def _guarded_thread(self, request, client_address):
        ip = client_address[0] if client_address else "?"
        try:
            try:
                request.settimeout(self.handshake_timeout)
            except OSError:
                pass
            ctx = self._tls()
            if ctx is not None and not isinstance(request, ssl.SSLSocket):
                try:
                    tls = ctx.wrap_socket(request, server_side=True)
                except (ssl.SSLError, OSError, ValueError):
                    self._drop(request)
                    return
                request = tls
            try:
                request.settimeout(self.socket_timeout)
            except OSError:
                pass
            try:
                self.finish_request(request, client_address)
            except Exception:
                self.handle_error(request, client_address)
            finally:
                self._drop(request)
        finally:
            self.guard.conn_close(ip)

    @staticmethod
    def _drop(sock):
        try:
            sock.close()
        except OSError:
            pass

    def handle_error(self, request, client_address):
        # Dropped, timed-out and garbage connections are normal on a public
        # address; don't print a traceback for each.
        pass


class GuardedHandlerMixin:
    """
    Put before BaseHTTPRequestHandler: class H(GuardedHandlerMixin, BaseHTTPRequestHandler)

    Adds: socket timeout, per-IP rate limit (429), Content-Length check (413),
    and security headers on every response.
    """

    timeout = 30                 # StreamRequestHandler puts this on the socket
    max_body = 1024 * 1024
    guard_https = None           # None = detect from the socket

    def _ip(self):
        return self.client_address[0] if self.client_address else "?"

    def _web_guard(self):
        g = getattr(self.server, "guard", None)
        if g is None:
            g = self.server.guard = WebGuard()
        return g

    def parse_request(self):
        if not super().parse_request():
            return False
        if not self._web_guard().allow(self._ip()):
            self.close_connection = True
            self._guard_reply(429, b"Too many requests. Slow down.",
                              [("Retry-After", "5")])
            return False
        raw = self.headers.get("Content-Length")
        if raw is not None:
            try:
                n = int(raw)
            except ValueError:
                n = -1
            if n < 0 or n > self.max_body:
                self.close_connection = True
                self._guard_reply(413, b"Request too large.")
                return False
        if self.headers.get("Transfer-Encoding"):
            # No chunked uploads: they get around the size check.
            self.close_connection = True
            self._guard_reply(411, b"Content-Length required.")
            return False
        return True

    def _guard_reply(self, code, body, extra=()):
        try:
            self.send_response(code)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Connection", "close")
            for k, v in extra:
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(body)
        except OSError:
            pass

    def end_headers(self):
        https = self.guard_https
        if https is None:
            https = isinstance(self.connection, ssl.SSLSocket)
        sent = b"".join(getattr(self, "_headers_buffer", []) or []).lower()
        for k, v in WebGuard.security_headers(https):
            if (k.lower() + ":").encode() not in sent:
                self.send_header(k, v)
        super().end_headers()


def harden_tls(ctx):
    """
    Strongest HTTPS that Safari, Firefox and Chrome all speak: TLS 1.3 only
    (AES-256-GCM / ChaCha20-Poly1305 / AES-128-GCM, always forward secret).

    If an old device cannot connect, export WEB_GUARD_ALLOW_TLS12=1 to also
    allow TLS 1.2, limited to ECDHE + AEAD ciphers (still forward secret).
    Returns the same context.
    """
    if os.environ.get("WEB_GUARD_ALLOW_TLS12", "").strip() in ("1", "true", "yes"):
        ctx.minimum_version = ssl.TLSVersion.TLSv1_2
        ctx.set_ciphers("ECDHE+AESGCM:ECDHE+CHACHA20:!aNULL:!MD5:!DSS:!SHA1")
    else:
        ctx.minimum_version = ssl.TLSVersion.TLSv1_3
    ctx.options |= getattr(ssl, "OP_NO_COMPRESSION", 0)
    ctx.options |= getattr(ssl, "OP_NO_RENEGOTIATION", 0)
    ctx.options |= getattr(ssl, "OP_CIPHER_SERVER_PREFERENCE", 0)
    return ctx
