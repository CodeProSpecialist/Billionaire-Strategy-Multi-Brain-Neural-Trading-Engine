"""Sign-in sessions for the robot dashboard: a login page, a session cookie, and a real logout.

A good login gets a random token in an HttpOnly, Secure cookie. Only the token's SHA-256 is
kept here (memory and dashboard_sessions.json, mode 0600), so the file cannot be used to sign
in. Logging out deletes that one session; other devices stay signed in. Every session is tied
to the login it was made with: changing the username or password signs every device out.
"""
import hashlib
import html
import json
import logging
import os
import secrets
import threading
import time

COOKIE = "__Host-dash"


def _h(s):
    return hashlib.sha256(s.encode()).hexdigest()


class Sessions:
    def __init__(self, path, hours=168, cap=200, clock=time.time):
        self.path, self.life, self.cap, self.now = path, int(hours * 3600), cap, clock
        self.lock = threading.Lock()
        try:
            with open(path) as fh:
                self.data = {str(k): (float(v[0]), str(v[1])) for k, v in json.load(fh).items()}
        except (OSError, ValueError, AttributeError, TypeError, IndexError, KeyError):
            self.data = {}

    def _save(self):
        tmp = self.path + ".tmp"
        try:
            with os.fdopen(os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as fh:
                json.dump(self.data, fh)
            os.replace(tmp, self.path)
        except OSError as exc:
            logging.warning("[dashboard] sessions not saved: %s", exc)

    def create(self, login_id):
        """New session; returns the Set-Cookie value."""
        token, now = secrets.token_urlsafe(32), self.now()
        with self.lock:
            live = sorted(((k, v) for k, v in self.data.items() if v[0] > now), key=lambda kv: kv[1][0])
            self.data = dict(live[-(self.cap - 1):])
            self.data[_h(token)] = (now + self.life, _h(login_id))
            self._save()
        return f"{COOKIE}={token}; Path=/; Max-Age={self.life}; Secure; HttpOnly; SameSite=Lax"

    def valid(self, cookie_header, login_id):
        with self.lock:
            return any((rec := self.data.get(_h(t))) is not None and rec[0] > self.now() and rec[1] == _h(login_id)
                       for t in _tokens(cookie_header))

    def end(self, cookie_header):
        """Log out: forget this browser's session. Returns the Set-Cookie value that clears it."""
        with self.lock:
            gone = [self.data.pop(_h(t), None) for t in _tokens(cookie_header)]
            if any(gone):
                self._save()
        return f"{COOKIE}=; Path=/; Max-Age=0; Secure; HttpOnly; SameSite=Lax"


def _tokens(header):
    # Split by hand: one odd cookie from another program on this host must not drop ours.
    out = []
    for part in str(header or "")[:8192].split(";"):
        k, _, v = part.strip().partition("=")
        if k == COOKIE and v:
            out.append(v)
    return out[:4]


def same_origin(headers):
    """False only when the browser says the form was posted from another site."""
    origin = headers.get("Origin")
    return not origin or origin.lower() == "https://" + str(headers.get("Host", "")).lower()


def login_page(message="", user=""):
    msg = f'<p class="m" role="alert">{html.escape(message)}</p>' if message else ""
    return ("""<!DOCTYPE html><html lang="en"><head><meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1"><title>Sign in · Billionaire Alpaca Robot</title>
<style>body{margin:0;min-height:100vh;display:grid;place-items:center;background:#0a0e15;color:#e6e9ef;
font:16px -apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif}
form{width:min(360px,calc(100vw - 32px));box-sizing:border-box;background:#131826;border:1px solid #2a3040;border-radius:10px;padding:22px}
h1{font-size:18px;margin:0 0 16px}label{display:block;color:#9aa4b2;font-size:14px;margin:12px 0 4px}
input{width:100%;box-sizing:border-box;font-size:16px;padding:11px;border-radius:6px;border:1px solid #2a3040;background:#0a0e15;color:#e6e9ef}
button{width:100%;margin-top:18px;padding:12px;font-size:16px;font-weight:600;border:0;border-radius:6px;background:#38bdf8;color:#04121c;cursor:pointer}
.m{margin:0;color:#fbbf24}</style></head><body><form method="post" action="/login">
<h1>Billionaire Alpaca Robot</h1>""" + msg + """
<label for="u">Username</label><input id="u" name="user" autocomplete="username" autocapitalize="none" autocorrect="off" required value=\"""" + html.escape(user, quote=True) + """\">
<label for="p">Password</label><input id="p" name="password" type="password" autocomplete="current-password" required>
<button>Sign in</button></form></body></html>""").encode()
