"""Dashboard sign-in, session and log out, run against the robot's own request handler
over real HTTPS. Run: python3 -m pytest -q test_dashboard_login.py  (no Alpaca account needed)"""
import ast
import http.client
import json
import logging
import os
import ssl
import subprocess
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlencode

import pytest

import dash_session as ds

HERE = Path(__file__).resolve().parent
ROBOT = max(HERE.glob("billionaire_strategy_*_robot_v*.py"))


def load_robot_parts():
    """The robot's login functions and page server, without importing the whole robot."""
    src = ROBOT.read_text()
    start = src.index("_DASH_USER = None")
    end = src.index("if _DASHBOARD_TOKEN:\n    logging.info")
    ns = {"os": os, "json": json, "time": time, "logging": logging, "threading": threading, "__file__": str(ROBOT)}
    exec(compile(src[start:end], "login", "exec"), ns)
    for node in ast.walk(ast.parse(src)):
        if isinstance(node, ast.FunctionDef) and node.name == "_start_https_page_server":
            exec(compile(ast.Module([node], []), "server", "exec"), ns)
    return ns


def serve(tmp_path, page=b"<html>robot page</html>"):
    ns = load_robot_parts()
    ns["_DASH_USER"], ns["_DASH_HASH"] = "david", ns["_dash_hash_password"]("right horse", rounds=600_000)
    ns["_DASH_SESSIONS"] = ds.Sessions(str(tmp_path / "s.json"))
    crt, key = tmp_path / "c.pem", tmp_path / "k.pem"
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-subj", "/CN=localhost",
                    "-keyout", key, "-out", crt], check=True, capture_output=True)
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(crt, key)
    cmds = []
    owner = SimpleNamespace(_MAX_MSG_BYTES=65536, host="127.0.0.1", port=0, _cmd_lock=threading.Lock(),
                            _handle_message=cmds.append, _ca_der_bytes=lambda: None, _setup_page_bytes=lambda: b"setup",
                            _state_bytes=lambda: b'{"type":"state"}', _page_bytes=lambda: (200, page))
    ns["_start_https_page_server"](owner, ctx)
    return SimpleNamespace(ns=ns, port=owner._httpd.server_address[1], httpd=owner._httpd, cmds=cmds)


@pytest.fixture
def site(tmp_path):
    s = serve(tmp_path)

    def req(method, path, body=None, cookie=None, **headers):
        c = http.client.HTTPSConnection("127.0.0.1", s.port, context=ssl._create_unverified_context(), timeout=20)
        h = {k.replace("_", "-"): v for k, v in headers.items()}
        if cookie:
            h["Cookie"] = cookie
        if isinstance(body, dict):
            body, h["Content-Type"] = urlencode(body), "application/x-www-form-urlencoded"
        c.request(method, path, body, h)
        r = c.getresponse()
        out = SimpleNamespace(code=r.status, body=r.read().decode(), headers=r.headers)
        c.close()
        return out

    s.req = req
    s.login = lambda pw="right horse": req("POST", "/login", {"user": "david", "password": pw})
    yield s
    s.httpd.shutdown()


def cookie_of(r):
    return r.headers["Set-Cookie"].split(";")[0]


def test_nothing_without_sign_in(site):
    assert (site.req("GET", "/").code, site.req("GET", "/").headers["Location"]) == (303, "/login")
    assert site.req("GET", "/api/state").code == 401
    r = site.req("POST", "/api/cmd", '{"type":"sell_all"}')
    assert r.code == 401 and not site.cmds
    basic = "Basic ZGF2aWQ6cmlnaHQgaG9yc2U="     # david:right horse, as an old browser tab resends it
    assert site.req("GET", "/api/state", Authorization=basic).code == 401
    assert "WWW-Authenticate" not in r.headers
    assert 'type="password"' in site.req("GET", "/login").body


def test_sign_in_use_and_log_out(site):
    r = site.login()
    assert r.code == 303 and r.headers["Location"] == "/"
    for flag in ("Secure", "HttpOnly", "SameSite=Lax", "Max-Age=604800"):
        assert flag in r.headers["Set-Cookie"]
    a, b = cookie_of(r), cookie_of(site.login())
    assert "robot page" in site.req("GET", "/", cookie=a).body
    assert site.req("GET", "/api/state", cookie="odd={x}; " + a).code == 200
    assert site.req("POST", "/api/cmd", '{"type":"x"}', cookie=a).code == 200 and site.cmds == [{"type": "x"}]
    out = site.req("POST", "/logout", "", cookie=a)
    assert out.headers["Location"] == "/login" and "Max-Age=0" in out.headers["Set-Cookie"]
    assert site.req("GET", "/api/state", cookie=a).code == 401      # the old cookie is dead on the server
    assert site.req("GET", "/api/state", cookie=b).code == 200      # the other device stays signed in


def test_other_sites_cannot_post(site):
    a = cookie_of(site.login())
    evil = {"Origin": "https://evil.example"}
    assert site.req("POST", "/api/cmd", '{"type":"sell_all"}', cookie=a, **evil).code == 401 and not site.cmds
    assert site.req("POST", "/logout", "", cookie=a, **evil).code == 403
    assert site.req("GET", "/api/state", cookie=a).code == 200


def test_wrong_password_locks(site):
    for _ in range(5):
        r = site.login("wrong")
        assert r.code == 401 and "Wrong username" in r.body and "Set-Cookie" not in r.headers
    r = site.login()
    assert r.code == 429 and "Try again in 15 minutes" in r.body


def test_username_is_escaped(site):
    r = site.req("POST", "/login", {"user": '"><script>x', "password": "p"})
    assert "<script>x" not in r.body


def test_sessions_survive_restart_expire_and_follow_the_login(tmp_path):
    t = [1000.0]
    p = str(tmp_path / "s.json")
    s = ds.Sessions(p, hours=1, clock=lambda: t[0])
    full = s.create("david:h1")
    c = full.split(";")[0]
    assert c.split("=")[1] not in Path(p).read_text() and (os.stat(p).st_mode & 0o777) == 0o600
    again = ds.Sessions(p, hours=1, clock=lambda: t[0])
    assert again.valid(c, "david:h1") and not again.valid(c, "david:h2")
    t[0] += 3601
    assert not again.valid(c, "david:h1")
    Path(p).write_text("[broken")
    assert not ds.Sessions(p).valid(c, "david:h1")
