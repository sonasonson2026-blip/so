#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""إنشاء SESSION_STRING جديد عبر Railway.

• يقرأ data/tg_login.json {phone, password?, hash?}
• إن وُجد hash يعيد استخدامه (نجاة من إعادة تشغيل الخدمة)
• يجلب الكود من فرع GitHub باسم codes (بدون push على main)
"""
import json
import os
import subprocess
import time
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(ROOT, "data")
REQ = os.path.join(DATA, "tg_login.json")
LOCAL_CODE = os.path.join(DATA, "tg_login_code.json")
ST = os.path.join(DATA, "tg_login_status.json")
PUB = os.path.join(ROOT, "docs", "tg_status.json")
REPO_SLUG = "sonasnsn20262026-alt/Cima"
CODE_BRANCH = "codes"
CODE_PATH = "data/tg_login_code.txt"


def env(k, d=""):
    return (os.environ.get(k) or d).strip()


def git(*a):
    return subprocess.run(["git", "-C", ROOT, *a], capture_output=True, text=True, timeout=180)


def push(msg, extra=()):
    tok = env("GH_PAT")
    if not tok:
        return False
    git("config", "user.email", "shoof@local")
    git("config", "user.name", "shoof")
    git("add", "-A", "data", *extra)
    if git("diff", "--cached", "--quiet").returncode == 0:
        return True
    git("commit", "-q", "-m", msg)
    url = "https://x-access-token:%s@github.com/%s.git" % (tok, REPO_SLUG)
    r = git("push", "-q", url, "HEAD:main")
    if r.returncode != 0:
        git("pull", "--rebase", "-q", url, "main")
        r = git("push", "-q", url, "HEAD:main")
    return r.returncode == 0


def status(state, **kw):
    d = {"state": state, "ts": int(time.time())}
    d.update(kw)
    for path in (ST, PUB):
        try:
            json.dump(d, open(path, "w", encoding="utf-8"), ensure_ascii=False)
        except Exception:
            pass
    push("tg_login: " + state)
    print("STATE:", state, flush=True)


def fetch_code_from_github():
    tok = env("GH_PAT")
    if not tok:
        return ""
    url = "https://api.github.com/repos/%s/contents/%s?ref=%s" % (REPO_SLUG, CODE_PATH, CODE_BRANCH)
    try:
        req = urllib.request.Request(url, headers={"Authorization": "Bearer " + tok,
                                                  "Accept": "application/vnd.github.raw"})
        with urllib.request.urlopen(req, timeout=20) as r:
            return r.read().decode("utf-8", "replace").strip()
    except Exception:
        return ""


def main():
    if not os.path.exists(REQ):
        print("لا يوجد طلب تسجيل")
        return 1
    req = json.load(open(REQ, encoding="utf-8"))
    phone = (req.get("phone") or "").strip()
    password = (req.get("password") or "").strip()
    if not phone:
        return 1
    from pyrogram import Client
    import asyncio

    async def flow():
        cli = Client("shoof_login", api_id=int(env("API_ID")), api_hash=env("API_HASH"),
                     in_memory=True, no_updates=True)
        await cli.connect()
        chash = (req.get("hash") or "").strip()
        if chash:
            status("CODE_SENT", phone=phone, reused=True)
        else:
            sent = await cli.send_code(phone)
            chash = getattr(sent, "phone_code_hash", None)
            req["hash"] = chash
            json.dump(req, open(REQ, "w", encoding="utf-8"), ensure_ascii=False)
            status("CODE_SENT", phone=phone, reused=False)
        seen = set()
        end = time.time() + 60 * 60
        while time.time() < end:
            raw = ""
            # PULL_IN_LOOP: نجلب أي كود جديد يُدفع إلى main دون إعادة تشغيل
            try:
                git("pull", "--rebase", "-q", "origin", "main")
            except Exception:
                pass
            STALE_AFTER = 360
            if os.path.exists(LOCAL_CODE):
                try:
                    d = json.load(open(LOCAL_CODE, encoding="utf-8"))
                    age = time.time() - float(d.get("ts") or 0)
                    if age < STALE_AFTER:
                        raw = str(d.get("code") or "").strip()
                except Exception:
                    pass
            if not raw:
                raw = fetch_code_from_github()
            code = "".join(ch for ch in raw if ch.isdigit())
            pw = password
            if code and code not in seen and len(code) >= 4:
                seen.add(code)
                try:
                    try:
                        await cli.sign_in(phone, phone_code_hash=chash, phone_code=code)
                    except Exception as e:
                        if "PASSWORD" in type(e).__name__.upper() or "PASSWORD" in str(e).upper():
                            if not pw:
                                status("NEED_PASSWORD")
                                time.sleep(10)
                                continue
                            await cli.check_password(pw)
                        else:
                            raise
                    me = await cli.get_me()
                    sess = await cli.export_session_string()
                    sec = {"SESSION_STRING": sess, "GH_PAT": env("GH_PAT"),
                           "API_ID": env("API_ID"), "API_HASH": env("API_HASH"),
                           "KAGGLE_API_TOKEN": env("KAGGLE_API_TOKEN"),
                           "CHANNEL_ID": env("CHANNEL_ID") or "-1003538733863"}
                    json.dump(sec, open(os.path.join(ROOT, "secrets.json"), "w"),
                              ensure_ascii=False, indent=1)
                    for p in (REQ, LOCAL_CODE):
                        try:
                            os.remove(p)
                        except Exception:
                            pass
                    status("SESSION_OK", uid=getattr(me, "id", 0),
                           user=getattr(me, "username", None) or "")
                    await cli.disconnect()
                    return
                except Exception as e:
                    msg = (type(e).__name__ + ": " + str(e))[:200]
                    print("✗", msg, flush=True)
                    if "EXPIRED" in str(e).upper():
                        sent = await cli.send_code(phone)
                        req["hash"] = getattr(sent, "phone_code_hash", None)
                        json.dump(req, open(REQ, "w", encoding="utf-8"), ensure_ascii=False)
                        chash = req["hash"]
                        status("CODE_RESENT", err=msg)
                    else:
                        status("CODE_REJECTED", err=msg)
            time.sleep(10)
        status("TIMEOUT")
        await cli.disconnect()

    asyncio.run(flow())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
