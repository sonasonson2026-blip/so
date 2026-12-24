#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""تشخيص طرق يوتيوب (جولة 2): Cloudflare WARP + واجهات خارجية.

- WARP: wgcf (تسجيل مجاني بلا حساب) + wireproxy (SOCKS5 محلي).
  نجرّب yt-dlp عبره بعدة عملاء، ونتحقق من صلاحية روابط الوسائط (Range).
- روابط متعددة: نطبع فقط نتيجة مختصرة (بلا أسرار).
"""
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

VID = sys.argv[1] if len(sys.argv) > 1 else "fHLatXIpETM"
URL = "https://www.youtube.com/watch?v=" + VID
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/122 Safari/537.36"
HTTP = {"User-Agent": UA, "Accept-Language": "ar,en;q=0.8"}
PROXY = "socks5h://127.0.0.1:25344"


def last_line(s):
    s = (s or "").strip()
    return s.splitlines()[-1][:230] if s else ""


def run(cmd, timeout=90, env=None):
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout,
                           env=env)
        return r.returncode, (r.stdout or "").strip(), (r.stderr or "").strip()
    except subprocess.TimeoutExpired:
        return -9, "", "TIMEOUT"


def check_media(u, label):
    try:
        req = urllib.request.Request(u, headers={
            **HTTP, "Range": "bytes=0-2047"})
        with urllib.request.urlopen(req, timeout=30) as r:
            data = r.read(2048)
        print(f"    MEDIA {label}: HTTP {r.status} {r.headers.get('Content-Type')} "
              f"len={len(data)} cr={r.headers.get('Content-Range')} "
              f"head={data[:12].hex()}", flush=True)
        return True
    except urllib.error.HTTPError as e:
        print(f"    MEDIA {label}: HTTP {e.code} {e.read(100)!r}", flush=True)
    except Exception as e:
        print(f"    MEDIA {label}: {type(e).__name__} {str(e)[:100]}", flush=True)
    return False


def yt_cmd(client, *extra, proxy=None):
    cmd = [sys.executable, "-m", "yt_dlp", "--no-warnings", "--no-playlist",
           "--socket-timeout", "20", "--no-check-certificate",
           "--extractor-args", "youtube:player_client=" + client]
    if proxy:
        cmd += ["--proxy", proxy]
    cmd += list(extra)
    return cmd


print("=" * 64, flush=True)
print("time:", time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()), flush=True)


# ───────────────────────── 1) WARP ─────────────────────────
print("\n[1] Cloudflare WARP (wgcf + wireproxy)", flush=True)
rc, out, err = run(["bash", "-lc", """
set -e
mkdir -p /tmp/warp && cd /tmp/warp
curl -fsSL -m 120 -o wgcf https://github.com/ViRb3/wgcf/releases/download/v2.3.1/wgcf_2.3.1_linux_amd64
chmod +x wgcf
curl -fsSL -m 120 -o wp.tar.gz https://github.com/pufferffish/wireproxy/releases/download/v1.1.3/wireproxy_linux_amd64.tar.gz
tar xzf wp.tar.gz
ls -la
./wgcf register --accept-tos --name=gh-actions-probe 2>&1 | tail -3
./wgcf generate 2>&1 | tail -2
grep -q '^\\[Socks5\\]' wgcf-profile.conf || printf '\\n[Socks5]\\nBindAddress = 127.0.0.1:25344\\n' >> wgcf-profile.conf
./wireproxy -c wgcf-profile.conf -d -i 127.0.0.1:25346 2>&1 | tail -3 || true
sleep 3
ps aux | grep -c '[w]ireproxy'
echo WARP_UP
"""], timeout=280)
print("warp setup rc:", rc, flush=True)
print((out or "")[-800:], flush=True)
if rc != 0:
    print("warp setup err:", (err or "")[-800:], flush=True)

rc, out, err = run(["curl", "-sS", "-m", "30", "--socks5-hostname", "127.0.0.1:25344",
                    "https://api.ipify.org"], timeout=45)
print("warp ip check rc:", rc, "body:", (out or err)[:120], flush=True)
warp_ok = rc == 0 and re.match(r"^[0-9a-fA-F.:]+$", (out or "").strip() or "")

if warp_ok:
    print("\n[2] yt-dlp through WARP — simulate by client", flush=True)
    working = []
    for c in ["default", "android_vr", "web_embedded", "web_safari", "ios",
              "mweb", "tv", "tv_simply", "android", "tv_embedded"]:
        rc, out, err = run(yt_cmd(c, "--simulate", "--print",
                                  "%(title)s|%(duration)s|%(format_id)s",
                                  URL, proxy=PROXY), timeout=100)
        ok = rc == 0
        print(f"  warp {c:14s} rc={rc} {'OK ' if ok else 'ERR'} :: "
              f"{last_line(out if ok else err)}", flush=True)
        if ok:
            working.append(c)

    print("\n[3] media URL Range test through WARP", flush=True)
    # download URLs via proxy so they are bound to the WARP egress IP
    for c in working[:4]:
        rc, out, err = run(yt_cmd(
            c, "-f", "bv*[height<=240][ext=mp4]+ba[ext=m4a]/b[height<=240]/"
                    "bv*[height<=360]+ba/b", "--simulate", "--print", "urls",
            URL, proxy=PROXY), timeout=130)
        urls = [x.strip() for x in (out or "").splitlines()
                if x.strip().startswith("http")]
        print(f"  client={c}: urls={len(urls)} rc={rc} "
              f"{('err=' + last_line(err)) if rc else ''}", flush=True)
        for i, u in enumerate(urls[:2]):
            # fetch first bytes via the same proxy
            cmd = ["curl", "-sS", "-m", "30", "--socks5-hostname",
                   "127.0.0.1:25344", "-r", "0-2047", "-o", "/tmp/warp/part.bin",
                   "-w", "%{http_code} %{content_type} %{size_download}", u]
            rc2, o2, e2 = run(cmd, timeout=45)
            head = ""
            try:
                head = open("/tmp/warp/part.bin", "rb").read(8).hex()
            except Exception:
                pass
            print(f"    MEDIA {c}#{i}: rc={rc2} {o2} head={head} {e2[:100]}",
                  flush=True)

# ───────────────────────── 2) third-party APIs ─────────────────────────
print("\n[4] third-party API tests (direct from runner)", flush=True)


def post_form(url, data, timeout=25):
    body = urllib.parse.urlencode(data).encode()
    req = urllib.request.Request(url, data=body, headers={
        **HTTP, "Content-Type": "application/x-www-form-urlencoded",
        "X-Requested-With": "XMLHttpRequest", "Origin": "https://www.youtube.com"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.status, r.read(4000).decode("utf-8", "replace")


# old cobalt
for u in ["https://co.wuk.sh/api/json", "https://api.cobalt.tools/",
          "https://cobalt-api.kwiatekmiki.com/", "https://cobalt.tools/api/json"]:
    try:
        body = json.dumps({"url": URL, "vQuality": "240", "videoQuality": "240",
                           "isAudioOnly": False}).encode()
        req = urllib.request.Request(u, data=body, headers={
            **HTTP, "Content-Type": "application/json",
            "Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=20) as r:
            print("  cobalt", u, r.status, r.read(250).decode("utf-8", "replace").replace("\n", " "), flush=True)
    except urllib.error.HTTPError as e:
        print("  cobalt", u, "HTTP", e.code, e.read(180).decode("utf-8", "replace").replace("\n", " "), flush=True)
    except Exception as e:
        print("  cobalt", u, type(e).__name__, str(e)[:120], flush=True)

# y2mate analyze
try:
    st, txt = post_form("https://www.y2mate.com/mates/analyzeV2/ajax", {
        "k_query": URL, "k_page": "home", "hl": "en", "q_auto": "0"})
    print("  y2mate analyze:", st, txt[:280].replace("\n", " "), flush=True)
except Exception as e:
    print("  y2mate analyze:", type(e).__name__, str(e)[:140], flush=True)

# ssyoutube
try:
    st, txt = post_form("https://ssyoutube.com/api/convert", {"url": URL})
    print("  ssyoutube:", st, txt[:280].replace("\n", " "), flush=True)
except Exception as e:
    print("  ssyoutube:", type(e).__name__, str(e)[:140], flush=True)

# snapsave
try:
    st, txt = post_form("https://snapsave.app/action.php", {"url": URL})
    print("  snapsave:", st, txt[:280].replace("\n", " "), flush=True)
except Exception as e:
    print("  snapsave:", type(e).__name__, str(e)[:140], flush=True)

print("\nDONE", flush=True)
