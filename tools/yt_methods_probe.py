#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""تشخيص طرق الوصول إلى يوتيوب من مشغّل GitHub Actions (بدون أسرار).

يجرّب:
  1) yt-dlp مباشرةً بعدة عملاء YouTube.
  2) yt-dlp عبر Tor (إن توفر SOCKS 127.0.0.1:9050).
  3) اختبار تحميل أول 1KB من روابط الوسائط الناتجة للتأكد أنها ليست 403.
  4) واجهات Piped/Invidious العامة (قائمة قصيرة) واختبار روابط البث منها.

الاستخدام: python tools/yt_methods_probe.py [VIDEO_ID]
"""
import json
import os
import socket
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request

VID = sys.argv[1] if len(sys.argv) > 1 else "fHLatXIpETM"
URL = "https://www.youtube.com/watch?v=" + VID
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/122 Safari/537.36"
HTTP = {"User-Agent": UA, "Accept-Language": "ar,en;q=0.8"}


def last_line(s):
    s = (s or "").strip()
    return s.splitlines()[-1][:220] if s else ""


def run(cmd, timeout=75):
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=150)
        return r.returncode, (r.stdout or "").strip(), (r.stderr or "").strip()
    except subprocess.TimeoutExpired:
        return -9, "", "TIMEOUT"


def check_url(u, label):
    """GET with Range: bytes=0-1023 — returns (status, ctype, len)."""
    try:
        req = urllib.request.Request(u, headers={**HTTP, "Range": "bytes=0-1023"})
        with urllib.request.urlopen(req, timeout=30) as r:
            data = r.read(1024)
            print(f"    MEDIA {label}: HTTP {r.status} {r.headers.get('Content-Type')} "
                  f"len={len(data)} cr={r.headers.get('Content-Range')} head={data[:8].hex()}",
                  flush=True)
            return r.status
    except urllib.error.HTTPError as e:
        print(f"    MEDIA {label}: HTTP {e.code} {e.read(120)!r}", flush=True)
    except Exception as e:
        print(f"    MEDIA {label}: {type(e).__name__} {str(e)[:100]}", flush=True)
    return 0


print("=" * 60, flush=True)
print("python:", sys.version.split()[0], flush=True)
rc, out, err = run([sys.executable, "-m", "yt_dlp", "--version"], timeout=30)
print("yt-dlp:", (out or err)[:80], flush=True)

print("\n[1] yt-dlp direct — individual clients", flush=True)
clients = ["default", "android_vr", "web_embedded", "web_safari", "ios", "mweb",
           "tv", "tv_simply", "web", "android", "web_creator", "web_music"]
working = []
for c in clients:
    cmd = [sys.executable, "-m", "yt_dlp", "--simulate", "--no-warnings",
           "--no-playlist", "--socket-timeout", "15", "--no-check-certificate",
           "--print", "%(title)s|%(duration)s|%(format_id)s"]
    if c != "default":
        cmd += ["--extractor-args", "youtube:player_client=" + c]
    cmd += [URL]
    rc, out, err = run(cmd, timeout=90)
    ok = rc == 0
    line = last_line(out if ok else err)
    print(f"  {c:14s} rc={rc} {'OK ' if ok else 'ERR'} :: {line}", flush=True)
    if ok:
        working.append(c)


def test_media(client, proxy=None):
    label = client + ("+tor" if proxy else "")
    cmd = [sys.executable, "-m", "yt_dlp", "--no-warnings", "--no-playlist",
           "--socket-timeout", "20", "--no-check-certificate",
           "-f", "bv*[height<=240][ext=mp4]+ba[ext=m4a]/b[height<=240]/bv*[height<=360]+ba/18/best",
           "--print", "urls", "--simulate"]
    if client != "default":
        cmd += ["--extractor-args", "youtube:player_client=" + client]
    if proxy:
        cmd += ["--proxy", proxy]
    cmd += [URL]
    rc, out, err = run(cmd, timeout=120)
    if rc != 0:
        print(f"    URLS {label}: rc={rc} {last_line(err)}", flush=True)
        return
    urls = [x.strip() for x in out.splitlines() if x.strip().startswith("http")]
    print(f"    URLS {label}: {len(urls)} urls", flush=True)
    for i, u in enumerate(urls[:3]):
        check_url(u, f"{label}#{i}")


print("\n[2] media URL test for working direct clients", flush=True)
for c in (working or ["default"])[:3]:
    test_media(c)

print("\n[3] Tor test", flush=True)
s = socket.socket()
s.settimeout(2)
tor_ok = False
try:
    s.connect(("127.0.0.1", 9050))
    tor_ok = True
except Exception as e:
    print("  tor socks not available:", type(e).__name__, flush=True)
finally:
    s.close()
if tor_ok:
    proxy = "socks5h://127.0.0.1:9050"
    for c in ["default", "android_vr", "web_embedded", "tv", "ios"]:
        cmd = [sys.executable, "-m", "yt_dlp", "--simulate", "--no-warnings",
               "--no-playlist", "--socket-timeout", "25", "--no-check-certificate",
               "--proxy", proxy, "--print", "%(title)s|%(duration)s|%(format_id)s"]
        if c != "default":
            cmd += ["--extractor-args", "youtube:player_client=" + c]
        cmd += [URL]
        rc, out, err = run(cmd, timeout=120)
        ok = rc == 0
        print(f"  tor {c:12s} rc={rc} {'OK ' if ok else 'ERR'} :: "
              f"{last_line(out if ok else err)}", flush=True)
        if ok and c in ("android_vr", "default"):
            test_media(c, proxy)

print("\n[4] Piped / Invidious public APIs", flush=True)
instances = [
    ("piped", "https://pipedapi.kavin.rocks"),
    ("piped", "https://pipedapi.adminforge.de"),
    ("piped", "https://pipedapi.leptons.xyz"),
    ("piped", "https://pipedapi.ducks.party"),
    ("piped", "https://pipedapi.reallyaweso.me"),
    ("inv", "https://yewtu.be"),
    ("inv", "https://inv.nadeko.net"),
    ("inv", "https://invidious.nerdvpn.de"),
    ("inv", "https://invidious.materialio.us"),
    ("inv", "https://invidious.f5.si"),
    ("inv", "https://inv.tux.pizza"),
]
for kind, base in instances:
    u = (f"{base}/streams/{VID}" if kind == "piped" else f"{base}/api/v1/videos/{VID}")
    try:
        req = urllib.request.Request(u, headers=HTTP)
        with urllib.request.urlopen(req, timeout=20) as r:
            d = json.loads(r.read())
        if kind == "piped":
            vs = d.get("videoStreams") or []
            als = d.get("audioStreams") or []
            print(f"  {kind} {base}: OK title={str(d.get('title'))[:50]!r} "
                  f"v={len(vs)} a={len(als)}", flush=True)
            for x in vs[:2]:
                check_url(x.get("url", ""), f"{base} video")
            for x in als[:1]:
                check_url(x.get("url", ""), f"{base} audio")
        else:
            fs = d.get("formatStreams") or []
            af = d.get("adaptiveFormats") or []
            print(f"  {kind} {base}: OK title={str(d.get('title'))[:50]!r} "
                  f"muxed={len(fs)} adaptive={len(af)}", flush=True)
            for x in fs[:2]:
                check_url(x.get("url", ""), f"{base} muxed")
    except urllib.error.HTTPError as e:
        print(f"  {kind} {base}: HTTP {e.code}", flush=True)
    except Exception as e:
        print(f"  {kind} {base}: {type(e).__name__} {str(e)[:90]}", flush=True)

print("\nDONE", flush=True)
