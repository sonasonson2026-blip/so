"""
downloader.py v60 — بدون متصفح (browserless)
══════════════════════════════════════════════════════════════════════════════
★ v60 (بديل SeleniumBase/Xvfb/CDP):
    - استخراج روابط m3u8 عبر extractor.py (curl_cffi + Dean unpacker).
    - تنزيل المقاطع (.ts) عبر curl_cffi مباشرةً (impersonate=safari17_0) —
      لأن yt-dlp و ffmpeg يحصلان على 403 من شبكات CDN المحمية (hotlink).
    - فحص سريع لأول مقطع لكل مرشّح: إن حُجب (403) نتخطّى المرشّح فوراً
      وننتقل للسيرفر التالي (يمنع تعليق التنزيل).
    - تنزيل متزامن (ThreadPoolExecutor) ثم دمج ثنائي + remux عبر ffmpeg.
    - ★ ضغط سريع بمرور واحد: 240p / CRF=28 / ultrafast / threads تلقائي،
      مع maxrate محسوب من المدة والحد الأقصى (100MB) لضمان الحجم من أول مرة.
      + تخطّي إعادة الترميز (remux -c copy) إذا كان المصدر ≤ الحد.

لماذا curl_cffi وليس yt-dlp/ffmpeg؟
    شبكات مثل cdn-vids.xyz و cdnz.quest تسمح بجلب ملفات m3u8 (playlists) لكنها
    تحجب ملفات .ts عبر بصمة TLS/HTTP. curl_cffi مع impersonation يحاكي بصمة
    متصفح حقيقي فيتجاوز الحجب، بينما yt-dlp/ffmpeg يُرفضان بـ 403.
"""

import os
import re
import json
import shutil
import signal
import subprocess
import tempfile
import threading
import time
import urllib.parse
from pathlib import Path
from urllib.parse import urlparse, urljoin
from concurrent.futures import ThreadPoolExecutor, as_completed

from curl_cffi import requests as cffi

from config import config, MEDIA_DIR
import extractor as EX
import methods
import resolver as RES

# ★ فك تشفير HLS (AES-128) — بعض السيرفرات تُشفّر المقاطع
try:
    from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
    _HAVE_CRYPTO = True
except Exception:
    _HAVE_CRYPTO = False

MIN_SIZE = 100 * 1024
UA = EX.UA

# ★ بروكسي (اختياري) لتجاوز حجب الـCDN لعناوين مراكز البيانات
_PROXIES = config.proxy_map()

# ★ مجلد عيّنات التشخيص (تُرفع كـ artifact عند فشل تحقق الوسائط)
DIAG_DIR = MEDIA_DIR / "_diag"

# ★ سجل العمليات الجارية لكل خيط: نوقف فقط عمليات الحلقة المتأخرة (yt-dlp/ffmpeg)
#   بدل pkill العام الذي كان يقتل عمليات الحلقات الأخرى أثناء التوازي.
_PROC_LOCK = threading.Lock()
_ACTIVE_PROCS = {}


def _kill_proc(p):
    try:
        os.killpg(os.getpgid(p.pid), signal.SIGKILL)
    except Exception:
        try:
            p.kill()
        except Exception:
            pass


def _run_cmd(cmd, timeout):
    """بديل subprocess.run: يسجّل العملية بخيطها ويعيد (rc, stdout, stderr)."""
    try:
        p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                             text=True, errors="replace", start_new_session=True)
    except Exception as e:
        return -1, "", str(e)
    tid = threading.get_ident()
    with _PROC_LOCK:
        _ACTIVE_PROCS.setdefault(tid, set()).add(p)
    try:
        out, err = p.communicate(timeout=timeout)
        return p.returncode, out or "", err or ""
    except subprocess.TimeoutExpired:
        _kill_proc(p)
        try:
            out, err = p.communicate(timeout=10)
        except Exception:
            out, err = "", "TIMEOUT"
        return -9, out or "", (err or "") + "\nTIMEOUT"
    finally:
        with _PROC_LOCK:
            _ACTIVE_PROCS.get(tid, set()).discard(p)


def _kill_thread_procs(tid):
    """يوقف عمليات الخيط المحدّد فقط (تُستدعى عند انتهاء مهلة الحلقة)."""
    with _PROC_LOCK:
        procs = list(_ACTIVE_PROCS.get(tid) or ())
    for p in procs:
        _kill_proc(p)


def _cffi_get(url, **kw):
    """cffi.get مع بروكسي مُنطَّق حسب المضيف (PROXY_HOSTS) — لا تمرّ كل الطلبات عبر Tor."""
    if "proxies" not in kw:
        kw["proxies"] = config.proxy_map_for(url)
    return cffi.get(url, **kw)


def _tor_newnym():
    """★ تدوير دائرة Tor (SIGNAL NEWNYM) للحصول على مخرج جديد عند تكرار الفشل."""
    try:
        import socket
        s = socket.create_connection(("127.0.0.1", 9051), timeout=5)
        try:
            s.sendall(b'AUTHENTICATE ""\r\nSIGNAL NEWNYM\r\nQUIT\r\n')
            data = s.recv(512)
        finally:
            s.close()
        ok = b"250" in data
        print(f"      🧅 تدوير دائرة Tor: {'✅' if ok else '⚠️'}", flush=True)
        return ok
    except Exception as e:
        print(f"      🧅 تعذّر تدوير Tor: {str(e)[:80]}", flush=True)
        return False


MIN_HEIGHT = int(os.environ.get("MIN_HEIGHT", "240") or "240")  # 240p سقف (أصغر variant متاح)

SEG_WORKERS = int(os.environ.get("SEG_WORKERS", "128") or "128")  # ★ اتصالات متوازية (مقطع كامل/اتصال)
SEG_CHUNK = int(os.environ.get("SEG_CHUNK", "0") or "0")          # ★ >0: تنزيل مجزّأ، 0: مقطع كامل لكل اتصال
SEG_WAVE = int(os.environ.get("SEG_WAVE", "128") or "128")        # ★ مقاطع لكل موجة (ضبط الذاكرة)
SEG_TIMEOUT = int(os.environ.get("SEG_TIMEOUT", "120") or "120")  # مهلة النطاق الواحد
SEG_RETRIES = int(os.environ.get("SEG_RETRIES", "3") or "3")      # محاولات النطاق
PROXY_SEG_WORKERS = int(os.environ.get("PROXY_SEG_WORKERS", "6") or "6")  # ★ سقف الاتصالات عند المرور بـTor
SEG_FILL_ROUNDS = int(os.environ.get("SEG_FILL_ROUNDS", "3") or "3")      # ★ جولات إكمال المقاطع الناقصة
SEG_AUTOSTOP = float(os.environ.get("SEG_AUTOSTOP_SEC", "0") or "0")     # ★ (ثوانٍ) إيقاف ناعم اختياري
PROBE_TIMEOUT = int(os.environ.get("PROBE_TIMEOUT", "30") or "30")  # مهلة فحص أول مقطع
PROBE_IMPERSONATE = "safari17_0"
# Try multiple impersonations for segment downloads (some CDNs block specific fingerprints)
IMPERSONATIONS = ["safari17_0", "chrome124", "chrome120", "chrome110"]

# ★ تخزين مؤقت لنتائج فحص السيرفرات (host+referer) لتفادي تكرار الفحص المحجوب
#   يوفّر ~20s لكل حلقة عندما يكون السيرفر الأول محجوباً.
_PROBE_CACHE = {}
_PROBE_LOCK = threading.Lock()

# ★ أفضل بصمة (impersonation) عملت لكل host — تُتعلَّم وتُحفظ في سجلّ الطرق
_GOOD_IMP = {}

# ★ إشارة الحجب الجغرافي: تُرفع عندما يحجب السيرفر كل المقاطع (403/timeout).
#   يقرأها dlup ليقرّر: حجب جغرافي ⇒ تأجيل (توقّف) | فشل دائم ⇒ متابعة.
#   (thread-local: كل خيط تنزيل له إشارته — لا سباق بين الخيوط المتوازية)
_LAST_GEBLOCK = threading.local()


def geblock_raised() -> bool:
    """هل كان آخر تنزيل محجوباً جغرافياً؟ (في الخيط الحالي)."""
    return bool(getattr(_LAST_GEBLOCK, "raised", False))


def failure_reason() -> str:
    """سبب آخر فشل: 'geoblock' | 'gone' | '' (في الخيط الحالي)."""
    return getattr(_LAST_GEBLOCK, "reason", "") or ""


def _clear_geblock():
    _LAST_GEBLOCK.raised = False
    _LAST_GEBLOCK.reason = ""


def _mark_geblock():
    _LAST_GEBLOCK.raised = True
    _LAST_GEBLOCK.reason = "geoblock"


def _mark_permanent():
    """★ فشل دائم (الملف منتهٍ/محذوف) يلغي إشارة الحجب — الأولوية للتخطّي
    على التأجيل: حجب + ملف منتهٍ معاً ⇒ نتخطّى ونكمل بدل إيقاف السكربت."""
    _LAST_GEBLOCK.raised = False
    _LAST_GEBLOCK.reason = "gone"


def _imps_for(host: str):
    """ترتيب البصمات لهذا الـhost: المُتعلَّم/التجاوز أولاً ثم الافتراضي."""
    try:
        return methods.impersonations_for(host, IMPERSONATIONS)
    except Exception:
        return list(IMPERSONATIONS)

# ★ قفل الضغط: يضمن ترميزاً واحداً في كل مرة (يمنع تنافس CPU/الذاكرة عند التوازي)
_COMPRESS_LOCK = threading.Lock()

# مواقع يدعمها yt-dlp مباشرةً (embed كامل، ليست m3u8 خام)
_YTDLP_HOSTS = ("ok.ru", "vk.com", "vkvideo", "dailymotion.com",
                "youtube.com", "youtu.be", "rutube.ru")


def _safe(n):
    return re.sub(r'[\\/:*?"<>|]', "_", n).strip()[:120]


def _origin(u):
    try:
        return f"{urlparse(u).scheme}://{urlparse(u).netloc}"
    except Exception:
        return ""


def _same_host(a, b):
    try:
        return bool(a) and bool(b) and \
            urlparse(a).netloc.lower() == urlparse(b).netloc.lower()
    except Exception:
        return False


def _ffmpeg():
    try:
        if subprocess.run(["ffmpeg", "-version"], capture_output=True,
                          timeout=5).returncode == 0:
            return "ffmpeg"
    except Exception:
        pass
    try:
        import imageio_ffmpeg
        return imageio_ffmpeg.get_ffmpeg_exe()
    except Exception:
        pass
    return "ffmpeg"


def _is_valid_url(url):
    if not url:
        return False
    u = url.lower()
    bad = ["/moslslat.php", "/topvideos.php", "/all-series.php",
           "?cat=", "/category/"]
    for b in bad:
        if b in u:
            return False
    return ("youtube.com/watch" in u or "youtu.be/" in u or "modablaj-" in u or "/video/" in u or
            ("see.php" in u and "vid=" in u) or
            ("watch.php" in u and "vid=" in u) or
            ("/watch/" in u and ".php" not in u) or
            ("egybest" in u or "egybesstt" in u) or
            (("larooza" in u or "laroz" in u) and "vid=" in u) or
            "embed.php" in u)


def _is_ytdlp_site(embed_url):
    h = urlparse(embed_url).netloc.lower()
    return any(x in h for x in _YTDLP_HOSTS)


# ══════════════════════════════════════════════════════════════════════════════
# تنزيل المقاطع عبر curl_cffi
# ══════════════════════════════════════════════════════════════════════════════
def _seg_headers(embed, seg_url=None):
    h = {
        "Accept": "*/*",
        # ★ لا نرسل User-Agent الافتراضي للبصمة (Safari) — الـCDN يرفضه بـ403.
        #   «Mozilla/5.0» العام يعمل (مُختبر). ونتجنّب Accept-Language أيضاً
        #   لأنّه يثير 403 على بعض عقد cdn-vids.
        "User-Agent": "Mozilla/5.0",
    }
    if embed:
        h["Referer"] = embed
        # Don't set Origin for cross-origin segment requests (can trigger 403 on some CDNs)
        if seg_url:
            try:
                if urlparse(seg_url).netloc == urlparse(embed).netloc:
                    h["Origin"] = _origin(embed)
            except Exception:
                pass
        else:
            h["Origin"] = _origin(embed)
    return h


def _media_get(url, embed, session=None):
    """
    ★ جلب m3u8 (master/variant) بترويسات المقاطع الموثوقة (User-Agent عام بلا
    Accept-Language) — لأن EX.http_get يرسل بصمة Safari + Accept-Language
    فيرفضها CDN بـ403 الآن.
    """
    # ★ نستخدم دائماً cffi.get على مستوى الوحدة لضمان تطبيق بصمة TLS
    #   (impersonate). جلسة بلا impersonate لا تطبّق البصمة → 403 من CDN.
    getter = _cffi_get
    host = methods.host_of(url)
    last = None
    ck = _cookie_header(session) if session is not None else ""
    for imp in _imps_for(host):
        try:
            r = getter(url, headers=_seg_headers(embed, seg_url=url),
                       cookies=_parse_cookies(ck) if ck else None,
                       impersonate=imp, timeout=30, verify=False)
            if r.status_code < 400 and len(r.content) > 0:
                _GOOD_IMP[host] = imp
                return r
            last = r
        except Exception:
            continue
    # ★ FALLBACK_PLAIN_CHROME: بعض عقد okhd/okprimeone ترفض بصمات Safari
    #   وتقبل chrome + Referer فقط (مُختبر على cdn3.okprimeone.site).
    for imp in ("chrome", "chrome124", None):
        try:
            kw = dict(headers=_seg_headers(embed, seg_url=url),
                      timeout=30, verify=False)
            if imp:
                kw["impersonate"] = imp
            r = getter(url, **kw)
            if r.status_code < 400 and len(r.content) > 0:
                _GOOD_IMP[host] = imp or "plain"
                return r
            last = r
        except Exception:
            continue
    return last


def _resolve_media(m3u8_url, embed, session=None):
    """يجلب master m3u8، يختار أصغر variant ≥360p، ويعيد (media_url, [segs], [keys])."""
    r = _media_get(m3u8_url, embed, session)
    if not r or r.status_code >= 400 or not r.text:
        return None, [], []
    txt = r.text

    if "#EXT-X-STREAM-INF" in txt:
        v = _pick_smallest_variant(txt, m3u8_url, min_height=MIN_HEIGHT)
        if v:
            m3u8_url = v
            r = _media_get(m3u8_url, embed, session)
            if not r or r.status_code >= 400 or not r.text:
                return None, [], []
            txt = r.text

    base = m3u8_url.rsplit("/", 1)[0]
    segs, keys = _parse_media_playlist(txt, base)
    return m3u8_url, segs, keys


# ══════════════════════════════════════════════════════════════
# ★ فك تشفير HLS AES-128
# ══════════════════════════════════════════════════════════════
_KEY_ATTR_RE = re.compile(r'([A-Za-z0-9\-]+)=("[^"]*"|[^,]*)')
_key_cache = {}


def _parse_attrs(s):
    d = {}
    for k, v in _KEY_ATTR_RE.findall(s or ""):
        v = v.strip()
        if len(v) >= 2 and v[0] == '"' and v[-1] == '"':
            v = v[1:-1]
        d[k.upper()] = v
    return d


def _parse_media_playlist(txt, base):
    """
    يحلّل media playlist ويعيد (segs, keys):
      segs[i] = رابط المقطع، keys[i] = dict(uri, iv, seq, method) أو None.
    يدعم #EXT-X-KEY:METHOD=AES-128 مع تدوير المفاتيح.
    """
    segs, keys = [], []
    cur = None
    seq = 0
    m = re.search(r'#EXT-X-MEDIA-SEQUENCE:\s*(\d+)', txt)
    if m:
        try:
            seq = int(m.group(1))
        except Exception:
            seq = 0

    for line in txt.splitlines():
        l = line.strip()
        if not l:
            continue
        if l.startswith("#EXT-X-KEY"):
            attrs = _parse_attrs(l.split(":", 1)[1])
            method = (attrs.get("METHOD") or "").upper()
            if method == "AES-128" and attrs.get("URI"):
                uri = attrs["URI"]
                if not uri.startswith("http"):
                    uri = urljoin(base + "/", uri)
                cur = {"uri": uri, "iv": attrs.get("IV", ""),
                       "method": method, "seq": seq}
            else:
                cur = None
        elif l.startswith("#"):
            continue
        else:
            segs.append(l if l.startswith("http") else urljoin(base + "/", l))
            keys.append(dict(cur) if cur else None)
            if keys[-1] is not None:
                keys[-1]["seq"] = seq
            seq += 1
    return segs, keys


def _fetch_key(uri, embed, session=None):
    """يجلب مفتاح AES-128 (16 بايت) مع تخزين مؤقت."""
    if not uri:
        return None
    if uri in _key_cache:
        return _key_cache[uri]
    # ★ نستخدم دائماً cffi.get على مستوى الوحدة لضمان تطبيق بصمة TLS
    #   (impersonate). جلسة بلا impersonate لا تطبّق البصمة → 403 من CDN.
    getter = _cffi_get
    try:
        for imp in _imps_for(methods.host_of(uri)):
            try:
                r = getter(uri, headers=_seg_headers(embed, seg_url=uri),
                           impersonate=imp, timeout=SEG_TIMEOUT,
                           verify=False)
                if r.status_code < 400 and len(r.content) >= 16:
                    k = r.content[:16]
                    _key_cache[uri] = k
                    return k
            except Exception:
                continue
    except Exception:
        pass
    return None


def _iv_for(key_info):
    """يشتق IV: من السمة IV=0x.. إن وُجدت، وإلا من رقم التسلسل (16 بايت big-endian)."""
    iv = (key_info or {}).get("iv") or ""
    if iv[:2].lower() == "0x":
        try:
            return bytes.fromhex(iv[2:].zfill(32))[:16]
        except Exception:
            pass
    try:
        return int((key_info or {}).get("seq", 0)).to_bytes(16, "big")
    except Exception:
        return b"\x00" * 16


def _decrypt_aes128(data, key, iv):
    """فك تشفير AES-128-CBC وإزالة حشوة PKCS7."""
    if not _HAVE_CRYPTO or not key or not data:
        return data
    try:
        dec = Cipher(algorithms.AES(key), modes.CBC(iv)).decryptor()
        out = dec.update(data) + dec.finalize()
        if out:
            pad = out[-1]
            if 1 <= pad <= 16 and out[-pad:] == bytes([pad]) * pad:
                out = out[:-pad]
        return out
    except Exception:
        return data


def _probe_segment(seg_url, embed, session=None):
    """فحص سريع لأول مقطع: هل يسمح السيرفر بالتنزيل أم يحجب (403)؟
    ★ مع تخزين مؤقت (host + referer) لتفادي تكرار الفحص المحجوب/البطيء.
    ★ يعيد True/False، ويخزّن سبب الفشل في _LAST_GEBLOCK.reason
      ('geoblock' للحجب 403/timeout ، 'gone' للملف المنتهي 404/410)."""
    host = urlparse(seg_url).netloc.lower()
    key = (host, _origin(embed))
    with _PROBE_LOCK:
        cached = _PROBE_CACHE.get(key)
    if cached is True:
        print(f"      ⚡ (cache) السيرفر {host} مسموح — تخطّي الفحص", flush=True)
        return True
    if cached is False:
        print(f"      ⚡ (cache) السيرفر {host} محجوب — تخطّي فوراً", flush=True)
        return False
    if isinstance(cached, str):
        print(f"      ⚡ (cache) السيرفر {host} فشل ({cached}) — تخطّي فوراً",
              flush=True)
        _LAST_GEBLOCK.reason = cached
        return False

    # ★ نستخدم دائماً cffi.get على مستوى الوحدة لضمان تطبيق بصمة TLS
    #   (impersonate). جلسة بلا impersonate لا تطبّق البصمة → 403 من CDN.
    getter = _cffi_get
    ok = False
    last_code = None
    try:
        for imp in _imps_for(host):
            try:
                r = getter(seg_url,
                           headers=dict(_seg_headers(embed, seg_url=seg_url),
                                        Range="bytes=0-0"),
                           impersonate=imp, timeout=PROBE_TIMEOUT,
                           verify=False)
                last_code = r.status_code
                if r.status_code in (200, 206) and len(r.content) > 0:
                    ok = True
                    # ★ تعلّم أفضل بصمة عملت لهذا السيرفر
                    _GOOD_IMP[host] = imp
                    try:
                        methods.set_impersonation(host, imp)
                    except Exception:
                        pass
                    break
            except Exception:
                continue
    except Exception:
        ok = False

    # ★ تصنيف سبب الفشل: 404/410 = ملف منتهٍ (فشل دائم)، غير ذلك = حجب
    reason = None
    if not ok:
        try:
            reason = "gone" if last_code in (404, 410) else "geoblock"
            _LAST_GEBLOCK.reason = reason
        except Exception:
            reason = None

    with _PROBE_LOCK:
        _PROBE_CACHE[key] = ok if ok else (reason or False)
    return ok


def _seg_total_size(seg_url, embed):
    """★ حجم المقطع (بايت) عبر طلب بايت واحد: Range: bytes=0-0 → Content-Range."""
    host = methods.host_of(seg_url)
    for imp in _imps_for(host):
        try:
            r = _cffi_get(seg_url,
                          headers=dict(_seg_headers(embed, seg_url=seg_url),
                                       Range="bytes=0-0"),
                          impersonate=imp, timeout=SEG_TIMEOUT, verify=False)
            if r.status_code == 206:
                cr = r.headers.get("content-range", "")
                if "/" in cr:
                    return int(cr.rsplit("/", 1)[1])
            if r.status_code == 200 and r.content:
                return len(r.content)
        except Exception:
            continue
    return 0


def _fetch_chunk(seg_url, embed, start, end, imp):
    """★ يجلب نطاقاً [start,end] من المقطع مع إعادة محاولة وتدوير البصمات."""
    host = methods.host_of(seg_url)
    imps = [imp] + [x for x in _imps_for(host) if x != imp]
    for attempt in range(SEG_RETRIES):
        for im in imps:
            try:
                r = _cffi_get(
                    seg_url,
                    headers=dict(_seg_headers(embed, seg_url=seg_url),
                                 Range=f"bytes={start}-{end}"),
                    impersonate=im, timeout=SEG_TIMEOUT, verify=False)
                if r.status_code in (200, 206) and r.content:
                    return r.content
            except Exception:
                continue
        time.sleep(0.3 * (attempt + 1))
    return None


def _fetch_whole(seg_url, embed, imp):
    """★ يجلب المقطع كاملاً باتصال واحد (بلا نطاقات) مع إعادة محاولة وتدوير البصمات."""
    host = methods.host_of(seg_url)
    imps = [imp] + [x for x in _imps_for(host) if x != imp]
    for attempt in range(SEG_RETRIES):
        for im in imps:
            try:
                r = _cffi_get(
                    seg_url,
                    headers=_seg_headers(embed, seg_url=seg_url),
                    impersonate=im, timeout=SEG_TIMEOUT, verify=False)
                if r.status_code in (200, 206) and r.content:
                    return r.content
            except Exception:
                continue
        time.sleep(0.3 * (attempt + 1))
    return None


def _store_segment(i, data, keys, embed, tmp_dir, session, paths):
    """★ يكتب مقطعاً (مع فك تشفير AES إن لزم) ويعيد عدد البايتات."""
    if not data:
        return 0
    if keys and i < len(keys) and keys[i]:
        k = _fetch_key(keys[i].get("uri"), embed, session)
        if k:
            data = _decrypt_aes128(data, k, _iv_for(keys[i]))
    p = os.path.join(tmp_dir, f"{i:05d}.ts")
    with open(p, "wb") as f:
        f.write(data)
    paths[i] = p
    return len(data)


def _download_segments(seg_urls, keys, embed, tmp_dir, session=None):
    """
    ★ التنزيل المتوازي.
    الوضع الافتراضي (SEG_CHUNK<=0): اتصال واحد لكل «مقطع كامل» — أسرع بكثير
      على هذا الـCDN (المقطع 1.4MB عبر 128 اتصالاً ≈ 1.5MB/s).
    عند SEG_CHUNK>0: يجزّئ كل مقطع إلى نطاقات صغيرة (للـCDN الذي يخنق
      المقطع الكامل ويسعف فيه تعدد الاتصالات).
    """
    paths = {}
    total = len(seg_urls)
    if total == 0:
        return paths

    t0 = time.time()
    done_bytes = 0
    whole = SEG_CHUNK <= 0

    # ★ إذا كانت المقاطع خلف بروكسي (Tor) نقلّل الاتصالات المتوازية لتفادي فشلها
    proxied = config.proxy_map_for(seg_urls[0]) is not None
    workers = min(SEG_WORKERS, PROXY_SEG_WORKERS) if proxied else SEG_WORKERS
    wave = SEG_WAVE
    if proxied:
        print(f"      🧅 المقاطع عبر Tor — تقليل الاتصالات إلى {workers}", flush=True)

    for w0 in range(0, total, wave):
        w1 = min(total, w0 + wave)
        idxs = list(range(w0, w1))
        host0 = methods.host_of(seg_urls[w0])
        imp0 = _GOOD_IMP.get(host0) or \
            (_imps_for(host0) or ["safari17_0"])[0]

        def _wtask(i, _imp=imp0):
            return i, _fetch_whole(seg_urls[i], embed, _imp)

        if whole:
            with ThreadPoolExecutor(max_workers=workers) as ex:
                for i, data in ex.map(_wtask, idxs):
                    done_bytes += _store_segment(
                        i, data, keys, embed, tmp_dir, session, paths)
        else:
            sizes = {}

            def _size(i):
                sizes[i] = _seg_total_size(seg_urls[i], embed)

            with ThreadPoolExecutor(
                    max_workers=min(workers, len(idxs))) as ex:
                list(ex.map(_size, idxs))
            bufs = {}
            tasks = []
            for i in idxs:
                sz = sizes.get(i, 0)
                if sz <= 0:
                    continue
                bufs[i] = bytearray(sz)
                for o in range(0, sz, SEG_CHUNK):
                    e = min(o + SEG_CHUNK - 1, sz - 1)
                    tasks.append((i, o, e))
            if tasks:
                received = {i: 0 for i in bufs}

                def _task(t, _bufs=bufs):
                    i, o, e = t
                    data = _fetch_chunk(seg_urls[i], embed, o, e, imp0)
                    if data:
                        _bufs[i][o:o + len(data)] = data
                        return i, len(data)
                    return i, 0

                with ThreadPoolExecutor(max_workers=workers) as ex:
                    for i, n in ex.map(_task, tasks):
                        received[i] += n

                for i, buf in bufs.items():
                    if received.get(i, 0) >= sizes[i]:
                        done_bytes += _store_segment(
                            i, bytes(buf), keys, embed, tmp_dir,
                            session, paths)

        # ★ جولات إكمال: أعِد محاولة المقاطع الناقصة مع تدوير دائرة Tor
        for rnd in range(SEG_FILL_ROUNDS):
            missing = [i for i in idxs if i not in paths]
            if not missing:
                break
            if proxied:
                _tor_newnym()
            print(f"         ↻ إعادة {len(missing)} مقطع ناقص "
                  f"(جولة {rnd + 1}/{SEG_FILL_ROUNDS})", flush=True)
            with ThreadPoolExecutor(max_workers=workers) as ex:
                for i, data in ex.map(_wtask, missing):
                    done_bytes += _store_segment(
                        i, data, keys, embed, tmp_dir, session, paths)

        el = time.time() - t0
        rate = done_bytes / el if el > 0 else 0
        print(f"         ↳ {done_bytes//1024}KB "
              f"{el:.0f}s ({rate/1024:.0f} KB/s) "
              f"[{len(paths)}/{total} seg]", flush=True)

    return paths


def _download_candidate(m3u8, embed, out_path, session=None, resolved=None):
    """تنزيل مرشّح واحد عبر curl_cffi (مع فك تشفير AES-128). يعيد True عند النجاح."""
    if session is None:
        session = cffi.Session(impersonate="safari17_0", verify=False,
                               proxies=_PROXIES)
    if resolved and resolved[1]:
        media, segs, keys = resolved
    else:
        media, segs, keys = _resolve_media(m3u8, embed, session)
    if not segs:
        print(f"      ⚠️ لا مقاطع في m3u8", flush=True)
        return False

    try:
        methods.record_media_kind(methods.host_of(segs[0]), "m3u8")
    except Exception:
        pass

    encrypted = bool(keys) and any(k for k in keys)
    print(f"      📋 {len(segs)} مقطع{' 🔐 مشفّر AES-128' if encrypted else ''} — فحص أول مقطع...",
          flush=True)
    if not _probe_segment(segs[0], embed, session):
        if failure_reason() == "gone":
            print(f"      ⛔ الملف منتهٍ/محذوف على السيرفر (404) — تخطٍّ", flush=True)
            _mark_permanent()
        else:
            print(f"      ⛔ السيرفر يحجب المقاطع (403/timeout) — تخطٍّ", flush=True)
            _mark_geblock()
        return False
    print(f"      ✅ السيرفر يسمح بالتنزيل", flush=True)

    tmp_dir = tempfile.mkdtemp(prefix="segs_")
    try:
        paths = _download_segments(segs, keys, embed, tmp_dir, session)
        if not paths:
            print(f"      ❌ فشل كل المقاطع", flush=True)
            return False
        if len(paths) < len(segs) * 0.5:
            print(f"      ⚠️ نجح {len(paths)}/{len(segs)} فقط (<50%) — تخطٍّ",
                  flush=True)
            return False

        seg_paths = [paths[k] for k in sorted(paths)]
        ok = _concat_segments(seg_paths, str(out_path), tmp_dir)
        if ok and os.path.exists(out_path) and os.path.getsize(out_path) > MIN_SIZE:
            print(f"      ✅ تنزيل: {os.path.getsize(out_path)/1048576:.1f}MB",
                  flush=True)
            return True
        return False
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)


# ══════════════════════════════════════════════════════════════════════════════
# ★ تنزيل تكيّفي (adaptive): يختار أفضل/أسرع طريقة محفوظة لكل سيرفر
# ══════════════════════════════════════════════════════════════════════════════
def _ok_size(out_path):
    try:
        return (os.path.exists(out_path)
                and os.path.getsize(out_path) > MIN_SIZE)
    except Exception:
        return False


def _ok_media(out_path):
    """★ حجم كافٍ + الملف قابل للقراءة فعلاً (ffprobe يجلب مدة > 0)."""
    if not _ok_size(out_path):
        return False
    if _get_duration(out_path) > 0:
        return True
    _diag_dump(out_path, "invalid-media")
    return False


def _diag_dump(path, tag="diag"):
    """★ تشخيص ملف مشكوك فيه: الحجم + أول بايتات + ffprobe (لا يحذف الملف)."""
    try:
        p = Path(path)
        size = p.stat().st_size if p.exists() else -1
        with open(p, "rb") as f:
            head = f.read(64)
        printable = head.decode("latin-1", "replace")
        probe = subprocess.run(
            ["ffprobe", "-v", "error", "-show_format", "-show_streams",
             "-of", "default=noprint_wrappers=1:nokey=1", str(p)],
            capture_output=True, text=True, timeout=20,
        )
        print(f"      🩺 [{tag}] {p.name} size={size/1048576:.2f}MB "
              f"head={head[:32].hex()}", flush=True)
        print(f"      🩺 head-as-text: {printable!r}", flush=True)
        print(f"      🩺 ffprobe rc={probe.returncode} "
              f"out={(probe.stdout or '').strip()[:400]!r} "
              f"err={(probe.stderr or '').strip()[:200]!r}", flush=True)
        try:
            DIAG_DIR.mkdir(parents=True, exist_ok=True)
            dst = DIAG_DIR / f"{tag}_{int(time.time())}_{p.name}"
            with open(p, "rb") as src, open(dst, "wb") as out:
                out.write(src.read(4 * 1024 * 1024))
            print(f"      🩺 حُفظت عيّنة تشخيص (4MB): {dst.name}", flush=True)
        except Exception as e:
            print(f"      🩺 فشل حفظ العيّنة: {str(e)[:100]}", flush=True)
    except Exception as e:
        print(f"      🩺 [{tag}] فشل التشخيص: {str(e)[:120]}", flush=True)


def _parse_cookies(ck: str) -> dict:
    out = {}
    for part in (ck or "").split(";"):
        if "=" in part:
            k, v = part.split("=", 1)
            out[k.strip()] = v.strip()
    return out


def _cookie_header(sess) -> str:
    try:
        return "; ".join(f"{c.name}={c.value}" for c in sess.cookies.jar)
    except Exception:
        try:
            return "; ".join(f"{k}={v}" for k, v in sess.cookies.items())
        except Exception:
            return ""


def _prime_session(sess, embed, referer):
    """★ يفتح صفحة الـembed بنفس الجلسة (بصمة + كوكيز) قبل طلب الـm3u8 —
    أكثر أسباب 403 هي طلب الوسائط بجلسة بلا كوكيز/بصمة الموقع."""
    if not embed:
        return ""
    try:
        sess.get(embed, headers={"Referer": referer or embed},
                 impersonate="safari17_0", timeout=25, allow_redirects=True)
    except Exception as e:
        print(f"      ⚠️ تجهيز الجلسة: {str(e)[:80]}", flush=True)
    ck = _cookie_header(sess)
    if ck:
        print(f"      🍪 كوكيز الموقع: {len(ck)} حرف", flush=True)
    return ck


def _extract_m3u8_from_embed(embed, referer=""):
    """يستخرج رابط m3u8 من صفحة الـembed (روابط موقّعة تنتهي صلاحيتها)."""
    if not embed:
        return ""
    try:
        r = EX.http_get(embed, referer=referer or embed, timeout=25)
        html = getattr(r, "text", "") or ""
    except Exception:
        return ""
    if not html:
        return ""
    for pat in (r"file\s*:\s*[\"']([^\"']+\.m3u8[^\"']*)",
                r"[\"']([^\"']+\.m3u8[^\"']*)[\"']"):
        m = re.search(pat, html)
        if m:
            u = m.group(1).replace("\\/", "/")
            if u.startswith("//"):
                u = "https:" + u
            return u
    return ""


def _download_adaptive(m3u8, embed, out_path, sess, referer):
    """يجرّب طرق التنزيل بترتيب مُتعلَّم لكل سيرفر (seg_host ثم embed)."""
    cookies = _prime_session(sess, embed, referer)   # ★ كوكيز/بصمة قبل الوسائط
    try:
        media, segs, keys = _resolve_media(m3u8, embed, sess)
    except Exception:
        media, segs, keys = None, [], []
    seg_host = methods.host_of(segs[0]) if segs else ""
    key_host = seg_host or methods.host_of(embed)
    order = methods.download_order(key_host)
    resolved = (media, segs, keys) if segs else None

    for strat in order:
        t0 = time.time()
        ok = False
        try:
            if strat == "curl_segments":
                ok = (_download_candidate(m3u8, embed, out_path, sess, resolved=resolved)
                      and _ok_media(out_path))
            elif strat == "ytdlp":
                ok = _ytdlp_simple(m3u8, str(out_path), embed, cookies) and _ok_media(out_path)
            elif strat == "ffmpeg":
                ok = _ffmpeg_hls(m3u8, str(out_path), embed, cookies) and _ok_media(out_path)
        except Exception as e:
            print(f"      ❌ {strat}: {str(e)[:120]}", flush=True)
            ok = False
        sec = time.time() - t0
        try:
            methods.record_download(key_host, strat, ok, sec, kind="m3u8")
        except Exception:
            pass
        if ok:
            return True

    # ★ عند 403: الرابط الموقّع انتهى/ارتبط بجلسة أخرى ⇒ استخرج رابطًا جديدًا وأعد المحاولة
    try:
        fresh = _extract_m3u8_from_embed(embed, referer)
    except Exception:
        fresh = ""
    if fresh and fresh != m3u8:
        print("      ♻️ 403 — استخراج رابط موقّع جديد من الصفحة وإعادة المحاولة", flush=True)
        try:
            _prime_session(sess, embed, referer)
            cookies = _cookie_header(sess)
        except Exception:
            cookies = ""
        if _download_candidate(fresh, embed, out_path, sess) and _ok_media(out_path):
            return True
        if _ffmpeg_hls(fresh, str(out_path), embed, cookies) and _ok_media(out_path):
            return True
        if _ytdlp_simple(fresh, str(out_path), embed, cookies) and _ok_media(out_path):
            return True

    # ★ شبكة الأمان الأخيرة: yt-dlp مباشرةً على صفحة الـembed (أي مصدر بأي طريقة)
    if embed and embed != m3u8:
        t0 = time.time()
        ok = _ytdlp_simple(embed, str(out_path), referer, cookies) and _ok_media(out_path)
        try:
            methods.record_download(methods.host_of(embed), "ytdlp",
                                    ok, time.time() - t0, kind="ytdlp")
        except Exception:
            pass
        if ok:
            return True
    return False


def _download_adaptive_ytdlp(page_url, out_path, referer):
    """تنزيل موقع يدعمه yt-dlp مباشرةً (صفحة/embed)."""
    host = methods.host_of(page_url)
    t0 = time.time()
    ok = _ytdlp_simple(page_url, str(out_path), referer) and _ok_media(out_path)
    sec = time.time() - t0
    try:
        methods.record_download(host, "ytdlp", ok, sec, kind="ytdlp")
    except Exception:
        pass
    return ok


def _has_m3u8_hint(embed, referer):
    """★ فحص سريع: هل تحتوي صفحة الـembed على نمط m3u8 (أو eval معبّأ)؟
    نتحقق قبل تفعيل شبكة HLS كي لا نُفسّر صفحة خطأ كأنها قائمة مقاطع."""
    try:
        r = EX.http_get(embed, referer=referer, timeout=20)
    except Exception:
        return False
    if not r or r.status_code >= 400 or not r.text:
        return False
    txt = r.text
    if re.search(r"\.m3u8", txt, re.I) or "eval(function(p,a,c,k,e,d)" in txt:
        return True
    # فك التعبئة ثم البحث (بعض الصفحات تُخفي الرابط داخل eval)
    up = EX.dean_unpack(txt)
    return bool(up and re.search(r"\.m3u8", up, re.I))


def _attempt_candidate(c, out_path, sess, referer):
    """يجرّب مرشّحاً واحداً (m3u8 أو ytdlp) ويعيد الحجم عند النجاح."""
    embed = c.get("embed") or ""
    kind = c.get("kind")
    if kind == "ytdlp" or _is_ytdlp_site(embed):
        if _download_adaptive_ytdlp(c.get("url") or embed, out_path, referer):
            return os.path.getsize(out_path)
        # ★ شبكة الأمان: yt-dlp فشل — لكن فقط إن كان في الصفحة نمط m3u8 حقيقي
        #   (نمنع تفسير صفحة خطأ/حجب كأنها قائمة مقاطع تالفة).
        if _has_m3u8_hint(embed, referer) and _download_adaptive(
                embed, embed, out_path, sess, referer):
            return os.path.getsize(out_path)
        return None
    if _download_adaptive(c.get("url"), embed, out_path, sess, referer):
        return os.path.getsize(out_path)
    return None


# ══════════════════════════════════════════════════════════════════════════════
# yt-dlp (للمواقع المدعومة مباشرةً مثل ok.ru)
# ══════════════════════════════════════════════════════════════════════════════
# ★ فحص جاهزية مسار يوتيوب مرة واحدة لكل عملية (توفيرًا من محاولات محكوم
#   عليها بالفشل حين لا يوجد WARP/بروكسي/كوكيز): محاكاة --simulate قصيرة.
_YT_ROUTE_STATE = {"checked": False, "ok": False}


def _yt_preflight_ok():
    yt_proxy = (getattr(config, "YT_PROXY", "") or "").strip()
    ck = (getattr(config, "YT_COOKIES_FILE", "") or "").strip()
    if yt_proxy or (ck and os.path.exists(ck)):
        _YT_ROUTE_STATE["checked"] = True
        _YT_ROUTE_STATE["ok"] = True
        return True
    if _YT_ROUTE_STATE["checked"]:
        return _YT_ROUTE_STATE["ok"]
    canary = "https://www.youtube.com/watch?v=fHLatXIpETM"
    cmd = ["yt-dlp", "--no-warnings", "--no-playlist", "--simulate",
           "--socket-timeout", "15",
           "--extractor-args", "youtube:player_client=default"]
    if yt_proxy:
        cmd += ["--proxy", yt_proxy]
    cmd += [canary]
    rc, _o, _e = _run_cmd(cmd, timeout=75)
    ok = rc == 0
    _YT_ROUTE_STATE["checked"] = True
    _YT_ROUTE_STATE["ok"] = ok
    print("      ✅ مسار يوتيوب جاهز (محاكاة ناجحة)" if ok else
          "      ⛔ مسار يوتيوب غير متاح هذه الدورة (بلا WARP/كوكيز)", flush=True)
    return ok


def yt_route_unavailable(url):
    """True إذا كان الرابط يوتيوب والمسار المحليّ/fallback غير شغّال."""
    u = url or ""
    if "youtube.com" not in u and "youtu.be/" not in u:
        return False
    return not _yt_preflight_ok()


def _ytdlp_simple(url, out_path, referer, cookies=""):
    print(f"      [yt-dlp]", flush=True)
    try:
        os.remove(out_path)
    except Exception:
        pass
    for _ext in (".part", ".ytdl", ".temp.mp4", ".temp.m4a", ".temp.webm"):
        try:
            os.remove(out_path + _ext)
        except Exception:
            pass

    _is_yt = ('youtube.com' in url or 'youtu.be/' in url)
    base = [
        "yt-dlp",
        "--no-warnings", "--no-playlist", "--no-part",
        "--retries", "5", "--fragment-retries", "10",
        "--socket-timeout", "30",
        "--concurrent-fragments", "16",
        "--no-check-certificate",
        "--user-agent", UA,
    ]
    if cookies:
        base += ["--add-header", f"Cookie:{cookies}"]
    if referer and not _is_yt:
        base += ["--referer", referer]
        # Origin فقط عند تطابق النطاق (بعض الـCDN يردّ 403 على Origin المقطوع)
        if _same_host(referer, url):
            base += ["--add-header", f"Origin:{_origin(referer)}"]

    # ★ يوتيوب: لا يعمل من مراكز البيانات أو Tor. المسار المؤكَّد = WARP عبر YT_PROXY
    #   (SOCKS5 محلي يشغّله tools/warp_up.sh). المحاولات المباشرة تفشل في Actions
    #   برسالة Sign in to confirm you're not a bot.
    if _is_yt:
        if not _yt_preflight_ok():
            print("      ⛔ yt-dlp: تخطّي يوتيوب — المسار غير متاح "
                  "(شغّل WARP أو أضف YT_PROXY/كوكيز)", flush=True)
            return False
        yt_proxy = (getattr(config, "YT_PROXY", "") or "").strip()
        if yt_proxy:
            base += ["--proxy", yt_proxy]
        _ck = (getattr(config, "YT_COOKIES_FILE", "") or "").strip()
        if _ck and os.path.exists(_ck):
            base += ["--cookies", _ck]
        # دقة منخفضة (≤240p) لتقليل استهلاك بيانات المشاهد. ★ تفضيل
        #   H.264 (avc1) + صوت AAC منخفض بتريت: ملف متوافق نهائيًا، وحجمه
        #   (~40MB لـ45د) يمرّ عبر "النسخ السريع" دون إعادة ترميز، ويتفادى
        #   فحص الرافع الذي كان يعيد ترميز AV1 إلى H.264.
        _h = int(getattr(config, "YT_MAX_HEIGHT", 240) or 240)
        base += [
            "-f", (f"bv*[vcodec^=avc1][height<={_h}]+ba[ext=m4a][abr<=64]/"
                   f"bv*[vcodec^=avc1][height<={_h}]+ba[ext=m4a]/"
                   f"bv*[height<={_h}]+ba/"
                   f"b[height<={_h}][ext=mp4]/b[height<={_h}]/b"),
            "--merge-output-format", "mp4",
        ]
        variants = [
            # الافتراضي + android_vr + tv_embedded (نجحت عبر WARP في التشخيص)
            (["--extractor-args",
              "youtube:player_client=default,android_vr,tv_embedded"], 1500),
            (["--extractor-args",
              "youtube:player_client=web_embedded,tv_embedded,android_vr"], 900),
            (["--impersonate", "chrome", "--extractor-args",
              "youtube:player_client=default,web_safari"], 900),
        ]
    else:
        if config.PROXY_URL:
            base += ["--proxy", config.PROXY_URL]
        # ★ نجرّب عدة تشكيلات: (impersonate + generic + allow-unplayable) — أي مصدر بأي طريقة
        #   (مهلة أقصر للبدائل حتى لا تستهلك ميزانية الحلقة)
        variants = [
            (["--impersonate", "chrome"], 300),
            (["--impersonate", "chrome", "--allow-unplayable-formats"], 180),
            (["--impersonate", "chrome", "--extractor-args",
              "generic:impersonate"], 180),
            ([], 120),  # بدون impersonate (بعض المواقع ترفض البصمة)
            (["--impersonate", "chrome", "--force-generic-extractor"], 150),
        ]

    last_err = ""
    for _vi, (extra, to) in enumerate(variants):
        if _is_yt:
            # يوتيوب يفرض فحص "Sign in to confirm you're not a bot" عند
            # تتابع الطلبات من نفس IP خلال ثوانٍ (WARP). تهدئة صغيرة بين
            # المحاولات ترفع نسبة نجاح الدفعات المتتالية دون تعطيل المسار.
            time.sleep(4 if _vi == 0 else 6)
        try:
            os.remove(out_path)
        except Exception:
            pass
        cmd = base + extra + ["-o", out_path, url]
        rc, out, err = _run_cmd(cmd, timeout=to)
        if os.path.exists(out_path) and os.path.getsize(out_path) > MIN_SIZE:
            if _ok_media(out_path):
                print(f"      ✅ yt-dlp: {os.path.getsize(out_path)/1048576:.1f}MB",
                      flush=True)
                return True
            print("      ⚠️ yt-dlp: الملف غير قابل للقراءة (ffprobe فشل) — تخطٍّ",
                  flush=True)
            try:
                os.remove(out_path)
            except Exception:
                pass
            continue
        last_err = (err or "").strip()[-260:]
    print(f"      ⚠️ yt-dlp: {last_err}", flush=True)
    return False


def _ffmpeg_hls(m3u8_url, out_path, referer, cookies=""):
    print(f"      [ffmpeg-hls]", flush=True)
    headers = f"Referer: {referer}\r\nUser-Agent: {UA}\r\nAccept: */*\r\n"
    if cookies:
        headers += f"Cookie: {cookies}\r\n"
    if referer and _same_host(referer, m3u8_url):
        headers = f"Referer: {referer}\r\nOrigin: {_origin(referer)}\r\n" \
                  f"User-Agent: {UA}\r\nAccept: */*\r\n"
        if cookies:
            headers += f"Cookie: {cookies}\r\n"
    cmd = [
        _ffmpeg(), "-nostdin", "-hide_banner", "-loglevel", "warning",
        "-protocol_whitelist", "file,http,https,tcp,tls,crypto",
        "-headers", headers, "-user_agent", UA,
        "-reconnect", "1", "-reconnect_streamed", "1",
    ]
    if config.PROXY_URL:
        cmd += ["-http_proxy", config.PROXY_URL]
    cmd += [
        "-i", m3u8_url, "-c", "copy", "-bsf:a", "aac_adtstoasc",
        "-movflags", "+faststart", "-y", out_path,
    ]
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=600)
        if (r.returncode == 0 and os.path.exists(out_path)
                and _ok_media(out_path)):
            print(f"      ✅ ffmpeg: {os.path.getsize(out_path)/1048576:.1f}MB",
                  flush=True)
            return True
        err = (r.stderr or "").strip().split("\n")[-1] if r.stderr else "?"
        print(f"      ⚠️ ffmpeg: {err[:150]}", flush=True)
    except Exception as e:
        print(f"      ⚠️ ffmpeg: {str(e)[:100]}", flush=True)
    return False


# ══════════════════════════════════════════════════════════════════════════════
# اختيار variant + دمج المقاطع
# ══════════════════════════════════════════════════════════════════════════════
def _pick_smallest_variant(m3u8_text, base_url, min_height=360):
    variants = []
    lines = m3u8_text.splitlines()

    for i, line in enumerate(lines):
        if not line.startswith("#EXT-X-STREAM-INF"):
            continue
        m_bw = re.search(r"BANDWIDTH=(\d+)", line)
        m_res = re.search(r"RESOLUTION=(\d+)x(\d+)", line)
        bw = int(m_bw.group(1)) if m_bw else 0
        height = int(m_res.group(2)) if m_res else 0

        if i + 1 < len(lines):
            uri = lines[i + 1].strip()
            if uri and not uri.startswith("#"):
                full = uri if uri.startswith("http") else urljoin(
                    base_url.rsplit("/", 1)[0] + "/", uri)
                variants.append({"bw": bw, "h": height, "url": full})

    if not variants:
        return None

    if len(variants) == 1:
        v = variants[0]
        print(f"      ℹ️ variant واحد فقط ({v['h']}p@{v['bw']//1000}kbps) — "
              f"نستخدمه مباشرة", flush=True)
        return v["url"]

    eligible = [v for v in variants if v["h"] == 0 or v["h"] >= min_height]
    if not eligible:
        eligible = variants

    eligible.sort(key=lambda v: v["bw"])
    chosen = eligible[0]

    print(f"      🎞️  {len(variants)} variants: "
          + ", ".join(f"{v['h']}p@{v['bw']//1000}kbps" for v in variants[:6]),
          flush=True)
    print(f"      🎯 اخترنا: {chosen['h']}p@{chosen['bw']//1000}kbps", flush=True)

    return chosen["url"]


_pick_best_variant = _pick_smallest_variant


def _concat_segments(seg_paths, out_path, seg_dir):
    if not seg_paths:
        return False

    total = len(seg_paths)

    print(f"      🔗 دمج {total} مقطع (binary)...", flush=True)
    t0 = time.time()
    raw_ts = os.path.join(seg_dir, "combined.ts")

    try:
        with open(raw_ts, "wb") as out:
            for i, p in enumerate(seg_paths, 1):
                if not os.path.exists(p):
                    continue
                with open(p, "rb") as seg:
                    shutil.copyfileobj(seg, out, length=1024 * 1024)
                if i % 100 == 0:
                    print(f"         ↳ {i}/{total}", flush=True)
        size_mb = os.path.getsize(raw_ts) / 1048576
        print(f"      ✅ دمج ثنائي: {size_mb:.1f}MB في {time.time()-t0:.1f}s",
              flush=True)
    except Exception as e:
        print(f"      ❌ فشل الدمج الثنائي: {str(e)[:100]}", flush=True)
        return False

    print(f"      📼 تحويل TS → MP4...", flush=True)
    t0 = time.time()
    cmd = [
        _ffmpeg(), "-nostdin", "-hide_banner", "-loglevel", "error",
        "-fflags", "+genpts+igndts",
        "-i", raw_ts,
        "-c", "copy",
        "-bsf:a", "aac_adtstoasc",
        "-avoid_negative_ts", "make_zero",
        "-movflags", "+faststart",
        "-y", out_path,
    ]
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=300)
        if (r.returncode == 0 and os.path.exists(out_path)
                and os.path.getsize(out_path) > MIN_SIZE):
            size_mb = os.path.getsize(out_path) / 1048576
            print(f"      ✅ remux: {size_mb:.1f}MB في {time.time()-t0:.1f}s",
                  flush=True)
            try:
                os.unlink(raw_ts)
            except Exception:
                pass
            return True
    except subprocess.TimeoutExpired:
        print(f"      ❌ remux timeout (300s)", flush=True)
    except Exception as e:
        print(f"      ❌ remux: {str(e)[:100]}", flush=True)

    print(f"      🔄 fallback: استخدام TS مباشرة", flush=True)
    try:
        os.makedirs(os.path.dirname(out_path) or ".", exist_ok=True)
        shutil.move(raw_ts, out_path)
        if os.path.exists(out_path) and os.path.getsize(out_path) > MIN_SIZE:
            print(f"      ✅ TS مباشر: {os.path.getsize(out_path)/1048576:.1f}MB",
                  flush=True)
            return True
    except Exception as e:
        print(f"      ❌ fallback: {str(e)[:100]}", flush=True)

    return False


# ══════════════════════════════════════════════════════════════════════════════
# خط الأنابيب الرئيسي (بدون متصفح)
# ══════════════════════════════════════════════════════════════════════════════
def _run_pipeline(url, out_path):
    src = EX.source_of(url)
    print(f"   🎯 المصدر: {src}", flush=True)

    # 1) حل مرشّحات (استخراج عام + تعلّم لكل سيرفر)
    try:
        res, referer = RES.resolve(url)
    except Exception as e:
        print(f"   ❌ فشل استخراج المرشّحات: {str(e)[:180]}", flush=True)
        return None

    if not res:
        print(f"   ❌ لا مرشّحات متاحة", flush=True)
        return None

    print(f"   🔎 {len(res)} مرشّح (يُجرَّب تكيّفياً)", flush=True)

    # جلسة واحدة تُشارَك بين جلب m3u8 والتنزيل (كوكيز/اتصالات محفوظة)
    try:
        sess = cffi.Session(impersonate="safari17_0", verify=False,
                            proxies=_PROXIES)
    except Exception:
        sess = None

    # 2) جرّب كل مرشّح؛ لكل مرشّح نجرّب طرق التنزيل بترتيبها المُتعلَّم
    for idx, c in enumerate(res, 1):
        embed = c.get("embed") or ""
        host = methods.host_of(embed) or methods.host_of(c.get("url") or "")
        print(f"   ▶️  [{idx}/{len(res)}] {host} · "
              f"{c.get('strategy', '?')}/{c.get('kind', '?')}", flush=True)
        try:
            size = _attempt_candidate(c, out_path, sess, referer)
            if size:
                try:
                    methods.record_result(host, True)
                except Exception:
                    pass
                return (size, True)
            try:
                methods.record_result(host, False)
            except Exception:
                pass
        except Exception as e:
            print(f"      ❌ {str(e)[:150]}", flush=True)
            try:
                methods.record_result(host, False)
            except Exception:
                pass

    print(f"   ❌ فشلت كل المرشّحات ({len(res)})", flush=True)
    return None


# ══════════════════════════════════════════════════════════════════════════════
# ضغط بإعدادات ثابتة
# ══════════════════════════════════════════════════════════════════════════════
def _get_duration(path):
    try:
        r = subprocess.run(
            ["ffprobe", "-v", "error",
             "-show_entries", "format=duration",
             "-of", "csv=p=0", str(path)],
            capture_output=True, text=True, timeout=15,
        )
        d = float((r.stdout or "0").strip())
        if d > 0:
            return d
    except Exception:
        pass
    # ★ بيئات بلا ffprobe (مثل imageio-ffmpeg المحلي): نقرأ المدة من ffmpeg -i
    try:
        r = subprocess.run(
            [_ffmpeg(), "-nostdin", "-hide_banner", "-i", str(path)],
            capture_output=True, text=True, timeout=20,
        )
        m = re.search(r"Duration:\s*(\d+):(\d+):(\d+(?:\.\d+)?)",
                      r.stderr or "")
        if m:
            return int(m.group(1)) * 3600 + int(m.group(2)) * 60 + float(m.group(3))
    except Exception:
        pass
    return 0


def _resolve_threads():
    """عدد خيوط الترميز: من الإعداد، أو تلقائي = أنوية المعالج (بحدٍّ أقصى 8)."""
    try:
        t = int(getattr(config, "COMPRESS_THREADS", 0) or 0)
    except Exception:
        t = 0
    if t > 0:
        return t
    try:
        n = os.cpu_count() or 2
    except Exception:
        n = 2
    return max(2, min(8, n))


def _audio_bps():
    """يقرأ بتريت الصوت من الإعداد ويعيده بالبت/ث."""
    s = str(getattr(config, "COMPRESS_AUDIO_BITRATE", "32k") or "32k").lower().strip()
    try:
        if s.endswith("k"):
            return int(float(s[:-1]) * 1000)
        if s.endswith("m"):
            return int(float(s[:-1]) * 1000000)
        return int(float(s))
    except Exception:
        return 32000


def _video_height(path):
    """ارتفاع الفيديو بالبكسل (0 لو تعذّر)."""
    try:
        r = subprocess.run(
            ["ffprobe", "-v", "error", "-select_streams", "v:0",
             "-show_entries", "stream=height", "-of", "csv=p=0", str(path)],
            capture_output=True, text=True, timeout=30)
        return int((r.stdout or "0").strip().split("\n")[0] or 0)
    except Exception:
        return 0


def _effective_max_mb(dur_sec, base_mb):
    """★ سقف الحجم الفعلي: لا نخفض الجودة تحت حدٍّ مقبول لمجرد مطابقة حجم ثابت.

    حلقة 137 دقيقة بحدّ 80MB تعني بتريت 45kbps (جودة سيئة جدًا وضغط طويل).
    نرفع السقف حتى نضمن حدًّا أدنى للجودة، مع سقف صلب لا يضرّ تليجرام.
    """
    try:
        dur = float(dur_sec or 0)
    except Exception:
        dur = 0
    if dur <= 0:
        return base_mb
    try:
        min_kbps = int(getattr(config, "COMPRESS_MIN_QUALITY_KBPS", 150) or 150)
        hard_mb = int(getattr(config, "COMPRESS_HARD_MAX_MB", 250) or 250)
    except Exception:
        min_kbps, hard_mb = 150, 250
    try:
        safety = float(getattr(config, "COMPRESS_MAXRATE_SAFETY", 0.90) or 0.90)
    except Exception:
        safety = 0.90
    # نقسم على معامل الأمان حتى يبقى البتريت الفعلي ≥ الحد الأدنى بعد التخفيض
    need_bytes = (dur * (min_kbps * 1000 + _audio_bps())) / 8 / max(safety, 0.5)
    need_mb = need_bytes / 1048576
    return int(max(base_mb, min(need_mb, hard_mb)))


def _target_video_kbps(dur_sec, max_mb):
    """
    ★ يحسب بتريت الفيديو المستهدف (kbps) ليبقى الملف ≤ max_mb في مرور واحد.
    يعتمد على المدة + معامل أمان + طرح بتريت الصوت (مع هامش للحاوية).
    """
    try:
        dur = float(dur_sec or 0)
    except Exception:
        dur = 0
    if dur <= 0 or max_mb <= 0:
        return None
    total_bps = (max_mb * 1024 * 1024 * 8) / dur
    try:
        safety = float(getattr(config, "COMPRESS_MAXRATE_SAFETY", 0.90) or 0.90)
    except Exception:
        safety = 0.90
    video_bps = total_bps * safety - _audio_bps()
    video_kbps = int(video_bps / 1000)
    try:
        floor = int(getattr(config, "COMPRESS_MIN_VIDEO_KBPS", 45) or 45)
    except Exception:
        floor = 45
    return max(floor, video_kbps)


def _remux_copy(inp, out):
    """★ نسخ سريع بلا إعادة ترميز (-c copy) — للمصادر التي ≤ الحد أصلاً."""
    try:
        cmd = [
            _ffmpeg(), "-nostdin", "-hide_banner", "-loglevel", "error",
            "-fflags", "+genpts",
            "-i", str(inp),
            "-c", "copy",
            "-movflags", "+faststart",
            "-y", str(out),
        ]
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=600)
        if (r.returncode == 0 and Path(out).exists()
                and Path(out).stat().st_size > MIN_SIZE):
            return Path(out).stat().st_size / 1048576
    except Exception as e:
        print(f"      ⚠️ remux_copy: {str(e)[:100]}", flush=True)
    return 0


def _compress_once(inp, out, scale, crf, maxrate_kbps=None, threads=None,
                   audio_mode="aac"):
    """
    ترميز واحد. maxrate_kbps = سقف VBV (kbps) لضبط الحجم (وضع الجودة المُقيّدة)،
    أو None للجودة الحرة. audio_mode: "aac" (إعادة ترميز) أو "copy" (نسخ الصوت
    كما هو — احتياطي عندما يفشل فكّ ترميز AAC في المصدر مثل rc=234).
    """
    threads = threads or _resolve_threads()
    try:
        cmd = [
            _ffmpeg(), "-nostdin", "-hide_banner", "-loglevel", "error",
            "-err_detect", "ignore_err",
            "-i", str(inp),
            "-map", "0:v:0", "-map", "0:a:0?",
            # ★ لا نكبّر المصدر الصغير: 240p سقف، مع الحفاظ على النسبة الأصلية.
            "-vf", f"scale=-2:'min({int(scale)},ih)'",
            "-c:v", "libx264",
            "-preset", config.COMPRESS_PRESET,
            "-crf", str(crf),
            "-profile:v", "main", "-level", "3.1",
            "-pix_fmt", "yuv420p",
        ]
        if maxrate_kbps:
            # CRF كسقف جودة + maxrate/bufsize كسقف حجم ⇒ ضمان الحجم بمرور واحد
            cmd += [
                "-maxrate", f"{int(maxrate_kbps)}k",
                "-bufsize", f"{int(maxrate_kbps * 2)}k",
            ]
        if audio_mode == "copy":
            cmd += ["-c:a", "copy"]
        else:
            cmd += [
                "-c:a", "aac",
                "-b:a", config.COMPRESS_AUDIO_BITRATE,
                "-ac", "2", "-ar", "44100",
            ]
        cmd += [
            "-movflags", "+faststart",
            "-threads", str(threads),
            "-y", str(out),
        ]
        rc, _o, err = _run_cmd(cmd, timeout=3600)
        if rc == 0 and Path(out).exists():
            return Path(out).stat().st_size / 1048576
        lines = (err or "").strip().split("\n")
        msg = lines[-1] if lines else "?"
        print(f"      ⚠️ compress_once[{audio_mode}] rc={rc}: {msg[:140]}",
              flush=True)
    except Exception as e:
        print(f"      ⚠️ compress_once: {str(e)[:100]}", flush=True)
    return 0


def _compress(inp, out):
    max_mb = config.COMPRESS_MAX_SIZE_MB
    im = Path(inp).stat().st_size / 1048576

    dur = _get_duration(inp)
    dur_min = dur / 60 if dur > 0 else 0

    # ★ السقف الفعلي حسب المدة (حماية الجودة للحلقات الطويلة)
    raw_mb = max_mb
    max_mb = _effective_max_mb(dur, max_mb)
    if max_mb != raw_mb:
        print(f"   📈 رفع سقف الحجم {raw_mb}→{max_mb}MB (مدة {int(dur_min)} دقيقة "
              f"تحتاج بتريت أعلى)", flush=True)

    if dur_min > 0:
        print(f"   ⏱️  المدة: {int(dur_min)} دقيقة | الحجم: {im:.1f}MB | "
              f"الحد: {max_mb}MB", flush=True)

    # ── 0) نسخ سريع فقط إذا كان المصدر صغيرًا وبدقة ≤ الهدف ──
    src_h = _video_height(inp)
    # ★ النسخ السريع مسموح فقط إذا كانت الدقة معروفة وضمن 240p.
    #   المصدر 260p لا يُمرَّر كما هو، والمجهول الدقة يُعاد ترميزه لضمان الهدف.
    small_enough = im <= max_mb and src_h > 0 and src_h <= config.COMPRESS_SCALE
    if im <= max_mb and not small_enough:
        print(f"   📐 المصدر {src_h}p > الهدف {config.COMPRESS_SCALE}p — إعادة ترميز",
              flush=True)
    if small_enough:
        print(f"   ⚡ المصدر {im:.1f}MB ≤ {max_mb}MB — نسخ سريع بلا إعادة ترميز...",
              flush=True)
        try:
            if Path(out).exists():
                Path(out).unlink()
        except Exception:
            pass
        t0 = time.time()
        om = _remux_copy(inp, out)
        if om > 0 and om <= max_mb:
            print(f"   ✅ نسخ {im:.1f}→{om:.1f}MB في {time.time()-t0:.0f}s",
                  flush=True)
            return True
        if om > 0:
            print(f"   ⚠️ النسخ {om:.1f}MB > {max_mb}MB — إعادة ترميز", flush=True)
        else:
            print(f"   ⚠️ فشل النسخ السريع — إعادة ترميز", flush=True)

    base_scale = config.COMPRESS_SCALE
    base_crf = config.COMPRESS_CRF
    threads = _resolve_threads()

    # ── ★ حساب سقف البتريت لضبط الحجم في مرور واحد ──
    target_kbps = _target_video_kbps(dur, max_mb)
    if target_kbps:
        print(f"   🎯 بتريت الفيديو المستهدف: {target_kbps} kbps "
              f"(لضمان ≤ {max_mb}MB)", flush=True)
    else:
        print(f"   ⚠️ تعذّر حساب المدة — ضغط بجودة حرة (قد يحتاج محاولة ثانية)",
              flush=True)

    # ── ★ محاولتان فقط: (1) مقيدة بالحجم  (2) احتياطية أقوى ──
    if target_kbps:
        attempts = [
            (base_scale, base_crf, target_kbps),
            (base_scale, base_crf + 6, int(target_kbps * 0.82)),
        ]
    else:
        attempts = [
            (base_scale, base_crf, None),
            (base_scale, base_crf + 8, None),
        ]

    print(f"   🎬 {base_scale}p CRF={base_crf} "
          f"({config.COMPRESS_PRESET}, threads={threads})", flush=True)

    for i, (scale, crf, mr) in enumerate(attempts, 1):
        mr_txt = f" maxrate={mr}k" if mr else ""
        print(f"   🗜️  [{i}/{len(attempts)}] {scale}p CRF={crf}{mr_txt} "
              f"({im:.1f}MB → ?)", flush=True)

        try:
            if Path(out).exists():
                Path(out).unlink()
        except Exception:
            pass

        t0 = time.time()
        om = _compress_once(inp, out, scale, crf, maxrate_kbps=mr, threads=threads)
        elapsed = time.time() - t0
        if om <= 0:
            # ★ احتياطي AAC: بعض المصادر تفشل في فكّ ترميز الصوت (rc=234) —
            #   نعيد المحاولة بنسخ الصوت كما هو بدل إعادة ترميزه.
            print("      🔁 إعادة محاولة الضغط مع نسخ الصوت (تجاوز فشل AAC)...",
                  flush=True)
            try:
                if Path(out).exists():
                    Path(out).unlink()
            except Exception:
                pass
            t0 = time.time()
            om = _compress_once(inp, out, scale, crf, maxrate_kbps=mr,
                                threads=threads, audio_mode="copy")
            elapsed = time.time() - t0

        if om > 0:
            # ★ لا نقبل ملفًا غير قابل للقراءة: ffprobe كان يفشل لاحقًا عند الرفع
            out_dur = _get_duration(out)
            if out_dur <= 0:
                print(f"   ⚠️ الملف الناتج غير صالح (ffprobe) — محاولة أخرى",
                      flush=True)
                try:
                    Path(out).unlink()
                except Exception:
                    pass
                continue
            print(f"   ✅ {im:.1f}→{om:.1f}MB في {elapsed:.0f}s", flush=True)
            if om <= max_mb:
                return True
            print(f"   ⚠️ {om:.1f}MB > {max_mb}MB — إعادة محاولة بضغط أقوى...",
                  flush=True)
        else:
            print(f"   ❌ فشل الترميز — المحاولة التالية", flush=True)

    print(f"   ❌ فشلت كل محاولات الضغط ({len(attempts)} محاولة)", flush=True)
    return False


def _thumb(v, o):
    for ss in ["00:00:05", "00:00:01", "00:00:00"]:
        cmd = [_ffmpeg(), "-err_detect", "ignore_err", "-ss", ss,
               "-i", str(v), "-vframes", "1", "-vf", "scale=320:180",
               "-f", "image2", "-y", str(o)]
        try:
            r = subprocess.run(cmd, capture_output=True, timeout=30)
            if r.returncode == 0 and os.path.exists(o) and os.path.getsize(o) > 1024:
                return True
        except Exception:
            pass
    return False


# ══════════════════════════════════════════════════════════════════════════════
# الواجهة العامة
# ══════════════════════════════════════════════════════════════════════════════
def _token_expired(u: str) -> bool:
    """هل يحتوي الرابط توكنًا منتهيًا؟ (e=/exp=/expires= بصيغة unix)."""
    try:
        q = urllib.parse.urlparse(u or "").query
        if not q:
            return False
        params = urllib.parse.parse_qs(q)
        for key in ("e", "exp", "expires", "expire"):
            for v in params.get(key, []):
                try:
                    exp = int(float(v))
                except Exception:
                    continue
                if exp > 10_000_000:  # طابع زمني وليس مدة
                    return exp <= time.time()
    except Exception:
        pass
    return False


def _refresh_m3u8(urls, tried):
    """★ يعيد رابط m3u8 مُجدَّدًا من صفحة الـembed عند انتهاء توكن CDN.

    كان التوكن المنتهي (403) يحرق كل المرشّحات ثم تُسجّل الحلقة كفشل.
    """
    try:
        import vidsp_player
    except Exception:
        return None
    for u in urls or []:
        if not isinstance(u, str) or not u.startswith("http"):
            continue
        if "m3u8" in u or u in tried:
            continue
        try:
            fresh = vidsp_player.real_m3u8(u)
        except Exception:
            fresh = None
        if fresh and fresh not in tried:
            print(f"    🔄 توكن جديد من {methods.host_of(u)}", flush=True)
            return fresh
    return None


def _candidate_urls(url, urls=None):
    """يبني قائمة روابط فريدة من رابط أساسي + روابط بديلة (failover)."""
    out = []
    for u in ([url] if url else []) + list(urls or []):
        if isinstance(u, str) and u and u not in out:
            out.append(u)
    return out


def download_episode(series_name, episode_num, url,
                     media_type="series", item_name=None, urls=None,
                     geoblock_flag=None):
    """ينزّل ويضغط الحلقة. عند تمرير geoblock_flag (list)، يُضاف عنصر عند الحجب
    الجغرافي حتى يقرأه المُتصل من نفس الخيط بأمان (بلا سباق بين الخيوط)."""
    safe = _safe(item_name or series_name)
    prefix = f"movie_{episode_num:02d}" if media_type == "movie" else f"ep{episode_num:03d}"
    out_dir = MEDIA_DIR / safe
    out_dir.mkdir(parents=True, exist_ok=True)
    raw = out_dir / f"{prefix}_raw.mp4"
    final = out_dir / f"{prefix}.mp4"

    if final.exists() and final.stat().st_size > MIN_SIZE:
        print(f"    ↳ موجودة", flush=True)
        return final

    candidates = _candidate_urls(url, urls)
    if not candidates:
        print(f"    ⏭️  رابط غير مدعوم", flush=True)
        return None

    # ★ صفّر إشارة الحجب الجغرافي لهذه الحلقة (في خيط التنزيل الحالي)
    _clear_geblock()

    episode_timeout = max(int(config.EPISODE_TIMEOUT or 2400), 600)
    deadline = time.time() + episode_timeout
    got = False

    def _attempt(u, budget):
        """محاولة تنزيل واحدة (خيط منفصل + سقف زمني). True عند النجاح."""
        result = [None]
        exc = [None]

        def _worker():
            try:
                result[0] = _run_pipeline(u, raw)
            except Exception as e:
                exc[0] = e

        t = threading.Thread(target=_worker, daemon=True)
        t.start()
        t.join(timeout=max(5.0, float(budget)))

        if t.is_alive():
            print(f"    ⏰ تجاوز {int(budget)}s — إيقاف عمليات هذه الحلقة فقط",
                  flush=True)
            _kill_thread_procs(t.ident)

        if exc[0]:
            print(f"    ⚠️ {str(exc[0])[:150]}", flush=True)

        if result[0] and raw.exists():
            return True

        print(f"    ⚠️ فشل", flush=True)
        try:
            if raw.exists():
                raw.unlink()
        except Exception:
            pass
        return False

    def _finalize():
        """يتحقق من جودة الخام ثم يضغطه إلى الملف النهائي."""
        if not raw.exists():
            return False
        if config.SKIP_COMPRESS:
            try:
                shutil.move(str(raw), str(final))
            except Exception as e:
                print(f"    ⚠️ نقل الملف: {str(e)[:100]}", flush=True)
                return False
            return final.exists() and final.stat().st_size > MIN_SIZE
        # ★ قفل: ترميز واحد في كل مرة (آمن عند معالجة عدة مسلسلات بالتوازي)
        with _COMPRESS_LOCK:
            ok = _compress(raw, final)
        if not ok:
            print("    ❌ فشل الضغط — حفظ عيّنة تشخيص (لن تُرفع)", flush=True)
            try:
                if raw.exists():
                    _diag_dump(raw, "compress-fail")
            except Exception:
                pass
            for _p in (raw, final):
                try:
                    if _p.exists():
                        _p.unlink()
                except Exception:
                    pass
            return False
        try:
            if raw.exists():
                raw.unlink()
        except Exception:
            pass
        return final.exists() and final.stat().st_size > MIN_SIZE

    for i, cand in enumerate(candidates):
        if time.time() >= deadline - 20:
            print("    ⏰ نفدت مهلة الحلقة قبل تجربة المصدر التالي", flush=True)
            break
        if not _is_valid_url(cand):
            print(f"    ⏭️  رابط غير مدعوم ({i + 1}/{len(candidates)})", flush=True)
            continue
        if _token_expired(cand):
            print(f"    ⏳ توكن منتهٍ ({i + 1}/{len(candidates)}) — تخطٍّ وتجديد لاحق",
                  flush=True)
            continue
        if i:
            print(f"    ↻ مصدر بديل {i + 1}/{len(candidates)}...", flush=True)
        print(f"    ↳ تحميل {prefix}...", flush=True)

        budget = deadline - time.time()
        if _attempt(cand, budget):
            # ★ الضغط داخل حلقة الحلول البديلة: فشل الضغط لا يحرق الحلقة
            #   بل يجرّب المصدر التالي (failover حقيقي).
            if _finalize():
                got = True
                break
            print("    ↻ فشل إخراج المصدر الحالي — تجربة المصدر التالي إن وُجد",
                  flush=True)

    # ★ توكن CDN منتهٍ (403): جدّد الرابط من صفحة الـembed وحاول مرة إضافية
    if not got and time.time() < deadline - 20:
        fresh = _refresh_m3u8(([url] if url else []) + list(urls or []),
                              set(candidates))
        if fresh:
            _clear_geblock()
            print(f"    ↳ تحميل {prefix} (توكن مُجدَّد)...", flush=True)
            if _attempt(fresh, deadline - time.time()) and _finalize():
                got = True

    if not got:
        for _p in (raw, final):
            try:
                if _p.exists():
                    _p.unlink()
            except Exception:
                pass
        if geoblock_flag is not None and geblock_raised():
            geoblock_flag.append(True)
        return None

    if not final.exists():
        return None

    try:
        _thumb(final, out_dir / f"{prefix}.jpg")
    except Exception:
        pass

    print(f"    ✅ {final.name} ({final.stat().st_size/1048576:.1f}MB)",
          flush=True)
    return final
