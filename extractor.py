# -*- coding: utf-8 -*-
"""
extractor.py — استخراج روابط m3u8 من مصادر المشاهدة بدون متصفح
════════════════════════════════════════════════════════════════════════════
★ v1 (بديل SeleniumBase/Xvfb):
    - كل الطلبات عبر curl_cffi مع impersonation (safari17_0 أولاً — يعمل على Cloudflare).
    - كشف السيرفرات:
        · u3seq  : getServer2(id,video,sId) → iframe2.php?id=POSTID&video=N&serverId=SID
        · yam    : see.php?vid=XXX → ul.WatchList li[data-embed-url]
        · egybest: watch.php?vid=XXX (السيرفرات تتطلب تسجيل دخول → لا شيء للزوار)
    - استخراج m3u8 من صفحة الـembed:
        · مباشر في HTML (vidsp.net: jwplayer(...).setup({sources:[{file:"...m3u8"}]}))
        · JS مُعبّأ (Dean Edwards) — vidspeed.org / uqload.net
        · متغيّرات JS (vidaraa.cc: streaming_url = "...")
        · atob(base64)
════════════════════════════════════════════════════════════════════════════
"""

import re
import base64
import socket
from urllib.parse import urlparse, urljoin

from curl_cffi import requests as cffi

try:
    from config import config as _config
except Exception:  # pragma: no cover
    _config = None


def _proxies(url=None):
    if _config is not None:
        try:
            return _config.proxy_map_for(url)
        except Exception:
            return None
    return None


try:
    import methods as _methods
except Exception:  # pragma: no cover
    _methods = None


def _imps_for(url):
    """ترتيب البصمات لهذا الـhost (المُتعلَّم أولاً) — تكيّفي."""
    try:
        h = urlparse(url).netloc.lower()
        if _methods is not None:
            return _methods.impersonations_for(h, IMPERSONATIONS)
    except Exception:
        pass
    return list(IMPERSONATIONS)


def _learn_imp(url, imp):
    """يسجّل أفضل بصمة عملت لهذا الـhost (تعلّم)."""
    try:
        h = urlparse(url).netloc.lower()
        if _methods is not None:
            _methods.set_impersonation(h, imp)
    except Exception:
        pass

# safari17_0 يعمل على Cloudflare (u3seq .cam) — الباقي كاحتياط
IMPERSONATIONS = ["safari17_0", "chrome120", "chrome124", "chrome110", "chrome104"]

UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
      "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Safari/605.1.15")


def origin(u: str) -> str:
    try:
        p = urlparse(u)
        return f"{p.scheme}://{p.netloc}"
    except Exception:
        return ""


# ══════════════════════════════════════════════════════════════════════════
# HTTP (curl_cffi + impersonation rotation)
# ══════════════════════════════════════════════════════════════════════════
def _mk_headers(referer=None, xhr=False):
    headers = {
        "Accept": "*/*",
        "Accept-Language": "ar,en-US;q=0.9,en;q=0.8",
        "User-Agent": UA,
    }
    if xhr:
        headers["X-Requested-With"] = "XMLHttpRequest"
    if referer:
        headers["Referer"] = referer
        headers["Origin"] = origin(referer)
    return headers


def _is_geoblock(resp):
    """يكتشف صفحة «حجب الدولة» التي يردّها بعض المشغّلات (okhd) لمراكز البيانات."""
    try:
        if resp is None:
            return False
        body = (resp.text or "")
        if len(body) > 500:
            return False
        low = body.lower()
        return ("not allowed" in low) or ("country is not allowed" in low)
    except Exception:
        return False


def tor_new_identity(control_port=9051, timeout=10):
    """يطلب مخرجاً جديداً من Tor عبر منفذ التحكم (SIGNAL NEWNYM)."""
    try:
        s = socket.create_connection(("127.0.0.1", control_port), timeout=timeout)
        s.sendall(b"AUTHENTICATE\r\nSIGNAL NEWNYM\r\nQUIT\r\n")
        data = s.recv(512)
        s.close()
        return b"250" in data
    except Exception:
        return False


def http_get(url, referer=None, timeout=30, xhr=False, allow_redirects=True,
             session=None):
    """GET عبر curl_cffi مع تدوير impersonation. يتخطّى 403/503 (Cloudflare)."""
    last = None
    for imp in _imps_for(url):
        for verify in (True, False):
            try:
                getter = session.get if session is not None else cffi.get
                r = getter(url, headers=_mk_headers(referer, xhr), impersonate=imp,
                           timeout=timeout, allow_redirects=allow_redirects,
                           verify=verify, proxies=_proxies(url))
                if r.status_code < 400 and len(r.content) > 0:
                    # ★ حجب جغرافي عبر بروكسي: نغيّر مخرج Tor ونعيد المحاولة
                    if _proxies(url) and _is_geoblock(r):
                        last = r
                        tor_new_identity()
                        continue
                    _learn_imp(url, imp)
                    return r
                last = r
            except Exception:
                continue
    return last


def http_post_json(url, payload, referer=None, timeout=30):
    """POST JSON عبر curl_cffi (لاستخدام API المشغّلات مثل vidaraa.cc)."""
    last = None
    for imp in _imps_for(url):
        for verify in (True, False):
            try:
                headers = _mk_headers(referer)
                headers["Content-Type"] = "application/json"
                headers["Accept"] = "application/json, text/plain, */*"
                r = cffi.post(url, json=payload, headers=headers,
                              impersonate=imp, timeout=timeout, verify=verify,
                              proxies=_proxies(url))
                if r.status_code < 400:
                    _learn_imp(url, imp)
                    return r
                last = r
            except Exception:
                continue
    return last


# ══════════════════════════════════════════════════════════════════════════
# Dean Edwards JS unpacker (نُسخة بايثون)
# ══════════════════════════════════════════════════════════════════════════
def dean_unpack(src: str):
    m = re.search(
        r"eval\(function\(p,a,c,k,e,d\).*?\}\('(.*?)',(\d+),(\d+),'(.*?)'\.split\('\|'\)",
        src, re.S)
    if not m:
        return None
    p, a, c, k = m.group(1), int(m.group(2)), int(m.group(3)), m.group(4).split('|')

    def b36(x):
        s = "0123456789abcdefghijklmnopqrstuvwxyz"
        r = ""
        if x == 0:
            return "0"
        while x > 0:
            r = s[x % 36] + r
            x //= 36
        return r

    def enc(cc):
        return (enc(cc // a) if cc >= a else "") + (
            chr(cc % a + 29) if cc % a > 35 else b36(cc % a))

    while c > 0:
        c -= 1
        if c < len(k) and k[c]:
            p = re.sub(r'\b' + re.escape(enc(c)) + r'\b', k[c], p)
    return p


# ══════════════════════════════════════════════════════════════════════════
# استخراج m3u8 من HTML الـembed
# ══════════════════════════════════════════════════════════════════════════
_M3U8_ANY = re.compile(r'(https?:\\?/\\?/[^\s"\'<>\\]+?\.m3u8[^\s"\'<>\\]*)', re.I)
_M3U8_KEY = re.compile(
    r'["\']?(?:file|src|source|url|streaming_url|video_url|hls|m3u8)["\']?\s*[:=]\s*'
    r'["\']([^"\']+\.m3u8[^"\']*)["\']', re.I)
_ATOB = re.compile(r'atob\(\s*["\']([A-Za-z0-9+/=]{40,})["\']\s*\)', re.I)


def _clean(u: str) -> str:
    return (u.replace("\\/", "/").replace("\\u0026", "&")
            .replace("&amp;", "&").strip())


def extract_m3u8(html: str):
    """يعيد (قائمة روابط m3u8 فريدة، هل كان مُعبّأ)."""
    found = []

    def _collect(text):
        for m in _M3U8_KEY.finditer(text):
            found.append(m.group(1))
        for m in _M3U8_ANY.finditer(text):
            found.append(m.group(1))

    _collect(html)

    packed = False
    up = dean_unpack(html)
    if up:
        packed = True
        _collect(up)

    # atob(base64)
    for m in _ATOB.finditer(html):
        try:
            dec = base64.b64decode(m.group(1) + "===").decode("utf-8", "ignore")
            _collect(dec)
        except Exception:
            pass

    out = []
    for u in found:
        u = _clean(u)
        if u.startswith("//"):
            u = "https:" + u
        if not u.startswith("http"):
            continue
        if u not in out:
            out.append(u)
    return out, packed


# ══════════════════════════════════════════════════════════════════════════
# كشف السيرفرات لكل مصدر
# ══════════════════════════════════════════════════════════════════════════
def _iframe_srcs(text: str):
    out = []
    for m in re.finditer(r'<iframe[^>]+src=["\']([^"\']+)["\']', text, re.I):
        u = _clean(m.group(1))
        if u.startswith("http") and u not in out:
            out.append(u)
    return out


def servers_u3seq(url: str):
    """يعيد قائمة روابط الـembed لكل سيرفر u3seq."""
    watch = url.split("?")[0]
    if not watch.endswith("/"):
        watch += "/"
    watch += "?do=watch"

    r = http_get(watch, referer=origin(url) + "/")
    if not r or r.status_code >= 400:
        return [], watch
    html = r.text

    pid_m = re.search(r'vo_postID\s*=\s*["\']?(\d+)', html)
    td_m = re.search(r'themeDir\s*=\s*["\']([^"\']+)', html)
    pid = pid_m.group(1) if pid_m else None
    td = td_m.group(1) if td_m else None

    embeds = _iframe_srcs(html)

    servers = []
    for m in re.finditer(r"getServer2\(\s*this\.id\s*,\s*(\d+)\s*,\s*(\d+)\s*\)", html):
        servers.append((m.group(1), m.group(2)))

    if pid and td:
        for vid, sid in servers:
            ajax = f"{td}/temp/ajax/iframe2.php?id={pid}&video={vid}&serverId={sid}"
            rr = http_get(ajax, referer=watch, xhr=True, timeout=25)
            if rr and rr.status_code < 400:
                for u in _iframe_srcs(rr.text):
                    if u not in embeds:
                        embeds.append(u)
    return embeds, watch


def servers_yam(url: str):
    """يعيد قائمة روابط الـembed لكل سيرفر yam."""
    m = re.search(r"[?&]vid=([A-Za-z0-9]+)", url)
    base = origin(url) or "https://yam.ahwaktv.net"
    if m:
        see_url = f"{base}/see.php?vid={m.group(1)}"
    else:
        see_url = url

    r = http_get(see_url, referer=base + "/")
    if not r or r.status_code >= 400:
        return [], see_url
    html = r.text

    embeds = []
    for m in re.finditer(r'data-embed-url=["\']([^"\']+)["\']', html):
        u = _clean(m.group(1))
        if u.startswith("http") and u not in embeds:
            embeds.append(u)

    if not embeds:
        embeds = _iframe_srcs(html)

    return embeds, see_url


def servers_egybest(url: str):
    """
    egybest: watch.php يحوّل إلى embed.php (رابط تشغيل خارجي عبر iframe).
    نستخرج رابط embed.php من الـmeta ثم نقرأ المشغّلات الحقيقية (iframes)
    مثل mp5.okhd.site التي يكشفها resolver عبر dean/atob.
    """
    m = re.search(r"[?&]vid=([A-Za-z0-9]+)", url)
    watch = url
    r = http_get(watch, referer=origin(url) + "/")
    if not r or r.status_code >= 400:
        return [], watch
    html = r.text

    # ★ رابط embed.php الرسمي من الـmeta (og:video:secure_url/twitter:player)
    #   أو من متغيّر embed_url داخل سكربت الصفحة.
    mm = (re.search(r'og:video:secure_url"\s+content=["\']([^"\']+)["\']', html)
          or re.search(r'twitter:player"\s+content=["\']([^"\']+)["\']', html)
          or re.search(r'embed_url\s*[:=]\s*["\']([^"\']+)["\']', html))
    if mm:
        embed_url = _clean(mm.group(1))
    elif m:
        embed_url = f"{origin(url) or 'https://egybesstt.hair'}/embed.php?vid={m.group(1)}"
    else:
        return [], url

    if embed_url.startswith("//"):
        embed_url = "https:" + embed_url

    # ★ صفحة embed.php تحتوي iframe للمشغّل الحقيقي (قد لا يتعرّف عليه yt-dlp)
    r2 = http_get(embed_url, referer=url, timeout=30)
    players = []
    if r2 is not None and r2.status_code < 400:
        for u in _iframe_srcs(r2.text):
            if u.startswith("//"):
                u = "https:" + u
            if u != embed_url and u not in players:
                players.append(u)
    if players:
        return players, embed_url
    return [embed_url], url



def servers_almeshkah(url: str):
    """فنون tv (PHP Melody): الحلقة تعرض سيرفراتها كـ data-embed="<iframe src=...>"."""
    r = http_get(url, timeout=30)
    if not r or r.status_code >= 400:
        return [], url
    embeds = []
    for m in re.finditer(r'data-embed=(?:"([^"]*)"|\'([^\']*)\')', r.text, re.I | re.S):
        for u in _iframe_srcs(m.group(1) or m.group(2) or ''):
            if u not in embeds:
                embeds.append(u)
    # ★ السيرفر الأساسي يظهر كـ <link itemprop="embedUrl" href="...">
    for m in re.finditer(r'itemprop=["\']embedUrl["\'][^>]*?href=["\']([^"\']+)', r.text, re.I):
        u = _clean(m.group(1))
        if u.startswith("http") and u not in embeds:
            embeds.append(u)
    for m in re.finditer(r'href=["\']([^"\']+)["\'][^>]*?itemprop=["\']embedUrl["\']', r.text, re.I):
        u = _clean(m.group(1))
        if u.startswith("http") and u not in embeds:
            embeds.append(u)
    for u in _iframe_srcs(r.text):
        if u not in embeds:
            embeds.append(u)
    return embeds, url


def _filecode_of(embed_url: str):
    """يستخرج filecode من رابط الـembed (vidaraa.cc/e/XXXX أو ?filecode=XXXX)."""
    m = re.search(r"[?&]filecode=([A-Za-z0-9]+)", embed_url)
    if m:
        return m.group(1)
    path = urlparse(embed_url).path.rstrip("/")
    seg = path.split("/")[-1]
    return seg if seg else ""


def try_api_stream(embed_url: str, html: str, referer=None):
    """
    بعض المشغّلات (vidaraa.cc وأمثالها) تجلب الرابط عبر POST /api/stream.
    يعيد قائمة m3u8.
    """
    if "/api/stream" not in html and "api/stream" not in html:
        return []
    fc = _filecode_of(embed_url)
    if not fc:
        return []
    base = origin(embed_url)
    r = http_post_json(f"{base}/api/stream", {"filecode": fc},
                       referer=embed_url)
    if not r or r.status_code >= 400:
        # بعض النسخ تتطلب device/codecs
        r = http_post_json(f"{base}/api/stream",
                           {"filecode": fc, "device": {"type": "desktop"},
                            "codecs": ["avc1", "mp4a"]},
                           referer=embed_url)
    if not r or r.status_code >= 400:
        return []
    out = []
    try:
        data = r.json()
    except Exception:
        return []
    for key in ("streaming_url", "file", "url", "source", "m3u8"):
        v = data.get(key)
        if isinstance(v, str) and v.startswith("http"):
            out.append(v)
    # احتياطي: ابحث في أي نص
    if not out:
        m3, _ = extract_m3u8(r.text)
        out = m3
    return out


# ══════════════════════════════════════════════════════════════════════════
# الواجهة العامة
# ══════════════════════════════════════════════════════════════════════════
def source_of(url: str) -> str:
    u = (url or "").lower()
    if "modablaj-" in u or "/video/" in u or "3seq" in u:
        return "u3seq"
    if "yam." in u or "ahwaktv" in u:
        return "yam"
    if "egybest" in u or "egybesstt" in u:
        return "egybest"
    # لاروزا قالب melody/echo مطابق لـ egybest (og:video → embed.php → okhd)
    if "larooza" in u or "laroz" in u:
        return "egybest"
    if "almeshkah" in u:
        return "almeshkah"
    return "u3seq"


def get_servers(url: str):
    """يعيد (قائمة روابط embed، رابط الصفحة المرجعية)."""
    src = source_of(url)
    if src == "yam":
        return servers_yam(url)
    if src == "egybest":
        return servers_egybest(url)
    if src == "almeshkah":
        return servers_almeshkah(url)
    return servers_u3seq(url)


def resolve_m3u8(url: str):
    """
    من رابط الحلقة → قائمة روابط m3u8 المرشّحة (من كل السيرفرات).
    يعيد (m3u8_list, referer).
    """
    embeds, referer = get_servers(url)
    results = []
    for embed in embeds:
        r = http_get(embed, referer=referer, timeout=30)
        if not r or r.status_code >= 400:
            continue
        m3u8s, _ = extract_m3u8(r.text)
        # مشغّلات تعتمد POST /api/stream (vidaraa.cc ...)
        if not m3u8s:
            m3u8s = try_api_stream(embed, r.text, referer=referer)
        # لو الـembed يحوّل لصفحة أخرى فيها m3u8
        if not m3u8s:
            for m in re.finditer(r'(?:location\.href|window\.location)\s*=\s*["\']([^"\']+)["\']', r.text):
                nxt = _clean(m.group(1))
                if nxt.startswith("http"):
                    r2 = http_get(nxt, referer=embed, timeout=30)
                    if r2 and r2.status_code < 400:
                        m3u8s, _ = extract_m3u8(r2.text)
                        if m3u8s:
                            embed = nxt
                            break
        for u in m3u8s:
            results.append((u, embed))
    return results, referer


if __name__ == "__main__":
    import sys
    target = sys.argv[1] if len(sys.argv) > 1 else \
        "https://u.3seq.com/video/modablaj-muhtemel-ask-episode-01/"
    print("URL:", target, "| source:", source_of(target))
    embeds, ref = get_servers(target)
    print("referer:", ref)
    print("embeds:")
    for e in embeds:
        print("  ", e)
    res, _ = resolve_m3u8(target)
    print("m3u8 candidates:")
    for u, src in res:
        print(f"   [{src[:50]}] {u[:120]}")
