# -*- coding: utf-8 -*-
"""
resolver.py — محرّك استخراج عام (generic) لأي سيرفر/أي مصدر
════════════════════════════════════════════════════════════════════════════
★ لا يعتمد على ترميز كل سيرفر يدوياً، بل سلسلة استراتيجيات مرتّبة
   (وتتعلم الأفضل من methods.py):
     html_m3u8 · dean · atob · js_vars · json_blob · api_discover ·
     redirect · iframe · ytdlp
★ يعيد قائمة «مرشّحات»: dict(url, kind, embed, strategy, host)
════════════════════════════════════════════════════════════════════════════
"""

import json
import re
from urllib.parse import urlparse, urljoin, urlencode

import extractor as EX
import methods
import vidsp_player

from extractor import (
    _M3U8_ANY, _M3U8_KEY, _ATOB, _clean, origin, _iframe_srcs,
    http_get, http_post_json, dean_unpack,
)

MAX_IFRAME_DEPTH = 2
MAX_API_TRIES = 5


# ══════════════════════════════════════════════════════════════════════════
# أدوات جمع/توجيه
# ══════════════════════════════════════════════════════════════════════════
def _collect_urls(text, out, seen):
    if not text:
        return
    for m in _M3U8_KEY.finditer(text):
        _add(m.group(1), out, seen)
    for m in _M3U8_ANY.finditer(text):
        _add(m.group(1), out, seen)


def _add(u, out, seen):
    try:
        u = _clean(u)
        if u.startswith("//"):
            u = "https:" + u
        if not u.startswith("http"):
            return
        if u in seen:
            return
        seen.add(u)
        out.append(u)
    except Exception:
        pass


def _m3u8_from(text):
    out, seen = [], set()
    _collect_urls(text, out, seen)
    return out


def _cand(url, kind, embed, strategy):
    return {
        "url": url,
        "kind": kind,
        "embed": embed,
        "strategy": strategy,
        "host": methods.host_of(embed),
    }


def _ytdlp_cand(embed):
    return _cand(embed, "ytdlp", embed, "ytdlp")


# ══════════════════════════════════════════════════════════════════════════
# الاستراتيجيات البسيطة (من نص HTML مباشرة)
# ══════════════════════════════════════════════════════════════════════════
_JS_VAR_RE = re.compile(
    r"""=\s*["'](https?:\\?/\\?/[^"'\s<>]+?\.(?:m3u8|mpd)[^"'\s<>]*)["']""",
    re.I,
)


def _s_html_m3u8(embed, html, referer, depth):
    return [_cand(u, "m3u8", embed, "html_m3u8") for u in _m3u8_from(html)]


def _s_dean(embed, html, referer, depth):
    up = dean_unpack(html)
    if not up:
        return []
    return [_cand(u, "m3u8", embed, "dean") for u in _m3u8_from(up)]


def _s_atob(embed, html, referer, depth):
    out, seen = [], set()
    for m in _ATOB.finditer(html or ""):
        try:
            import base64
            dec = base64.b64decode(m.group(1) + "===").decode("utf-8", "ignore")
            _collect_urls(dec, out, seen)
        except Exception:
            continue
    return [_cand(u, "m3u8", embed, "atob") for u in out]


def _s_js_vars(embed, html, referer, depth):
    out, seen = [], set()
    raw = (html or "").replace("\\/", "/")
    for m in _JS_VAR_RE.finditer(raw):
        _add(m.group(1), out, seen)
    return [_cand(u, "m3u8", embed, "js_vars") for u in out]


_JSON_BLOB_RE = re.compile(
    r"""["'](?:file|src|url|source|link|playlist|hls|m3u8)["']\s*:\s*"""
    r"""["']([^"']+?\.m3u8[^"']*)["']""",
    re.I,
)


def _s_json_blob(embed, html, referer, depth):
    out, seen = [], set()
    for m in _JSON_BLOB_RE.finditer(html or ""):
        _add(m.group(1), out, seen)
    return [_cand(u, "m3u8", embed, "json_blob") for u in out]


# ══════════════════════════════════════════════════════════════════════════
# تتبّع التحويلات
# ══════════════════════════════════════════════════════════════════════════
_REDIR_RES = [
    re.compile(r"""(?:location\.href|window\.location(?:\.href)?)\s*=\s*["']([^"']+)["']""", re.I),
    re.compile(r"""<meta[^>]+http-equiv=["']refresh["'][^>]+content=["'][^;]+;\s*url=([^"']+)["']""", re.I),
]


def _s_redirect(embed, html, referer, depth):
    if depth >= MAX_IFRAME_DEPTH:
        return []
    for rx in _REDIR_RES:
        m = rx.search(html or "")
        if not m:
            continue
        nxt = _clean(m.group(1))
        if not nxt.startswith("http"):
            nxt = urljoin(embed, nxt)
        r = http_get(nxt, referer=embed, timeout=30)
        if not r or r.status_code >= 400:
            continue
        urls = _m3u8_from(r.text)
        if urls:
            return [_cand(u, "m3u8", nxt, "redirect") for u in urls]
        # استكشاف أعمق داخل الصفحة المحوّل إليها
        deeper = _resolve_embed(nxt, embed, depth + 1, simple_only=True)
        if deeper:
            for c in deeper:
                c["strategy"] = "redirect"
            return deeper
    return []


# ══════════════════════════════════════════════════════════════════════════
# iframe متداخل
# ══════════════════════════════════════════════════════════════════════════
def _s_iframe(embed, html, referer, depth):
    if depth >= MAX_IFRAME_DEPTH:
        return []
    out = []
    emb_host = methods.host_of(embed)
    for src in _iframe_srcs(html or ""):
        if not src.startswith("http"):
            continue
        if methods.host_of(src) == emb_host:
            continue
        r = http_get(src, referer=embed, timeout=30)
        if not r or r.status_code >= 400:
            continue
        urls = _m3u8_from(r.text)
        if not urls:
            up = dean_unpack(r.text)
            if up:
                urls = _m3u8_from(up)
        if urls:
            out += [_cand(u, "m3u8", src, "iframe") for u in urls]
            continue
        deeper = _resolve_embed(src, embed, depth + 1, simple_only=True)
        for c in deeper:
            c["strategy"] = "iframe"
        out += deeper
    return out


# ══════════════════════════════════════════════════════════════════════════
# اكتشاف نقاط API تلقائياً
# ══════════════════════════════════════════════════════════════════════════
_EP_RE = re.compile(
    r"""["']((?:https?:)?//[^"']*?|/[^"']*?)"""
    r"""(?:/api/|/player|/stream|/get(?:video|stream|source)?|/source|"""
    r"""\.php|/video)[^"']*["']""",
    re.I,
)
_ID_KEYS = ["filecode", "code", "vid", "id", "video", "hash", "v", "post"]


def _ids_from(embed, html):
    ids = {}
    for k in _ID_KEYS:
        m = re.search(rf"""[?&]{k}=([A-Za-z0-9_\-]+)""", embed)
        if m:
            ids[k] = m.group(1)
    # filecode من المسار
    try:
        seg = urlparse(embed).path.rstrip("/").split("/")[-1]
        if seg and "." not in seg:
            ids.setdefault("filecode", seg)
    except Exception:
        pass
    for k in _ID_KEYS:
        m = re.search(rf"""["']?{k}["']?\s*[:=]\s*["']([A-Za-z0-9_\-]+)["']""",
                      html or "")
        if m:
            ids.setdefault(k, m.group(1))
    return ids


def _s_api_stream(embed, html, referer, depth):
    """POST /api/stream — ترجمة الحالة المعروفة (vidaraa.cc)."""
    try:
        urls = EX.try_api_stream(embed, html or "", referer=referer)
    except Exception:
        urls = []
    return [_cand(u, "m3u8", embed, "api_stream") for u in (urls or [])]


def _s_api_discover(embed, html, referer, depth):
    if not html:
        return []
    base = origin(embed)
    eps = []
    seen = set()
    for m in _EP_RE.finditer(html):
        u = _clean(m.group(1))
        if not u:
            continue
        if u.startswith("//"):
            u = "https:" + u
        elif u.startswith("/"):
            u = base + u
        if not u.startswith("http") or u in seen:
            continue
        seen.add(u)
        eps.append(u)
        if len(eps) >= MAX_API_TRIES:
            break
    if not eps:
        return []

    ids = _ids_from(embed, html)
    out, seenu = [], set()
    for ep in eps:
        # POST JSON أولاً
        for payload in (
            ids,
            {"filecode": ids.get("filecode", ""), "id": ids.get("id", "")},
            {"device": {"type": "desktop"}, "codecs": ["avc1", "mp4a"], **ids},
        ):
            if not any(payload.values()):
                continue
            r = http_post_json(ep, payload, referer=embed, timeout=20)
            if r and r.status_code < 400:
                for u in _extract_from_response(r):
                    _add(u, out, seenu)
        # GET مع الاستعلام
        if ids:
            q = urlencode({k: v for k, v in ids.items() if v})
            sep = "&" if "?" in ep else "?"
            r = http_get(ep + sep + q, referer=embed, timeout=20, xhr=True)
            if r and r.status_code < 400:
                for u in _extract_from_response(r):
                    _add(u, out, seenu)
        if out:
            break
    return [_cand(u, "m3u8", embed, "api_discover") for u in out]


def _extract_from_response(r):
    urls = []
    try:
        data = r.json()
        for key in ("streaming_url", "file", "url", "source", "m3u8",
                    "src", "playlist", "hls"):
            v = data.get(key) if isinstance(data, dict) else None
            if isinstance(v, str) and v.startswith("http"):
                urls.append(v)
    except Exception:
        pass
    if not urls:
        urls = _m3u8_from(r.text or "")
    return urls


_SIMPLE = {
    "html_m3u8": _s_html_m3u8,
    "dean": _s_dean,
    "atob": _s_atob,
    "js_vars": _s_js_vars,
    "json_blob": _s_json_blob,
    "api_stream": _s_api_stream,
    "redirect": _s_redirect,
    "iframe": _s_iframe,
    "api_discover": _s_api_discover,
}


# ══════════════════════════════════════════════════════════════════════════
# حل صفحة embed واحدة
# ══════════════════════════════════════════════════════════════════════════
def _resolve_embed(embed, referer, depth=0, simple_only=False):
    host = methods.host_of(embed)
    # ★ مشغّل vidsp: الرابط الظاهر وهمي (sp=1) ⇒ نستخرج الحقيقي (sp=300)
    if not simple_only and "vidsp" in host:
        try:
            real = vidsp_player.real_m3u8(embed, referer)
        except Exception:
            real = None
        if real:
            methods.record_extract(host, "vidsp_player", True)
            return [_cand(real, "m3u8", embed, "vidsp_player"),
                    _ytdlp_cand(embed)]
    r = http_get(embed, referer=referer, timeout=30)
    if not r or r.status_code >= 400:
        return [_ytdlp_cand(embed)]
    html = r.text or ""

    order = [s for s in methods.extract_order(host) if s != "ytdlp"]
    if simple_only:
        order = [s for s in order if s in
                 ("html_m3u8", "dean", "atob", "js_vars", "json_blob",
                  "api_stream")]

    for strat in order:
        fn = _SIMPLE.get(strat)
        if not fn:
            continue
        try:
            cands = fn(embed, html, referer, depth)
        except Exception:
            cands = []
        if cands:
            methods.record_extract(host, strat, True)
            if not any(c["kind"] == "ytdlp" for c in cands):
                cands.append(_ytdlp_cand(embed))
            return cands

    # ★ لم نجد أي نمط في الطبقة السطحية — نجري تمريرة عميقة (iframe/redirect/
    #   api_discover) لاكتشاف m3u8 مخفي قبل اللجوء إلى yt-dlp فقط.
    if not simple_only:
        deep = [s for s in methods.extract_order(host)
                if s in ("iframe", "redirect", "api_discover") and
                s not in order]
        for strat in deep:
            fn = _SIMPLE.get(strat)
            if not fn:
                continue
            try:
                cands = fn(embed, html, referer, depth)
            except Exception:
                cands = []
            if cands:
                methods.record_extract(host, strat, True)
                if not any(c["kind"] == "ytdlp" for c in cands):
                    cands.append(_ytdlp_cand(embed))
                return cands

    # لم نجد أي نمط ⇒ نترك yt-dlp كشبكة أمان
    return [_ytdlp_cand(embed)]


# ══════════════════════════════════════════════════════════════════════════
# الواجهة العامة
# ══════════════════════════════════════════════════════════════════════════
def resolve(url):
    """
    من رابط حلقة → (قائمة مرشّحات, referer).
    كل مرشّح: dict(url, kind, embed, strategy, host).
    """
    methods.ensure_files()

    # ★ يوتيوب: لا نستخرج m3u8 من صفحته (يتطلب جلسة/توقيع) — yt-dlp هو المسار
    #   الوحيد المؤكَّد (عبر WARP). نتجاوز سلسلة الاستخراج العامة مباشرةً.
    _u = url or ""
    if "youtube.com/watch" in _u or "youtu.be/" in _u:
        return [_ytdlp_cand(_u)], _u

    try:
        embeds, referer = EX.get_servers(url)
    except Exception:
        embeds, referer = [], url

    if not embeds:
        # مصدر لا يكشف سيرفرات (egybest) أو فشل الكشف ⇒ نجرّب الصفحة نفسها
        embeds = [url]

    candidates = []
    seen = set()
    ytdlp_fallback = []
    for embed in embeds:
        for c in _resolve_embed(embed, referer):
            key = (c["url"], c["kind"], c["embed"])
            if key in seen:
                continue
            seen.add(key)
            # ★ نؤجّل شبكة الأمان (yt-dlp) للنهاية حتى نجرّب كل سيرفرات
            #   m3u8 الحقيقية أولاً — يمنع تعليق yt-dlp من حجب سيرفر آخر شغّال.
            if c.get("kind") == "ytdlp":
                ytdlp_fallback.append(c)
            else:
                candidates.append(c)
    candidates.extend(ytdlp_fallback)

    # ★ ترتيب تكيّفي: السيرفرات التي نجحت سابقاً أولاً (تعلّم عبر التشغيلات)
    if methods.adaptive_enabled():
        try:
            candidates.sort(key=lambda c: methods.result_rank(c.get("host") or ""))
        except Exception:
            pass

    return candidates, referer
