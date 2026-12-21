#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
epnums.py — رقم الحلقة الحقيقي من رابط المصدر.

★ سبب وجود الملف:
  رقم الحلقة «الرسمي» الوحيد هو الرقم الموجود في صفحة/رابط المصدر، لأن
  الفيديو نفسه هو محتوى تلك الصفحة. أي إعادة ترقيم داخلية (1..N) تفصل
  العنوان عن المحتوى، فيُرفع فيلم الحلقة 60 بعنوان «الحلقة 1».

  لذلك: نقرأ رقم الحلقة من الـslug، ونعتبره المرجع، ونرفض أي رقم يخالفه.

الأنماط المدعومة (أمثلة حقيقية من المصادر):
  .../modablaj-veliaht-episode-16/            -> (None, 16)
  .../sahipsizler-episode-03-qtbt/            -> (None, 3)
  .../modablaj-sevdigim-sensin-episode-s02e03/-> (2, 3)
  .../modablaj-...-s02e01/                    -> (2, 1)
  .../...-ep-08-xxxx/                         -> (None, 8)
  .../...-الحلقة-12/                          -> (None, 12)

روابط بلا رقم (تُرجع None ولا تُلمس):
  https://egybesstt.lol/watch.php?vid=e8cbe6202
  https://laroza.buzz/video.php?vid=3922019fc
"""
import re

# sXXeYY أولاً — لأنه أدق وأقوى من مجرد رقم
_RE_SEASON_EP = re.compile(r"s(\d{1,3})\s*e\s*(\d{1,4})(?!\d)", re.I)
_RE_EPISODE = re.compile(r"(?:episode|ep)[-_ ]?0*(\d{1,4})(?!\d)", re.I)
_RE_ARABIC = re.compile(r"الحلق(?:ة|ه)[-_ ]?0*(\d{1,4})(?!\d)")
# مسار ينتهي برقم داخل مقطع واضح: /watch/12 أو /episode/12
_RE_PATH = re.compile(r"/(?:episode|ep|watch|video)[-_/]0*(\d{1,4})/?(?:[?#].*)?$", re.I)


def from_url(url):
    """يعيد (season, number) أو None إن لم يكن في الرابط رقم حلقة صريح.

    season = None يعني الرابط لا يحدد الموسم (ترقيم متصل).
    """
    u = str(url or "")
    if not u:
        return None

    m = _RE_SEASON_EP.search(u)
    if m:
        return int(m.group(1)), int(m.group(2))

    for rx in (_RE_EPISODE, _RE_ARABIC, _RE_PATH):
        m = rx.search(u)
        if m:
            try:
                return None, int(m.group(1))
            except Exception:
                return None
    return None


def number_from_url(url):
    """رقم الحلقة فقط (أو None)."""
    got = from_url(url)
    return got[1] if got else None


def season_from_url(url):
    """رقم الموسم فقط (أو None)."""
    got = from_url(url)
    return got[0] if got else None


def label(url):
    """نص مختصر للتشخيص: 's2e3' أو '#16' أو '-'."""
    got = from_url(url)
    if not got:
        return "-"
    s, n = got
    return f"s{s}e{n}" if s else f"#{n}"


# ─────────────────────────────────────────────────────────────────────────────
# ★ رقم الحلقة من صفحة المصدر نفسها (لما الرابط مايحملش رقمًا)
#   روابط مثل watch.php?vid=abcd ليس فيها رقم، وكانت الأرقام بتتولّد من
#   ترتيب الصفحة، فحلقات المصدر كانت تترفع بأرقام مزيّفة (مثال: 137 بدل 83،
#   109 بدل 69). الرقم الصحيح مكتوب في <title> صفحة الحلقة، فنقرأه من هناك
#   ونخزّنه مؤقتًا حتى لا نُكرّر الطلب.
# ─────────────────────────────────────────────────────────────────────────────
import json as _json
import os as _os
import re as _re
import urllib.parse as _urlparse
import urllib.request as _urlreq
from pathlib import Path as _Path

_CACHE_PATH = _Path("data/ep_title_cache.json")
_cache = None
_AR = str.maketrans("٠١٢٣٤٥٦٧٨٩", "0123456789")
_RE_TITLE_EP = _re.compile(r"الحلق[ةه]\s*(?:رقم\s*)?(\d{1,4})")
_RE_TITLE_SE = _re.compile(r"الموسم\s*(\d{1,2})")


def _load_cache():
    global _cache
    if _cache is None:
        try:
            _cache = _json.loads(_CACHE_PATH.read_text(encoding="utf-8"))
        except Exception:
            _cache = {}
    return _cache


def _save_cache():
    try:
        _CACHE_PATH.parent.mkdir(parents=True, exist_ok=True)
        _CACHE_PATH.write_text(_json.dumps(_cache, ensure_ascii=False),
                               encoding="utf-8")
    except Exception:
        pass


def page_title(url, timeout=25):
    """عنوان صفحة المصدر (HTML <title>) أو "" لو فشل الطلب."""
    try:
        req = _urlreq.Request(
            str(url),
            headers={"User-Agent": "Mozilla/5.0 (Linux; Android 13) "
                                    "AppleWebKit/537.36 Chrome/120 Mobile Safari/537.36",
                     "Accept-Language": "ar,en;q=0.8"})
        html = _urlreq.urlopen(req, timeout=timeout).read().decode("utf-8", "ignore")
        m = _re.search(r"<title[^>]*>(.*?)</title>", html, _re.S | _re.I)
        return (m.group(1).strip() if m else "")
    except Exception:
        return ""


def from_page(url, timeout=25):
    """(season, number) من عنوان صفحة الحلقة، أو None. مع تخزين مؤقت."""
    u = str(url or "")
    if not u:
        return None
    c = _load_cache()
    if u in c:
        v = c[u]
        return (v[0], v[1]) if v else None
    t = page_title(u, timeout=timeout)
    if not t:
        return None
    t2 = t.translate(_AR)
    m = _RE_TITLE_EP.search(t2)
    if not m:
        c[u] = None
        _save_cache()
        return None
    num = int(m.group(1))
    sm = _RE_TITLE_SE.search(t2)
    season = int(sm.group(1)) if sm else None
    c[u] = [season, num]
    _save_cache()
    return season, num


def resolve(url, timeout=25):
    """رقم الحلقة الموثوق: من الرابط إن وُجد، وإلا من عنوان صفحة المصدر."""
    got = from_url(url)
    if got and got[1]:
        return got[1]
    got = from_page(url, timeout=timeout)
    return got[1] if got else None


def resolve_season(url, timeout=25):
    got = from_url(url)
    if got and got[0]:
        return got[0]
    got = from_page(url, timeout=timeout)
    return got[0] if got else None
