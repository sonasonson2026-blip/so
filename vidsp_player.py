# -*- coding: utf-8 -*-
"""
vidsp_player.py — استخراج رابط البث الحقيقي من مشغّل vidsp (v.vidsp.net)
════════════════════════════════════════════════════════════════════════════
المشغّل يضع في الصفحة رابط m3u8 «وهمي» (sp=1) لا يعمل (403)، ويجلب الرابط
الحقيقي (sp=300) عبر POST /dl {op: playerddl} ثم يفكّه بدالة decrypt().
نستعمل دالة الموقع نفسها عبر Node لتجنّب إعادة كتابة خوارزمية TEA.
"""

import os
import re
import subprocess
import sys
import tempfile

from curl_cffi import requests as cffi

_IMP = "safari17_0"
_TEAR = {}


def _origin(u):
    from urllib.parse import urlsplit
    p = urlsplit(u)
    return f"{p.scheme}://{p.netloc}"


def _headers(referer):
    return {"Accept": "*/*", "User-Agent": "Mozilla/5.0", "Referer": referer}


_PDDL_RE = re.compile(
    r"""op:?\s*['"]playerddl['"].*?file_code:?\s*['"]([^'"]+)['"]""" +
    r""".*?hash:?\s*['"]([^'"]+)['"]""", re.S)


def _extract_ids(html):
    m = _PDDL_RE.search(html or "")
    if m:
        return m.group(1), m.group(2)
    fc = re.search(r"""file_code:\s*['"]([^'"]+)['"]""", html or "")
    hs = re.search(r"""hash:\s*['"]([^'"]+)['"]""", html or "")
    if fc and hs:
        return fc.group(1), hs.group(1)
    return None, None


def _tear_path(origin, timeout):
    if origin in _TEAR:
        return _TEAR[origin]
    r = cffi.get(origin + "/js/tear.js", headers=_headers(origin + "/"),
                 impersonate=_IMP, timeout=timeout, verify=False)
    if r.status_code >= 400 or len(r.content) < 1000:
        raise RuntimeError(f"tear.js fetch failed ({r.status_code})")
    fd, pth = tempfile.mkstemp(prefix="tear_", suffix=".js")
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write(r.text)
    _TEAR[origin] = pth
    return pth


def _node_decrypt(tear, seed, file_, timeout=60):
    js = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                      "vidsp_decrypt.js")
    out = tempfile.mktemp(prefix="dec_", suffix=".txt")
    subprocess.run(["node", js, tear, seed, file_, out],
                   check=True, timeout=timeout,
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        with open(out, encoding="utf-8", errors="replace") as f:
            url = f.read().strip()
    finally:
        try:
            os.remove(out)
        except OSError:
            pass
    return url if url.startswith("http") else None


def real_m3u8(embed, referer=None, timeout=30):
    """يعيد رابط m3u8 الحقيقي (sp=300) أو None."""
    try:
        origin = _origin(embed)
        referer = referer or (origin + "/")
        r = cffi.get(embed, headers=_headers(referer), impersonate=_IMP,
                     timeout=timeout, verify=False)
        if r.status_code >= 400:
            print(f"   [vidsp] embed {r.status_code}", file=sys.stderr)
            return None
        file_code, hsh = _extract_ids(r.text)
        if not file_code or not hsh:
            print("   [vidsp] no playerddl ids", file=sys.stderr)
            return None
        p = cffi.post(
            origin + "/dl",
            data={"op": "playerddl", "file_code": file_code, "hash": hsh},
            headers={**_headers(embed), "X-Requested-With": "XMLHttpRequest",
                     "Origin": origin},
            impersonate=_IMP, timeout=timeout, verify=False)
        if p.status_code >= 400:
            print(f"   [vidsp] /dl {p.status_code}", file=sys.stderr)
            return None
        arr = p.json()
        item = arr[0]
        tear = _tear_path(origin, timeout)
        url = _node_decrypt(tear, item.get("seed", ""), item.get("file", ""))
        if url:
            print(f"   [vidsp] real m3u8: {url[:110]}", file=sys.stderr)
        return url
    except Exception as ex:
        print(f"   [vidsp] err {ex}", file=sys.stderr)
        return None
