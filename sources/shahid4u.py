"""
sources/shahid4u.py — جلب أعمال شاهد فور يو (Shahid4U)
يتبع نفس واجهة المصادر الأخرى: fetch() -> List[dict{name,url,poster,category,genre,source,episodes}]
مع إعدادات قابلة للتهيئة عبر البيئة للتعامل مع تغيّر النطاق/البنية.
"""
import os
import re
import html as _html
from typing import List, Dict
from urllib.parse import urljoin, urlparse
from concurrent.futures import ThreadPoolExecutor, as_completed

from curl_cffi import requests as cffi

try:
    from config import config
except Exception:
    config = None

BASE = os.environ.get("SHAHID4U_BASE_URL", "https://shahid4u.bid").rstrip("/")
# ★ عند تغيّر النطاق نتجرب البدائل تلقائياً (shahid4u.day صار صفحة JS/إعلانات).
FALLBACK_BASES = [u.strip().rstrip("/") for u in os.environ.get(
    "SHAHID4U_FALLBACK_BASES", "https://shahed4u.here,https://shahid4u.link,https://shahid4u.day"
).split(",") if u.strip()]
# مسارات/تصنيفات للفحص (قابلة للتخصيص)
LIST_PATHS = [p.strip() for p in os.environ.get(
    "SHAHID4U_PATHS",
    "/series/,/movies/,/category/مسلسلات-تركية/,/category/مسلسلات-اجنبي/,/category/مسلسلات-عربي/,/category/افلام-اجنبي/,/category/افلام-عربي/"
).split(",") if p.strip()]
MAX_PAGES = max(1, int(os.environ.get("SHAHID4U_MAX_PAGES", "40") or "40"))
WORKERS = max(2, int(os.environ.get("SHAHID4U_WORKERS", "6") or "6"))
FETCH_LIMIT = max(1, int(os.environ.get("SHAHID4U_FETCH_LIMIT", "400") or "400"))

_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
       "(KHTML, like Gecko) Chrome/124.0 Safari/537.36")
_IMPS = ["chrome124", "chrome120", "safari17_0", "chrome110"]

_DISC = {"base": ""}

def _proxies(url=None):
    """بروكسي محدّد بال域名 فقط — لا نمرّر كل الطلبات عبر بروكسي عام."""
    try:
        return config.proxy_map_for(url) if config else None
    except Exception:
        return None

def _get(url, timeout=25):
    for imp in _IMPS:
        for verify in (True, False):
            try:
                r = cffi.get(url, headers={"User-Agent": _UA, "Accept-Language": "ar,en;q=0.9", "Referer": _eff()+"/"},
                             impersonate=imp, timeout=timeout, verify=verify, allow_redirects=True, proxies=_proxies(url))
                if r is not None and r.status_code < 400 and (r.content or b""):
                    return r
            except Exception:
                continue
    return None

def _eff():
    if not _DISC["base"]:
        for cand in [BASE] + FALLBACK_BASES:
            if not cand:
                continue
            _DISC["base"] = cand
            r = _get(cand + "/")
            if r is None:
                continue
            html = r.text or ""
            # صفحات "Redirecting..." / الإعلانات ليست محتوى حقيقياً
            if len(html) < 20000 or "Redirecting..." in html[:2000]:
                continue
            try:
                p = urlparse(str(r.url))
                if p.scheme and p.netloc:
                    b = f"{p.scheme}://{p.netloc}".rstrip("/")
                    if b != BASE.rstrip("/"):
                        print(f"   ↪ نطاق Shahid4U الفعلي: {b}", flush=True)
                    _DISC["base"] = b
            except Exception:
                _DISC["base"] = cand
            return _DISC["base"]
        _DISC["base"] = BASE
    return _DISC["base"]

_CARD = re.compile(r'<a[^>]+href="([^"]+)"[^>]*>([\s\S]*?)</a>', re.I)
_IMG = re.compile(r'<img[^>]+(?:data-src|data-lazy-src|src)="([^"]+)"', re.I)
_IMG_STYLE = re.compile(r'data-lazy-style="[^"]*?url\(\s*[\'\"]?([^\)\'\"]+)', re.I)
_TITLE_ATTR = re.compile(r'title="([^"]+)"', re.I)
_EP_NUM = re.compile(r'(?:الحلقة|حلقة|Episode|Ep\.?|E)\s*[-:#]?\s*(\d{1,4})', re.I)
_BAD_HREF = re.compile(r'/(?:episode|watch|video|player)/|[?&](?:ep|episode)=', re.I)

def _abs(href):
    if not href: return ""
    if href.startswith("//"): return "https:" + href
    if href.startswith("http"): return href
    return urljoin(_eff()+"/", href)

def _poster(block):
    m = _IMG.search(block or "") or _IMG_STYLE.search(block or "")
    if not m:
        return ""
    u = (m.group(1) or "").strip().strip('\'"')
    return _abs(u) if u and not u.startswith(("data:", "javascript:")) else ""

def _clean_name(t):
    t = _html.unescape(re.sub(r'<[^>]+>', ' ', t or ''))
    t = re.sub(r'\s+', ' ', t).strip()
    # ★ لا نحذف من أول كلمة «مشاهدة» إلى آخر العنوان — هذا كان يفرغ الاسم.
    t = re.sub(r'^\s*(?:مشاهدة|تحميل|شاهد)\s+', '', t, flags=re.I)
    t = re.sub(r'(?:الحلقة|حلقة|Episode|Ep)\s*\d+.*$', '', t, flags=re.I)
    t = re.sub(r'\s+(?:شاهد\s*فور\s*يو|سيما\s*فور\s*يو|اون\s*لاين|كامل(?:ة)?|حصرياً?|HD)\b.*$',
               '', t, flags=re.I)
    t = re.sub(r'\b(?:اون\s*لاين|كامل(?:ة)?|حصرياً?|HD)\b', '', t, flags=re.I)
    return re.sub(r'\s+', ' ', t).strip(' -|:،')

def _extract_ep(t):
    m = _EP_NUM.search(t or "")
    return int(m.group(1)) if m else 0

def _scan_list(path):
    items = []
    base = _eff()
    for page in range(1, MAX_PAGES+1):
        url = path
        if not url.startswith('http'):
            url = urljoin(base + '/', path.lstrip('/'))
        if page > 1:
            sep = '&' if '?' in url else '?'
            url = f"{url}{sep}page={page}"
        r = _get(url)
        if not r or r.status_code >= 400: break
        html = r.text or ''
        found = 0
        # heuristic: article/post blocks
        # ★ فقط بطاقات GridItem — لا قوائم التصنيف/القوالب.
        for block in re.findall(r'<div[^>]+class="[^"]*\bGridItem\b[^"]*"[^>]*>([\s\S]*?)</div>', html, re.I):
            if 'title="' not in block:
                continue
            m = re.search(r'<a[^>]+href="([^"]+)"', block, re.I)
            if not m: continue
            href = _abs(m.group(1))
            if not href or _BAD_HREF.search(href) or re.search(r'facebook\.com|twitter\.com|whatsapp|telegram', href, re.I):
                continue
            if '/episode/' in href or 'حلقة' in (re.sub('<[^>]+>',' ',block)):
                # episode card
                title = ''
                tm = _TITLE_ATTR.search(block) or re.search(r'<h\d[^>]*>([\s\S]*?)</h\d>', block, re.I)
                if tm: title = re.sub('<[^>]+>',' ',tm.group(1))
                else: title = re.sub('<[^>]+>',' ',block)
                ep = _extract_ep(title) or _extract_ep(href)
                name = _clean_name(title)
                if name and ep:
                    items.append({"kind":"ep","name":name,"ep":ep,"url":href,"poster":_poster(block)})
                    found += 1
                continue
            # work card
            title = ''
            tm = _TITLE_ATTR.search(block)
            if tm: title = tm.group(1)
            else:
                hm = re.search(r'<h\d[^>]*>([\s\S]*?)</h\d>', block, re.I)
                title = re.sub('<[^>]+>',' ',hm.group(1)) if hm else ''
            name = _clean_name(title)
            if not name or len(name) < 2: continue
            items.append({"kind":"work","name":name,"url":href,"poster":_poster(block)})
            found += 1
        if found == 0: break
        if found < 5: break
    return items

def _fetch_episodes(work_url):
    r = _get(work_url)
    if not r: return []
    html = r.text or ''
    eps = {}
    for m in re.finditer(r'<a[^>]+href="([^"]+)"[^>]*>([\s\S]*?)</a>', html, re.I):
        href = _abs(m.group(1))
        if _BAD_HREF.search(href) or re.search(r'facebook\.com|twitter\.com|whatsapp|telegram', href, re.I):
            continue
        label = re.sub('<[^>]+>',' ',m.group(2) or '')
        label_attr = ''
        tm = re.search(r'title="([^"]+)"', m.group(0), re.I)
        if tm: label_attr = tm.group(1)
        text = f"{label_attr} {label} {href}"
        ep = _extract_ep(text)
        if not ep: continue
        if ep not in eps:
            eps[ep] = {"num": ep, "url": href}
    return [eps[k] for k in sorted(eps)]

def fetch() -> List[Dict]:
    print(f"📋 جلب أعمال Shahid4U ({_eff()})...", flush=True)
    discovered = []
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        futs = [ex.submit(_scan_list, p) for p in LIST_PATHS]
        for f in as_completed(futs):
            try: discovered.extend(f.result() or [])
            except Exception: pass
    # build works
    works: Dict[str, Dict] = {}
    for it in discovered:
        if it.get('kind') == 'ep':
            name = it['name']
            w = works.setdefault(name, {"name":name,"url":"","poster":it.get('poster',''),"category":"","genre":"","source":"shahid4u","episodes":[]})
            if it.get('poster') and not w.get('poster'): w['poster']=it['poster']
            if not any(e['num']==it['ep'] for e in w['episodes']):
                w['episodes'].append({"num":it['ep'],"url":it['url']})
        elif it.get('kind') == 'work':
            name = it['name']
            w = works.setdefault(name, {"name":name,"url":it.get('url',''),"poster":it.get('poster',''),"category":"","genre":"","source":"shahid4u","episodes":[]})
            if it.get('url') and not w.get('url'): w['url']=it['url']
            if it.get('poster') and not w.get('poster'): w['poster']=it['poster']
    # fetch episodes for works missing them (limited)
    targets = [w for w in works.values() if w.get('url') and not w.get('episodes')]
    targets = targets[:FETCH_LIMIT]
    if targets:
        with ThreadPoolExecutor(max_workers=WORKERS) as ex:
            futs = {ex.submit(_fetch_episodes, w['url']): w for w in targets}
            for f in as_completed(futs):
                w = futs[f]
                try:
                    eps = f.result() or []
                    if eps: w['episodes'] = eps
                except Exception:
                    pass
    out = []
    for w in works.values():
        if w.get('episodes'):
            w['episodes'] = sorted({e['num']:e for e in w['episodes'] if e.get('num')}.values(), key=lambda x:x['num'])
            out.append(w)
    with_eps = sum(len(s['episodes']) for s in out)
    print(f"✅ Shahid4U: {len(out)} عمل، {with_eps} حلقة", flush=True)
    return out
