"""
sources/cima4u.py — جلب أعمال سيما فور يو (Cima4U)
واجهة متوافقة: fetch() -> List[dict{name,url,poster,category,genre,source,episodes}]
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

BASE = os.environ.get("CIMA4U_BASE_URL", "https://cima4u.college").rstrip("/")
# ★ cima4u.mov لم يعد يحلّ DNS — نجرب البدائل تلقائياً عند تغيّر النطاق.
FALLBACK_BASES = [u.strip().rstrip("/") for u in os.environ.get(
    "CIMA4U_FALLBACK_BASES", "https://cima4u.media,https://cima4u.mov"
).split(",") if u.strip()]
LIST_PATHS = [p.strip() for p in os.environ.get(
    "CIMA4U_PATHS",
    "/series/,/category/مسلسلات-اجنبي/,/category/مسلسلات-تركية/,/category/مسلسلات-عربي/,/category/افلام-اجنبي/,/category/افلام-عربي/"
).split(",") if p.strip()]
MAX_PAGES = max(1, int(os.environ.get("CIMA4U_MAX_PAGES", "40") or "40"))
WORKERS = max(2, int(os.environ.get("CIMA4U_WORKERS", "6") or "6"))
FETCH_LIMIT = max(1, int(os.environ.get("CIMA4U_FETCH_LIMIT", "400") or "400"))

_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
       "(KHTML, like Gecko) Chrome/124.0 Safari/537.36")
_IMPS = ["chrome124", "chrome120", "safari17_0", "chrome110"]

_DISC = {"base": ""}

def _proxies(url=None):
    """بروكسي محدّد بالنطاق فقط — لا نمرّر كل الطلبات عبر بروكسي عام."""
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
            if len(html) < 20000 or "Redirecting..." in html[:2000]:
                continue
            try:
                p = urlparse(str(r.url))
                if p.scheme and p.netloc:
                    b = f"{p.scheme}://{p.netloc}".rstrip("/")
                    if b != BASE.rstrip("/"):
                        print(f"   ↪ نطاق Cima4U الفعلي: {b}", flush=True)
                    _DISC["base"] = b
            except Exception:
                _DISC["base"] = cand
            return _DISC["base"]
        _DISC["base"] = BASE
    return _DISC["base"]

_IMG = re.compile(r'<img[^>]+(?:data-src|data-lazy-src|src)="([^"]+)"', re.I)
_IMG_STYLE = re.compile(r'data-lazy-style="[^"]*?url\(\s*[\'\"]?([^\)\'\"]+)', re.I)
_EP_NUM = re.compile(r'(?:الحلقة|حلقة|Episode|Ep\.?|E)\s*[-:#]?\s*(\d{1,4})', re.I)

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
    # ★ لا نحذف من أول «مشاهدة» حتى نهاية العنوان (كان يفرغ الاسم).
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
            # common patterns: /page/2/ or ?page=2
            if url.rstrip('/').count('/') >= 3 and 'page=' not in url:
                url = url.rstrip('/') + f'/page/{page}/'
            else:
                url = f"{url}{sep}page={page}"
        r = _get(url)
        if not r or r.status_code >= 400: break
        html = r.text or ''
        found = 0
        # ★ فقط بطاقات GridItem الحقيقية — تفادي قوائم التصنيف التي كانت
        #   تُ کوّن أعمالاً وهمية بأرقام سنوات كحلقات.
        for block in re.findall(r'<div[^>]+class="[^"]*\bGridItem\b[^"]*"[^>]*>([\s\S]*?)</div>', html, re.I):
            if 'title="' not in block:
                continue
            m = re.search(r'<a[^>]+href="([^"]+)"', block, re.I)
            if not m: continue
            href = _abs(m.group(1))
            if not href or re.search(r'facebook\.com|twitter\.com|whatsapp|telegram', href, re.I):
                continue
            tm = re.search(r'title="([^"]+)"', block, re.I)
            if tm: raw_title = tm.group(1)
            else:
                hm = re.search(r'<h\d[^>]*>([\s\S]*?)</h\d>', block, re.I)
                raw_title = re.sub('<[^>]+>',' ',hm.group(1)) if hm else re.sub('<[^>]+>',' ',block)
            ep = _extract_ep(raw_title) or _extract_ep(href)
            name = _clean_name(raw_title)
            if not name or len(name) < 2: continue
            poster = _poster(block)
            if ep or '/episode/' in href or re.search(r'حلقة', raw_title):
                if ep:
                    items.append({"kind":"ep","name":name,"ep":ep,"url":href,"poster":poster})
                    found += 1
            else:
                items.append({"kind":"work","name":name,"url":href,"poster":poster})
                found += 1
        if found == 0: break
        if found < 5 and page > 1: break
    return items

def _fetch_episodes(work_url):
    r = _get(work_url)
    if not r: return []
    html = r.text or ''
    eps = {}
    # try common episode lists
    for m in re.finditer(r'<a[^>]+href="([^"]+)"[^>]*>([\s\S]*?)</a>', html, re.I):
        href = _abs(m.group(1))
        if re.search(r'facebook\.com|twitter\.com|whatsapp|telegram|/episode/|[?&](?:ep|episode)=', href, re.I):
            continue
        label = re.sub('<[^>]+>',' ',m.group(2) or '')
        tm = re.search(r'title="([^"]+)"', m.group(0), re.I)
        text = f"{(tm.group(1) if tm else '')} {label} {href}"
        ep = _extract_ep(text)
        if not ep: continue
        if '/episode/' not in href and 'حلقة' not in text and 'watch' not in href and 'vid' not in href and 'episode' not in href:
            # might be unrelated link with number, be conservative
            pass
        if ep not in eps:
            eps[ep] = {"num": ep, "url": href}
    return [eps[k] for k in sorted(eps)]

def fetch() -> List[Dict]:
    print(f"📋 جلب أعمال Cima4U ({_eff()})...", flush=True)
    discovered = []
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        futs = [ex.submit(_scan_list, p) for p in LIST_PATHS]
        for f in as_completed(futs):
            try: discovered.extend(f.result() or [])
            except Exception: pass
    works: Dict[str, Dict] = {}
    for it in discovered:
        name = it['name']
        if it.get('kind') == 'ep':
            w = works.setdefault(name, {"name":name,"url":"","poster":it.get('poster',''),"category":"","genre":"","source":"cima4u","episodes":[]})
            if it.get('poster') and not w.get('poster'): w['poster']=it['poster']
            if not any(e['num']==it['ep'] for e in w['episodes']):
                w['episodes'].append({"num":it['ep'],"url":it['url']})
        else:
            w = works.setdefault(name, {"name":name,"url":it.get('url',''),"poster":it.get('poster',''),"category":"","genre":"","source":"cima4u","episodes":[]})
            if it.get('url') and not w.get('url'): w['url']=it['url']
            if it.get('poster') and not w.get('poster'): w['poster']=it['poster']
    targets = [w for w in works.values() if w.get('url') and not w.get('episodes')][:FETCH_LIMIT]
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
    print(f"✅ Cima4U: {len(out)} عمل، {with_eps} حلقة", flush=True)
    return out
