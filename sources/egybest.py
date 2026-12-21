"""
sources/egybest.py — جلب المسلسلات من EgyBest (egybesstt.baby → egybesstt.pics)
══════════════════════════════════════════════════════════════════════════════
★ v1 (تفعيل المصدر — كان معطّلاً يعيد []):

آلية الموقع:
    · قائمة المسلسلات: /all-series.php (+ صفحات التصنيفات category.php?cat=...)
      كل بطاقة = <li> فيها <a href="watch.php?vid=XXX"> + <img src=".../thumbs/XXX.jpg">
    · صفحة المسلسل: watch.php?vid=XXX
      قسم "المواسم و الحلقات" = div.SeasonsBoxUL.seasons-serie
      داخله div.tabcontent (لكل موسم) → <ul> فيه <a href="watch.php?vid=YYY">الحلقة N</a>
      (ملاحظة: قسم seasons-on-serie = "قد تود مشاهدتها" محتوى مُقترح — نتجاهله)

التنزيل:
    ⚠️ سيرفرات الفيديو في EgyBest (.list_servers/.list_embedded) تتطلب تسجيل دخول،
    لذا resolve_m3u8() يعيد [] للزوار. لذلك:
      - نجلب قائمة المسلسلات + الحلقات (للمطابقة مع قنوات التليجرام وإثراء الموقع).
      - عند التنزيل، إن لم تتوفر m3u8 → يتخطّى downloader.py الحلقة برشاقة (لا انهيار).

يستخدم curl_cffi مع impersonation (safari17_0) لتجاوز Cloudflare.
"""

import re
import os
from typing import List, Dict, Optional
from urllib.parse import urljoin, urlparse
from concurrent.futures import ThreadPoolExecutor, as_completed

from curl_cffi import requests as cffi
from bs4 import BeautifulSoup

from config import config

# ══════════════════════════════════════════════════════════════════════════════
# إعدادات
# ══════════════════════════════════════════════════════════════════════════════
IMPERSONATIONS = ["safari17_0", "chrome120", "chrome110", "chrome104"]

UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
      "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Safari/605.1.15")

# النطاق الأساسي + بدائل (الموقع يعيد التوجيه بين النطاقات)
_ALT_DOMAINS = [
    "https://egybesstt.baby",
    "https://egybesstt.pics",
]

# مسارات قائمة المسلسلات
LIST_PATHS = ["/all-series.php"]

# صفحات التصنيفات (توسيع التغطية) — اختيارية
DEFAULT_CATS = (
    "egybest-series-and-programs,arabic-series,turkish-series,"
    "hindi-series,tv-shows,english-series,asian-series"
)
CATEGORIES = [c.strip() for c in os.environ.get(
    "EGYBEST_CATEGORIES", DEFAULT_CATS).split(",") if c.strip()]

MAX_PAGES = int(os.environ.get("EGYBEST_MAX_PAGES", "10"))
SERIES_FETCH_LIMIT = int(os.environ.get("EGYBEST_SERIES_FETCH_LIMIT", "500"))
WORKERS = int(os.environ.get("EGYBEST_WORKERS", "8"))

# روابط
WATCH_RE = re.compile(r'watch\.php\?vid=([A-Za-z0-9]+)', re.I)
EP_RE = re.compile(
    r'(?:الحلقة|حلقة|الحلقه)[\s\-_:]*?(\d{1,4})', re.I)

SKIP_NAMES = {
    "الصفحة الرئيسية", "الرئيسية", "جديد الأفلام", "أحدث الحلقات",
    "المسلسلات", "الأفلام", "افلام", "مسلسلات", "مسرحيات", "برامج",
    "تسجيل دخول", "تسجيل", "دخول", "حسابي", "بحث",
}


# ══════════════════════════════════════════════════════════════════════════════
# HTTP (curl_cffi + تدوير النطاقات/impersonation)
# ══════════════════════════════════════════════════════════════════════════════
def _bases() -> List[str]:
    out = []
    if config.EGYBEST_BASE_URL:
        out.append(config.EGYBEST_BASE_URL.rstrip("/"))
    for alt in _ALT_DOMAINS:
        if alt not in out:
            out.append(alt)
    return out


def _headers(referer: str = "") -> Dict[str, str]:
    return {
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "ar,en-US;q=0.9,en;q=0.8",
        "Referer": referer or (_bases()[0] + "/"),
        "User-Agent": UA,
    }


def _get(path: str, referer: str = "", timeout: int = 25,
         retries: int = 2) -> Optional[object]:
    """GET مع تدوير النطاقات و impersonations. path قد يكون مساراً أو رابطاً كاملاً."""
    if path.startswith("http"):
        urls = [path]
        pu = urlparse(path)
        for b in _bases():
            alt = b + pu.path + (("?" + pu.query) if pu.query else "")
            if alt not in urls:
                urls.append(alt)
    else:
        urls = [b + path for b in _bases()]

    last = None
    for url in urls:
        for imp in IMPERSONATIONS:
            for verify in (True, False):
                try:
                    r = cffi.get(url, headers=_headers(referer),
                                 impersonate=imp, timeout=timeout,
                                 verify=verify, allow_redirects=True,
                                 proxies=config.proxy_map())
                    if r.status_code < 400 and len(r.content) > 0:
                        return r
                    last = r
                except Exception:
                    continue
    return last


# ══════════════════════════════════════════════════════════════════════════════
# أدوات نصية
# ══════════════════════════════════════════════════════════════════════════════
def _clean_series_name(title: str) -> str:
    t = title or ""
    t = re.sub(r"\s*(?:الحلقة|حلقة)\s*\d+.*$", "", t).strip()
    t = re.sub(r"\s*[Ee]pisode\s*\d+.*$", "", t).strip()
    for suf in ["مدبلجة", "مدبلج", "مترجمة", "مترجم", "كاملة", "كامل",
                "والاخيرة", "والأخيرة", "والاخيره"]:
        t = re.sub(rf"\s*{re.escape(suf)}\s*$", "", t).strip()
    t = re.sub(r"\s*[|–-]\s*$", "", t).strip()
    return t or (title or "").strip()


def _extract_ep(text: str) -> int:
    if not text:
        return 0
    for p in [
        r"(?:الحلقة|حلقة|الحلقه)\s*(\d+)",
        r"[Ee]pisode\s*(\d+)",
        r"Ep\.?\s*(\d+)",
        r"-ep-?(\d+)",
    ]:
        m = re.search(p, text)
        if m:
            return int(m.group(1))
    return 0


def _norm_poster(src: str, base: str) -> str:
    if not src:
        return ""
    src = src.strip()
    if src.startswith("//"):
        return "https:" + src
    if src.startswith("/"):
        return base + src
    if src.startswith("http"):
        return src
    return urljoin(base + "/", src)


# ══════════════════════════════════════════════════════════════════════════════
# جلب قائمة المسلسلات
# ══════════════════════════════════════════════════════════════════════════════
def _parse_cards(html: str, base: str) -> List[Dict]:
    """يستخرج بطاقات المسلسلات من صفحة قائمة: name/url/poster."""
    out = []
    soup = BeautifulSoup(html, "lxml")
    grid = soup.find("ul", id="pm-grid") or soup
    for li in grid.find_all("li"):
        a = li.find("a", href=WATCH_RE)
        if not a:
            continue
        href = a.get("href", "")
        m = WATCH_RE.search(href)
        if not m:
            continue
        vid = m.group(1)
        url = href if href.startswith("http") else urljoin(base + "/", href)

        name = a.get("title", "").strip()
        if not name:
            h3 = li.find("h3")
            if h3:
                name = h3.get_text(" ", strip=True)
        if not name:
            name = a.get_text(" ", strip=True)
        name = _clean_series_name(name)
        if not name or name in SKIP_NAMES:
            continue

        img = li.find("img")
        poster = ""
        if img:
            poster = _norm_poster(img.get("src", "") or img.get("data-src", ""), base)

        out.append({"name": name, "url": url, "poster": poster, "vid": vid})
    return out


def _fetch_list_page(path: str, base: str) -> List[Dict]:
    r = _get(path, referer=base + "/")
    if not r or r.status_code >= 400:
        return []
    final_base = f"{urlparse(r.url).scheme}://{urlparse(r.url).netloc}" if r.url else base
    return _parse_cards(r.text, final_base)


def _fetch_all_cards() -> List[Dict]:
    base = _bases()[0]
    cards = []
    seen = set()

    def _add(items):
        for c in items:
            if c["vid"] not in seen:
                seen.add(c["vid"])
                cards.append(c)

    # 1) all-series.php مع الترقيم
    for page in range(1, MAX_PAGES + 1):
        path = config.EGYBEST_SERIES_PATH
        if page > 1:
            path = f"{path}?page={page}"
        items = _fetch_list_page(path, base)
        print(f"   📄 all-series صفحة {page}: {len(items)} بطاقة", flush=True)
        if not items:
            break
        _add(items)

    # 2) التصنيفات
    for cat in CATEGORIES:
        for page in range(1, MAX_PAGES + 1):
            path = f"/category.php?cat={cat}"
            if page > 1:
                path += f"&page={page}"
            items = _fetch_list_page(path, base)
            if not items:
                break
            _add(items)
        print(f"   📂 تصنيف {cat}: الإجمالي {len(cards)}", flush=True)

    return cards


# ══════════════════════════════════════════════════════════════════════════════
# جلب حلقات مسلسل واحد
# ══════════════════════════════════════════════════════════════════════════════
def _fetch_episodes(series_url: str, series_name: str) -> List[Dict]:
    """يجلب الحلقات من قسم 'المواسم و الحلقات' (seasons-serie) فقط."""
    r = _get(series_url)
    if not r or r.status_code >= 400:
        return []
    soup = BeautifulSoup(r.text, "lxml")

    # نطاق قسم المواسم والحلقات:
    #   · seasons-serie = أزرار المواسم فقط (بدون روابط حلقات)
    #   · SeasonsEpisodesMain = الحلقات الفعلية (شقيق seasons-serie)
    # لذا نبحث في SeasonsEpisodesMain أولاً، وإلا في أب seasons-serie (div.SeasonsBox).
    scope = soup.find("div", class_="SeasonsEpisodesMain")
    if scope is None:
        tabs = soup.find("div", class_="seasons-serie")
        if tabs is not None:
            scope = tabs.find_parent("div", class_="SeasonsBox") or tabs.parent
    if scope is None:
        return []

    eps = []
    seen = set()
    for a in scope.find_all("a", href=WATCH_RE):
        href = a.get("href", "")
        m = WATCH_RE.search(href)
        if not m:
            continue
        vid = m.group(1)
        if vid in seen:
            continue
        seen.add(vid)

        label = a.get("title", "") or a.get_text(" ", strip=True)
        num = _extract_ep(label)
        if not num:
            num = _extract_ep(a.get_text(" ", strip=True))
        if not num:
            continue
        url = href if href.startswith("http") else urljoin(series_url, href)
        eps.append({"num": num, "url": url})

    uniq = {}
    for e in eps:
        if e["num"] not in uniq:
            uniq[e["num"]] = e
    return [uniq[k] for k in sorted(uniq)]


# ══════════════════════════════════════════════════════════════════════════════
# الواجهة العامة
# ══════════════════════════════════════════════════════════════════════════════
def fetch() -> List[Dict]:
    print("📋 جلب قائمة مسلسلات EgyBest...", flush=True)

    cards = _fetch_all_cards()
    if not cards:
        print("   ⚠️ لا بطاقات من EgyBest", flush=True)
        return []

    print(f"   ✅ {len(cards)} مسلسل — جلب الحلقات (حد {SERIES_FETCH_LIMIT})...",
          flush=True)

    cards = cards[:SERIES_FETCH_LIMIT]

    result = []
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        futs = {ex.submit(_fetch_episodes, c["url"], c["name"]): c for c in cards}
        done = 0
        for fut in as_completed(futs):
            c = futs[fut]
            done += 1
            try:
                eps = fut.result()
            except Exception:
                eps = []
            if eps:
                result.append({
                    "name": c["name"],
                    "url": c["url"],
                    "poster": c.get("poster", ""),
                    "category": "",
                    "genre": "",
                    "source": "egybest",
                    "last_updated": "",
                    "episodes": eps,
                })
            if done % 25 == 0:
                print(f"      ↳ {done}/{len(cards)} ({len(result)} بحلقات)",
                      flush=True)

    with_eps = sum(len(s["episodes"]) for s in result)
    print(f"✅ EgyBest: {len(result)} مسلسل، {with_eps} حلقة", flush=True)
    return result


if __name__ == "__main__":
    config.validate()
    series = fetch()
    print(f"\n📊 النتيجة: {len(series)} مسلسل")
    for s in series[:10]:
        flag = "🖼️" if s.get("poster") else "❌"
        print(f"   · {s['name']}: {len(s['episodes'])} حلقة | {flag}")
