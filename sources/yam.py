"""yam.ahwaktv.net — يستخرج المسلسلات والصور من موقع اهواك تي في.

★ v6 (تحسين الزحف وتغطية المدبلج):
    - ترقيم كامل لصفحة المسلسلات (moslslat.php) حتى YAM_MAX_PAGES (افتراضي 95)
      بدلاً من 8 فقط → تغطية ~4000 مسلسل بدل 320.
    - ★ زحف تصنيفات المدبلج (moslslat-turkiaa-modblga, moslslat-modblga, aflam-dub,
      moslslat-hndia-modblja, goda-akbar-modblge, mn-elnazra-elthania-modblge) —
      لأن قنوات تيليجرام محتواها مدبلج، وهذه التصنيفات هي المصدر المطابق.
    - استخراج اسم المسلسل + رقم الحلقة + البوستر من بطاقات التصنيف مباشرةً.
    - استخراج الصور من data-echo (lazy-load) — كان og:image فارغاً دائماً.
    - استخراج الحلقات من watch.php?vid=XXX.
"""
import os
import re
from urllib.parse import urljoin, quote
from concurrent.futures import ThreadPoolExecutor, as_completed

from curl_cffi import requests as cffi
from bs4 import BeautifulSoup

try:
    from config import config as _config
except Exception:  # pragma: no cover
    _config = None


def _proxies():
    if _config is not None:
        try:
            return _config.proxy_map()
        except Exception:
            return None
    return None

BASE = os.environ.get("YAM_BASE_URL", "https://yam.ahwaktv.net").rstrip("/")
SERIES_PATH = os.environ.get("YAM_SERIES_PATH", "/moslslat.php")
MAX_PAGES = int(os.environ.get("YAM_MAX_PAGES", "95"))
CATEGORY_PAGES = int(os.environ.get("YAM_CATEGORY_PAGES", "40"))
SERIES_FETCH_LIMIT = int(os.environ.get("YAM_SERIES_FETCH_LIMIT", "900"))
WORKERS = int(os.environ.get("YAM_WORKERS", "10"))

_DEFAULT_CATS = (
    "moslslat-turkiaa-modblga,moslslat-modblga,aflam-dub,"
    "moslslat-hndia-modblja,goda-akbar-modblge,mn-elnazra-elthania-modblge,"
    "moslslat-turkiaa-motrgma,mosalslat-english,english-movies,"
    "moslslat-asia,indian-series,aflam-hindi,aflam-turky,aflam-cartoon,"
    "moslslat-cartoon,Asian-Movies"
)
CATEGORIES = [c.strip() for c in os.environ.get("YAM_CATEGORIES", _DEFAULT_CATS).split(",") if c.strip()]

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
      "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")

SKIP = {
    "الصفحة الرئيسية", "الرئيسية", "جديد الأفلام", "أحدث الحلقات",
    "المسلسلات", "الأفلام", "اهواك تي في", "اتصل بنا", "من نحن",
    "سياسة الخصوصية", "شروط الاستخدام", "DMCA", "حقوق النشر",
    "أفلام", "مسلسلات", "مسرحيات", "برامج", "عرض المزيد", "المزيد",
    "تسجيل دخول", "تسجيل", "دخول", "حسابي", "بحث", "Categories",
}

# رابط بطاقة المسلسل
SERIE_RE = re.compile(r'view-serie\.php\?name=([^"&\s]+)', re.I)
# رابط الحلقة
WATCH_RE = re.compile(r'watch\.php\?vid=([A-Za-z0-9]+)', re.I)
SEE_RE = re.compile(r'see\.php\?vid=([A-Za-z0-9]+)', re.I)
EP_RE = re.compile(
    r'(?:الحلقة|حلقة|الحلقه)[\s\-_:]*?(\d{1,4})', re.I)

LAZY_PLACEHOLDERS = ("echo-lzld", "lazy", "placeholder", "blank", "1x1")

# صور ليست بوسترات صالحة: شعار الموقع وأدوات التتبّع/الصور الفارغة.
# ★ شعار الموقع (custom-logo.png) كان يُلتقط كبوستر لأن أول <img> في صفحة
#   المسلسل هو الشعار، فيُخزَّن كبوستر ثم يُكتشف كصورة عامة ويُولَّد بوستر بديل.
BAD_POSTER_HINTS = (
    "custom-logo", "/logo.", "/logo-", "logo.png", "logo.jpg", "logo.gif",
    "histats", "spacer", "pixel", "blank.gif", "no-image", "noimage",
)

# كلمات تُشير إلى محتوى مدبلج/تركي (لأولوية جلب الحلقات)
DUBBED_HINT = ("مدبلج", "مدبلجة", "turkish", "تركي")


def _get(url, timeout=25):
    for imp in ("chrome120", "chrome110"):
        try:
            r = cffi.get(
                url, impersonate=imp, timeout=timeout, verify=False,
                headers={"User-Agent": UA, "Accept-Language": "ar,en;q=0.9"},
                proxies=_proxies(),
            )
            if r.status_code == 200:
                return r
        except Exception:
            continue
    return None


def _clean(n):
    if not n:
        return ""
    n = n.strip()
    n = re.sub(r'\s*[-–—]\s*اهواك.*$', '', n).strip()
    n = re.sub(r'\s*\|.*$', '', n).strip()
    n = re.sub(r'\s+', ' ', n).strip()
    return n


def _clean_series_hint(text: str) -> str:
    if not text:
        return ""
    t = re.sub(
        r'\s*(?:الحلقة|حلقة|الحلقه|Episode|Ep\.?)\s*[\-_:]?\s*\d+.*$',
        '', text, flags=re.I).strip()
    t = re.sub(r'\s*(\d+)\s*(?:الاخيرة|الأخيرة|والاخيرة|والأخيرة)?\s*$', '', t).strip()
    t = re.sub(r'^[📺🎬🎥🎞️🔹\-\•\s]+', '', t).strip()
    return t


def _clean_series_name(title: str) -> str:
    """يحوّل عنوان بطاقة حلقة إلى اسم مسلسل نظيف."""
    t = _clean_series_hint(title)
    # إزالة لاحقات الجودة/الدبلجة (بشكل متكرر: «مترجم كامل HD»)
    changed = True
    while changed:
        changed = False
        for pat in (
            r'\s*(?:مدبلجة|مدبلج|مترجمة|مترجم|كاملة|كامل|HD|HQ)\s*$',
            r'\s*(?:مدبلجة|مترجمة)\s*(?:HD|HQ)\s*$',
            r'\s*(?:HD|HQ)\s*$',
        ):
            new = re.sub(pat, '', t, flags=re.I).strip()
            if new != t:
                t, changed = new, True
    t = re.sub(r'^مسلسل\s+', '', t).strip()
    t = re.sub(r'^فيلم\s+', '', t).strip()
    t = re.sub(r'\s+', ' ', t).strip()
    return t


def _extract_ep_num(text: str) -> int:
    if not text:
        return 0
    m = EP_RE.search(text)
    if m:
        try:
            return int(m.group(1))
        except Exception:
            return 0
    return 0


def _is_bad_poster_url(url: str) -> bool:
    """هل الرابط صورة غير صالحة كبوستر (شعار الموقع/تتبّع/lazy placeholder)؟"""
    if not url:
        return True
    low = url.lower()
    return any(p in low for p in LAZY_PLACEHOLDERS + BAD_POSTER_HINTS)


def _pick_poster(img) -> str:
    """يستخرج رابط البوستر من img مع دعم lazy-load (data-echo)."""
    if img is None:
        return ""
    for attr in ("data-echo", "data-src", "data-lazy", "data-original", "src"):
        val = (img.get(attr) or "").strip()
        if not val:
            continue
        if _is_bad_poster_url(val):
            continue
        if val.startswith("//"):
            val = "https:" + val
        elif not val.startswith("http"):
            val = urljoin(BASE + "/", val)
        return val
    return ""


def _title_episode_num(url: str) -> int:
    """رقم الحلقة الحقيقي من عنوان صفحة الحلقة (0 لو تعذّر).

    يُستخدم فقط عند تعارض/غياب الرقم في صفحة المسلسل، حتى لا نُخمّن ترتيبًا.
    """
    try:
        import epnums
        return int(epnums.resolve(url) or 0)
    except Exception:
        return 0


def _poster_near(a, levels=4) -> str:
    """يبحث عن صورة داخل البطاقة المحيطة بالرابط."""
    parent = a
    for _ in range(levels):
        parent = parent.parent
        if parent is None:
            break
        img = parent.find("img")
        if img:
            p = _pick_poster(img)
            if p:
                return p
    return ""


# ══════════════════════════════════════════════════════════════════════
# 1) صفحة القائمة (moslslat.php) — البطاقات + الصور + الترقيم
# ══════════════════════════════════════════════════════════════════════
def _parse_list_page(html: str):
    soup = BeautifulSoup(html, "html.parser")
    cards, seen = [], set()

    for a in soup.find_all("a", href=True):
        m = SERIE_RE.search(a["href"])
        if not m:
            continue
        url = urljoin(BASE + "/", a["href"])
        if url in seen:
            continue

        name = _clean(a.get("title") or a.get_text(" ", strip=True))
        if not name or len(name) < 3 or name in SKIP:
            continue

        poster = _poster_near(a)
        seen.add(url)
        cards.append({"url": url, "name": name, "poster": poster})

    return cards


def _fetch_list():
    """يجلب كل بطاقات المسلسلات مع صورها عبر كل الصفحات."""
    all_cards = []
    seen = set()
    for page in range(1, MAX_PAGES + 1):
        if page == 1:
            url = f"{BASE}{SERIES_PATH}"
        else:
            url = f"{BASE}{SERIES_PATH}?&page={page}"

        r = _get(url, 25)
        if not r or r.status_code != 200:
            break

        cards = _parse_list_page(r.text)
        new = [c for c in cards if c["url"] not in seen]
        if not new:
            break
        for c in new:
            seen.add(c["url"])
        all_cards.extend(new)
        print(f"      yam page {page}: {len(new)} مسلسل (المجموع {len(all_cards)})",
              flush=True)

        if len(cards) < 10:
            break

    return all_cards


# ══════════════════════════════════════════════════════════════════════
# 2) تصنيفات المدبلج (category.php) — الحلقات + الصور مباشرة
# ══════════════════════════════════════════════════════════════════════
def _parse_category_page(html: str, category: str = ""):
    """يستخرج {اسم المسلسل: {poster, episodes:{num:url}}} من صفحة تصنيف.

    ★ صفحات الأفلام لا تحمل رقم حلقة في العنوان، فنمنح كل فيلم الرقم 1
      بدل تجاهله بالكامل.
    """
    soup = BeautifulSoup(html, "html.parser")
    series = {}
    movie_cat = any(
        k in (category or "").lower()
        for k in ("aflam", "film", "movie", "movies")
    )

    for a in soup.find_all("a", href=True):
        h = a["href"]
        m = WATCH_RE.search(h) or SEE_RE.search(h)
        if not m:
            continue
        vid = m.group(1)
        title = (a.get("title") or a.get_text(" ", strip=True)).strip()
        name = _clean_series_name(title)
        if not name or len(name) < 3 or name in SKIP:
            continue

        num = _extract_ep_num(title)
        if not num:
            num = _extract_ep_num(a.get("title", ""))
        if not num:
            is_movie_title = bool(
                re.match(r"\s*(?:فيلم|film|movie)\b", title, re.I))
            if movie_cat or is_movie_title:
                num = 1
            else:
                continue

        entry = series.setdefault(name, {
            "name": name, "poster": "", "genre": "", "category": "",
            "episodes": {}, "source_url": "", "dubbed": False,
        })
        low = title.lower()
        if "مدبلج" in low or "مدبلجة" in low:
            entry["dubbed"] = True
        if not entry["poster"]:
            p = _poster_near(a)
            if p:
                entry["poster"] = p
        entry["episodes"][num] = f"{BASE}/watch.php?vid={vid}"

    return series


def _fetch_categories():
    """يزحف تصنيفات المدبلج ويجمع المسلسلات + الحلقات + الصور."""
    merged = {}
    for cat in CATEGORIES:
        cat_count = 0
        for page in range(1, CATEGORY_PAGES + 1):
            url = f"{BASE}/category.php?cat={cat}&page={page}&order=DESC"
            r = _get(url, 25)
            if not r or r.status_code != 200:
                break
            page_series = _parse_category_page(r.text, cat)
            if not page_series:
                break
            for name, s in page_series.items():
                tgt = merged.setdefault(name, {
                    "name": name, "poster": "", "genre": "", "category": cat,
                    "episodes": {}, "source_url": "",
                })
                if s.get("poster") and not tgt["poster"]:
                    tgt["poster"] = s["poster"]
                tgt["episodes"].update(s["episodes"])
                cat_count += len(s["episodes"])
            # توقف إذا كانت الصفحة أقل من 20 حلقة (آخر صفحة)
            total_eps = sum(len(v["episodes"]) for v in page_series.values())
            if total_eps < 20:
                break
        if cat_count:
            print(f"      yam cat {cat}: {cat_count} حلقة", flush=True)

    return merged


# ══════════════════════════════════════════════════════════════════════
# 3) صفحة المسلسل (view-serie.php) — الحلقات + البوستر + التصنيف
# ══════════════════════════════════════════════════════════════════════
def _parse_series_page(url, name="", list_poster="", category=""):
    r = _get(url, 25)
    if not r or r.status_code != 200:
        return None

    soup = BeautifulSoup(r.text, "html.parser")

    page_name = name
    h1 = soup.find("h1")
    if h1:
        t = _clean(h1.get_text(" ", strip=True))
        if t and t not in SKIP:
            page_name = t

    poster = list_poster if (list_poster and not _is_bad_poster_url(list_poster)) else ""
    if not poster:
        for img in soup.find_all("img"):
            p = _pick_poster(img)
            if p:
                poster = p
                break

    if not category:
        GENERIC = {"categories", "category", "التصنيفات", "التصنيف", "الاقسام",
                   "الأقسام", "اقسام", "أقسام"}
        bc = soup.find("a", href=lambda x: x and "category.php" in x)
        if bc:
            c = _clean(bc.get_text(" ", strip=True))
            category = c if c and c.lower() not in GENERIC else ""
        else:
            category = ""

    # ★ الأرقام تُقرأ من نص/عنوان الرابط فقط، ولا تُخمَّن بالترتيب ولا تُزاح
    #   عند التعارض. القديم كان يعمل:
    #     num = len(eps)+1  ثم  while num in eps: num += 1
    #   فكل رقم مكرر (نفس الحلقة مرتين في الصفحة، أو موسم يبدأ الترقيم من 1)
    #   كان «يدفع» الأرقام للأعلى فتُرفع حلقات بأرقام مزيّفة
    #   (حياتي الرائعة: 137 بدل 83 و109 بدل 69). الآن: نُنقّي تكرار الرابط،
    #   وعند تعارض رقمين نقرأ الرقم الحقيقي من عنوان صفحة الحلقة.
    _pairs = []
    _seen_urls = set()
    for a in soup.find_all("a", href=True):
        h = a["href"]
        m = WATCH_RE.search(h) or SEE_RE.search(h)
        if not m:
            continue
        vid = m.group(1)
        u = f"{BASE}/watch.php?vid={vid}"
        if u in _seen_urls:
            continue
        _seen_urls.add(u)
        text = a.get_text(" ", strip=True) or a.get("title", "")
        num = _extract_ep_num(text) or _extract_ep_num(a.get("title", ""))
        _pairs.append((num or 0, u))

    _nums = {}
    for n, _u in _pairs:
        if n:
            _nums[n] = _nums.get(n, 0) + 1
    eps = {}
    for n, u in _pairs:
        if not n or _nums.get(n, 0) > 1:
            n = _title_episode_num(u) or 0
        if not n or n in eps:
            continue
        eps[n] = u

    if not eps:
        return None

    last_updated = f"2026-01-01T{min(max(eps.keys()), 23):02d}:00:00"

    return {
        "name": page_name or url.rstrip("/").split("/")[-1],
        "poster": poster,
        "genre": "",
        "category": category,
        "episodes": [{"num": n, "url": eps[n]} for n in sorted(eps)],
        "last_updated": last_updated,
        "source_url": url,
    }


def _is_dubbed_hint(name: str) -> bool:
    n = (name or "").lower()
    return any(h in n for h in DUBBED_HINT)


# ══════════════════════════════════════════════════════════════════════════════
# 4) البحث المباشر (search.php) — لتطابق أسماء قنوات تيليجرام بدقّة
#    ★ اكتشاف: search.php?keywords=XXX يعيد بطاقات حلقات بنفس بنية صفحة التصنيف
#      (title = اسم المسلسل + رقم الحلقة، data-echo = البوستر) — فنُعيد استخدام
#      _parse_category_page ثم نختار أفضل تطابق بالاسم عبر names.similarity.
# ══════════════════════════════════════════════════════════════════════════════
_SEARCH_CACHE = {}


def search_series(query: str, threshold: float = 0.70):
    """يبحث في yam عن مسلسل بالاسم ويعيد أفضل تطابق (name, poster, episodes) أو None.

    يُستخدم كطبقة احتياطية عندما لا يُعثر على المسلسل في القائمة/التصنيفات المزحوفة.
    """
    if not query or len(query.strip()) < 3:
        return None

    key = query.strip()
    if key in _SEARCH_CACHE:
        return _SEARCH_CACHE[key]

    from names import norm as _n, similarity as _sim

    url = f"{BASE}/search.php?keywords={quote(key)}"
    r = _get(url, 25)
    result = None

    if r and r.status_code == 200:
        merged = _parse_category_page(r.text)
        qn = _n(key)
        best, best_score = None, 0.0
        for name, s in merged.items():
            if not s.get("episodes"):
                continue
            if qn and _n(name) == qn:
                best, best_score = s, 1.0
                break
            sc = _sim(key, name)
            if sc > best_score:
                best_score, best = sc, s
        if best is not None and best_score >= threshold:
            best["episodes"] = [{"num": n, "url": u}
                                for n, u in sorted(best["episodes"].items())]
            best["last_updated"] = "2026-01-01T00:00:00"
            best["source_url"] = url
            # تصنيف القسم بناءً على حالة الدبلجة في البطاقات
            best["category"] = ("مسلسلات مدبلجة" if best.get("dubbed")
                                else "مسلسلات مترجمة")
            result = best

    _SEARCH_CACHE[key] = result
    return result


# أسماء بديلة للبحث (بعض الأعمال مخزّنة على الموقع بتهجئة لاتينية/مختلفة)
NAME_ALIASES = {
    "افاتار - الجزء 2": ["avatar 2"],
    "افاتار - الجزء 3": ["avatar 3"],
    "اكس مراتي": ["X مراتي", "x مراتي"],
}


def _aliases(key: str):
    """أسماء بحث بديلة مطابقة للاسم (تطابق تام بعد التطبيع)."""
    from names import norm as _n
    nk = _n(key)
    out = []
    for raw, alts in NAME_ALIASES.items():
        if _n(raw) == nk:
            out.extend(alts)
    return out


def _query_variants(key: str):
    """صيغ بديلة للاسم لزيادة احتمال مطابقة تهجئة الموقع (ه/ة، ي/ى، الشرطة)."""
    vs = []
    for a in _aliases(key):
        if a and a not in vs:
            vs.append(a)
    if key not in vs:
        vs.append(key)
    for v in (key.replace("ه", "ة"), key.replace("ة", "ه"),
              key.replace("ي", "ى"), key.replace("ى", "ي"),
              key.replace("-", " ")):
        v = re.sub(r"\s+", " ", v).strip()
        if len(v) >= 3 and v not in vs:
            vs.append(v)
    return vs


def _search_poster_once(key: str, threshold: float) -> str:
    """بحث واحد في search.php وإرجاع أفضل بوستر مطابق (أو '')."""
    from names import norm as _n, similarity as _sim

    url = f"{BASE}/search.php?keywords={quote(key)}"
    r = _get(url, 25)
    if not (r and r.status_code == 200):
        return ""

    soup = BeautifulSoup(r.text, "html.parser")
    qn = _n(key)
    best, best_score = "", 0.0
    for a in soup.find_all("a", href=True):
        h = a["href"]
        if not (WATCH_RE.search(h) or SEE_RE.search(h) or SERIE_RE.search(h)):
            continue
        title = (a.get("title") or a.get_text(" ", strip=True)).strip()
        name = _clean_series_name(title)
        if not name or len(name) < 3 or name in SKIP:
            continue
        p = _poster_near(a)
        if not p:
            continue
        tn = _n(title)
        nn = _n(name)
        # تطابق تام (اسم الفيلم/المسلسل نفسه)
        if qn and qn in (nn, tn):
            return p
        # احتواء نصّي (اسم الفيلم داخل عنوان البطاقة مع السنة/الجودة)
        sc = 0.95 if (qn and qn in tn) else _sim(key, name)
        if sc > best_score:
            best_score, best = sc, p
    return best if best and best_score >= threshold else ""


def search_poster(query: str, threshold: float = 0.60) -> str:
    """يبحث في yam ويعيد رابط بوستر مباشر (يدعم الأفلام التي بلا حلقات).

    يختلف عن search_series بأنه لا يشترط وجود حلقات، فيلتقط بطاقات الأفلام
    (watch.php بلا رقم حلقة) التي كان يُهملها _parse_category_page سابقاً.
    ويجرّب صيغاً بديلة للتهجئة (ه/ة، ي/ى، الشرطة) لتحسين المطابقة.
    """
    if not query or len(query.strip()) < 3:
        return ""

    key = query.strip()
    cache_key = ("poster", key)
    if cache_key in _SEARCH_CACHE:
        return _SEARCH_CACHE[cache_key]

    result = ""
    for variant in _query_variants(key):
        result = _search_poster_once(variant, threshold)
        if result:
            break

    _SEARCH_CACHE[cache_key] = result
    return result


# ══════════════════════════════════════════════════════════════════════
# الواجهة الرئيسية
# ══════════════════════════════════════════════════════════════════════
def fetch():
    all_series = []
    seen_names = set()

    # 1) تصنيفات المدبلج (الأعلى قيمة — تطابق قنوات تيليجرام)
    cat_series = _fetch_categories()
    for s in cat_series.values():
        if not s.get("episodes"):
            continue
        key = s["name"].strip().lower()
        if not key or key in seen_names:
            continue
        seen_names.add(key)
        s["episodes"] = [{"num": n, "url": u}
                         for n, u in sorted(s["episodes"].items())]
        s["last_updated"] = "2026-01-01T00:00:00"
        all_series.append(s)
    print(f"      ✅ yam cats: {len(all_series)} مسلسل مدبلج", flush=True)

    # 2) صفحة القائمة الكاملة
    cards = _fetch_list()
    if not cards:
        print("      ⚠️ yam: لم يتم العثور على بطاقات", flush=True)
        return all_series

    # أولوية: المدبلج/التركي أولاً ثم الباقي (مع سقف لعدد صفحات المسلسلات)
    dubbed = [c for c in cards if _is_dubbed_hint(c["name"])]
    others = [c for c in cards if not _is_dubbed_hint(c["name"])]
    ordered = (dubbed + others)[:SERIES_FETCH_LIMIT]

    print(f"      yam: {len(cards)} بطاقة، جلب حلقات {len(ordered)} "
          f"(مدبلج {len(dubbed)})", flush=True)

    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        futs = {
            ex.submit(_parse_series_page, c["url"], c["name"], c["poster"]): c
            for c in ordered
        }
        for f in as_completed(futs):
            try:
                s = f.result()
                if not s or not s.get("episodes"):
                    continue
                key = (s.get("name") or "").strip().lower()
                if not key or key in seen_names:
                    continue
                seen_names.add(key)
                all_series.append(s)
            except Exception:
                pass

    with_poster = sum(1 for s in all_series if s.get("poster"))
    print(f"      ✅ yam: {len(all_series)} مسلسل ({with_poster} مع صور)",
          flush=True)
    return all_series


if __name__ == "__main__":
    series = fetch()
    print(f"\n📊 النتيجة: {len(series)} مسلسل")
    for s in series[:10]:
        flag = "🖼️" if s.get("poster") else "❌"
        print(f"   · {flag} {s['name']}: {len(s['episodes'])} حلقة | "
              f"{s.get('category', '')[:30]}")
