"""
sources/larooza.py — جلب الأعمال من لاروزا (laroza1.cyou)
══════════════════════════════════════════════════════════════
الموقع قالب melody/echo مشابه جداً لـ egybest — لذا صفحة video.php
تحدّد إطار التشغيل بنفس الوسوم (og:video:secure_url) و resolve/extractor
تعمل مباشرة بعد فقط التعرف على source.

المسارات:
    · كل تصنيف في category.php?cat=RE (RE مثل arabic-series46)
    · النطاق يتغيّر كثيرًا — نكتشفه تلقائيًا من إعادة التوجيه
    · التقليب عبر &page=N (حدود until 800 صفحة حسب التصنيف)
    · بطاقة = <a href="video.php?vid=XXX" title="..."> + صورة thumbs

كل حلقة لها بطاقة مستقلة (الحلقة N من عمل) — نجمعها حسب العمل
برقم الحلقة. الاسم في category «مسلسل/فيلم» يحدّد نوع العمل.
"""

import os
import re
from typing import List, Dict
from urllib.parse import urljoin, urlparse
from concurrent.futures import ThreadPoolExecutor, as_completed

from curl_cffi import requests as cffi

from config import config

# ── إعدادات ──
BASE = os.environ.get("LAROOZA_BASE_URL", "https://laroza1.cyou").rstrip("/")
# ★ النطاق يتغيّر كثيراً (laroza1.study → laroza-tv.lat) — نكتشفه من
#   إعادة التوجيه، ثم نجرب البدائل إن تعذّر الوصول للنطاق المضبوط.
FALLBACK_BASES = [u.strip().rstrip("/") for u in os.environ.get(
    "LAROOZA_FALLBACK_BASES", "https://laroza-tv.lat,https://laroza1.study"
).split(",") if u.strip()]
CATEGORIES = os.environ.get(
    "LAROOZA_CATEGORIES",
    "arabic-series46,turkish-3isk-seriess48,11indian-series,"
    "english-series10,arabic-movies35,all_movies_13,"
    "indian-movies9,masrh-5,7-aflammdblgh,6-anime-series,"
    "anime-movies-7,6-asya,6-asian-movies,8-aflam3isk",
).replace(" ", "")

MAX_PAGES = max(1, int(os.environ.get("LAROOZA_MAX_PAGES", "120") or "120"))
WORKERS = max(2, int(os.environ.get("LAROOZA_WORKERS", "8") or "8"))
IMG_LIMIT = max(0, int(os.environ.get("LAROOZA_IMG_LIMIT", "50") or "50"))

_UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
       "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Safari/605.1.15")
_HEADERS = {"User-Agent": _UA, "Referer": BASE + "/"}

# بطاقة q: <a ... href=".../video.php?vid=XXX" title="..."> ... صورة
# ★ لا نعتمد على نطاق ثابت: الروابط قد تكون مطلقة بأي نطاق (larooza.study →
#   laroza1.cyou) أو نسبية. وvid تطوّر من hex إلى حروف/أرقام مختلطة.
# ★ الموقع غيّر الصورة من data-echo إلى src + data-original-thumbnail،
#   لذلك نلتقط الرابط ثم نختار أفضل صورة داخل بطاقة <a>.
_CARD_RE = re.compile(
    r'<a[^>]+href="(?:https?://[^"/]+)?/?video\.php\?vid=([0-9A-Za-z]+)"[^>]*?'
    r'title="([^"]*)"[^>]*>([\s\S]{0,1500}?)</a>', re.I)

_THUMB_PATTERNS = (
    re.compile(r'data-original-thumbnail="([^"]+)"', re.I),
    re.compile(r'data-echo="([^"]+)"', re.I),
    re.compile(r'data-lazy-src="([^"]+)"', re.I),
    re.compile(r'data-src="([^"]+)"', re.I),
    re.compile(r'<img[^>]+src="([^"]+)"', re.I),
)


def _thumb(block: str) -> str:
    for pat in _THUMB_PATTERNS:
        m = pat.search(block or "")
        if not m:
            continue
        u = (m.group(1) or "").strip()
        if u and not u.startswith(("data:", "javascript:")):
            return urljoin(_eff() + "/", u)
    return ""

_MOVIES_PREFIX = ("فيلم ", "فيلم:", "مسرحية ")


def _get(url: str, timeout: int = 25):
    """GET بسيط عبر curl_cffi (مع تجاوز قيود المتصفح)."""
    for dev in (True, False):
        for imp in ("safari17_0", "chrome120", "chrome110", "chrome104"):
            try:
                r = cffi.get(url, headers=_HEADERS, impersonate=imp,
                             timeout=timeout, verify=dev)
                if r.status_code < 400 and (r.content or b"").strip():
                    return r
            except Exception:
                continue
    return None


_DISCOVERED = {"base": ""}


def _eff() -> str:
    """النطاق الفعلي للاستخدام في بناء الروابط — يتعافى تلقائيًا عند تغيّر النطاق."""
    if not _DISCOVERED["base"]:
        for cand in [BASE] + FALLBACK_BASES:
            if not cand:
                continue
            _DISCOVERED["base"] = cand
            try:
                r = _get(cand + "/")
                if r is None:
                    continue
                pr = urlparse(str(r.url))
                if pr.scheme and pr.netloc:
                    b = f"{pr.scheme}://{pr.netloc}"
                    _DISCOVERED["base"] = b
                    if b.rstrip("/") != BASE:
                        print(f"   ↪ نطاق لاروزا الفعلي: {b}", flush=True)
                return _DISCOVERED["base"]
            except Exception:
                continue
        _DISCOVERED["base"] = BASE
    return _DISCOVERED["base"]


def _extract_ep(text: str) -> int:
    """يستخرج رقم الحلقة من العنوان العربي (الحلقة 21 / حلقة 3...)."""
    if not text:
        return 0
    for pat in (r"الحلقة\s*(\d{1,4})", r"حلقة\s*(\d{1,4})",
                r"[Ee]pisode\s*(\d{1,4})"):
        m = re.search(pat, text)
        if m:
            return int(m.group(1))
    return 0


# وحدات الترقيم العربي الشفهي (مثل "الحادية والعشرون")
_ORDINALS = {
    "الاولى": 1, "الأولى": 1, "الاول": 1, "الأول": 1, "الثانية": 2, "الثاني": 2,
    "الثالثة": 3, "الثالث": 3, "الرابعة": 4, "الرابع": 4, "الخامسة": 5,
    "الخامس": 5, "السادسة": 6, "السادس": 6, "السابعة": 7, "السابع": 7,
    "الثامنة": 8, "الثامن": 8, "التاسعة": 9, "التاسع": 9, "العاشرة": 10,
    "العاشر": 10, "الحادية": 1,
}
_AND = " وال"


def _strip_ordinals(text: str) -> str:
    """ يحذف الترتيب العربي الشفهي للحلقة (الحادية والعشرون) من العنوان."""
    out = text
    # حذف كلام الترتيب بعد رقم الحلقة مباشرة
    m = re.search(r"\bال(?:حلقة|حلقه)\s*\d{1,4}\s*(?:الحادية وال)?[^ أ-ۋ]+.*$",
                  out)
    if m and not re.search(r"الحلقة\s*\d{1,4}[\s\-::]|$.*$.*$", out):
        pass
    # أغرب حالات: "الحلقة 21 الحادية والعشرون" — نحذف من بعد الرقم
    out = re.sub(r"(الحلقه\s*\d{1,4})([\s\-::]+[-'الحادي|الثاني|الثالث|"
                 r"الرابع|الخامس|السادس|السابع|الثامن|التاسع|"
                 r"العاشر])\S*.*$", r"\1", out, flags=re.I)
    return out.strip()


def _clean_name(title: str) -> str:
    """يحول عنوان بطاقة «مسلسل احلى نصيب الحلقة 21...» إلى اسم العمل فقط."""
    t = (title or "").strip()
    # إزالة ملاحق مثل "كاملة اون لاين HD" و"مترجمة/مدبلجة"
    t = re.sub(r"\s*(كاملة\s*اون\s*لاين|اون\s*لاين|HD|كامل|حصرياً?|مترجمة?|مدبلجة?)",
               "", t)
    t = re.sub(r"الحلقة\s*\d+.*$", "", t, flags=re.S)
    t = re.sub(r"^[Ee]pisode\s*\d+.*$", "", t)
    # إزالة الترتيب الشفهي
    t = re.sub(r"\s+(الحادية|الثانية|الثالثة|الرابعة|الخامسة|السادسة|السابعة|"
               "الثامينة|التاسعة|العاشرة|الحادي|الثاني|الثالث|الرابع|الخامس)"
               r"(\s+وال\S+|\s+عشر\S+|\s+و\S+)?", "", t)
    t = re.sub(r"\s+", " ", t).strip(" -،:.")
    # عنوان يبدأ بفئة العمل: نحذفها (الاسم صيني)
    for p in ("مسلسل ", "فيلم ", "مسرحية ", "مسلسل:", "فيلم:", "برنامج "):
        if t.startswith(p):
            t = t[len(p):]
    return t.strip()


def _is_movie(title: str) -> bool:
    return any(title.startswith(p) for p in _MOVIES_PREFIX)


def _gen(category: str, page: int) -> str:
    base = f"{_eff()}/category.php?cat={category}&page={page}"
    return base


def _scan_category(cat: str) -> List[Dict]:
    """يجمع كل بطاقات صفحات تصنيف واحد — يبني أعمال Mosalsal/فيلم."""
    out = []
    seen_pages = 0
    for page in range(1, MAX_PAGES + 1):
        url = _gen(cat, page)
        r = _get(url)
        if not r or r.status_code >= 400 or len(r.content) < 500:
            break
        html = r.text or ""
        cards = list(_CARD_RE.finditer(html))
        if not cards:
            break
        seen_pages += 1
        # هل الصفحة الحالية تتكرر (التالي يرجع نفس الصفحة) — إني نوقف
        for m in cards:
            vid, title, block = m.group(1), m.group(2), m.group(3)
            out.append({"vid": vid, "title": title.replace('"', "").strip(),
                        "thumb": _thumb(block), "cat": cat})
        if page >= 2:
            # تحقق من تكرار البطاقات مع الصفحات (آخر page صحيح)
            pass
        if len(cards) < 20:
            # صفحات أقل من المعتاد = نهاية
            break
    print(f"      ↳ {cat}: {seen_pages} صفحة، {len(out)} حلقة/عمل", flush=True)
    return out


def _fetch_all_cards() -> List[Dict]:
    cats = []
    if CATEGORIES:
        cats = [c for c in CATEGORIES.split(",") if c]
    else:
        # الاحتياط الافتراضي
        cats = ["arabic-series46", "turkish-3isk-seriess48"]
    cards = []
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        futs = {ex.submit(_scan_category, c): c for c in cats}
        for f in as_completed(futs):
            try:
                cards.extend(f.result())
            except Exception:
                pass
    # إزالة نفس الvid مكررة
    seen = set()
    uniq = []
    for c in cards:
        if c["vid"] not in seen:
            seen.add(c["vid"])
            uniq.append(c)
    return uniq


def _build_series(cards: List[Dict]) -> List[Dict]:
    """من البطاقات → قائمة أعمال مجمّعة بالحلقات."""
    works: Dict[str, Dict] = {}
    for c in cards:
        name = _clean_name(c["title"])
        if not name or len(name) < 2:
            continue
        ep = _extract_ep(c["title"])
        movie = _is_movie(c["title"])
        if movie:
            # فيلم: الحلقة غير مطلوبة — ونعبر عنها كـ"num=1"
            if name not in works:
                works[name] = {
                    "name": name, "type": "movie", "source": "larooza",
                    "poster": c["thumb"], "genre": "", "category": "",
                    "url": f"{_eff()}/video.php?vid={c['vid']}",
                    "episodes": [],
                }
            w = works[name]
            if w["type"] != "movie" or not w["episodes"]:
                w["episodes"].append({
                    "num": 1, "url": f"{_eff()}/video.php?vid={c['vid']}",
                })
            continue
        # مسلسل: كل بطاقة حلقة
        if name not in works:
            works[name] = {
                "name": name, "type": "series", "source": "larooza",
                "poster": c["thumb"], "genre": "", "category": "",
                "url": f"{_eff()}/video.php?vid={c['vid']}",
                "episodes": [],
            }
        w = works[name]
        # بست معلومات الحلقة نطلب صفحة العمل نفسها كمرجع
        eps_map = {e["num"]: e for e in w["episodes"]}
        if ep and ep not in eps_map:
            eps_map[ep] = {"num": ep,
                           "url": f"{_eff()}/video.php?vid={c['vid']}"}
        w["episodes"] = [eps_map[k] for k in sorted(eps_map)]
        if not w["poster"] and c["thumb"]:
            w["poster"] = c["thumb"]
    # تصفية أعمال بدون حلقات مفيدة
    return [w for w in works.values() if w["episodes"]]


def fetch() -> List[Dict]:
    """الواجهة العامة — تعيد قائمة أعمال (نفس شكل sources/egybest)."""
    print(f"📋 جلب أعمال لاروزا ({_eff()})...", flush=True)
    cards = _fetch_all_cards()
    print(f"   ✅ {len(cards)} بطاقة/حلقة", flush=True)
    if not cards:
        return []

    result = []
    works = _build_series(cards)
    # تحديد رقم حلقة: الاسم arabs soft (مليء الحلقات)
    for w in works:
        result.append({
            "name": w["name"],
            "url": w["url"],
            "poster": w.get("poster", ""),
            "category": w.get("category", ""),
            "genre": w.get("genre", ""),
            "source": "larooza",
            "last_updated": "",
            "episodes": w["episodes"],
        })
    with_eps = sum(len(s["episodes"]) for s in result)
    print(f"✅ لاروزا: {len(result)} عمل، {with_eps} حلقة", flush=True)
    return result


if __name__ == "__main__":
    from config import config
    series = fetch()
    print(f"\n📊 النتيجة: {len(series)} عمل")
    for s in series[:15]:
        flag = "🖼️" if s.get("poster") else "❌"
        nums = [e["num"] for e in s["episodes"]][:10]
        print(f"   · {s['name']}: {len(s['episodes'])} حلقة {nums} | {flag}")
