"""
names.py — تطبيع أسماء المسلسلات/الأفلام للمطابقة الموثوقة بين:
    - قنوات Telegram (أسماء مختصرة: "حياتي الرائعة الموسم 1")
    - المصادر الخارجية (u3seq / yam: "مسلسل حياتي الرائعة")
    - حالة الرفع state.json ("مسلسل حياتي الرائعة")

norm(name)      → تطبيع كامل (الموسم → sN)
base_norm(name) → تطبيع بدون رقم الموسم (للمطابقة عند غياب الموسم)
group_key(name) → مفتاح تجميع المواسم (يدمج "النص" + "النص الثاني" كمواسم)

★ التصنيف الموحّد الجديد (canonical_category):
    مسلسلات تركية | مسلسلات عربية | مسلسلات هندية | مسلسلات مترجمة
    أفلام مدبلجة  | أفلام مترجمة
"""
import re
from functools import lru_cache

_AR_DIGITS = str.maketrans("٠١٢٣٤٥٦٧٨٩", "0123456789")

# الترتيب العربي → رقم
_ORDINALS = {
    "الاول": "1", "اول": "1",
    "الثاني": "2", "ثاني": "2",
    "الثالث": "3", "ثالث": "3",
    "الرابع": "4", "رابع": "4",
    "الخامس": "5", "خامس": "5",
    "السادس": "6", "سادس": "6",
    "السابع": "7", "سابع": "7",
    "الثامن": "8", "ثامن": "8",
    "التاسع": "9", "تاسع": "9",
    "العاشر": "10", "عاشر": "10",
    "الحادي عشر": "11", "الثاني عشر": "12",
}

_PREFIXES = (
    "مسلسل", "مسلسلة", "مسلسلات", "فيلم", "افلام", "أفلام",
    "انمي", "أنمي", "انيمي", "برنامج", "حلقات",
)

_NOISE = (
    "مدبلج", "مدبلجة", "مدبلجين", "مترجم", "مترجمة", "مترجمين",
    "كامل", "كاملة", "الجديد", "الجديدة", "جديد", "جديدة",
    "الحلقة", "حلقة", "الحلقات",
)

_SEASON_WORDS = ("الموسم", "موسم", "الجزء", "جزء", "season", "part")


def _clean(s: str) -> str:
    s = (s or "").strip().lower()
    s = s.translate(_AR_DIGITS)
    # إزالة التشكيل (harakat) والتطويل (tatweel)
    s = re.sub(r"[\u064B-\u065F\u0670\u0640]", "", s)
    # توحيد الحروف
    s = (s.replace("أ", "ا").replace("إ", "ا").replace("آ", "ا")
          .replace("ٱ", "ا").replace("ى", "ي").replace("ئ", "ي")
          .replace("ؤ", "و").replace("ة", "ه"))
    # إبقاء الحروف العربية والأرقام واللاتينية فقط
    s = re.sub(r"[^\w\s\u0600-\u06FF]", " ", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s


def _strip_prefix(s: str) -> str:
    for p in _PREFIXES:
        if s == p:
            return ""
        if s.startswith(p + " "):
            return s[len(p) + 1:].strip()
    return s


def _tolerant_word(word: str) -> str:
    """يبني نمط regex متسامح مع الهمزات/الياء/التاء المربوطة (للأسماء العربية)."""
    out = []
    for ch in word:
        if ch in "اأإآٱ":
            out.append("[اأإآٱ]")
        elif ch in "يى":
            out.append("[يى]")
        elif ch in "ةه":
            out.append("[ةه]")
        elif ch in "وؤ":
            out.append("[وؤ]")
        else:
            out.append(re.escape(ch))
    return "".join(out)


_ORD_ALT = "|".join(
    _tolerant_word(w) for w in sorted(_ORDINALS, key=len, reverse=True)
)


def _trailing_ordinal(s: str):
    """يكتشف كلمة ترتيب في نهاية النص (مثل «الثاني») ويعيد (موضع البداية، الرقم)."""
    for w in sorted(_ORDINALS, key=len, reverse=True):
        pat = _tolerant_word(w)
        m = re.search(rf"(?:^|\s){pat}\s*$", s, re.IGNORECASE)
        if m:
            return m.start(), _ORDINALS[w]
    return None, None


@lru_cache(maxsize=50000)
def norm(name: str) -> str:
    """تطبيع كامل: يحوّل كلمات الموسم إلى 's' والأرقام الترتيبية إلى أرقام.
    ★ إن انتهى الاسم بترتيب (الثاني/الثالث…) دون كلمة موسم صريحة → يُعامل كموسم."""
    s = _clean(name)
    s = _strip_prefix(s)

    # ★ ترتيب طرفي بدون كلمة موسم = موسم (النص الثاني → النص s2)
    has_season = any(
        re.search(rf"(?<!\w){re.escape(w)}(?!\w)", s) for w in _SEASON_WORDS
    )
    if not has_season:
        pos, num = _trailing_ordinal(s)
        if num is not None:
            s = s[:pos] + f" s{num} "

    # الموسم/الجزء → s
    for w in _SEASON_WORDS:
        s = re.sub(rf"(?<!\w){re.escape(w)}(?!\w)", " s ", s)

    # الترتيب العربي → رقم
    for w, d in _ORDINALS.items():
        s = re.sub(rf"(?<!\w){re.escape(w)}(?!\w)", f" {d} ", s)

    # إزالة الضوضاء
    for n in _NOISE:
        s = re.sub(rf"(?<!\w){re.escape(n)}(?!\w)", " ", s)

    # توحيد: s + رقم متلاصقين
    s = re.sub(r"\bs\s*(\d+)", r"s\1", s)
    s = re.sub(r"\s+", "", s)
    # ★ « العمل 2 s2 » → « العمل s2 »: رقم مكرر يطابق رقم الموسم نفسه
    s = re.sub(r"(?<!\d)(\d{1,2})s\1(?!\d)", r"s\1", s)
    return s


# ★ تجاوزات مواسم صريحة (اسم مُطبَّع → (رقم الموسم، الاسم الأساسي))
_NAME_SEASON_OVERRIDE = {
    norm("النص"): (1, "النص"),
    norm("النص الثاني"): (2, "النص"),
    norm("النص الثاني الموسم 1"): (2, "النص"),
}


def season_of(name: str):
    """يُرجع رقم الموسم (int) أو None إن لم يوجد."""
    k = norm(name)
    if k in _NAME_SEASON_OVERRIDE:
        return _NAME_SEASON_OVERRIDE[k][0]
    m = re.search(r"s(\d+)", k)
    return int(m.group(1)) if m else None


@lru_cache(maxsize=50000)
def base_norm(name: str) -> str:
    """تطبيع بدون رقم الموسم — يُستخدم كاحتياطي للمطابقة."""
    k = norm(name)
    if k in _NAME_SEASON_OVERRIDE:
        return norm(_NAME_SEASON_OVERRIDE[k][1])
    return re.sub(r"s\d+", "", k)


def group_key(name: str) -> str:
    """★ مفتاح تجميع المواسم: يدمج «النص» + «النص الثاني» تحت مفتاح واحد."""
    k = norm(name)
    if k in _NAME_SEASON_OVERRIDE:
        return norm(_NAME_SEASON_OVERRIDE[k][1])
    return re.sub(r"s\d+", "", k)


# ══════════════════════════════════════════════════════════════════════════════
# المواسم — استخراج رقم الموسم + اسم العمل الأساسي (للعرض في الموقع)
# ══════════════════════════════════════════════════════════════════════════════
_SEASON_WORD_ALT = "|".join(
    _tolerant_word(w) for w in sorted(_SEASON_WORDS, key=len, reverse=True)
)
_SEASON_DISPLAY_RE = re.compile(
    rf"\s*[-–—:]?\s*(?:{_SEASON_WORD_ALT})\s*(?:ال)?(?:[0-9]+|{_ORD_ALT})",
    re.IGNORECASE,
)

_EDGE_NOISE = ("مدبلج", "مدبلجة", "مدبلجين", "مترجم", "مترجمة", "مترجمين",
               "كامل", "كاملة", "dubbed", "subbed")


_DUB_PAREN = re.compile(r"\(\s*(?:مدبلج|مدبلجه|مدبلجة|مترجم|مترجمه|مترجمة)\s*\)", re.I)


def display_base(name: str) -> str:
    """يُرجع اسم العمل بعد إزالة عبارة الموسم والترتيب الطرفي وكلمات الدبلجة/الترجمة الطرفية."""
    n = (name or "").strip()
    if not n:
        return n
    cleaned = _SEASON_DISPLAY_RE.sub(" ", n)
    # ★ إزالة الترتيب الطرفي (النص الثاني → النص)
    pos, num = _trailing_ordinal(cleaned)
    if num is not None and pos is not None:
        cleaned = cleaned[:pos]
    # إزالة كلمات الدبلجة/الترجمة من الأطراف فقط (آمنة)
    changed = True
    while changed:
        changed = False
        for w in _EDGE_NOISE:
            pat = _tolerant_word(w)
            m = re.match(rf"\s*{pat}\s+", cleaned, re.IGNORECASE)
            if m:
                cleaned = cleaned[m.end():]
                changed = True
            m = re.search(rf"\s+{pat}\s*$", cleaned, re.IGNORECASE)
            if m:
                cleaned = cleaned[:m.start()]
                changed = True
    # ★ إزالة «(مدبلج)/(مترجم)» داخل أقواس حتى يصبح العمل الواحد كارتًا واحدًا
    cleaned = _DUB_PAREN.sub(" ", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip(" -–—:.،,")
    return cleaned or n


# ★ لاحقة الجزء في الأفلام المقسّمة: «... 2» أو «... - الجزء الثالث» أو «... Part 2»
_PART_RE = re.compile(
    rf"(?:^|\s)(?:ال)?(?:جز[ءي]|part)\s*(\d+|{_ORD_ALT})\s*$",
    re.IGNORECASE,
)
_TRAILING_PART_RE = re.compile(r"\s+([1-9])\s*$")


def part_of(name: str):
    """يُرجع رقم الجزء إن كان الاسم جزءًا من سلسلة أفلام، وإلا None."""
    n = (name or "").strip()
    m = _PART_RE.search(n)
    if m:
        raw = m.group(1)
        if raw.isdigit():
            return int(raw)
        num = _ORDINALS.get(_clean(raw))
        if num:
            return int(num)
    m = _TRAILING_PART_RE.search(n)
    if m:
        head = n[:m.start()].strip()
        if len(head) >= 3 and not re.fullmatch(r"[\d\s]+", head):
            return int(m.group(1))
    return None


def movie_group_base(name: str) -> str:
    """اسم العمل الأساسي بعد إزالة لاحقة الجزء (مفتاح دمج أجزاء الفيلم)."""
    n = (name or "").strip()
    m = _PART_RE.search(n)
    if m:
        n = n[:m.start()].strip(" -–—:.")
    else:
        m = _TRAILING_PART_RE.search(n)
        if m:
            head = n[:m.start()].strip()
            if len(head) >= 3 and not re.fullmatch(r"[\d\s]+", head):
                n = head
    return display_base(n) or n


def display_season(name: str):
    """يُرجع نص شارة الموسم مثل «الموسم 1» أو None."""
    s = season_of(name)
    return f"الموسم {s}" if s else None


def tokens(name: str) -> set:
    """كلمات الاسم (مطبَّعة) لقياس التشابه."""
    s = _clean(name)
    s = _strip_prefix(s)
    for n in _NOISE:
        s = re.sub(rf"(?<!\w){re.escape(n)}(?!\w)", " ", s)
    for w in _SEASON_WORDS:
        s = re.sub(rf"(?<!\w){re.escape(w)}(?!\w)", " ", s)
    for w, d in _ORDINALS.items():
        s = re.sub(rf"(?<!\w){re.escape(w)}(?!\w)", f" {d} ", s)
    return {t for t in re.split(r"\s+", s) if len(t) > 1}


def similarity(a: str, b: str) -> float:
    """معامل Jaccard بين كلمات الاسمين."""
    ta, tb = tokens(a), tokens(b)
    if not ta or not tb:
        return 0.0
    return len(ta & tb) / len(ta | tb)


# ══════════════════════════════════════════════════════════════════════════════
# التصنيف الموحّد (canonical category) — تصنيفات جديدة حسب الأصل واللغة
#   مسلسلات تركية | مسلسلات عربية | مسلسلات هندية | مسلسلات مترجمة
#   أفلام مدبلجة  | أفلام مترجمة
# ══════════════════════════════════════════════════════════════════════════════
CAT_TURK_DUB_SERIES = "مسلسلات تركية مدبلجة"     # ★ تركية مدبلجة
CAT_TURK_TRANS_SERIES = "مسلسلات تركية مترجمة"   # ★ تركية مترجمة
CAT_TURK_SERIES = CAT_TURK_DUB_SERIES            # توافق خلفي (الافتراضي المدبلج)
CAT_ARAB_SERIES = "مسلسلات عربية"
CAT_IND_SERIES = "مسلسلات هندية"
CAT_TRANS_SERIES = "مسلسلات مترجمة"     # ★ تصنيف «مترجم» للمسلسلات (بدل «أجنبية»)
CAT_ARAB_MOVIES = "أفلام عربية"           # ★ أفلام عربية أصلية (مصرية…)
CAT_DUB_MOVIES = "أفلام مدبلجة"          # ★ أفلام أجنبية مدبلجة بالعربية
CAT_TRANS_MOVIES = "أفلام مترجمة"        # ★ أفلام أجنبية مترجمة

# ── توافق خلفي (أسماء قديمة تشير إلى نفس التصنيفات الجديدة) ──
CAT_FOREIGN_SERIES = CAT_TRANS_SERIES
CAT_FOREIGN_MOVIES = CAT_TRANS_MOVIES

ALL_CATEGORIES = (
    CAT_TURK_DUB_SERIES, CAT_TURK_TRANS_SERIES, CAT_ARAB_SERIES,
    CAT_IND_SERIES, CAT_TRANS_SERIES,
    CAT_ARAB_MOVIES, CAT_DUB_MOVIES, CAT_TRANS_MOVIES,
)

# ★ أعمال تركية مُترجمة (subtitled) معروفة — ما عداها يُعامل مدبلجاً افتراضياً
_KNOWN_TURK_TRANS = set()

# ★ أعمال تركية مدبلجة صراحةً (حتى لو وسمها المصدر «مترجم» خطأً)
_KNOWN_TURK_DUB_RAW = ("ورود وذنوب", "اوراق النسيان", "لعبة الحظ")
_KNOWN_TURK_DUB = {norm(x) for x in _KNOWN_TURK_DUB_RAW}
_KNOWN_TURK_DUB_BASE = {base_norm(x) for x in _KNOWN_TURK_DUB_RAW}


def _is_known_turk_dub(name: str) -> bool:
    """يطابق اسم العمل (مع أو بدون رقم الموسم) ضد قائمة المدبلجة المعروفة."""
    return norm(name) in _KNOWN_TURK_DUB or base_norm(name) in _KNOWN_TURK_DUB_BASE


# ★ أسماء بديلة لنفس العمل عبر المصادر (failover): تُدمج تحت مفتاح canonical
#   واحد حتى يستطيع الطابور تجربة رابط العمل من مصدرٍ آخر عند فشل الأساسي.
#   المفتاح = أول اسم في كل مجموعة (canonical base_norm).
_ALIAS_GROUPS_RAW = (
    ("مسلسل ولي العهد", "مسلسل الوريث - ولي العهد", "الوريث - ولي العهد",
     "الوريث ولي العهد", "ولي العهد"),
)
_ALIAS_MAP = {}
for _grp in _ALIAS_GROUPS_RAW:
    _canon = base_norm(_grp[0])
    for _alias in _grp:
        _ak = base_norm(_alias)
        if _ak:
            _ALIAS_MAP[_ak] = _canon


def alias_key(name: str) -> str:
    """مفتاح بديل canonical لاسم العمل (لدمج الأسماء المكافئة عبر المصادر)."""
    bk = base_norm(name)
    return _ALIAS_MAP.get(bk, bk)

_MOVIE_KEYS = ("فيلم", "أفلام", "افلام", "movie", "film", "aflam")
_TURK_KEYS = ("تركي", "turk", "turkiaa", "turky", "turkish")
_IND_KEYS = ("هندي", "hndia", "india", "hindi", "indian", "bollywood")
_FOREIGN_KEYS = (
    "كوري", "korea", "korean", "لاتيني", "latin", "أجنبي", "اجنبي", "foreign",
    "انمي", "أنمي", "انيمي", "anime", "كرتون", "cartoon", "امريكي", "american",
    "اسباني", "spanish", "صيني", "chinese", "ياباني", "japanese", "فرنسي", "french",
    "english", "engl", "ajnab", "asia", "asian",
)
# ★ مرادفات النقل الحرفي لوسوم المصادر (u3seq يستخدم modablaj، وyam يستخدم motrgma)
_DUB_KEYS = ("مدبلج", "مدبلجة", "dubbed", "modblga", "modblja", "modblge",
             "modbla", "modblaj", "modablaj", "dublaj", "dub")
_TRANS_KEYS = ("مترجم", "مترجمة", "ترجم", "subtitle", "sub",
               "motrgma", "motarjama", "mtrjm", "tarjama")
_GENERIC_KEYS = ("مسلسلات وأفلام", "مسلسلات وافلام", "مسلسلات و افلام",
                 "مسلسلات وأفلام مدبلجة", "series and movies", "mixed")

# ★ خريطة أصل الأعمال المعروفة (اسم خام → turkish/arabic/indian/foreign)
_KNOWN_ORIGIN_RAW = {
    # ── تركي ──
    "لعبة الحظ": "turkish",
    "الحقيقة والخيال": "turkish",
    "الحب ورطة": "turkish",
    "انت من احببت": "turkish",
    "الوريث - ولي العهد": "turkish",
    "الوريث": "turkish",
    "ولي العهد": "turkish",
    "الوارث": "turkish",
    "الوارث - ولي العهد": "turkish",
    "المشردون 2 الموسم الثاني": "turkish",
    "المشردون": "turkish",
    "المشردون 2": "turkish",
    "المرشدون": "turkish",
    "المرشدون 2": "turkish",
    "المرشدون 2 الموسم الثاني": "turkish",
    "القلعة المنظمة": "turkish",
    "العشق المر": "turkish",
    "الخفقان": "turkish",
    "احتمال حب": "turkish",
    "ابواب القدر 2 الموسم الثاني": "turkish",
    "ابواب القدر": "turkish",
    "مسلسل ما زلت في 17": "turkish",
    "ما زلت في 17": "turkish",
    "حياتي الرائعة الموسم 1": "turkish",
    "حياتي الرائعة": "turkish",
    "فتاة النافذة الموسم 3": "turkish",
    "فتاة النافذة": "turkish",
    "ورود وذنوب الموسم 1": "turkish",
    "ورود وذنوب": "turkish",
    "التفاح الحرام الموسم الثاني": "turkish",
    "التفاح الحرام": "turkish",
    "لعبة الحظ الموسم 1": "turkish",
    "لعبة الحظ": "turkish",
    "كذبتي الحلوه الموسم 1": "turkish",
    "كذبتي الحلوه": "turkish",
    "كذبتي الحلوة": "turkish",
    "حب للايجار الموسم 2": "turkish",
    "حب للايجار": "turkish",
    "فيلينتا مدبلج الموسم 1": "turkish",
    "فيلينتا مدبلج": "turkish",
    "فيلينتا": "turkish",
    "الخياط الموسم 3": "turkish",
    "الخياط": "turkish",
    "المحافظ مدبلج الموسم 4": "turkish",
    "المحافظ مدبلج": "turkish",
    "المحافظ": "turkish",
    "اوراق النسيان": "turkish",
    "مسلسل حلم اشرف": "turkish",
    "حلم اشرف": "turkish",
    "طائر الرفراف": "turkish",
    "شراب التوت": "turkish",
    "المؤسس عثمان": "turkish",
    "المؤسس اورهان": "turkish",
    "صلاح الدين الايوبي": "turkish",
    "فاتح القدس صلاح الدين الايوبي": "turkish",
    "بهار": "turkish",
    "باهار": "turkish",
    "جبل القلب": "turkish",
    "جبل جونول": "turkish",
    "ثلاث اخوات": "turkish",
    "اجمل منك": "turkish",
    "خبئني": "turkish",
    "نساء حائرات": "turkish",
    "رجل العصا": "turkish",
    "حبات اللؤلؤ": "turkish",
    "حكاية زواج": "turkish",
    "المال القديم": "turkish",
    "الحب الافلاطوني": "turkish",
    "المتوحش": "turkish",
    "العبقري": "turkish",
    "المدينة البعيدة": "turkish",
    "حكاية ليلة": "turkish",
    "حجر الامنيات": "turkish",
    "اسمعني": "turkish",
    "سيعجبك": "turkish",
    "ابتسم لقدرك": "turkish",
    "وجع القلب": "turkish",
    "الغرفة المجاورة": "turkish",
    "القبيحة": "turkish",
    "التحقيق": "turkish",
    "القهوة المالحة": "turkish",
    "تحت الارض": "turkish",
    "ارجين": "turkish",
    "الكرامة": "turkish",
    "الزواج الجميل": "turkish",
    "قصر المرجان": "turkish",
    "حبك نار": "turkish",
    "العشق والعرش": "turkish",
    "عندما يعشق الرجل": "turkish",
    "المتدرب": "turkish",
    "الكذبة": "turkish",
    "الشجاع": "turkish",
    "الحسد": "turkish",
    "نصف الام": "turkish",
    "حيث تشرق الشمس": "turkish",
    "المعلم اومور": "turkish",
    "حياة الاخرين": "turkish",
    "حب وغرور": "turkish",
    "الخط الفاصل بيننا": "turkish",
    "الاحلام والواقع": "turkish",

    # ── هندي ──
    "جودا اكبر مدبلج": "indian",
    "جودا اكبر": "indian",
    "من النظرة الثانية": "indian",
    "حبيبي الفريد": "indian",
    "رحلة لاكشمي": "indian",

    # ── أجنبي مترجم ──
    "افاتار": "foreign",
    "avatar": "foreign",
    "المشروع اكس": "foreign",
    "loki": "foreign",
    "moon knight": "foreign",
    "breaking bad": "foreign",
    "game of thrones": "foreign",
    "house of the dragon": "foreign",

    # ── عربي ──
    "عايشة الدور": "arabic",
    "ابن سينا العبقري الصغير": "turkish",
    "ابن سينا": "turkish",
    "النص": "arabic",
    "النص الثاني": "arabic",
    "النص الثاني الموسم 1": "arabic",
    "فن الحرب الموسم 1": "arabic",
    "فن الحرب": "arabic",
    "المداح الموسم 6": "arabic",
    "المداح": "arabic",
    "صحاب الارض الموسم 1": "arabic",
    "صحاب الارض": "arabic",
    "حد اقصى الموسم 1": "arabic",
    "حد اقصى": "arabic",
    "المصيدة الموسم 1": "arabic",
    "المصيدة": "arabic",
    "عين سحرية الموسم 1": "arabic",
    "عين سحرية": "arabic",
    "الست موناليزا الموسم 1": "arabic",
    "الست موناليزا": "arabic",
    "مناعة الموسم 1": "arabic",
    "مناعة": "arabic",
    "اتنين غيرنا الموسم 1": "arabic",
    "اتنين غيرنا": "arabic",
    "لعبة حب الموسم 1": "arabic",
    "لعبة حب": "arabic",
    "كارثة طبيعية": "arabic",
    "اسود باهت": "arabic",
    "ساعته وتاريخه": "arabic",
    "مملكة الحرير": "arabic",
    "بـ 100 وش": "arabic",
    "ب100 وش": "arabic",
    "100 وش": "arabic",
    "فى كل اسبوع يوم جمعة": "arabic",
    "في كل اسبوع يوم جمعة": "arabic",
    "مسلسل منورة باهلها": "arabic",
    "منورة باهلها": "arabic",
    "ضربة معلم": "arabic",
    "مسلسل الاخ الكبير": "arabic",
    "الاخ الكبير": "arabic",
    "الف ليلة وليلة: جودر": "arabic",
    "الف ليله وليله جودر": "arabic",
    "جودر": "arabic",
    "الف ليلة وليلة": "arabic",
    "الف ليله وليله": "arabic",
    "بدون سابق انذار": "arabic",
    "البيت بيتك 2": "arabic",
    "البيت بيتك": "arabic",
    "موعد مع الماضي": "arabic",
    "خمسين خمسين": "arabic",
    "القصة الكاملة - ما لم يحك عن بني مزار": "arabic",
    "القصة الكاملة - لعبة جهنم": "arabic",
}

# مفاتيح مُطبَّعة (norm + base_norm) → أصل
_KNOWN_ORIGINS = {}
_KNOWN_ORIGINS_BASE = {}
for _raw, _org in _KNOWN_ORIGIN_RAW.items():
    _k = norm(_raw)
    if _k:
        _KNOWN_ORIGINS.setdefault(_k, _org)
    _bk = base_norm(_raw)
    if _bk:
        _KNOWN_ORIGINS_BASE.setdefault(_bk, _org)

# ★ تصنيفات مُثبَّتة يدويًا (اسم خام → تصنيف موحّد) تتقدّم على أي استنتاج تلقائي.
_KNOWN_CATEGORY_RAW = {
    "المشروع اكس": CAT_ARAB_MOVIES,     # فيلم عربي (رغم أن المصدر وسمه مترجم/أجنبي)
    "افاتار": CAT_DUB_MOVIES,           # فيلم مدبلج
    "افاتار - الجزء 3": CAT_DUB_MOVIES,
    "افاتار الموسم 3": CAT_DUB_MOVIES,   # نفس الفيلم الأجنبي المدبلج كما يظهر في القناة
    "افاتار - الموسم 3": CAT_DUB_MOVIES,
    "افاتار 3": CAT_DUB_MOVIES,
    "أفاتار": CAT_DUB_MOVIES,
    "خالد نور وولده نور خالد 15 الاخيره": CAT_ARAB_SERIES,
    "عهد انيس 7": CAT_ARAB_SERIES,
    "عهد انيس 8 الاخيره": CAT_ARAB_SERIES,
    "مسلسل اش اش": CAT_ARAB_SERIES,
    "مسلسل جرح قديم": CAT_ARAB_SERIES,
    "قهوة المحطة": CAT_ARAB_SERIES,
    "ابن سينا العبقري الصغير": CAT_TURK_DUB_SERIES,
    "ابن سينا": CAT_TURK_DUB_SERIES,
    "شراب التوت": CAT_TURK_DUB_SERIES,
    "البيت بيتي": CAT_ARAB_SERIES,      # مسلسل مصري (كان بلا تصنيف)
    "فوي فوي فوي": CAT_ARAB_MOVIES,     # فيلم مصري «قوي قوي قوي» (كان بلا تصنيف)
    "قوي قوي قوي": CAT_ARAB_MOVIES,   # مدبلج (المصدر يوسمه «مترجم» خطأً)
}
_KNOWN_CATEGORY = {norm(k): v for k, v in _KNOWN_CATEGORY_RAW.items() if norm(k)}
_KNOWN_CATEGORY_BASE = {base_norm(k): v for k, v in _KNOWN_CATEGORY_RAW.items()
                        if base_norm(k)}


def _known_category(name: str):
    """يُرجع تصنيفًا مثبَّتًا يدويًا إن وُجد، وإلا None."""
    k = norm(name)
    if k and k in _KNOWN_CATEGORY:
        return _KNOWN_CATEGORY[k]
    bk = base_norm(name)
    if bk and bk in _KNOWN_CATEGORY_BASE:
        return _KNOWN_CATEGORY_BASE[bk]
    # ★ مطابقة بالبادئة: أسماء القناة تأتي ملتصقة بعبارة الموسم/الجزء
    #   («افاتار - الموسم 3 — الموسم 3») فتفلت من المطابقة التامة.
    for _k, _v in _KNOWN_CATEGORY.items():
        if len(_k) >= 4 and k.startswith(_k):
            return _v
    return None


def _has(hay: str, keys) -> bool:
    return any(k in hay for k in keys)


def _strip_generic(text: str) -> str:
    t = text
    for g in _GENERIC_KEYS:
        t = t.replace(g, " ")
    return t


def detect_origin(name: str = "", category: str = "", hint: str = "") -> str:
    """يُرجع أصل العمل: turkish | arabic | indian | foreign.

    hint: نص إضافي من المصدر (رابط/سلَغ/تصنيف خام) يُستخدم عند غياب وسم واضح.
    """
    # ★ التصنيف المثبّت يدوياً يحسم الأصل أولاً (وإلا قد يخالفه source_hint)
    fixed = _known_category(name)
    if fixed in (CAT_ARAB_SERIES, CAT_ARAB_MOVIES):
        return "arabic"
    if fixed in (CAT_TURK_DUB_SERIES, CAT_TURK_TRANS_SERIES):
        return "turkish"
    if fixed == CAT_IND_SERIES:
        return "indian"
    if fixed in (CAT_TRANS_SERIES, CAT_TRANS_MOVIES, CAT_DUB_MOVIES):
        return "foreign"

    k = norm(name)
    if k and k in _KNOWN_ORIGINS:
        return _KNOWN_ORIGINS[k]
    bk = base_norm(name)
    if bk and bk in _KNOWN_ORIGINS_BASE:
        return _KNOWN_ORIGINS_BASE[bk]

    hay = f"{name or ''} {category or ''} {hint or ''}".lower()
    if _has(hay, _TURK_KEYS):
        return "turkish"
    if _has(hay, _IND_KEYS):
        return "indian"
    if _has(hay, _FOREIGN_KEYS):
        return "foreign"
    if re.search(r'[a-zA-Z]{3,}', name or ''):
        return "foreign"
    # ★ المدبلج العام (بدون إشارة أصل) يُعتبر تركيًا (أغلب المحتوى المدبلج تركي)
    if _has(hay, _DUB_KEYS):
        return "turkish"
    return "arabic"


def is_movie(name: str = "", category: str = "") -> bool:
    n = (name or "").lower()
    c_neutral = _strip_generic((category or "").lower())
    return _has(n, _MOVIE_KEYS) or _has(c_neutral, _MOVIE_KEYS)


def _name_says_dubbed(name: str) -> bool:
    """هل يحمل الاسم صراحةً وسم «مدبلج»؟"""
    return _has((name or "").lower(), _DUB_KEYS)


def _name_says_translated(name: str) -> bool:
    """هل يحمل الاسم صراحةً وسم «مترجم»؟"""
    return _has((name or "").lower(), _TRANS_KEYS)


# ★ تصنيفات مصادر أجنبية تُعرض مترجمة افتراضياً (وليس مدبلجة)
_FOREIGN_SUB_CATS = (
    "english-movies", "english_movies", "mosalslat-english",
    "asian-movies", "moslslat-asia", "indian-series",
)


def _movie_is_dubbed(name: str, category: str, hint: str = "") -> bool:
    """للأفلام الأجنبية: مدبلج افتراضياً، ومترجم عند وسم صريح أو مصدر مترجم."""
    hay = f"{name or ''} {category or ''} {hint or ''}".lower()
    if _has(hay, _DUB_KEYS):
        return True
    if _has(hay, _TRANS_KEYS):
        return False
    if any(k in hay for k in _FOREIGN_SUB_CATS):
        return False
    return True


def canonical_category(name: str = "", category: str = "",
                       kind: str = "", hint: str = "") -> str:
    """يُرجع تصنيفًا عربيًا موحّدًا واحدًا من:
        مسلسلات تركية مدبلجة | مسلسلات تركية مترجمة | مسلسلات عربية |
        مسلسلات هندية | مسلسلات مترجمة |
        أفلام عربية | أفلام مدبلجة | أفلام مترجمة

    kind: "movie" / "series" يفرض النوع (من فحص التليجرام) بدل التخمين.
    hint: نص من المصدر (تصنيف خام/رابط حلقة) لكشف الدبلجة/الترجمة بدقة.
    """
    fixed = _known_category(name)
    if fixed:
        return fixed
    origin = detect_origin(name, category, hint)
    if kind == "movie":
        movie = True
    elif kind == "series":
        movie = False
    else:
        movie = is_movie(name, category)

    if movie:
        # ★ أفلام عربية أصلية (مصرية…) → «أفلام عربية»
        if origin == "arabic":
            return CAT_ARAB_MOVIES
        # ★ أفلام أجنبية: مدبلج افتراضياً إلا إن وُسمت «مترجم» صراحةً
        return CAT_DUB_MOVIES if _movie_is_dubbed(name, category, hint) \
            else CAT_TRANS_MOVIES

    if origin == "turkish":
        # ★ الأولوية: وسم الاسم > قائمة المدبلجة المعروفة > وسم المصدر (رابط/تصنيف)
        #   ثم تصنيف المصدر، وأخيراً المدبلج كافتراضي للتركي.
        k = norm(name)
        if _name_says_dubbed(name) or _is_known_turk_dub(name):
            return CAT_TURK_DUB_SERIES
        if k in _KNOWN_TURK_TRANS or _name_says_translated(name):
            return CAT_TURK_TRANS_SERIES
        hay = f"{category or ''} {hint or ''}".lower()
        if _has(hay, _DUB_KEYS):
            return CAT_TURK_DUB_SERIES
        if _has(hay, _TRANS_KEYS):
            return CAT_TURK_TRANS_SERIES
        return CAT_TURK_DUB_SERIES
    return {
        "arabic": CAT_ARAB_SERIES,
        "indian": CAT_IND_SERIES,
        "foreign": CAT_TRANS_SERIES,
    }.get(origin, CAT_ARAB_SERIES)


def is_dubbed(name: str = "", category: str = "") -> bool:
    hay = f"{name or ''} {category or ''}".lower()
    if _has(hay, _DUB_KEYS):
        return True
    origin = detect_origin(name, category)
    if origin == "turkish":
        if _is_known_turk_dub(name):
            return True
        if not is_translated(name, category):
            return True
    return False


def is_translated(name: str = "", category: str = "") -> bool:
    hay = f"{name or ''} {category or ''}".lower()
    return _has(hay, _TRANS_KEYS)


if __name__ == "__main__":
    tests = [
        ("حياتي الرائعة الموسم 1", "مسلسل حياتي الرائعة"),
        ("المرشدون 2 الموسم الثاني", "مسلسل المرشدون 2 الموسم الثاني"),
        ("النص", "مسلسل النص"),
        ("النص الثاني الموسم 1", "مسلسل النص الثاني"),
        ("جودا اكبر مدبلج", "مسلسل جودا اكبر"),
        ("المداح الموسم 6", "مسلسل المداح"),
        ("مسلسل ما زلت في 17", "ما زلت في 17"),
    ]
    for a, b in tests:
        print(f"norm      {a!r} -> {norm(a)!r} | {b!r} -> {norm(b)!r} | eq={norm(a) == norm(b)}")
        print(f"base_norm {base_norm(a)!r} == {base_norm(b)!r} -> {base_norm(a) == base_norm(b)}")
        print(f"group_key {group_key(a)!r} | season={season_of(a)} | origin={detect_origin(a)} "
              f"| cat={canonical_category(a)} | base={display_base(a)!r}")
        print()

    print("— دمج النص —")
    print("group_key('النص') =", group_key("النص"))
    print("group_key('النص الثاني الموسم 1') =", group_key("النص الثاني الموسم 1"))
    print("season_of('النص') =", season_of("النص"), "| season_of('النص الثاني الموسم 1') =",
          season_of("النص الثاني الموسم 1"))
