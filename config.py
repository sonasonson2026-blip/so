import os
from pathlib import Path
from urllib.parse import urlparse
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

try:
    import names as _names
except Exception:  # pragma: no cover - احتياطي
    _names = None

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
MEDIA_DIR = DATA_DIR / "media"
DOCS_DIR = BASE_DIR / "docs"
ASSETS_DIR = BASE_DIR / "assets"

for d in (DATA_DIR, MEDIA_DIR, DOCS_DIR, DOCS_DIR / "posters", DOCS_DIR / "watch"):
    d.mkdir(parents=True, exist_ok=True)


class Config:
    # Telegram
    API_ID = int(os.environ.get("API_ID", "0") or "0")
    API_HASH = os.environ.get("API_HASH", "").strip()
    SESSION_STRING = os.environ.get("SESSION_STRING", "").strip()
    CHANNEL_ID = os.environ.get("CHANNEL_ID", "").strip()

    CHECK_CHANNELS = os.environ.get(
        "CHECK_CHANNELS", "shoofcima,shoofFilm"
    ).strip()
    CHECK_CHANNEL_LIMIT = int(os.environ.get("CHECK_CHANNEL_LIMIT", "3000"))
    CHECK_CACHE_TTL = int(os.environ.get("CHECK_CACHE_TTL", "3600"))

    SOURCE_ORDER = [x.strip() for x in os.environ.get("SOURCE_ORDER", "larooza,u3seq,yam,shahid4u,cima4u,3sk").split(",") if x.strip()]
    ENABLED_SOURCES = os.environ.get("ENABLED_SOURCES", "larooza,u3seq,yam,shahid4u,cima4u")  # ★ لاروزا/u3seq/yam + شاهد فور يو + سيما فور يو

    U3SEQ_BASE_URL = os.environ.get("SOURCE_BASE_URL", "https://u.3seq.cam").rstrip("/")
    U3SEQ_CATEGORY = int(os.environ.get("SOURCE_CATEGORY", "0"))
    U3SEQ_MAX_PAGES = int(os.environ.get("SOURCE_MAX_PAGES", "20"))
    SOURCE_BASE_URL = U3SEQ_BASE_URL
    SOURCE_CATEGORY = U3SEQ_CATEGORY
    SOURCE_MAX_PAGES = U3SEQ_MAX_PAGES

    YAM_BASE_URL = os.environ.get("YAM_BASE_URL", "https://yam.ahwaktv.net").rstrip("/")
    # ★ مصدر بديل (قصة عشق/3sk) يُستخدم فقط للحلقة الناقصة، وليس بديلًا أساسيًا
    FALLBACK_BASE_URL = os.environ.get("FALLBACK_BASE_URL", "https://qesset.net").rstrip("/")
    FALLBACK_ONLY_WHEN_MISSING = True
    YAM_SERIES_PATH = os.environ.get("YAM_SERIES_PATH", "/moslslat.php")
    YAM_MAX_PAGES = int(os.environ.get("YAM_MAX_PAGES", "95"))
    YAM_CATEGORY_PAGES = int(os.environ.get("YAM_CATEGORY_PAGES", "40"))
    YAM_SERIES_FETCH_LIMIT = int(os.environ.get("YAM_SERIES_FETCH_LIMIT", "900"))
    YAM_WORKERS = int(os.environ.get("YAM_WORKERS", "10"))
    YAM_CATEGORIES = os.environ.get(
        "YAM_CATEGORIES",
        "moslslat-turkiaa-modblga,moslslat-modblga,aflam-dub,"
        "moslslat-hndia-modblja,goda-akbar-modblge,mn-elnazra-elthania-modblge,"
        "moslslat-turkiaa-motrgma,mosalslat-english,english-movies,"
        "moslslat-asia,indian-series,aflam-hindi,aflam-turky,aflam-cartoon,"
        "moslslat-cartoon,Asian-Movies",
    ).strip()

    EGYBEST_BASE_URL = os.environ.get("EGYBEST_BASE_URL", "https://egybesstt.baby").rstrip("/")
    EGYBEST_SERIES_PATH = os.environ.get("EGYBEST_SERIES_PATH", "/all-series.php")

    LAROOZA_BASE_URL = os.environ.get("LAROOZA_BASE_URL", "https://laroza1.cyou").rstrip("/")
    LAROOZA_FALLBACK_BASES = os.environ.get("LAROOZA_FALLBACK_BASES", "https://laroza-tv.lat,https://laroza1.study")
    LAROOZA_CATEGORIES = os.environ.get(
        "LAROOZA_CATEGORIES",
        "arabic-series46,turkish-3isk-seriess48,11indian-series,"
        "english-series10,arabic-movies35,all_movies_13,indian-movies9,"
        "masrh-5,7-aflammdblgh,6-anime-series,anime-movies-7,"
        "6-asya,6-asian-movies,8-aflam3isk",
    ).strip()
    LAROOZA_MAX_PAGES = int(os.environ.get("LAROOZA_MAX_PAGES", "120"))
    LAROOZA_WORKERS = int(os.environ.get("LAROOZA_WORKERS", "8"))

    SHAHID4U_BASE_URL = os.environ.get("SHAHID4U_BASE_URL", "https://shahid4u.bid").rstrip("/")
    SHAHID4U_FALLBACK_BASES = os.environ.get("SHAHID4U_FALLBACK_BASES", "https://shahed4u.here,https://shahid4u.link,https://shahid4u.day")
    SHAHID4U_PATHS = os.environ.get("SHAHID4U_PATHS", "/series/,/movies/,/category/مسلسلات-تركية/,/category/مسلسلات-اجنبي/,/category/مسلسلات-عربي/,/category/افلام-اجنبي/,/category/افلام-عربي/")
    SHAHID4U_MAX_PAGES = int(os.environ.get("SHAHID4U_MAX_PAGES", "40"))
    SHAHID4U_WORKERS = int(os.environ.get("SHAHID4U_WORKERS", "6"))
    SHAHID4U_FETCH_LIMIT = int(os.environ.get("SHAHID4U_FETCH_LIMIT", "400"))

    CIMA4U_BASE_URL = os.environ.get("CIMA4U_BASE_URL", "https://cima4u.college").rstrip("/")
    CIMA4U_FALLBACK_BASES = os.environ.get("CIMA4U_FALLBACK_BASES", "https://cima4u.media,https://cima4u.mov")
    CIMA4U_PATHS = os.environ.get("CIMA4U_PATHS", "/series/,/category/مسلسلات-اجنبي/,/category/مسلسلات-تركية/,/category/مسلسلات-عربي/,/category/افلام-اجنبي/,/category/افلام-عربي/")
    CIMA4U_MAX_PAGES = int(os.environ.get("CIMA4U_MAX_PAGES", "40"))
    CIMA4U_WORKERS = int(os.environ.get("CIMA4U_WORKERS", "6"))
    CIMA4U_FETCH_LIMIT = int(os.environ.get("CIMA4U_FETCH_LIMIT", "400"))

    MAX_EPISODES_PER_RUN = int(os.environ.get("MAX_EPISODES_PER_RUN", "0"))
    MAX_RUNTIME_SECONDS = int(os.environ.get("MAX_RUNTIME_SECONDS", "9900"))
    SKIP_COMPRESS = os.environ.get("SKIP_COMPRESS", "false").lower() == "true"
    KEEP_MEDIA = os.environ.get("KEEP_MEDIA", "false").lower() == "true"

    # ── خصائص السكربتات القديمة (run.py / orchestrator.py / builder.py) ──
    # ★ الافتراضي كان خدمة محذوفة (auto-production-08b0 ⇒ 404)، فتكتب
    #   السكربتات القديمة config.js بعنوان ميت. الافتراضي الآن خادم البث الحيّ.
    API_BASE = os.environ.get(
        "API_BASE", "https://stream2-production-05388869.up.railway.app"
    ).rstrip("/")
    AUTO_BUILD = os.environ.get("AUTO_BUILD", "true").lower() == "true"
    CHECK_INTERVAL = int(os.environ.get("CHECK_INTERVAL", "3600"))
    REALTIME_PUSH = os.environ.get("REALTIME_PUSH", "false").lower() == "true"
    REALTIME_PUSH_INTERVAL = int(os.environ.get("REALTIME_PUSH_INTERVAL", "600"))

    # إعدادات الضغط الثابتة
    # ★ superfast: توازن بين سرعة الترميز وحجم الملف (أصغر من ultrafast)
    COMPRESS_PRESET = os.environ.get("COMPRESS_PRESET", "superfast")
    COMPRESS_CRF = int(os.environ.get("COMPRESS_CRF", "30"))
    # 0 = تلقائي (عدد أنوية المعالج، بحدٍّ أقصى معقول)
    COMPRESS_THREADS = int(os.environ.get("COMPRESS_THREADS", "0"))
    COMPRESS_SCALE = int(os.environ.get("COMPRESS_SCALE", "240"))
    COMPRESS_AUDIO_BITRATE = os.environ.get("COMPRESS_AUDIO_BITRATE", "32k")
    # ★ 60MB هدف عملي لحلقة 240p مع بث خفيف، ويُرفع تلقائيًا للحلقات الطويلة
    COMPRESS_MAX_SIZE_MB = int(os.environ.get("COMPRESS_MAX_SIZE_MB", "60"))
    # معامل أمان لحساب maxrate (نترك هامشاً للحاوية/الصوت)
    COMPRESS_MAXRATE_SAFETY = float(os.environ.get("COMPRESS_MAXRATE_SAFETY", "0.90"))
    # الحد الأدنى لبتريت الفيديو (تفادي جودة كارثية للحلقات الطويلة جداً)
    COMPRESS_MIN_VIDEO_KBPS = int(os.environ.get("COMPRESS_MIN_VIDEO_KBPS", "40"))
    # ★ حد أدنى للجودة (kbps) — إن فرض الحدُّ الحجمي بتريتًا أقل منه نرفع السقف
    COMPRESS_MIN_QUALITY_KBPS = int(os.environ.get("COMPRESS_MIN_QUALITY_KBPS", "90"))
    COMPRESS_HARD_MAX_MB = int(os.environ.get("COMPRESS_HARD_MAX_MB", "110"))

    M3U8_SEARCH_TIMEOUT = int(os.environ.get("M3U8_SEARCH_TIMEOUT", "25"))
    OPEN_TIMEOUT = int(os.environ.get("OPEN_TIMEOUT", "10"))
    EPISODE_TIMEOUT = int(os.environ.get("EPISODE_TIMEOUT", "2400"))

    # حدود/حراسة التشغيل
    STEP_TIMEOUT_S = int(os.environ.get("STEP_TIMEOUT_S", "600"))          # 10 دقائق لكل خطوة
    PER_SOURCE_BATCH = int(os.environ.get("PER_SOURCE_BATCH", "10"))       # عدد الحلقات لكل مصدر في كل دورة
    SOURCE_PROBE_TIMEOUT = int(os.environ.get("SOURCE_PROBE_TIMEOUT", "20"))

    # ★ بروكسي (اختياري): يُستخدم لتجاوز الحجب الجغرافي/حجب الـCDN.
    #   مثال: socks5h://127.0.0.1:9050 (Tor) أو http://user:pass@host:port
    PROXY_URL = os.environ.get("PROXY_URL", "").strip()

    # ★ حصر البروكسي بنطاقات محدّدة (مفصولة بفواصل) — مثل okhd.site (مشغّل
    #   egybest المحجوب جغرافياً). إن كان فارغاً يُستخدم البروكسي لكل الطلبات.
    #   الهدف: تمرير صفحة المشغّل عبر البروكسي فقط، وبقاء تنزيل الفيديو من
    #   الـCDN مباشراً (أسرع بكثير).
    PROXY_HOSTS = [h.strip().lower() for h in
                   os.environ.get("PROXY_HOSTS", "").replace(" ", "").split(",")
                   if h.strip()]

    # ★ بروكسي يوتيوب فقط (Cloudflare WARP محليًا): socks5h://127.0.0.1:25344
    #   لا نستخدم Tor مع يوتيوب (يُحجب)، ولا نمرّر بروكسي المصادر الأخرى إليه.
    YT_PROXY = os.environ.get("YT_PROXY", "").strip()
    # ملف كوكيز يوتيوب (اختياري) للفيديوهات المقيّدة/الخاصة
    YT_COOKIES_FILE = os.environ.get("YT_COOKIES_FILE", "").strip()
    # حد أقصى لدقة فيديو يوتيوب (المصدر ≤ 240p لتقليل الحجم وزمن التنزيل)
    YT_MAX_HEIGHT = int(os.environ.get("YT_MAX_HEIGHT", "240") or "240")

    # ★ النظام التكيّفي: تعلّم أفضل/أسرع طريقة جلب وتحميل لكل سيرفر
    ADAPTIVE_SERVERS = os.environ.get("ADAPTIVE_SERVERS", "true").lower() == "true"

    @classmethod
    def proxy_map(cls):
        """يعيد قاموس بروكسي لـ curl_cffi، أو None إن لم يُضبط."""
        u = cls.PROXY_URL
        return {"http": u, "https": u} if u else None

    @classmethod
    def proxy_map_for(cls, url: str = None):
        """
        بروكسي خاص بعنوان معيّن: يُرجع البروكسي فقط إذا كان مضبوطاً وكان
        host الرابط يطابق PROXY_HOSTS (أو إذا كانت القائمة فارغة = الكل).
        """
        u = cls.PROXY_URL
        if not u:
            return None
        if not cls.PROXY_HOSTS:
            return {"http": u, "https": u}
        try:
            host = urlparse(url or "").netloc.lower()
        except Exception:
            host = ""
        for want in cls.PROXY_HOSTS:
            if host == want or host.endswith("." + want):
                return {"http": u, "https": u}
        return None

    @classmethod
    def priority_of(cls, name: str) -> int:
        """
        1 = مسلسلات تركية مدبلجة (الأولوية القصوى)
        2 = مسلسلات مدبلجة أخرى
        3 = أفلام مدبلجة
        4 = مسلسلات عادية
        5 = أفلام عادية
        """
        n = (name or "").strip()
        is_dubbed = ("مدبلج" in n) or any(
            k in n.lower() for k in ("modblga", "modblja", "modblge", "dubbed", "dub"))
        is_turkish = ("تركي" in n) or ("تركية" in n) or any(
            k in n.lower() for k in ("turkish", "turkiaa", "turk"))
        is_movie = (
            n.startswith("فيلم") or n.startswith("افلام") or
            n.startswith("أفلام") or "افلام" in n[:10] or "أفلام" in n[:10] or
            "aflam" in n.lower() or "movie" in n.lower()
        )
        if is_turkish and is_dubbed and not is_movie:
            return 1
        if is_dubbed and not is_movie:
            return 2
        if is_dubbed and is_movie:
            return 3
        if not is_movie:
            return 4
        return 5

    @staticmethod
    def _series_fields(series):
        if isinstance(series, dict):
            name = series.get("name") or series.get("display_name") or ""
            category = series.get("category") or ""
            genre = series.get("genre") or ""
        else:
            name, category, genre = str(series or ""), "", ""
        return name, category, genre

    @classmethod
    def completion_priority(cls, series) -> int:
        """
        ★ أولوية إكمال الحلقات الناقصة لمسلسل مرفوع بالفعل على القنوات (طلب المستخدم):
            1 = تركي مدبلج (الأولوية القصوى)
            2 = عربي
            3 = الباقي (تركي مترجم / هندي / أجنبي / أفلام ...)
        """
        name, category, genre = cls._series_fields(series)
        if _names is not None:
            origin = _names.detect_origin(name, category)
            dubbed = _names.is_dubbed(name, category) or _names.is_dubbed(genre, category)
            translated = _names.is_translated(name, category)
            movie = _names.is_movie(name, category)
        else:
            hay = f"{name} {category} {genre}".lower()
            origin = "arabic"
            dubbed = ("مدبلج" in hay) or any(
                k in hay for k in ("modblga", "modblja", "modblge", "dubbed", "dub"))
            translated = ("مترجم" in hay) or any(
                k in hay for k in ("sub", "subtitle", "motargam"))
            movie = any(k in hay for k in ("فيلم", "افلام", "أفلام", "movie", "aflam"))

        # ★ الترتيب المطلوب: مدبلج ← عربي ← مترجم ← الباقي
        if movie:
            return 4
        if dubbed:
            return 1                      # أي عمل مدبلج (تركي/هندي/أجنبي)
        if origin == "arabic":
            return 2                      # عربي
        if translated:
            return 3                      # مترجم (subtitled)
        return 3

    @classmethod
    def priority_of_series(cls, series) -> int:
        """
        أولوية عامة حسب التصنيف الموحّد الجديد (names.canonical_category):
            1 = مسلسلات تركية
            2 = مسلسلات عربية
            3 = مسلسلات هندية
            4 = مسلسلات مترجمة
            5 = أفلام (مدبلجة/مترجمة)
        """
        name, category, genre = cls._series_fields(series)
        if _names is not None:
            origin = _names.detect_origin(name, category)
            movie = _names.is_movie(name, category)
        else:
            hay = f"{name} {category} {genre}".lower()
            origin = "arabic"
            movie = any(k in hay for k in ("فيلم", "افلام", "أفلام", "movie", "aflam"))
        if movie:
            return 5
        return {"turkish": 1, "arabic": 2, "indian": 3, "foreign": 4}.get(origin, 2)

    @classmethod
    def validate(cls):
        missing = []
        if not cls.API_ID: missing.append("API_ID")
        if not cls.API_HASH: missing.append("API_HASH")
        if not cls.SESSION_STRING: missing.append("SESSION_STRING")
        if not cls.CHANNEL_ID: missing.append("CHANNEL_ID")
        if missing:
            raise Exception(f"متغيرات مفقودة: {', '.join(missing)}")
        return True


config = Config()

# ★ إن حُدّد بروكسي (دون تحديد hosts)، نضبط متغيرات البيئة أيضاً حتى تستخدمه
#   الأدوات الفرعية (yt-dlp / ffmpeg / requests) تلقائياً.
#   أمّا عند تحديد PROXY_HOSTS (بروكسي محدّد للمشغّل فقط) فلا نضبطها، ليبقى
#   تنزيل الفيديو من الـCDN مباشراً من دون بروكسي.
if config.PROXY_URL and not config.PROXY_HOSTS:
    for _k in ("HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy"):
        os.environ.setdefault(_k, config.PROXY_URL)