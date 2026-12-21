# -*- coding: utf-8 -*-
"""
methods.py — سجلّ طرق الجلب والتحميل لكل سيرفر (تعلّم تكيّفي)
════════════════════════════════════════════════════════════════════════════
★ الفكرة:
    لكل سيرفر (host) نحفظ:
      - طرق الاستخراج التي نجحت (html_m3u8 / dean / atob / js_vars /
        json_blob / api_discover / redirect / iframe / ytdlp).
      - طرق التنزيل التي نجحت + متوسط زمنها (curl_segments / ytdlp / ffmpeg).
      - البصمة (impersonation) التي عملت.
      - إحصاءات: نجاح/فشل/آخر نجاح.
    ثم في التشغيل التالي نجرّب "الأفضل والأسرع" أولاً، ونحدّث الإحصاءات.

★ الملفات:
    data/server_methods.json   — السجلّ المكتوب (يُدفع مع data/*.json).
    data/server_overrides.json — تعريف يدوي لسيرفرات معيّنة (بدون كود).

★ صيغة server_overrides.json (لتعريف سيرفر يدوياً بدون تعديل كود):
    {
      "version": 1,
      "hosts": {
        "v.vidsp.net": {
          "kind": "m3u8",
          "extract": ["json_blob", "html_m3u8"],
          "download": ["curl_segments", "ytdlp", "ffmpeg"],
          "impersonations": ["safari17_0", "chrome124"]
        }
      }
    }
    - kind            : m3u8 | ytdlp
    - extract         : ترتيب استراتيجيات الاستخراج المفضّل
    - download        : ترتيب استراتيجيات التنزيل المفضّل
    - impersonations  : ترتيب بصمات TLS المفضّل

★ الأولوية عند الاشتباه (قرار المستخدم): «موازنة: الأسرع الموثوق».
════════════════════════════════════════════════════════════════════════════
"""

import json
import os
import threading
import time
from pathlib import Path
from urllib.parse import urlparse

from config import config, DATA_DIR

METHODS_FILE = DATA_DIR / "server_methods.json"
OVERRIDES_FILE = DATA_DIR / "server_overrides.json"

# ★ الترتيب الافتراضي (عند عدم وجود أي معرفة سابقة بالسيرفر)
EXTRACT_DEFAULTS = [
    "html_m3u8",     # أنماط m3u8 مباشرة في HTML
    "dean",          # Dean Edwards packed JS
    "atob",          # atob(base64)
    "js_vars",       # متغيّرات JS (window.x / var x)
    "json_blob",     # كتل JSON (sources/playlist/source)
    "api_stream",    # POST /api/stream (vidaraa.cc وأمثالها)
    "api_discover",  # اكتشاف نقاط API تلقائياً من JS وإرسالها
    "redirect",      # تتبّع تحويلات location/meta
    "iframe",        # iframe متداخل
    "ytdlp",         # شبكة أمان عامة (yt-dlp على صفحة الـembed)
]
DOWNLOAD_DEFAULTS = ["curl_segments", "ytdlp", "ffmpeg"]

# ★ أوزان الموازنة (الأسرع الموثوق): نسبة النجاح أهم، ثم السرعة
_W_SUCCESS = 0.7
_W_SPEED = 0.3
_SPEED_REF_SEC = 60.0  # زمن مرجعي: عنده تكون "السرعة" ≈ 0.5

_LOCK = threading.RLock()
_CACHE = None
_OVERRIDES = None
_OVERRIDES_MTIME = None


# ══════════════════════════════════════════════════════════════════════════
# أدوات
# ══════════════════════════════════════════════════════════════════════════
def host_of(url: str) -> str:
    try:
        return (urlparse(url).netloc or "").lower()
    except Exception:
        return ""


def _empty_store():
    return {"version": 1, "updated": "", "hosts": {}}


def _atomic_save(path: Path, data):
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(path.suffix + ".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2, sort_keys=True)
        os.replace(tmp, path)
    except Exception:
        pass


def _load_store():
    global _CACHE
    if _CACHE is not None:
        return _CACHE
    data = None
    if METHODS_FILE.exists():
        try:
            with open(METHODS_FILE, encoding="utf-8") as f:
                data = json.load(f)
        except Exception:
            data = None
    if not isinstance(data, dict) or "hosts" not in data:
        data = _empty_store()
    data.setdefault("hosts", {})
    _CACHE = data
    return _CACHE


def _load_overrides():
    """يحمّل ملف التجاوزات اليدوي (مع إعادة التحميل عند تغيّر الملف)."""
    global _OVERRIDES, _OVERRIDES_MTIME
    try:
        mtime = OVERRIDES_FILE.stat().st_mtime if OVERRIDES_FILE.exists() else 0
    except Exception:
        mtime = 0
    if _OVERRIDES is not None and mtime == _OVERRIDES_MTIME:
        return _OVERRIDES
    data = None
    if mtime:
        try:
            with open(OVERRIDES_FILE, encoding="utf-8") as f:
                data = json.load(f)
        except Exception:
            data = None
    if not isinstance(data, dict):
        data = {}
    data.setdefault("hosts", {})
    _OVERRIDES = data
    _OVERRIDES_MTIME = mtime
    return _OVERRIDES


def ensure_files():
    """ينشئ الملفين بقيم افتراضية إن لم يوجدا (يُستدعى عند الإقلاع)."""
    if not METHODS_FILE.exists():
        _atomic_save(METHODS_FILE, _empty_store())
    if not OVERRIDES_FILE.exists():
        _atomic_save(OVERRIDES_FILE, {"version": 1, "hosts": {}})


# ══════════════════════════════════════════════════════════════════════════
# القراءة
# ══════════════════════════════════════════════════════════════════════════
def get_host(host: str) -> dict:
    store = _load_store()
    return store["hosts"].get((host or "").lower(), {})


def get_override(host: str) -> dict:
    ov = _load_overrides()
    return ov["hosts"].get((host or "").lower(), {})


def known_host(host: str) -> bool:
    return bool(get_host(host)) or bool(get_override(host))


def _score(stats: dict) -> float:
    """درجة الموازنة (الأسرع الموثوق) لطريقة تنزيل."""
    if not stats:
        return 0.0
    ok = int(stats.get("ok", 0) or 0)
    fail = int(stats.get("fail", 0) or 0)
    total = ok + fail
    if total <= 0:
        return 0.0
    succ = ok / total
    avg = float(stats.get("avg_sec", 0) or 0)
    speed = 1.0 / (1.0 + avg / _SPEED_REF_SEC) if avg > 0 else 0.5
    return _W_SUCCESS * succ + _W_SPEED * speed


def _order(host: str, key: str, defaults):
    """
    يرتّب استراتيجيات مجال معيّن (extract/download) لهذا السيرفر:
      1) تجاوزات يدوية (override) — تفرض الترتيب.
      2) المُتعلَّم (حسب النجاح/السرعة للمجال download).
      3) الافتراضي (لغير المعروف).
    يعيد قائمة أسماء استراتيجيات بلا تكرار.
    """
    ov = get_override(host)
    rec = get_host(host)
    out = []
    seen = set()

    def _push(name):
        if name and name not in seen:
            seen.add(name)
            out.append(name)

    adaptive = bool(getattr(config, "ADAPTIVE_SERVERS", True))

    # 1) التجاوزات
    for s in (ov.get(key) or []):
        _push(s)

    # 2) المُتعلَّم
    if adaptive and key == "download":
        stats = (rec.get("stats") or {})
        ranked = sorted(
            stats.keys(),
            key=lambda k: _score(stats.get(k)),
            reverse=True,
        )
        for k in ranked:
            if _score(stats.get(k)) > 0:
                _push(k)
    elif adaptive:
        for s in (rec.get("extract") or []):
            _push(s)

    # 3) الافتراضي
    for s in defaults:
        _push(s)

    return out


def extract_order(host: str):
    return _order(host, "extract", EXTRACT_DEFAULTS)


def download_order(host: str):
    return _order(host, "download", DOWNLOAD_DEFAULTS)


def impersonations_for(host: str, default):
    """ترتيب البصمات: التجاوز ثم المُتعلَّم ثم الافتراضي."""
    ov = get_override(host)
    rec = get_host(host)
    out = []
    seen = set()

    def _push(x):
        if x and x not in seen:
            seen.add(x)
            out.append(x)

    for x in (ov.get("impersonations") or []):
        _push(x)
    if getattr(config, "ADAPTIVE_SERVERS", True):
        learned = rec.get("impersonation")
        if learned:
            _push(learned)
    for x in default:
        _push(x)
    return out


def kind_of(host: str, default="m3u8"):
    ov = get_override(host)
    if ov.get("kind"):
        return ov["kind"]
    rec = get_host(host)
    return rec.get("kind") or default


# ══════════════════════════════════════════════════════════════════════════
# الكتابة (تعلّم)
# ══════════════════════════════════════════════════════════════════════════
def _now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def record_extract(host: str, strategy: str, ok: bool):
    if not host or not strategy:
        return
    with _LOCK:
        store = _load_store()
        rec = store["hosts"].setdefault(host, {})
        lst = rec.setdefault("extract", [])
        if ok and strategy not in lst:
            lst.append(strategy)
        rec["extract_updated"] = _now()
        store["updated"] = _now()
        _atomic_save(METHODS_FILE, store)


def record_download(host: str, strategy: str, ok: bool, sec: float = 0.0,
                    kind: str = None):
    if not host or not strategy:
        return
    with _LOCK:
        store = _load_store()
        rec = store["hosts"].setdefault(host, {})
        stats = rec.setdefault("stats", {})
        st = stats.setdefault(strategy, {"ok": 0, "fail": 0, "avg_sec": 0.0})
        if ok:
            st["ok"] = int(st.get("ok", 0)) + 1
            st["last_ok"] = _now()
            if sec > 0:
                prev = float(st.get("avg_sec", 0) or 0)
                n = st["ok"]
                st["avg_sec"] = round((prev * (n - 1) + sec) / n, 2) if n > 1 else round(sec, 2)
        else:
            st["fail"] = int(st.get("fail", 0)) + 1
        # ترتيب الطرق الناجحة
        dl = rec.setdefault("download", [])
        if ok and strategy not in dl:
            dl.append(strategy)
        if kind:
            rec["kind"] = kind
        rec["last_ok"] = _now() if ok else rec.get("last_ok", "")
        store["updated"] = _now()
        _atomic_save(METHODS_FILE, store)


def set_impersonation(host: str, imp: str):
    if not host or not imp:
        return
    with _LOCK:
        store = _load_store()
        rec = store["hosts"].setdefault(host, {})
        if rec.get("impersonation") != imp:
            rec["impersonation"] = imp
            store["updated"] = _now()
            _atomic_save(METHODS_FILE, store)


def record_media_kind(host: str, kind: str):
    if not host or not kind:
        return
    with _LOCK:
        store = _load_store()
        rec = store["hosts"].setdefault(host, {})
        if rec.get("kind") != kind:
            rec["kind"] = kind
            store["updated"] = _now()
            _atomic_save(METHODS_FILE, store)


def record_result(host: str, ok: bool):
    """يسجّل نتيجة محاولة سيرفر كامل (embed) — لترتيب السيرفرات عبر التشغيلات."""
    if not host:
        return
    with _LOCK:
        store = _load_store()
        rec = store["hosts"].setdefault(host, {})
        res = rec.setdefault("result", {"ok": 0, "fail": 0})
        if ok:
            res["ok"] = int(res.get("ok", 0) or 0) + 1
            rec["last_ok"] = _now()
        else:
            res["fail"] = int(res.get("fail", 0) or 0) + 1
        store["updated"] = _now()
        _atomic_save(METHODS_FILE, store)


def result_rank(host: str):
    """
    مفتاح ترتيب السيرفرات (embed):
      (0, -نسبة_النجاح)  لسيرفر نجح سابقاً (الأفضل والأسرع أولاً)
      (1, 0)             لسيرفر لم يُجرَّب بعد
      (2, عدد_الفشل)     لسيرفر فشل دائماً (الأكثر فشلاً في الآخر)
    """
    rec = get_host(host)
    res = rec.get("result") or {}
    ok = int(res.get("ok", 0) or 0)
    fail = int(res.get("fail", 0) or 0)
    if ok > 0:
        return (0, -((ok + 0.5) / (ok + fail + 1.0)))
    if fail > 0:
        return (2, fail)
    return (1, 0)


def adaptive_enabled() -> bool:
    return bool(getattr(config, "ADAPTIVE_SERVERS", True))


# ══════════════════════════════════════════════════════════════════════════
# تقرير
# ══════════════════════════════════════════════════════════════════════════
def summary(limit=15):
    store = _load_store()
    hosts = store.get("hosts", {})
    rows = []
    for h, rec in hosts.items():
        stats = rec.get("stats", {})
        best, best_sc = None, -1
        for s, st in stats.items():
            sc = _score(st)
            if sc > best_sc:
                best, best_sc = s, sc
        rows.append((h, best or "-", rec.get("kind", "?"),
                     len(rec.get("extract", [])), best_sc))
    rows.sort(key=lambda r: r[4], reverse=True)
    return rows[:limit]


def stats_overview():
    store = _load_store()
    hosts = store.get("hosts", {})
    total_ok = 0
    total_fail = 0
    for rec in hosts.values():
        for st in (rec.get("stats") or {}).values():
            total_ok += int(st.get("ok", 0) or 0)
            total_fail += int(st.get("fail", 0) or 0)
    return {"hosts": len(hosts), "downloads_ok": total_ok,
            "downloads_fail": total_fail}
