"""
source_health.py — سجلّ صحة المصادر (تطوير حرج #1).

الفكرة:
  نتذكّر نجاح/فشل كل مصدر عبر التشغيلات، ونعطّل أي مصدر يفشل بشكل متكرر
  لفترة تهدئة، ثم نسمح بإعادة المحاولة تلقائياً بعده.

التخزين: data/source_health.json
  {
    "sources": {
      "u3seq": {"ok": true, "fails": 0, "ok_count": 3, "items": 120,
                "last_ms": 1350.2, "last_at": "...", "fails_at": 0.0,
                "last_error": ""}
    },
    "updated_at": "..."
  }

المتغيرات:
  SOURCE_FAIL_THRESHOLD (افتراضي 3)   عدد الإخفاقات المتتالية قبل التعطيل
  SOURCE_COOLDOWN_MIN   (افتراضي 180) دقائق التهدئة قبل إعادة المحاولة
  SOURCE_FORCE_ALL      (افتراضي false) تجاهل الحالة وافحص كل المصادر
  SOURCE_PROBE_TIMEOUT  (افتراضي 15)  مهلة فحص المصدر بالثواني
"""

import os
import time

from config import config, DATA_DIR
from state import load, save, now_iso

PATH = DATA_DIR / "source_health.json"

FAIL_THRESHOLD = int(os.environ.get("SOURCE_FAIL_THRESHOLD", "3") or "3")
COOLDOWN_MIN = float(os.environ.get("SOURCE_COOLDOWN_MIN", "180") or "180")
PROBE_TIMEOUT = float(os.environ.get("SOURCE_PROBE_TIMEOUT", "15") or "15")
FORCE_ALL = os.environ.get("SOURCE_FORCE_ALL", "false").lower() == "true"


def base_urls() -> dict:
    """روابط الأساس لكل مصدر مفعّل."""
    enabled = [s.strip() for s in (config.ENABLED_SOURCES or "").split(",") if s.strip()]
    mapping = {
        "u3seq": config.U3SEQ_BASE_URL,
        "yam": config.YAM_BASE_URL,
        "egybest": config.EGYBEST_BASE_URL,
        "larooza": getattr(config, "LAROOZA_BASE_URL", "https://laroza1.cyou"),
        "shahid4u": getattr(config, "SHAHID4U_BASE_URL", "https://shahid4u.bid"),
        "cima4u": getattr(config, "CIMA4U_BASE_URL", "https://cima4u.college"),
    }
    return {s: mapping[s] for s in enabled if s in mapping}


def _all() -> dict:
    d = load(PATH, {"sources": {}, "updated_at": ""})
    if "sources" not in d or not isinstance(d["sources"], dict):
        d = {"sources": {}, "updated_at": ""}
    return d


def snapshot(src: str) -> dict:
    return _all()["sources"].get(src, {})


def record(src: str, ok: bool, items: int = 0, ms: float = 0.0, err: str = "") -> dict:
    """يسجّل نتيجة تشغيل مصدر ويحدّث عدّادات النجاح/الفشل."""
    d = _all()
    s = d["sources"].setdefault(src, {})
    s["last_at"] = now_iso()
    s["last_ms"] = round(float(ms), 1)
    s["ok"] = bool(ok)
    if ok:
        s["fails"] = 0
        s["ok_count"] = int(s.get("ok_count", 0)) + 1
        s["items"] = int(items)
        s["last_error"] = ""
    else:
        s["fails"] = int(s.get("fails", 0)) + 1
        s["fails_at"] = time.time()
        s["last_error"] = (err or "")[:200]
    d["updated_at"] = now_iso()
    save(PATH, d)
    return s


def is_available(src: str, now: float | None = None) -> bool:
    """هل يُسمح بمحاولة هذا المصدر الآن؟ (غير مفعّل/سليم/انتهت تهدئته)."""
    if FORCE_ALL:
        return True
    s = snapshot(src)
    if not s:
        return True
    if s.get("ok"):
        return True
    if int(s.get("fails", 0)) < FAIL_THRESHOLD:
        return True
    now = time.time() if now is None else now
    fails_at = float(s.get("fails_at", 0) or 0)
    return (now - fails_at) >= COOLDOWN_MIN * 60


def disabled() -> list:
    """المصادر المعطّلة حالياً (متكررة الفشل وداخل التهدئة)."""
    return [s for s in base_urls() if not is_available(s)]


def probe(base_url: str, timeout: float | None = None) -> tuple:
    """فحص خفيف لرابط مصدر. يعيد (ok, ms, err)."""
    timeout = PROBE_TIMEOUT if timeout is None else timeout
    if not base_url:
        return False, 0.0, "no base url"
    t0 = time.time()
    try:
        import curl_cffi.requests as r
    except Exception:
        try:
            import requests as r
        except Exception as e:
            return False, 0.0, f"no http lib: {e}"
    headers = {"User-Agent": "Mozilla/5.0"}
    try:
        resp = r.get(base_url, headers=headers, timeout=timeout,
                     impersonate="safari17_0", allow_redirects=True)
        ms = (time.time() - t0) * 1000
        ok = resp.status_code < 500
        return ok, ms, "" if ok else f"HTTP {resp.status_code}"
    except TypeError:
        try:
            resp = r.get(base_url, headers=headers, timeout=timeout)
            ms = (time.time() - t0) * 1000
            ok = resp.status_code < 500
            return ok, ms, "" if ok else f"HTTP {resp.status_code}"
        except Exception as e:
            return False, (time.time() - t0) * 1000, str(e)[:150]
    except Exception as e:
        return False, (time.time() - t0) * 1000, str(e)[:150]


def check_source(src: str, base_url: str | None = None) -> dict:
    """يفحص مصدراً ويسجّل النتيجة. يعيد snapshot المحدّث."""
    base = base_url or base_urls().get(src, "")
    ok, ms, err = probe(base)
    return record(src, ok=ok, ms=ms, err=err)


def check_all() -> dict:
    """فحص كل المصادر المفعّلة وتسجيل النتائج."""
    out = {}
    for src, base in base_urls().items():
        out[src] = check_source(src, base)
    return out


def summary() -> dict:
    """ملخّص للحالة (يُدمج في health.json)."""
    d = _all()
    return {
        "sources": d.get("sources", {}),
        "disabled": disabled(),
        "threshold": FAIL_THRESHOLD,
        "cooldown_min": COOLDOWN_MIN,
        "updated_at": d.get("updated_at", ""),
    }
