"""dedup_guard.py — هوية الحلقةCanonical وحماية التكرار.

الهوية المعتمدة: (base_norm(title), season_of(title) or 0, ep)
ويُسندها زوج (ch, mid) عند توفره من تليجرام.

الغرض: منع رفع حلقة سبق رفعها ولو:
  • تغيّر اسم العمل في المصدر (مسلسل حب / حب مدبلج / الموسم 1)،
  • تعارض git push أعاد نسخة قديمة من uploaded.json،
  • أُعيد بناء الطابور في الدورة نفسها.

كما يحتفظ بكل معرّفات الرسائل في all_message_ids بدل الكتابة فوقها،
ويسجّل أي تكرار فعلي في data/duplicate_uploads.json كدليل تدقيق.
"""
from __future__ import annotations

import json
import re
import time
from pathlib import Path

try:
    import names as _names
except Exception:  # pragma: no cover
    _names = None

DATA = Path("data")
AUDIT = DATA / "duplicate_uploads.json"


def _base(name):
    raw = str(name or "").strip()
    try:
        return (_names.base_norm(raw) if _names else None) or re.sub(r"\s+", " ", raw.lower())
    except Exception:
        return re.sub(r"\s+", " ", raw.lower())


def _season(name):
    try:
        return int((_names.season_of(name) if _names else None) or 0)
    except Exception:
        return 0


_ALIAS_MAP = None


def _aliases():
    """خريطة الاسم المستعار ← الاسم المعتمد (من السجل المرجعي)."""
    global _ALIAS_MAP
    if _ALIAS_MAP is not None:
        return _ALIAS_MAP
    out = {}
    try:
        reg = json.loads((DATA / "series_categories.json").read_text(encoding="utf-8"))
        for k, v in (reg.get("aliases") or {}).items():
            out[_base(k)] = _base(v)
    except Exception:
        pass
    _ALIAS_MAP = out
    return out


def canon(name, ep):
    """(الاسم الأساسي، الموسم أو 0، رقم الحلقة) أو None."""
    try:
        m = re.search(r"(\d+)", str(ep).strip().lower().lstrip("ep"))
        if not m:
            return None
        epn = int(m.group(1))
    except Exception:
        return None
    base = _base(name)
    base = _aliases().get(base, base)
    return (base, _season(name), epn)


def canon_from_key(key):
    name, sep, ep = str(key or "").rpartition("|")
    if not sep:
        return None
    return canon(name, ep)


def index(uploaded):
    """فهرس هوية الحلقة ← قائمة (المفتاح، السجل) من uploaded.json."""
    out = {}
    for key, rec in (uploaded or {}).items():
        if not isinstance(rec, dict) or rec.get("done") is False:
            continue
        ck = canon_from_key(key)
        if ck:
            out.setdefault(ck, []).append((key, rec))
    return out


def urls(uploaded):
    """كل روابط الحلقات المرفوعة (لمنع تكرار نفس الفيديو باسم آخر)."""
    out = set()
    for rec in (uploaded or {}).values():
        if isinstance(rec, dict) and rec.get("done") is not False:
            u = str(rec.get("url") or "").strip()
            if u:
                out.add(u)
    return out


def _superseded_urls():
    """روابط حلقات أُزيلت نهائيًا (تكرار مستبدل) — لا تُرفع مجددًا بأي اسم."""
    try:
        reg = json.loads((DATA / "series_categories.json").read_text(encoding="utf-8"))
        return {str(u).strip() for u in (reg.get("superseded_urls") or []) if u}
    except Exception:
        return set()


def is_done(uploaded, name, ep, url="", idx=None):
    """هل هذه الحلقة مرفوعة فعلاً بأي اسم/موسم أو بأي رابط؟"""
    if idx is None:
        idx = index(uploaded)
    ck = canon(name, ep)
    if ck and ck in idx:
        return True
    u = str(url or "").strip()
    return bool(u and (u in urls(uploaded) or u in _superseded_urls()))


def _audit(key, mids):
    try:
        DATA.mkdir(exist_ok=True)
        rows = []
        if AUDIT.exists():
            try:
                rows = json.loads(AUDIT.read_text(encoding="utf-8")) or []
            except Exception:
                rows = []
        rows.append({"at": time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime()),
                     "key": key, "message_ids": mids})
        AUDIT.write_text(json.dumps(rows[-500:], ensure_ascii=False, indent=1),
                         encoding="utf-8")
    except Exception:
        pass


def register(uploaded, key, rec):
    """تسجيل رفع مع الحفاظ على كل معرّفات الرسائل (لا كتابة فوقها)."""
    old = uploaded.get(key)
    mids = []
    if isinstance(old, dict):
        mids.extend([m for m in (old.get("all_message_ids") or []) if m])
        if old.get("message_id"):
            mids.append(old["message_id"])
    mid = (rec or {}).get("message_id")
    if mid and mid not in mids:
        mids.append(mid)

    new = dict(rec or {})
    if mids:
        new["all_message_ids"] = mids
        # أقدم رسالة ما زالت موجودة = المرجع الثابت للكتالوج/التطبيق
        new["message_id"] = mids[0]
    if isinstance(old, dict) and old.get("at") and not new.get("first_at"):
        new["first_at"] = old.get("first_at") or old["at"]
    if len(mids) > 1:
        new["duplicate_upload_count"] = len(mids) - 1
        _audit(key, mids)
    uploaded[key] = new
    return new
