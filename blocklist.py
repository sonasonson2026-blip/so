#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""blocklist.py — قائمة منع: روابط/حلقات لا يجوز رفعها أبدًا.

تُستخدم عندما تكون صفحة المصدر نفسها خاطئة (مثال: موقع يضيف «الحلقة 76»
لمسلسل موسمه الأول 75 حلقة، والفيديو في الحقيقة الحلقة 75 مكرّرة).
المنع بالمفتاح `name|epN` أو برابط المصدر؛ أي منهما يكفي.

الملف: data/blocklist.json
{
  "keys":  [{"key": "اسم العمل|ep76", "reason": "..."}],
  "urls":  [{"url": "https://…", "reason": "..."}],
  "mids":  [{"mid": 4194, "key": "اسم العمل|ep76", "reason": "..."}]
}
"""
import json
from pathlib import Path

BLOCK = Path("data/blocklist.json")
_cache = {"mtime": None, "data": None}


def load():
    """{"keys": set, "urls": set, "mids": set} مع تفاصيل للسجل."""
    try:
        mtime = BLOCK.stat().st_mtime
    except OSError:
        return {"keys": set(), "urls": set(), "mids": set(), "raw": {}}
    if _cache["mtime"] == mtime and _cache["data"] is not None:
        return _cache["data"]
    try:
        raw = json.loads(BLOCK.read_text(encoding="utf-8")) or {}
    except Exception:
        raw = {}
    data = {"keys": set(), "urls": set(), "mids": set(), "raw": raw}
    for item in raw.get("keys", []) or []:
        k = (item.get("key") if isinstance(item, dict) else item) or ""
        if k:
            data["keys"].add(k.strip())
    for item in raw.get("urls", []) or []:
        u = (item.get("url") if isinstance(item, dict) else item) or ""
        if u:
            data["urls"].add(u.strip())
    for item in raw.get("mids", []) or []:
        if not isinstance(item, dict):
            continue
        try:
            data["mids"].add(int(item.get("mid")))
        except Exception:
            pass
    _cache["mtime"], _cache["data"] = mtime, data
    return data


def work_cap(name):
    """أقصى رقم حلقة مسموح لعمل معيّن (المصدر يضيف حلقات وهمية بعده)."""
    raw = load()["raw"]
    best = None
    for item in raw.get("works", []) or []:
        if not isinstance(item, dict):
            continue
        if item.get("work") != name:
            continue
        try:
            cap = int(item.get("max_num"))
        except Exception:
            continue
        best = cap if best is None else min(best, cap)
    return best


def is_blocked(url="", key="", mid=0, name="", num=None):
    d = load()
    if name and num is not None:
        cap = work_cap(name)
        try:
            if cap is not None and int(num) > cap:
                return True
        except Exception:
            pass
    if key and key.strip() in d["keys"]:
        return True
    if url and url.strip() in d["urls"]:
        return True
    try:
        if mid and int(mid) in d["mids"]:
            return True
    except Exception:
        pass
    return False


def reason_for(url="", key="", name="", num=None):
    raw = load()["raw"]
    if name and num is not None:
        cap = work_cap(name)
        try:
            if cap is not None and int(num) > cap:
                return f"العمل محدود بالحلقة {cap}: المصدر يضيف حلقات مكرّرة بعدها"
        except Exception:
            pass
    for item in raw.get("keys", []) or []:
        if isinstance(item, dict) and item.get("key") == key:
            return item.get("reason", "")
    for item in raw.get("urls", []) or []:
        if isinstance(item, dict) and item.get("url") == url:
            return item.get("reason", "")
    return ""


def add(url="", key="", mid=0, reason=""):
    """يضيف مدخل منع (يُنشئ الملف إن لزم)."""
    try:
        raw = json.loads(BLOCK.read_text(encoding="utf-8")) or {}
    except Exception:
        raw = {}
    raw.setdefault("keys", [])
    raw.setdefault("urls", [])
    raw.setdefault("mids", [])
    if key and key not in [i.get("key") if isinstance(i, dict) else i
                           for i in raw["keys"]]:
        raw["keys"].append({"key": key, "reason": reason})
    if url and url not in [i.get("url") if isinstance(i, dict) else i
                           for i in raw["urls"]]:
        raw["urls"].append({"url": url, "reason": reason})
    if mid and int(mid) not in [int(i.get("mid")) for i in raw["mids"]
                                if isinstance(i, dict) and i.get("mid")]:
        raw["mids"].append({"mid": int(mid), "key": key, "reason": reason})
    BLOCK.parent.mkdir(parents=True, exist_ok=True)
    BLOCK.write_text(json.dumps(raw, ensure_ascii=False, indent=1),
                     encoding="utf-8")
    _cache["mtime"] = None
    return True
