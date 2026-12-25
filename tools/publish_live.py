#!/usr/bin/env python3
"""publish_live.py — ينشر الحلقات المرفوعة حديثًا في كتالوج التطبيق فورًا.

المشكلة: الكتالوج كان يُبنى من مسح القناة (scan_library) في نهاية الدورة،
فالحلقة تظهر في التطبيق بعد دورة كاملة أو أكثر.
هذا السكربت يقرأ data/uploaded.json (سجل الرفع الفعلي) ويضيف/يحدّث
الحلقات في docs/videos.json ثم ينشر عبر tools/publish_catalog.py
إلى cima-data (التطبيق) و docs/ (الموقع).

قواعد أمان:
 • لا يحذف أي عنصر، ولا يصغّر الكتالوج أبدًا.
 • يحدّث فقط (series, episode) المرفوعة فعلًا من تليجرام.
 • فاصل زمني أدنى بين النشرين (افتراضي 240ث) لتقليل حمّال GitHub.
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DOCS = os.path.join(HERE, "docs")
DATA = os.path.join(HERE, "data")
MARK = os.path.join(DATA, "live_publish.json")
MIN_GAP = int(os.environ.get("LIVE_PUBLISH_GAP", "240") or "240")


def _load(p, default):
    try:
        with open(p, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def _save(p, obj):
    tmp = p + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, p)


def _clean(s):
    s = re.sub(r"^\s*(فيلم|مسلسل)\s+", "", str(s or "")).strip()
    return re.sub(r"\s+", " ", s)


def _norm(s):
    s = _clean(s).replace("أ", "ا").replace("إ", "ا").replace("آ", "ا")
    s = s.replace("ة", "ه").replace("ى", "ي")
    s = re.sub(r"[\u064B-\u065F\u0640]", "", s)
    return re.sub(r"\s+", " ", re.sub(r"[^\w\s\u0600-\u06FF]", " ", s)).strip().lower()


def main():
    force = "--force" in sys.argv
    now = time.time()
    mark = _load(MARK, {})
    if not force and now - float(mark.get("ts") or 0) < MIN_GAP:
        return 0

    up = _load(os.path.join(DATA, "uploaded.json"), {})
    vpath = os.path.join(DOCS, "videos.json")
    videos = _load(vpath, [])
    if not isinstance(videos, list) or not up:
        print("live-publish: لا بيانات كافية", flush=True)
        return 0

    n0 = len(videos)
    idx = {}
    for v in videos:
        try:
            idx[( _norm(v.get("series")), int(v.get("episode") or 0))] = v
        except Exception:
            continue

    ch = (os.environ.get("CHANNEL_ID") or "shoofcima").strip()
    added = updated = 0
    for key, rec in up.items():
        if not isinstance(rec, dict) or not rec.get("done"):
            continue
        mid = rec.get("message_id")
        if not mid:
            continue
        name, _, ep = str(key).partition("|")
        m = re.search(r"(\d+)", ep) or re.search(r"(\d+)", str(rec.get("canonical") or ""))
        if not m:
            continue
        epn = int(m.group(1))
        sr = _clean(name)
        if not sr:
            continue
        cur = idx.get((_norm(sr), epn))
        if cur is not None:
            if str(cur.get("mid")) != str(mid) or not cur.get("file_id"):
                cur["mid"] = mid
                cur["message_id"] = mid
                cur["id"] = f"{cur.get('ch') or ch}:{mid}"
                if rec.get("file_id"):
                    cur["file_id"] = rec["file_id"]
                if rec.get("size"):
                    cur["size"] = rec["size"]
                updated += 1
            continue
        entry = {
            "id": f"{ch}:{mid}",
            "mid": mid,
            "message_id": mid,
            "title": f"{sr} — الحلقة {epn}",
            "series": sr,
            "episode": epn,
            "file_id": rec.get("file_id") or "",
            "size": rec.get("size") or 0,
            "ch": ch,
            "width": 0, "height": 0, "duration": 0,
            "date": time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime()),
        }
        videos.append(entry)
        idx[(_norm(sr), epn)] = entry
        added += 1

    if not (added or updated):
        _save(MARK, {"ts": now, "added": 0, "updated": 0})
        print("live-publish: لا جديد", flush=True)
        return 0
    if len(videos) < n0:                     # حاجز أمان: لا تصغير أبدًا
        print("live-publish: رفض (الكتالوج سيصغر)", flush=True)
        return 1

    _save(vpath, videos)
    print(f"live-publish: +{added} جديد | ~{updated} محدّث (إجمالي {len(videos)})",
          flush=True)
    envb = dict(os.environ)
    envb["PUBLISH_SKIP_FILM_CHECK"] = "1"
    r = subprocess.run([sys.executable, os.path.join(HERE, "tools", "publish_catalog.py")],
                       cwd=HERE, env=envb)
    ok = r.returncode == 0
    _save(MARK, {"ts": time.time(), "added": added, "updated": updated, "ok": ok})
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
