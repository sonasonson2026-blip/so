#!/usr/bin/env python3
"""يملأ الحلقات الناقصة من مصادر بديلة (yam ثم 3sk) داخل data/queue.json.

- المصدر الأساسي (u3seq) يبقى الأول دائمًا.
- البديل يُضاف فقط للحلقة التي لا رابط لها أو فشل رابطها.
- ما لا يوجد له بديل يُسجَّل في data/missing_report.json بحالة needs_manual_source.
"""
import json, os, sys
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from tools.fallback_sources import find_episode

QUEUE = os.path.join(ROOT, "data", "queue.json")
REPORT = os.path.join(ROOT, "data", "missing_report.json")


def main():
    q = json.load(open(QUEUE, encoding="utf-8"))
    items = q.get("items") or []
    try:
        rep = json.load(open(REPORT, encoding="utf-8"))
    except Exception:
        rep = {}
    added, manual = [], []
    for it in items:
        name, num = it.get("name") or "", it.get("num")
        if not name or not isinstance(num, int):
            continue
        urls = it.get("urls") or ([it["url"]] if it.get("url") else [])
        if any("u.3seq" in u for u in urls):
            continue                      # المصدر الأساسي موجود → لا بديل
        hits = find_episode(name, num)
        best = next((h for h in hits if "u.3seq" not in h[1]), None)
        if best:
            it["urls"] = urls + [best[1]]
            it["url"] = urls[0] if urls else best[1]
            it.setdefault("alternate_sources", []).append({"src": best[0], "url": best[1], "title": best[2]})
            added.append((name, num, best[0]))
        else:
            manual.append({"name": name, "num": num, "status": "needs_manual_source",
                           "note": "لا نسخة على u3seq/yam — يُراجع على قصة عشق يدويًا"})
    json.dump(q, open(QUEUE, "w", encoding="utf-8"), ensure_ascii=False)
    if manual:
        rep.setdefault("needs_manual", [])
        have = {(x.get("name"), x.get("num")) for x in rep["needs_manual"]}
        rep["needs_manual"] += [m for m in manual if (m["name"], m["num"]) not in have]
        json.dump(rep, open(REPORT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print(f"أُضيف بديل: {len(added)} | يحتاج مراجعة يدوية: {len(manual)}")
    for a in added[:10]:
        print("  ", a)


if __name__ == "__main__":
    main()
