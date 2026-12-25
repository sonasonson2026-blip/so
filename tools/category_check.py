#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""فحص تصنيف أي عمل قبل إضافته إلى الكتالوج (منع تكرار أخطاء التصنيف).

الاستخدام:
  python3 tools/category_check.py "الوصال"           # تصنيف عمل معروف أو حكمه
  python3 tools/category_check.py --scan            # فحص الأعمال المعلّقة في الطابور
  python3 tools/category_check.py --add "اسم العمل" "التصنيف"  # تسجيل عمل جديد قبل رفعه
  python3 tools/category_check.py --list            # عرض التصنيفات المعتمدة
"""
from __future__ import annotations

import json
import os
import re
import sys

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(HERE, "data")
REG_PATH = os.path.join(DATA, "series_categories.json")


def norm(s):
    s = re.sub(r"^\s*(فيلم|مسلسل)\s+", "", str(s or "")).strip()
    s = s.replace("أ", "ا").replace("إ", "ا").replace("آ", "ا")
    s = s.replace("ة", "ه").replace("ى", "ي")
    s = re.sub(r"[\u064B-\u065F\u0640]", "", s)
    return re.sub(r"\s+", " ", re.sub(r"[^\w\s\u0600-\u06FF]", " ", s)).strip().lower()


def load():
    with open(REG_PATH, encoding="utf-8") as f:
        return json.load(f)


def save(reg):
    with open(REG_PATH, "w", encoding="utf-8") as f:
        json.dump(reg, f, ensure_ascii=False, indent=2)
        f.write("\n")


def verdict(reg, name):
    nn = norm(name)
    blocked = [p for p in reg.get("blocked_patterns", []) if p.lower() in nn]
    locked = reg.get("locked", {})
    aliases = {norm(k): norm(v) for k, v in reg.get("aliases", {}).items()}
    known = reg.get("known_new_works", {})
    if nn in locked:
        e = locked[nn]
        return f"مثبّت ← {e['name']} | {e['category']}"
    if nn in known:
        return f"مسجّل جديد ← {known[nn]['name']} | {known[nn]['category']}"
    if nn in aliases and aliases[nn] in locked:
        e = locked[aliases[nn]]
        return f"اسم بديل ← {e['name']} | {e['category']}"
    if blocked:
        return "ممنوع (مترجم) — يُستبعد إلا إذا سجّله المستخدم صراحةً"
    return "غير مسجّل — لا يُضاف قبل تحديد التصنيف وتسجيله في known_new_works"


def pending_works():
    names = []
    q = os.path.join(DATA, "queue.json")
    if os.path.exists(q):
        try:
            d = json.load(open(q, encoding="utf-8"))
            items = d.get("queue", d) if isinstance(d, dict) else d
            if isinstance(items, list):
                for it in items:
                    if isinstance(it, dict):
                        s = it.get("series") or it.get("name") or ""
                        if s:
                            names.append(str(s))
        except Exception:
            pass
    u = os.path.join(DATA, "uploaded.json")
    if os.path.exists(u):
        try:
            d = json.load(open(u, encoding="utf-8"))
            for k in d:
                names.append(str(k).partition("|")[0])
        except Exception:
            pass
    return sorted(set(names))


def main():
    reg = load()
    args = sys.argv[1:]
    if not args or args[0] == "--list":
        from collections import Counter
        for c in reg["categories"]:
            n = sum(1 for v in reg["locked"].values() if v["category"] == c)
            print(f"{c}: {n}")
        print("أعمال جديدة مسجّلة مسبقًا:", len(reg.get("known_new_works", {})))
        return 0
    if args[0] == "--add":
        if len(args) < 3:
            print("الاستخدام: --add 'اسم العمل' 'التصنيف'", file=sys.stderr)
            return 2
        name, cat = args[1].strip(), args[2].strip()
        if cat not in reg["categories"]:
            print("تصنيف غير معتمد. المعتمد:", ", ".join(reg["categories"]),
                  file=sys.stderr)
            return 2
        if any(p.lower() in norm(name) for p in reg["blocked_patterns"]):
            print("رفض: عمل مترجم — ممنوع إلا باستثناء صريح من المستخدم",
                  file=sys.stderr)
            return 2
        reg.setdefault("known_new_works", {})[norm(name)] = {"name": name, "category": cat}
        reg["updated_at"] = __import__("time").strftime("%Y-%m-%dT%H:%M:%SZ",
                                                        __import__("time").gmtime())
        save(reg)
        print(f"سُجّل: {name} ← {cat} (يُضاف تلقائيًا عند أول حلقة مرفوعة)")
        return 0
    if args[0] == "--scan":
        names = pending_works()
        print(f"فحص {len(names)} اسمًا معلّقًا/مرفوعًا:")
        problems = 0
        for n in names:
            v = verdict(reg, n)
            if "غير مسجّل" in v or "ممنوع" in v:
                problems += 1
                print(f"  ! {n} → {v}")
        print(f"إجمالي يحتاج قرارًا: {problems}")
        return 0
    for name in args:
        print(f"{name} → {verdict(reg, name)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
