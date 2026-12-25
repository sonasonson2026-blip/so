#!/usr/bin/env python3
"""build_strict_from_tg.py — كتالوج صارم من نصوص تليجرام فقط.

كل رسالة تُنسب للعمل والرقم المكتوبين فوقها حرفيًا:
• لا استنتاج نسب، لا ضمّ رسائل بلا نص، لا إعادة ترقيم 1..N.
• الرسالة بلا نص واضح تُستبعد (أفضل من عرض حلقة عمل آخر).
• التكرار (نفس العمل/نفس الرقم) يُحسم بإبقاء الأحدث.
النتيجة: data/tg_series.json بنفس صيغة المشروع.
"""
from __future__ import annotations

import json
import os
import re
import sys
from collections import defaultdict

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(HERE, "data")
OUT = os.path.join(DATA, "tg_series.json")
CHAT = "-1003538733863"

MIN_SIZE = 1_000_000   # ★ أقل من ١MB = صورة/مصغّرة ليست حلقة
EP_RE = re.compile(r"(?:الحلقة|حلقه|حلقـة|episode)\s*[\(\[]?\s*(\d{1,4})", re.I)
SEP = re.compile(r"[\s—\-–·|_:,]+$")


def clean_title(t: str) -> str:
    t = re.sub(r"\s+", " ", t or "").strip()
    t = SEP.sub("", t).strip()
    t = re.sub(r"^[\s—\-–·|_:,]+", "", t).strip()
    t = re.sub(r"\s*\(\s*\)\s*", " ", t)
    return re.sub(r"\s+", " ", t).strip()


def parse(caption: str):
    """→ (اسم العمل، رقم الحلقة) أو (None, 0) إذا لم يكن النص واضحًا."""
    c = re.sub(r"\s+", " ", (caption or "").replace("\n", " ")).strip()
    if len(c) < 3:
        return None, 0
    m = EP_RE.search(c)
    if m:
        title = clean_title(c[:m.start()])
        if len(title) >= 2:
            return title, int(m.group(1))
        return None, 0
    m2 = re.search(r"(\d{1,4})\s*(?:الاخيره|الأخيرة|الاخيرة|والاخيرة|كامل|كامله)?\s*$", c)
    if m2 and len(c) <= 90:
        title = clean_title(c[:m2.start()])
        if len(title) >= 2:
            return title, int(m2.group(1))
    # فيلم/عمل مفرد بلا رقم: يُعرض كحلقة واحدة
    if len(c) <= 90 and ("فيلم" in c or len(c.split()) <= 12):
        t = clean_title(c)
        if len(t) >= 3 and not re.search(r"\d", t):
            return t, 1
    return None, 0


def main() -> int:
    items = json.load(open(os.path.join(DATA, "channel_index.json"),
                           encoding="utf-8")).get("items") or []
    try:
        excl = {int(x) for x in json.load(open(os.path.join(DATA, "exclude_mids.json"),
                                              encoding="utf-8"))}
    except Exception:
        excl = set()
    try:
        fixes = json.load(open(os.path.join(DATA, "fixes.json"), encoding="utf-8")) or {}
    except Exception:
        fixes = {}
    hide = {(h.get("ch"), int(h.get("mid"))) for h in (fixes.get("hide") or []) if h.get("mid")}
    alias = fixes.get("alias") or {}
    # تطبيع بسيط للمفاتيح للمطابقة المرنة
    def _norm_key(x):
        t = re.sub(r"\s+", " ", (x or "").strip())
        return t
    alias_norm = {_norm_key(k): v for k, v in alias.items()}

    best = {}          # (norm(title), ch, ep) -> record
    dropped = 0
    hidden = 0
    for it in items:
        if not it.get("mid") or not it.get("has_media", True):
            continue
        mid, ch = int(it["mid"]), (it.get("ch") or "")
        if int(it.get("size") or 0) < MIN_SIZE:
            dropped += 1
            continue
        if mid in excl or (ch, mid) in hide or ("shoofcima", mid) in hide or ("shoofFilm", mid) in hide:
            hidden += 1
            continue
        title, ep = parse(it.get("caption"))
        if not title:
            dropped += 1
            continue
        title = alias_norm.get(_norm_key(title), alias.get(title, title))
        title = clean_title(title)
        key = (title.strip(), ch, ep)
        rec = {"num": ep, "caption_num": ep, "mid": mid, "file_id": "",
               "size": int(it.get("size") or 0), "ch": {"ShoofCima": "shoofcima",
                                                        "ShoofFilm": "shoofFilm"}.get(ch, ch),
               "url": f"https://t.me/{CHAT}/{mid}", "_date": it.get("date") or ""}
        prev = best.get(key)
        if prev is None or (rec["_date"] or "") >= (prev["_date"] or ""):
            best[key] = rec

    # نفس العمل/الرقم في القناتين ⇒ نُبقي الأحدث فقط
    by_title = defaultdict(dict)
    for (title, ch, ep), rec in best.items():
        cur = by_title[title].get(ep)
        if cur is None or (rec["_date"] or "") >= (cur["_date"] or ""):
            by_title[title][ep] = rec

    series = []
    for title, eps in by_title.items():
        rows = [eps[n] for n in sorted(eps)]
        for r in rows:
            r.pop("_date", None)
        series.append({"name": title, "episodes": rows})
    series.sort(key=lambda w: (-(w["episodes"][-1]["mid"]), w["name"]))

    json.dump({"series": series}, open(OUT, "w", encoding="utf-8"), ensure_ascii=False)
    eps_total = sum(len(w["episodes"]) for w in series)
    print(f"✅ صارم: {len(series)} عملًا | {eps_total} حلقة | مستبعد بلا نص: {dropped} | "
          f"مخفي بقرار: {hidden}")
    gaps = [(w["name"], [n for n in range(1, max(e["num"] for e in w["episodes"]) + 1)
                         if n not in {e["num"] for e in w["episodes"]}])
            for w in series]
    gaps = [(n, g) for n, g in gaps if g]
    print(f"   أعمال بها فجوات ترقيم (حلقات ناقصة فعلًا): {len(gaps)}")
    for n, g in gaps[:5]:
        print("   -", n, "→", g[:8])
    return 0


if __name__ == "__main__":
    sys.exit(main())
