#!/usr/bin/env python3
"""publish_strict.py — يكتب docs/videos.json + docs/series.json من الكتالوج الصارم.

لا دمج بالاسم، لا إعادة ترقيم، لا رسائل بلا نص: كل حلقة = رسالة واحدة بنصها.
البوسترات والتصنيفات تُورَّث من الكتالوج السابق عند تطابق الاسم.
"""
import hashlib
import json
import os
import re
import sys

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DOCS = os.path.join(HERE, "docs")
DATA = os.path.join(HERE, "data")


def norm(s: str) -> str:
    s = (s or "").replace("أ", "ا").replace("إ", "ا").replace("آ", "ا")
    s = s.replace("ة", "ه").replace("ى", "ي").replace("ئ", "ي").replace("ؤ", "و")
    s = re.sub(r"[\u064B-\u065F\u0640]", "", s)
    s = re.sub(r"[^\w\s]", " ", s)
    return re.sub(r"\s+", " ", s).strip().lower()


_DUB = r"(?:مدبلج|مدبلجه|مدبلجة|مترجم|مترجمه|مترجمة)"


def _base_of(name: str) -> str:
    """اسم العمل الأساسي: يحذف (مدبلج)/(مترجم) و«الموسم N»/«الجزء N» ليتجمّع الكارت واحدًا."""
    s = re.sub(r"\(?\s*" + _DUB + r"\s*\)?", " ", name or "")
    s = s.replace("—", " ")
    s = re.sub(r"\b(?:الموسم|موسم)\s*(?:\d+|[\u0621-\u064A]+)", " ", s)
    s = re.sub(r"\b(?:الجزء|جزء)\s*(?:\d+|[\u0621-\u064A]+)?\b", " ", s)
    s = re.sub(r"\s+", " ", s).strip(" -—·")
    return s or (name or "")


def _season_of(name: str, fallback: int = 0) -> int:
    m = re.search(r"(?:الموسم|موسم|الجزء|جزء)\s*(\d+)", name or "")
    if m:
        return int(m.group(1))
    ar = {"الاول": 1, "الأول": 1, "الثاني": 2, "الثانى": 2, "الثالث": 3, "الرابع": 4,
          "الخامس": 5, "السادس": 6, "السابع": 7, "الثامن": 8, "التاسع": 9}
    m2 = re.search(r"(?:الموسم|موسم|الجزء|جزء)\s*([\u0621-\u064A]+)", name or "")
    if m2 and m2.group(1) in ar:
        return ar[m2.group(1)]
    return fallback or 1


def slug(name: str) -> str:
    base = re.sub(r"\s+", "-", name.strip())
    return f"{base}-{hashlib.md5(name.encode()).hexdigest()[:8]}"


def _merge_same_season(works):
    """إدخال واحد لكل (اسم أساسي + رقم موسم): يمنع تكرار «الموسم 1» مرتين في نفس الكارت."""
    best = {}
    for w in works:
        k = ((w.get("base_name") or w["name"]), int(w.get("season") or 1))
        cur = best.get(k)
        if cur is None or int(w.get("episodes_count") or 0) > int(cur.get("episodes_count") or 0):
            if cur is not None:
                w = dict(w)
                w["episodes_count"] = max(int(w.get("episodes_count") or 0),
                                          int(cur.get("episodes_count") or 0))
            best[k] = w
    return list(best.values())


def main() -> int:
    tg = json.load(open(os.path.join(DATA, "tg_series.json"), encoding="utf-8"))["series"]
    try:
        old = json.load(open(os.path.join(DOCS, "series.json"), encoding="utf-8"))["series"]
    except Exception:
        old = []
    oldmap = {}
    for w in old:
        oldmap.setdefault(norm(w.get("name")), w)
        if w.get("base_name"):
            oldmap.setdefault(norm(w.get("base_name")), w)
    dates = {}
    for it in json.load(open(os.path.join(DATA, "channel_index.json"), encoding="utf-8"))["items"]:
        if it.get("mid"):
            dates[int(it["mid"])] = it.get("date") or ""

    try:
        cmap = json.load(open(os.path.join(DATA, "category_map.json"), encoding="utf-8"))
    except Exception:
        cmap = {}
    try:
        _crules = json.load(open(os.path.join(DATA, "catalog_rules.json"), encoding="utf-8"))
        _cat_force = _crules.get("category_force") or {}
    except Exception:
        _crules, _cat_force = {}, {}
    def _lookup_cat_map(key_name):
        # يحاول مطابقة الاسم بصيغ مختلفة (أصلي/مطبع/أساسي) لمنع سقوطه على افتراضي خاطئ
        for k in (key_name, _base_of(key_name)):
            if not k:
                continue
            v = cmap.get(k)
            if v:
                return v
            nk = norm(k)
            for kk, vv in cmap.items():
                if norm(kk) == nk or norm(_base_of(kk)) == nk:
                    return vv
        return {}
    def _forced_cat(key_name):
        for k in (key_name, _base_of(key_name)):
            if not k:
                continue
            v = _cat_force.get(k)
            if isinstance(v, str) and v:
                return v
            nk = norm(k)
            for kk, vv in _cat_force.items():
                if isinstance(vv, str) and vv and (norm(kk) == nk or norm(_base_of(kk)) == nk):
                    return vv
        return ""
    # ★ لقطة البوسترات الأصلية (نص) — المرجع الثابت لكل عمل
    try:
        base_p = json.load(open(os.path.join(DATA, "poster_baseline.json"), encoding="utf-8"))
    except Exception:
        base_p = {}
    # ★ بوسترات مثبتة (poster_overrides.json) لا يغيرها أي بناء
    try:
        pov = json.load(open(os.path.join(DATA, "poster_overrides.json"), encoding="utf-8"))
    except Exception:
        pov = {}

    # ★ طبقة التصحيحات المثبّتة: تُطبَّق دائمًا قبل النشر
    try:
        sys.path.insert(0, os.path.join(HERE, "tools"))
        import fixes_layer as _FL
        tg = _FL.apply(tg)
    except Exception as _e:
        print("⚠️ fixes_layer:", _e)

    works, videos = [], []
    for w in tg:
        name = w["name"]
        eps = sorted(w["episodes"], key=lambda e: e["num"])
        if not eps:
            continue
        _orig_name = name
        _ov = _lookup_cat_map(name) or {}
        if isinstance(_ov, str):
            _ov = {"category": _ov}
        if _ov.get("name"):
            name = _ov["name"]
        prev = oldmap.get(norm(name)) or oldmap.get(norm(_orig_name)) or oldmap.get(norm(_base_of(name))) or {}
        is_movie = bool(_ov.get("is_movie")) or (len(eps) == 1 and ("فيلم" in name or prev.get("is_movie")))
        forced = _forced_cat(_orig_name) or _forced_cat(name)
        cat = forced or _ov.get("category") or prev.get("category") or ""
        if not cat:
            if "فيلم" in name:
                cat = "أفلام أجنبية مدبلجة" if "مدبلج" in name and "عرب" not in name else "أفلام عربية"
            elif "مدبلج" in name:
                cat = "مسلسلات تركية مدبلجة"
            elif "مترجم" in name:
                cat = "مسلسلات تركية مترجمة"
            else:
                cat = "مسلسلات عربية"
        # ★ البوستر دائمًا نصّ (مسار) — لا dict، وإلا تتعطّل الصور في الموقع والتطبيق
        def _pstr(v):
            if isinstance(v, dict):
                return v.get("path") or v.get("src") or ""
            return v if isinstance(v, str) else ""
        # نختار الأفضل: بوستر حقيقي (pin/orig) قبل المولّد (gen/lock)
        def _score(v):
            v = _pstr(v)
            if not v:
                return 0
            b = v.split("/")[-1].lower()
            if b.startswith(("pin-", "orig-")) or "/orig-" in v or "/pin-" in v:
                return 3
            if b.startswith("lock-"):
                return 2
            if b.startswith("gen_"):
                return 1
            return 2
        cands = [base_p.get(name), base_p.get(w["name"]),
                 pov.get(name), pov.get(w["name"]), prev.get("poster")]
        poster = _pstr(max(cands, key=_score)) if any(_pstr(c) for c in cands) else ""
        # ★ لو بقي عمل بلا صورة وكان له اسم قديم في اللقطة، استعنه
        if not poster:
            for _k, _v in base_p.items():
                if _k.strip() == name.strip():
                    poster = _pstr(_v); break
        last = max((dates.get(int(e["mid"]), "") for e in eps), default="")
        works.append({
            "name": name,
            "base_name": _base_of(name) or name,
            "season": _season_of(name, prev.get("season") or 0),
            "slug": prev.get("slug") or slug(name),
            "poster": poster,
            "episodes_count": len(eps),
            "eps": len(eps),
            "genre": "",
            "category": cat,
            "source": "telegram",
            "source_category": "",
            "origin": prev.get("origin", ""),
            "is_movie": bool(is_movie),
            "lang": prev.get("lang", ""),
            "last_updated": "",
            "label": prev.get("label", ""),
            "last_ep": eps[-1]["num"],
            "last_date": last,
        })
        for e in eps:
            num = int(e["num"])
            videos.append({
                "id": int(e["mid"]),
                "mid": int(e["mid"]),
                "title": name if is_movie else f"{name} الحلقة {num}",
                "series": name,
                "episode": num,
                "file_id": "",
                "size": int(e.get("size") or 0),
                "ch": e.get("ch") or "",
                "width": 0,
                "height": 0,
                "duration": 0,
                "date": dates.get(int(e["mid"]), ""),
            })

    # قواعد الكتالوج (تثبيتات/إخفاء/تصنيفات/ترتيب)
    try:
        sys.path.insert(0, os.path.join(HERE, "tools"))
        import catalog_rules as R
        R.enforce_catalog(works, videos)
    except Exception as ex:
        print("⚠️ catalog_rules:", ex)

    works = _merge_same_season(works)
    json.dump(videos, open(os.path.join(DOCS, "videos.json"), "w", encoding="utf-8"),
              ensure_ascii=False)
    json.dump({"series": works}, open(os.path.join(DOCS, "series.json"), "w", encoding="utf-8"),
              ensure_ascii=False)
    print(f"📦 صارم: {len(works)} عملًا | {len(videos)} حلقة | "
          f"مخفي: {len({(v['mid']) for v in videos})} معرّف فريد")
    return 0


if __name__ == "__main__":
    sys.exit(main())
