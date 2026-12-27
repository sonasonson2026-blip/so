#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""فحص الأعمال التركية المدبلجة الجديدة من جميع المصادر (بلا إضافة تلقائية).

المصادر: yam، larooza، cima4u، egybest، u3seq، shahid4u، يوتيوب(tabii عربي).
يُميّز بين «مدبلج مؤكّد» (تصنيف/رابط مدبلج صريح) و«محتمل» و«موقوف» حتى لا
يُضاف أي عمل مترجم بالخطأ. الناتج: data/new_dubbed_scan.json
"""
from __future__ import annotations

import concurrent.futures
import json
import os
import re
import sys
import time
import urllib.parse

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, HERE)
DATA = os.path.join(HERE, "data")
REG = json.load(open(os.path.join(DATA, "series_categories.json"), encoding="utf-8"))
LOCKED = REG["locked"]


def norm(s):
    s = re.sub(r"^\s*(فيلم|مسلسل|مسلسلات)\s+", "", str(s or "")).strip()
    s = s.replace("أ", "ا").replace("إ", "ا").replace("آ", "ا")
    s = s.replace("ة", "ه").replace("ى", "ي")
    s = re.sub(r"[\u064B-\u065F\u0640]", "", s)
    return re.sub(r"\s+", " ", re.sub(r"[^\w\s\u0600-\u06FF]", " ", s)).strip().lower()


ALIASES = {norm(k): norm(v) for k, v in REG["aliases"].items()}

# ★ تطبيع موحّد (names.norm) يحوّل الترتيب العربي «الموسم الثاني» → s2
#   ويمنع اعتبار اسم بديل لعمل موجود «عملًا جديدًا» (سبب تكرار حب للايجار).
try:
    import names as _names
except Exception:  # pragma: no cover
    _names = None


def canon_norm(s):
    return (_names.norm(s) if _names is not None else norm(s))


LOCKED_CANON = {canon_norm(v["name"]): v for v in LOCKED.values()}
ALIASES_CANON = {canon_norm(k): canon_norm(v) for k, v in REG["aliases"].items()}
KNOWN_CANON = {canon_norm(k) for k in REG.get("known_new_works", {})}
KNOWN_ALIAS_CANON = set(ALIASES_CANON.values()) | KNOWN_CANON

BLOCK = ("مترجم", "مترجمه", "ترجمة", "ترجمه", "motrgma", "subtitled")
DUB = ("مدبلج", "مدبلجه", "مدبلجة", "modblaj", "modblag", "modblga", "dubbed")


def clean(s):
    s = re.sub(r"<[^>]+>", " ", str(s or "")).replace("&amp;", "&")
    s = re.sub(r"^\s*(?:مشاهدة|تحميل|شاهد)\s+", "", s.strip())
    s = re.sub(r"\s*(?:الحلقة|حلقة|الحلقه|Episode|Ep)\s*\d+.*$", "", s, flags=re.I)
    s = re.sub(r"\s*(?:مدبلجة|مدبلج|مترجمة|مترجم|كاملة|كامل|HD|SHD|4K|اون لاين|حصريا|شاهد فور يو|سيما فور يو)\b.*$",
               "", s, flags=re.I)
    return re.sub(r"\s+", " ", s).strip(" -|:،،")


def confirmed(title, cat="", url=""):
    low = " ".join([str(title or ""), str(cat or ""), urllib.parse.unquote(str(url or ""))]).lower()
    if any(b in low for b in BLOCK):
        return False
    return any(d in low for d in DUB) or "-مد/" in low or low.endswith("-مد")


def is_turkish(title, cat="", url=""):
    low = " ".join([str(title or ""), str(cat or ""), urllib.parse.unquote(str(url or ""))]).lower()
    return ("turk" in low or "ترك" in low or "تركي" in low or "اسطنبول" in low)


def rec(source, raw, cat, poster, episodes, conf=False):
    return {"source": source, "raw": raw, "cat": cat, "poster": poster or "",
            "episodes": {int(k): v for k, v in (episodes or {}).items() if str(k).isdigit()},
            "confirmed": conf}


# ────────────────────────── collectors ──────────────────────────
def collect_yam(fast=False):
    from sources import yam
    cats = ["moslslat-turkiaa-modblga", "moslslat-modblga",
            "goda-akbar-modblge", "mn-elnazra-elthania-modblge"]
    maxp = 6 if fast else 18
    works = {}
    for cat in cats:
        for page in range(1, maxp + 1):
            try:
                r = yam._get(f"https://yam.ahwaktv.net/category.php?cat={cat}&page={page}&order=DESC", 20)
                if not r or r.status_code != 200:
                    break
                parsed = yam._parse_category_page(r.text, cat)
                if not parsed:
                    break
                eps = sum(len(v.get("episodes") or {}) for v in parsed.values())
                for name, s in parsed.items():
                    w = works.setdefault(name, {"cat": cat, "episodes": {}, "poster": "", "conf": False})
                    w["episodes"].update(s.get("episodes") or {})
                    if not w["poster"]:
                        w["poster"] = s.get("poster") or ""
                    if cat == "moslslat-turkiaa-modblga" or "مدبلج" in name.lower():
                        w["conf"] = True
                if eps < 20:
                    break
            except Exception:
                break
    return [rec("yam", k, v["cat"], v["poster"], v["episodes"], v["conf"])
            for k, v in works.items()]


def collect_larooza(fast=False):
    os.environ["LAROOZA_CATEGORIES"] = "turkish-3isk-seriess48"
    os.environ["LAROOZA_MAX_PAGES"] = "6" if fast else "18"
    os.environ["LAROOZA_WORKERS"] = "6"
    os.environ["LAROOZA_IMG_LIMIT"] = "0"
    from sources import larooza
    works = larooza._build_series(larooza._fetch_all_cards())
    return [rec("larooza", w.get("name", ""), "turkish-series", w.get("poster", ""),
                {e["num"]: e.get("url", "") for e in (w.get("episodes") or [])
                 if str(e.get("num", "")).isdigit()},
                "مدبلج" in str(w.get("name", "")))
            for w in works]


def collect_cima4u(fast=False):
    os.environ["CIMA4U_MAX_PAGES"] = "4" if fast else "10"
    os.environ["CIMA4U_WORKERS"] = "4"
    os.environ["CIMA4U_FETCH_LIMIT"] = "0"
    os.environ["CIMA4U_FALLBACK_BASES"] = "https://cima4u.fans,https://cima4u.media"
    from sources import cima4u
    items = []
    for path in ("/category/مسلسلات-تركية/", "/series/"):
        try:
            got = cima4u._scan_list(path) or []
            for it in got:
                it["_cat"] = "turkish-series" if "تركية" in path else ""
            items.extend(got)
        except Exception:
            pass
    works = {}
    for it in items:
        if it.get("kind") != "ep" or not it.get("ep"):
            continue
        url = it.get("url", "")
        raw = it.get("name", "")
        u = urllib.parse.unquote(url).lower()
        if "مترجم" in raw or "مترجم" in u or "motrgma" in u:
            continue
        if not confirmed(raw, "", url):
            continue
        if not is_turkish(raw, it.get("_cat", ""), url):
            continue
        w = works.setdefault(raw, {"episodes": {}, "poster": ""})
        w["episodes"][int(it["ep"])] = url
        if not w["poster"]:
            w["poster"] = it.get("poster", "")
    return [rec("cima4u", k, "turkish-dubbed", v["poster"], v["episodes"], True)
            for k, v in works.items()]


def collect_egybest(fast=False):
    os.environ["EGYBEST_FETCH_LIMIT"] = "500"
    from sources import egybest
    works = egybest.fetch() or []
    out = []
    for w in works:
        name = w.get("name", "")
        cat = str(w.get("category", "") or "")
        eps = {int(e["num"]): e.get("url", "") for e in (w.get("episodes") or [])
               if str(e.get("num", "")).isdigit()}
        if not eps:
            continue
        out.append(rec("egybest", name, cat, w.get("poster", ""), eps,
                       "مدبلج" in name or "مدبلج" in cat))
    return out


def collect_u3seq(fast=False):
    from sources import u3seq
    works = {}
    for page in range(1, 3 if fast else 6):
        try:
            posts = u3seq._api_get("/wp-json/wp/v2/posts",
                                   {"search": "مدبلج", "per_page": 100, "page": page}) or []
        except Exception as e:
            raise RuntimeError(f"u3seq: {str(e)[:120]}")
        if not posts:
            break
        for p in posts:
            title = re.sub(r"<[^>]+>", "", (p.get("title") or {}).get("rendered", ""))
            if "مدبلج" not in title or "مترجم" in title:
                continue
            m = re.search(r"(?:الحلقة|حلقة)\s*(\d+)", title)
            if not m:
                continue
            name = clean(title)
            w = works.setdefault(name, {"episodes": {}})
            w["episodes"][int(m.group(1))] = p.get("link") or ""
    return [rec("u3seq", k, "u3seq-dubbed", "", v["episodes"], True)
            for k, v in works.items()]


def collect_simple(name):
    mod = __import__("sources." + name, fromlist=[name])
    works = mod.fetch() or []
    return [rec(name, w.get("name", ""), str(w.get("category", "") or name),
                w.get("poster", ""),
                {int(e["num"]): e.get("url", "") for e in (w.get("episodes") or [])
                 if str(e.get("num", "")).isdigit()},
                "مدبلج" in str(w.get("name", "")) + str(w.get("category", "")))
            for w in works]


def collect_youtube(fast=False):
    import subprocess
    try:
        p = subprocess.run(
            ["python3", "-m", "yt_dlp", "--flat-playlist", "--dump-single-json",
             "--playlist-end", "60", "--socket-timeout", "20",
             "https://www.youtube.com/playlist?list=PLZhY-MJA-pw8Vs0m6c7stWMiYjQOEqpX6"],
            capture_output=True, text=True, timeout=90)
        if p.returncode != 0:
            raise RuntimeError((p.stderr or "").strip().splitlines()[-1][:120])
        d = json.loads(p.stdout)
        eps = {i + 1: e.get("url") or e.get("id") for i, e in enumerate(d.get("entries") or [])}
        return [rec("youtube-tabii", "الوصال", "arabic-dubbed", "", eps, True)]
    except Exception as e:
        raise RuntimeError(f"youtube: {str(e)[:120]}")


def main():
    fast = "--fast" in sys.argv
    collectors = [
        ("yam", collect_yam), ("larooza", collect_larooza), ("cima4u", collect_cima4u),
        ("egybest", collect_egybest), ("u3seq", collect_u3seq),
        ("shahid4u", lambda f: collect_simple("shahid4u")),
        ("youtube", collect_youtube),
    ]
    status, raw = {}, []
    with concurrent.futures.ThreadPoolExecutor(max_workers=7) as ex:
        futs = {ex.submit(fn, fast): name for name, fn in collectors}
        for f in concurrent.futures.as_completed(futs):
            name = futs[f]
            try:
                res = f.result() or []
                status[name] = {"ok": True, "works": len(res)}
                raw.extend(res)
                print(f"  ✅ {name}: {len(res)} عمل", flush=True)
            except Exception as e:
                status[name] = {"ok": False, "error": str(e)[:160]}
                print(f"  ⚠️ {name}: {str(e)[:120]}", flush=True)

    merged = {}
    for r in raw:
        cn = clean(r["raw"])
        nn = norm(cn)
        if not nn or len(nn) < 2:
            continue
        if any(b in nn for b in BLOCK):
            continue
        if not is_turkish(r["raw"], r["cat"], next(iter(r["episodes"].values()), "")):
            continue
        w = merged.setdefault(nn, {"name": cn, "norm": nn, "sources": {},
                                   "confirmed_sources": set(), "episodes": {},
                                   "posters": [], "cats": set()})
        w["sources"][r["source"]] = max(len(r["episodes"]), w["sources"].get(r["source"], 0))
        if r["confirmed"]:
            w["confirmed_sources"].add(r["source"])
            w["episodes"].update(r["episodes"])
        else:
            for k, v in r["episodes"].items():
                w["episodes"].setdefault(k, v)
        if r.get("poster"):
            w["posters"].append(r["poster"])
        w["cats"].add(r["cat"])

    alias_keys = {norm(v): k for k, v in REG["aliases"].items()}
    existing, confirmed_new, likely, hold = [], [], [], []
    for nn, w in merged.items():
        cnn = canon_norm(w["name"])
        cnn_target = ALIASES_CANON.get(cnn, "")
        canon = (LOCKED.get(nn) or LOCKED.get(alias_keys.get(nn, "")) or
                 LOCKED.get(ALIASES.get(nn, "")) or
                 LOCKED_CANON.get(cnn) or LOCKED_CANON.get(cnn_target))
        # ★ حتى لو لم يكن الاسم في locked: أي اسم يطابق أسماء مستعارة/أعمال
        #   مسجّلة مسبقًا بالتطبيع الموحّد يُعدّ موجودًا ولا يُقترح كعمل جديد.
        if canon is None and (cnn in KNOWN_ALIAS_CANON or
                              cnn_target in KNOWN_ALIAS_CANON or
                              nn in ALIASES or nn in alias_keys.values()):
            canon = (LOCKED_CANON.get(cnn_target) or LOCKED_CANON.get(cnn) or
                     {"name": w["name"], "category": "مسلسلات تركية مدبلجة"})
        if canon:
            existing.append({"name": w["name"], "canonical": canon["name"],
                             "category": canon["category"],
                             "episodes_found": len(w["episodes"]), "sources": w["sources"]})
            continue
        item = {
            "name": w["name"], "norm": nn,
            "proposed_category": "مسلسلات تركية مدبلجة",
            "episodes_count": len(w["episodes"]),
            "episode_numbers": sorted(w["episodes"])[:200],
            "sources": w["sources"],
            "confirmed_sources": sorted(w["confirmed_sources"]),
            "poster": w["posters"][0] if w["posters"] else "",
            "sample_urls": [w["episodes"][k] for k in sorted(w["episodes"])[:3]],
            "urls": {str(k): v for k, v in sorted(w["episodes"].items())},
        }
        if w["confirmed_sources"]:
            confirmed_new.append(item)
        elif len(w["sources"]) >= 2:
            likely.append(item)
        else:
            hold.append(item)
    for lst in (confirmed_new, likely, hold):
        lst.sort(key=lambda x: -x["episodes_count"])
    out = {
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "status": status,
        "total_turkish_works": len(merged),
        "already_in_catalog": len(existing),
        "new_confirmed_dubbed": len(confirmed_new),
        "new_likely_dubbed": len(likely),
        "new_unverified_hold": len(hold),
        "existing": existing,
        "confirmed": confirmed_new,
        "likely": likely,
        "hold": hold,
    }
    path = os.path.join(DATA, "new_dubbed_scan.json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    print(f"\n=== تركية مرصودة {len(merged)} | موجودة {len(existing)} | "
          f"جديدة مدبلجة مؤكّدة {len(confirmed_new)} | محتملة {len(likely)} | موقوفة {len(hold)} ===")
    for w in confirmed_new[:50]:
        print(f"  ✓ {w['name'][:42]:44s} | {w['episodes_count']:4d} حلقة | {','.join(w['sources'])}")
    print("حُفظ:", path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
