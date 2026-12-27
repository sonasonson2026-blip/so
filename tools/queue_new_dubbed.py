#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""تجهيز دفعة جديدة من الأعمال التركية المدبلجة المؤكّدة للطابور + السجل المرجعي.

• يتحقق من كل عمل عبر yam.search_series (dubbed=True) ومن صلاحية البوستر.
• يرفع البوستر إلى مستودعي الكتالوجين (posters/*.jpg) ويثبّت رابطه.
• يسجّل الأعمال في known_new_works (تصنيف: مسلسلات تركية مدبلجة) حتى
  يسمح sync_app_catalog.py بإضافتها عند أول حلقة مرفوعة.
• يكتب data/queue.json بحلقات متتالية تبدأ من الحلقة 1.
"""
from __future__ import annotations

import base64
import json
import os
import re
import sys
import time
import urllib.request

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, HERE)
DATA = os.path.join(HERE, "data")
REG_PATH = os.path.join(DATA, "series_categories.json")
QUEUE_PATH = os.path.join(DATA, "queue.json")
SCAN_PATH = os.path.join(DATA, "new_dubbed_scan.json")
CATALOG_REPOS = ["sonasnsn20262026-alt/shoof-apk", "sonasnsn20262026-alt/cima-data"]
CAT = "مسلسلات تركية مدبلجة"

# (اسم العمل على yam, اسم ملف البوستر, عدد الحلقات من البداية)
WAVE = [
    ("لعبة الحياة", "tr-luebat-alhayah-yam.jpg", 6),
    ("اسطنبول راسا على عقب", "tr-istanbul-rasa-ala-aqab-yam.jpg", 6),
    ("محكوم", "tr-mahkum-yam.jpg", 6),
    ("الصيف الأخير", "tr-alsayf-alakhir-yam.jpg", 6),
    ("امرأة الموسم الثالث", "tr-amraa-mawsam-3-yam.jpg", 6),
]
TOKEN = os.environ.get("APP_REPO_PAT", "").strip()


def norm(s):
    s = re.sub(r"^\s*(فيلم|مسلسل|مسلسلات)\s+", "", str(s or "")).strip()
    s = s.replace("أ", "ا").replace("إ", "ا").replace("آ", "ا")
    s = s.replace("ة", "ه").replace("ى", "ي")
    s = re.sub(r"[\u064B-\u065F\u0640]", "", s)
    return re.sub(r"\s+", " ", re.sub(r"[^\w\s\u0600-\u06FF]", " ", s)).strip().lower()


def canon_norm(s):
    """تطبيع موحّد يحول «الموسم الثاني» ← s2 (يتطابق مع names.norm في dlup)."""
    try:
        import names
        return names.norm(s)
    except Exception:
        return norm(s)


def gh(method, path, payload=None, raw=False):
    hdr = {"Authorization": "Bearer " + TOKEN, "Accept": "application/vnd.github+json",
           "User-Agent": "shoof-wave", "Content-Type": "application/json"}
    req = urllib.request.Request("https://api.github.com" + path,
                                 data=json.dumps(payload).encode() if payload is not None else None,
                                 headers=hdr, method=method)
    with urllib.request.urlopen(req, timeout=90) as r:
        d = json.loads(r.read())
    return d if raw else d


def push_poster(repo, fname, img):
    path = f"/repos/{repo}/contents/posters/{fname}"
    sha = None
    try:
        d = gh("GET", path + "?ref=main")
        sha = d.get("sha")
    except urllib.error.HTTPError as e:
        if e.code != 404:
            raise
    body = {"message": f"بوستر عمل تركي مدبلج جديد: {fname}",
            "content": base64.b64encode(img).decode(), "branch": "main"}
    if sha:
        body["sha"] = sha
    gh("PUT", path, body)
    return f"https://raw.githubusercontent.com/{repo}/main/posters/{fname}"


def main():
    if not TOKEN:
        print("queue-new-dubbed: يلزم APP_REPO_PAT", file=sys.stderr)
        return 1
    from sources import yam
    reg = json.load(open(REG_PATH, encoding="utf-8"))
    known = reg.setdefault("known_new_works", {})
    locked = reg.get("locked", {})
    aliases = {norm(k): norm(v) for k, v in reg.get("aliases", {}).items()}
    locked_c = {canon_norm(v.get("name", k)): v for k, v in locked.items()}
    aliases_c = {canon_norm(k): canon_norm(v) for k, v in reg.get("aliases", {}).items()}
    known_c = {canon_norm(k) for k in known}
    known_alias_c = set(aliases_c.values()) | known_c
    items = []
    now = time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime())
    for name, fname, count in WAVE:
        nk = norm(name)
        ck = canon_norm(name)
        ct = aliases_c.get(ck, "")
        # ★ منع إضافة أي عمل موجود بالفعل في الكتالوج أو مرتبط باسم مستعار
        #   (بالتطبيعين البسيط والموحّد، بما في ذلك «الموسم الثاني» ← s2)
        if (nk in locked or nk in aliases or aliases.get(nk) in locked or nk in known or
                ck in locked_c or ck in aliases_c or ck in known_c or
                ct in locked_c or ct in known_alias_c):
            print(f"  ⏭️  {name}: موجود مسبقًا في الكتالوج/السجل — تخطي", flush=True)
            continue
        s = yam.search_series(name, 0.72)
        if not s or not s.get("dubbed"):
            raise RuntimeError(f"{name}: لم يُؤكَّد أنه مدبلج")
        ep_map = {int(e["num"]): e["url"] for e in (s.get("episodes") or [])
                  if str(e.get("num", "")).isdigit()}
        run = []
        for n in range(1, len(ep_map) + 2):
            if n in ep_map:
                run.append(n)
            else:
                break
        if len(run) < count:
            raise RuntimeError(f"{name}: حلقات متتالية غير كافية ({len(run)})")
        poster_url = s.get("poster", "")
        with urllib.request.urlopen(
                urllib.request.Request(poster_url, headers={"User-Agent": "Mozilla/5.0"}),
                timeout=30) as r:
            img = r.read()
        if len(img) < 3000 or not (img[:3] in (b"\xff\xd8\xff", b"\x89PN")):
            raise RuntimeError(f"{name}: بوستر غير صالح")
        urls = []
        for repo in CATALOG_REPOS:
            urls.append(push_poster(repo, fname, img))
        poster = urls[0]
        canonical = s.get("name") or name
        known[norm(canonical)] = {
            "name": canonical, "category": CAT, "poster": poster,
            "is_movie": False, "source": "yam-dubbed",
        }
        for n in run[:count]:
            u = ep_map[n]
            items.append({
                "name": canonical, "num": n, "url": u, "urls": [u],
                "poster": poster, "category": CAT, "source": "yam-dubbed",
                "status": "pending", "added_at": now, "num_verified": True,
            })
        print(f"  ✓ {canonical}: {count} حلقة (1..{count}) | بوستر {fname}", flush=True)

    reg["updated_at"] = now
    with open(REG_PATH, "w", encoding="utf-8") as f:
        json.dump(reg, f, ensure_ascii=False, indent=2)
        f.write("\n")
    with open(QUEUE_PATH, "w", encoding="utf-8") as f:
        json.dump({"items": items, "updated_at": now}, f, ensure_ascii=False, indent=1)
        f.write("\n")
    print(f"سُجّل {len(WAVE)} أعمال جديدة + {len(items)} حلقة في الطابور", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
