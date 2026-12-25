#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""sync_app_catalog.py — مزامنة حلقات uploaded.json مع كتالوج تطبيق (shoof-apk).

آمن always-append:
• يضيف فقط الحلقات المرفوعة فعليًا (message_id) وغير الموجودة في videos.json.
• يطابق اسم العمل مع سجل موجود (تطبيع)، وإلا يتخطى ويُبلّغ.
• التصنيفات مثبّتة بقوة من data/series_categories.json (لا تتغيّر أبدًا).
• عمل جديد لا يُضاف إلا بعد تسجيله مسبقًا في known_new_works بتصنيف صريح.
• لا يحذف أبدًا ولا يصغّر الكتالوج.
يتطلب البيئة: APP_REPO_PAT (توكن يملك push على مستودعات الكتالوج).
"""
from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(HERE, "data")
CATALOG_REPOS = ["sonasnsn20262026-alt/shoof-apk", "sonasnsn20262026-alt/cima-data"]
CH_DEFAULT = os.environ.get("CATALOG_CH", "shoofcima")
ALIAS_BACKFILL = os.environ.get("CATALOG_ALIAS_BACKFILL", "0") == "1"
TOKEN = os.environ.get("APP_REPO_PAT", "").strip()

def clean(s):
    s = re.sub(r"^\s*(فيلم|مسلسل)\s+", "", str(s or "")).strip()
    return re.sub(r"\s+", " ", s)


def norm(s):
    s = clean(s).replace("أ", "ا").replace("إ", "ا").replace("آ", "ا")
    s = s.replace("ة", "ه").replace("ى", "ي")
    s = re.sub(r"[\u064B-\u065F\u0640]", "", s)
    return re.sub(r"\s+", " ", re.sub(r"[^\w\s\u0600-\u06FF]", " ", s)).strip().lower()


REG_PATH = os.path.join(DATA, "series_categories.json")
with open(REG_PATH, encoding="utf-8") as _f:
    REG = json.load(_f)
LOCKED = REG.get("locked", {})
ALIASES = {norm(k): norm(v) for k, v in REG.get("aliases", {}).items()}
KNOWN_NEW = REG.get("known_new_works", {})
CATEGORIES = set(REG.get("categories", []))
BLOCKED_PATTERNS = [p.lower() for p in REG.get("blocked_patterns", [])]

API = "https://api.github.com"


def _hdr():
    return {
        "Authorization": "Bearer " + TOKEN,
        "Accept": "application/vnd.github+json",
        "User-Agent": "shoof-catalog-sync",
        "Content-Type": "application/json",
    }


def _req(method, url, data=None):
    req = urllib.request.Request(
        url, data=json.dumps(data).encode() if data is not None else None,
        headers=_hdr(), method=method)
    with urllib.request.urlopen(req, timeout=90) as r:
        return json.loads(r.read())


def get_file(repo, path):
    d = _req("GET", f"{API}/repos/{repo}/contents/{path}?ref=main")
    return json.loads(base64.b64decode(d["content"]).decode("utf-8")), d["sha"]


def put_file(repo, path, obj, sha, msg):
    text = json.dumps(obj, ensure_ascii=False, separators=(",", ":"))
    _req("PUT", f"{API}/repos/{repo}/contents/{path}", {
        "message": msg,
        "content": base64.b64encode(text.encode()).decode(),
        "sha": sha,
        "branch": "main",
    })


def main():
    if not TOKEN:
        print("sync-app-catalog: لا يوجد APP_REPO_PAT — تخطّي", flush=True)
        return 0
    up_path = os.path.join(DATA, "uploaded.json")
    if not os.path.exists(up_path):
        print("sync-app-catalog: لا uploaded.json", flush=True)
        return 0
    with open(up_path, encoding="utf-8") as f:
        up = json.load(f)

    added_total = 0
    for repo in CATALOG_REPOS:
        try:
            videos, vsha = get_file(repo, "videos.json")
            series, ssha = get_file(repo, "series.json")
        except urllib.error.HTTPError as e:
            if e.code == 404:
                continue  # repos قد لا يحتوي الملف (مثل cima-data أحيانًا)
            print(f"sync-app-catalog [{repo}] فشل القراءة {e.code}", flush=True)
            continue
        if not isinstance(videos, list):
            continue
        series_orig = json.dumps(series, ensure_ascii=False, sort_keys=True)
        videos_orig = json.dumps(videos, ensure_ascii=False, sort_keys=True)

        # ★ تثبيت التصنيفات/الأسماء/البوسترات من السجل المرجعي قبل أي إضافة
        snorm = {}
        rename_map = {}
        for s in series.get("series", []):
            nk = norm(s.get("name"))
            entry = LOCKED.get(nk)
            if entry:
                if s.get("name") != entry["name"]:
                    rename_map[nk] = entry["name"]
                    s["name"] = entry["name"]
                s["category"] = entry["category"]
                s["poster"] = entry["poster"]
                s["is_movie"] = entry["is_movie"]
            snorm[norm(s.get("name"))] = s
        if rename_map:
            for v in videos:
                nk = norm(v.get("series"))
                if nk in rename_map:
                    old = str(v.get("series", ""))
                    v["series"] = rename_map[nk]
                    title = str(v.get("title", ""))
                    if title.startswith(old):
                        v["title"] = rename_map[nk] + title[len(old):]

        mids = {int(v["mid"]) for v in videos if str(v.get("mid", "")).isdigit()}
        by_norm_count = {}
        for v in videos:
            k = norm(v.get("series"))
            by_norm_count[k] = by_norm_count.get(k, 0) + 1

        new_videos = []
        skipped_unmatched = []
        blocked_skipped = []
        unregistered = []
        for key, rec in up.items():
            if not isinstance(rec, dict) or not rec.get("done"):
                continue
            mid = rec.get("message_id")
            if not mid or int(mid) in mids:
                continue
            name, _, ep = str(key).partition("|")
            m = re.search(r"(\d+)", ep)
            if not m:
                continue
            epn = int(m.group(1))
            sr = clean(name)
            nn = norm(sr)
            if any(p in nn for p in BLOCKED_PATTERNS):
                blocked_skipped.append(key)
                continue
            alias_nn = ALIASES.get(nn)
            target = snorm.get(nn)
            if target is None and ALIAS_BACKFILL and alias_nn:
                target = snorm.get(alias_nn)
            if target is None:
                # ★ لا إضافة بلا تصنيف مسجّل مسبقًا في known_new_works
                reg_key = nn if nn in KNOWN_NEW else (
                    alias_nn if alias_nn in KNOWN_NEW else None)
                if reg_key:
                    spec = KNOWN_NEW[reg_key]
                    cat = spec.get("category")
                    if cat not in CATEGORIES:
                        unregistered.append(f"{name} (تصنيف غير معتمد: {cat})")
                        continue
                    canonical = spec.get("name") or sr
                    target = {
                        "name": canonical, "base_name": canonical, "season": 1,
                        "slug": re.sub(r"\s+", "-", canonical) + "-" +
                                hashlib.md5(canonical.encode()).hexdigest()[:8],
                        "poster": spec.get("poster", ""),
                        "episodes_count": 0, "eps": 0,
                        "genre": "", "category": cat,
                        "source": spec.get("source", "youtube"),
                        "source_category": "", "origin": "",
                        "is_movie": bool(spec.get("is_movie", False)),
                        "lang": "", "last_updated": "",
                        "label": "", "last_ep": 0, "last_date": "",
                    }
                    series.setdefault("series", []).append(target)
                    snorm[norm(canonical)] = target
                else:
                    unregistered.append(name)
                    skipped_unmatched.append(key)
                    continue
            new_videos.append({
                "id": f"{CH_DEFAULT}:{mid}",
                "mid": mid,
                "message_id": mid,
                "title": f"{(target.get('name') or sr)} — الحلقة {epn}",
                "series": target.get("name") or sr,
                "episode": epn,
                "file_id": rec.get("file_id") or "",
                "size": rec.get("size") or 0,
                "ch": CH_DEFAULT,
                "width": 0, "height": 0, "duration": 0,
                "date": rec.get("at") or time.strftime(
                    "%Y-%m-%dT%H:%M:%S+00:00", time.gmtime()),
            })
            mids.add(int(mid))

        # تحديث عدادات المسلسلات المتأثرة
        affected = {}
        for v in new_videos:
            k = norm(v.get("series"))
            affected[k] = affected.get(k, 0) + 1
        for k, cnt in affected.items():
            for s in series.get("series", []):
                if norm(s.get("name")) == k:
                    total = by_norm_count.get(k, 0) + cnt
                    s["episodes_count"] = max(int(s.get("episodes_count") or 0), total)
                    s["eps"] = s["episodes_count"]
                    last_ep = max([int(v.get("episode") or 0) for v in videos
                                   if norm(v.get("series")) == k] + [0])
                    for v in new_videos:
                        if norm(v.get("series")) == k:
                            last_ep = max(last_ep, int(v.get("episode") or 0))
                    s["last_ep"] = last_ep
                    dates = [v.get("date") or "" for v in new_videos
                             if norm(v.get("series")) == k]
                    s["last_date"] = max(dates) if dates else s.get("last_date", "")

        series_changed = json.dumps(series, ensure_ascii=False, sort_keys=True) != series_orig
        merged = videos + new_videos
        videos_changed = json.dumps(merged, ensure_ascii=False, sort_keys=True) != videos_orig
        if not series_changed and not videos_changed:
            print(f"sync-app-catalog [{repo}]: لا جديد", flush=True)
        else:
            if videos_changed:
                put_file(repo, "videos.json", merged, vsha,
                         f"كتالوج: إضافة {len(new_videos)} حلقة مرفوعة (sync)")
                added_total += len(new_videos)
            if series_changed:
                put_file(repo, "series.json", series, ssha,
                         "كتالوج: تثبيت التصنيفات وتحديث سجلات المسلسلات (sync)")
            print(f"sync-app-catalog [{repo}]: +{len(new_videos)} حلقة | "
                  f"تصنيفات مثبّتة: {'نعم' if series_changed else 'لا'} | "
                  f"بلا مطابقة: {len(skipped_unmatched)} | "
                  f"مترجم مستبعد: {len(blocked_skipped)}", flush=True)
        if unregistered:
            print("  أعمال جديدة بلا تصنيف مسجّل (سجّلها في "
                  "data/series_categories.json ← known_new_works):",
                  sorted(set(unregistered))[:8], flush=True)
        if skipped_unmatched:
            print("  أمثلة متخطاة:", skipped_unmatched[:5], flush=True)
    print(f"sync-app-catalog: إجمالي المضاف {added_total}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
