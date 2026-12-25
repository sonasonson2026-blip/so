#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""sync_app_catalog.py — مزامنة حلقات uploaded.json مع كتالوج تطبيق (shoof-apk).

آمن always-append:
• يضيف فقط الحلقات المرفوعة فعليًا (message_id) وغير الموجودة في videos.json.
• يطابق اسم العمل مع سجل موجود (تطبيع +containment فريد)، وإلا يتخطى وي_report.
• أعمال جديدة مسموحة صراحةً عبر NEW_SERIES_ALLOWED (افتراضي: الوال).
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
NEW_SERIES_ALLOWED = [s.strip() for s in os.environ.get(
    "NEW_SERIES_ALLOWED", "الوصال").split(",") if s.strip()]
TOKEN = os.environ.get("APP_REPO_PAT", "").strip()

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


def clean(s):
    s = re.sub(r"^\s*(فيلم|مسلسل)\s+", "", str(s or "")).strip()
    return re.sub(r"\s+", " ", s)


def norm(s):
    s = clean(s).replace("أ", "ا").replace("إ", "ا").replace("آ", "ا")
    s = s.replace("ة", "ه").replace("ى", "ي")
    s = re.sub(r"[\u064B-\u065F\u0640]", "", s)
    return re.sub(r"\s+", " ", re.sub(r"[^\w\s\u0600-\u06FF]", " ", s)).strip().lower()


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
        mids = {int(v["mid"]) for v in videos if str(v.get("mid", "")).isdigit()}
        snorm = {}
        for s in series.get("series", []):
            snorm[norm(s.get("name"))] = s
        by_norm_count = {}
        for v in videos:
            k = norm(v.get("series"))
            by_norm_count[k] = by_norm_count.get(k, 0) + 1

        new_videos = []
        skipped_unmatched = []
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
            target = snorm.get(nn)
            if target is None and nn in {norm(x) for x in NEW_SERIES_ALLOWED}:
                # عمل جديد مصرّح به: ننشئ سجل مسلسله
                target = {
                    "name": sr, "base_name": sr, "season": 1,
                    "slug": re.sub(r"\s+", "-", sr) + "-" +
                            hashlib.md5(sr.encode()).hexdigest()[:8],
                    "poster": "", "episodes_count": 0, "eps": 0,
                    "genre": "", "category": "مسلسلات تركية مدبلجة",
                    "source": "youtube", "source_category": "", "origin": "",
                    "is_movie": False, "lang": "", "last_updated": "",
                    "label": "", "last_ep": 0, "last_date": "",
                }
                series.setdefault("series", []).append(target)
                snorm[nn] = target
            if target is None:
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

        if not new_videos and not any(
                norm(s.get("name")) in affected for s in series.get("series", [])):
            print(f"sync-app-catalog [{repo}]: لا جديد", flush=True)
            continue
        merged = videos + new_videos
        if len(merged) < len(videos):
            print(f"sync-app-catalog [{repo}]: رفض (تصغير!) — تخطّي", flush=True)
            continue
        put_file(repo, "videos.json", merged, vsha,
                 f"كتالوج: إضافة {len(new_videos)} حلقة مرفوعة (sync)")
        added_total += len(new_videos)
        put_file(repo, "series.json", series, ssha,
                 "كتالوج: تحديث سجلات المسلسلات (sync)")
        print(f"sync-app-catalog [{repo}]: +{len(new_videos)} حلقة | "
              f"متخطّى (بلا مطابقة): {len(skipped_unmatched)}", flush=True)
        if skipped_unmatched:
            print("  أمثلة متخطاة:", skipped_unmatched[:5], flush=True)
    print(f"sync-app-catalog: إجمالي المضاف {added_total}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
