#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""تطبيق سجل التصنيفات المرجعي على كتالوج شوف (shoof-apk + cima-data).

• يثبّت اسم/تصنيف/بوستر/علم الفيلم لكل عمل مسجّل في data/series_categories.json.
• يطبّق إعادة التسمية على videos.json (حقل series وعنوان الحلقة) حتى لا ينقطع البوستر.
• يحذف فقط السجلات المكرّرة المصرّح بها في drop_series (ابواب القدر 2 = نفس الحلقة 10).
• يتحقق من أن كل بوستر يُعدّل يعيد HTTP 200 صورة قبل الدفع.
يتطلب APP_REPO_PAT أو يعمل محليًا بـ GH_TOKEN/توكيل الأسرار.
"""
from __future__ import annotations

import base64
import concurrent.futures
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(HERE, "data")
REG_PATH = os.path.join(DATA, "series_categories.json")
REPOS = ["sonasnsn20262026-alt/shoof-apk", "sonasnsn20262026-alt/cima-data"]
API = "https://api.github.com"
TOKEN = os.environ.get("APP_REPO_PAT", "").strip()


def _hdr():
    return {
        "Authorization": "Bearer " + TOKEN,
        "Accept": "application/vnd.github+json",
        "User-Agent": "shoof-catalog-rules",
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
    return _req("PUT", f"{API}/repos/{repo}/contents/{path}", {
        "message": msg,
        "content": base64.b64encode(text.encode()).decode(),
        "sha": sha,
        "branch": "main",
    })


def norm(s):
    s = re.sub(r"^\s*(فيلم|مسلسل)\s+", "", str(s or "")).strip()
    s = s.replace("أ", "ا").replace("إ", "ا").replace("آ", "ا")
    s = s.replace("ة", "ه").replace("ى", "ي")
    s = re.sub(r"[\u064B-\u065F\u0640]", "", s)
    return re.sub(r"\s+", " ", re.sub(r"[^\w\s\u0600-\u06FF]", " ", s)).strip().lower()


def check_poster(url):
    if not url:
        return False
    try:
        with urllib.request.urlopen(
                urllib.request.Request(url, method="HEAD",
                                       headers={"User-Agent": "Mozilla/5.0"}),
                timeout=25) as r:
            ct = r.headers.get("Content-Type", "")
            cl = r.headers.get("Content-Length", "")
            return r.status == 200 and "image" in ct and (not cl or int(cl) > 3000)
    except Exception:
        return False


def apply_to_repo(repo, reg):
    locked = reg["locked"]
    renames = {norm(k): v for k, v in reg.get("renames", {}).items()}
    aliases = reg.get("aliases", {})
    drop = {norm(x) for x in reg.get("drop_series", [])}
    alias_norm = {norm(k): norm(v) for k, v in aliases.items()}

    series, ssha = get_file(repo, "series.json")
    videos, vsha = get_file(repo, "videos.json")
    arr = series.get("series", [])

    # 1) توحيد الأسماء في سجلات المسلسلات
    kept = []
    for s in arr:
        nk = norm(s.get("name"))
        if nk in drop:
            continue
        new_name = renames.get(nk) or (locked[nk]["name"] if nk in locked else s.get("name"))
        s["name"] = new_name
        if s.get("base_name"):
            bn = norm(s["base_name"])
            if bn in renames:
                s["base_name"] = renames[bn]
            elif bn in locked and locked[bn]["name"] == new_name:
                s["base_name"] = new_name
        kept.append(s)
    series["series"] = kept

    # 2) تثبيت التصنيف/البوستر/علم الفيلم من السجل المرجعي
    posters_to_check = set()
    locked_changes = 0
    for s in series["series"]:
        nk = norm(s.get("name"))
        entry = locked.get(nk)
        if not entry:
            continue
        for field, val in (("category", entry["category"]),
                           ("poster", entry["poster"]),
                           ("is_movie", entry["is_movie"])):
            if s.get(field) != val:
                s[field] = val
                locked_changes += 1
                if field == "poster":
                    posters_to_check.add(val)
    # فحص كل بوستر مُعدَّل قبل الدفع
    bad = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
        for url, ok in zip(posters_to_check, ex.map(check_poster, posters_to_check)):
            if not ok:
                bad.append(url)
    if bad:
        raise RuntimeError("بوسترات غير صالحة: " + ", ".join(bad))

    # 3) توحيد أسماء الأعمال في videos.json + حذف المكرّر المصرّح به فقط
    name_map = {}
    for old_n, new_name in renames.items():
        name_map[old_n] = norm(new_name)
    # أسماء قديمة واردة في videos.json وتطابق locked بعد التطبيع
    for s in kept:
        name_map[norm(s["name"])] = norm(s["name"])

    out_videos = []
    dropped = 0
    for v in videos:
        nk = norm(v.get("series"))
        if nk in drop or alias_norm.get(nk) in drop:
            dropped += 1
            continue
        target = renames.get(nk) or renames.get(alias_norm.get(nk, ""))
        if target:
            old = str(v.get("series", ""))
            v["series"] = target
            title = str(v.get("title", ""))
            if title.startswith(old):
                v["title"] = target + title[len(old):]
        out_videos.append(v)
    expected_drop = len(drop)
    if dropped > expected_drop:
        raise RuntimeError(f"رفض: حذف {dropped} فيديو > المتوقع {expected_drop}")
    if len(out_videos) + dropped != len(videos):
        raise RuntimeError("رفض: تغيّر غير متوقع في عدد الحلقات")

    # 4) تحديث العدّادات للحلقات المتأثرة فقط
    affected = set(renames.values()) | {
        locked[norm(k)]["name"] for k in renames if norm(k) in locked
    } | {locked[norm(x)]["name"] for x in drop if norm(x) in locked}
    affected_norms = {norm(x) for x in affected}
    counts = {}
    last_ep = {}
    last_date = {}
    for v in out_videos:
        k = norm(v.get("series"))
        if k not in affected_norms:
            continue
        counts[k] = counts.get(k, 0) + 1
        last_ep[k] = max(last_ep.get(k, 0), int(v.get("episode") or 0))
        d = str(v.get("date") or "")
        if d > last_date.get(k, ""):
            last_date[k] = d
    for s in series["series"]:
        k = norm(s.get("name"))
        if k in counts:
            s["episodes_count"] = counts[k]
            s["eps"] = counts[k]
            s["last_ep"] = last_ep[k]
            if last_date.get(k):
                s["last_date"] = last_date[k]

    old_series_json = json.dumps({"series": arr}, ensure_ascii=False, sort_keys=True)
    new_series_json = json.dumps(series, ensure_ascii=False, sort_keys=True)
    if old_series_json == new_series_json and out_videos == videos:
        print(f"[{repo}] لا تغيير", flush=True)
        return 0

    put_file(repo, "series.json", series, ssha,
             f"تثبيت التصنيفات والبوسترات ({locked_changes} حقل) حسب قائمة المستخدم")
    if out_videos != videos:
        put_file(repo, "videos.json", out_videos, vsha,
                 f"توحيد أسماء الأعمال وإزالة {dropped} حلقة مكرّرة")
    print(f"[{repo}] تصنيفات/بوسترات: {locked_changes} حقل | "
          f"حلقات مكرّرة محذوفة: {dropped} | أعمال: {len(kept)} | حلقات: {len(out_videos)}",
          flush=True)
    return 0


def main():
    if not TOKEN:
        print("apply-catalog-rules: لا يوجد APP_REPO_PAT", file=sys.stderr)
        return 1
    with open(REG_PATH, encoding="utf-8") as f:
        reg = json.load(f)
    total = 0
    for repo in REPOS:
        total += apply_to_repo(repo, reg)
    return total


if __name__ == "__main__":
    sys.exit(main())
