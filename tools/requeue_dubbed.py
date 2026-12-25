#!/usr/bin/env python3
"""
tools/requeue_dubbed.py — إعادة توجيه حلقة في الطابور إلى نسختها المدبلجة.

الخلفية: حلقات «ورود وذنوب» كانت من egybest، بعضها ملفه محذوف (404) وبعضها
طويل جدًا فتُقتل بالمهلة. النسخة المدبلجة موجودة كاملة على u.3seq (سلَغ
modablaj-*) وتنزل وتعصر في ~90 ثانية للحلقة.

يعمل قبل خطوة الرفع في كل دورة: أي حلقة pending في data/queue.json لها
نسخة مدبلجة على u.3seq بنفس رقم الحلقة يُستبدل رابطها، فيُرفع المدبلج أولًا.
"""
import json
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

QUEUE = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                     "data", "queue.json")
_CACHE = {}


def _clean(title):
    t = re.sub(r"<[^>]+>", "", title or "")
    return re.sub(r"\s+", " ", t).strip()


def dubbed_map(name):
    """{رقم الحلقة: رابط} للنسخة المدبلجة من u3seq."""
    key = re.sub(r"^مسلسل\s+", "", (name or "").strip())
    if key in _CACHE:
        return _CACHE[key]
    out = {}
    try:
        from sources import u3seq
        for page in (1, 2, 3):
            try:
                posts = u3seq._api_get("/wp-json/wp/v2/posts",
                                       {"search": key, "per_page": 100,
                                        "page": page}) or []
            except Exception:
                break
            if not posts:
                break
            for p in posts:
                title = _clean((p.get("title") or {}).get("rendered", ""))
                if "مدبلج" not in title:
                    continue
                if key and key not in title:
                    continue
                m = re.search(r"(?:الحلقة|حلقة)\s*(\d+)", title)
                link = p.get("link") or ""
                if not m or not link:
                    continue
                out.setdefault(int(m.group(1)), link)
    except Exception as e:
        print(f"   ⚠️ تعذّر البحث في u3seq: {str(e)[:90]}", flush=True)
    _CACHE[key] = out
    return out


def main():
    if not os.path.exists(QUEUE):
        print("لا طابور", flush=True)
        return 0
    with open(QUEUE, encoding="utf-8") as f:
        q = json.load(f)
    items = q.get("items") or []
    changed = 0
    for it in items:
        if (it.get("status") or "pending") != "pending":
            continue
        name, num = it.get("name") or "", it.get("num")
        cur = it.get("url") or ""
        if not name or not isinstance(num, int):
            continue
        if "modablaj" in cur:
            continue
        # ★ لا نستبدل روابط يوتيوب الموثّقة (tabii عربي) بنسخ u3seq غير المؤكدة
        if str(it.get("source") or "").startswith("youtube"):
            continue
        url = dubbed_map(name).get(num)
        if not url:
            continue
        it["url"] = url
        it["urls"] = [url]
        it["source"] = "u3seq-dubbed"
        it["requeued_from"] = cur[:180]
        it["requeued_at"] = __import__("datetime").datetime.now(
            __import__("datetime").timezone.utc).isoformat()
        changed += 1
        print(f"   🔁 {name} — حلقة {num}: مدبلج من u3seq", flush=True)
    if changed:
        tmp = QUEUE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(q, f, ensure_ascii=False, indent=1)
        os.replace(tmp, QUEUE)
    print(f"✅ إعادة توجيه للمدبلج: {changed} حلقة", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
