#!/usr/bin/env python3
"""ينشر كتالوج التطبيق والموقع بشكل موحّد وآمن.

- videos.json كما بناه rebuild_docs (يحمل حقل ch = قناة كل حلقة).
- series.json بكروت لها حلقات فعلية فقط، وبوسترات بروابط ثابتة تعمل.
- يرفض النشر إذا كان الكتالوج فارغًا أو أقل من 60% من الحجم المنشور (حاجز أمان).
"""
import base64
import json
import os
import re
import sys
import urllib.error
import urllib.parse
import urllib.request

GH = os.environ.get("GH_PAT") or os.environ.get("GITHUB_TOKEN", "")
REPOS = [("sonasnsn20262026-alt/cima-data", ""),
         ("sonasnsn20262026-alt/Cima", "docs/")]
HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DOCS = os.path.join(HERE, "docs")
POSTER_BASE = "https://web-production-fd654.up.railway.app/posters/"
FALLBACK = "https://web-production-fd654.up.railway.app/posters/_placeholder.jpg"


def strip_kind(s):
    return re.sub(r"^\s*(فيلم|مسلسل)\s+", "", s or "").strip()


def fkey(name):
    """مفتاح مطابقة اسم ملف بوستر: بلا امتداد/هاش/بادئة gen_ وبلا فيلم/مسلسل."""
    b = re.sub(r"\.[A-Za-z0-9]{2,4}$", "", name or "")
    b = re.sub(r"^gen_", "", b)
    b = re.sub(r"-[0-9a-f]{8}$", "", b)
    b = b.replace("-", " ")
    return loose(strip_kind(b))


def loose(s):
    s = re.sub(r"[—\-–]+\s*$", "", (s or "")).strip()
    s = s.replace("(", " ").replace(")", " ")
    return norm(s)


def norm(s):
    s = (s or "").replace("أ", "ا").replace("إ", "ا").replace("آ", "ا")
    s = s.replace("ة", "ه").replace("ى", "ي")
    s = re.sub(r"[\u064B-\u065F\u0640]", "", s)
    return re.sub(r"\s+", " ", re.sub(r"[^\w\s\u0600-\u06FF]", " ", s)).strip().lower()


def get_json(repo, path):
    url = f"https://api.github.com/repos/{repo}/contents/{urllib.parse.quote(path)}"
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {GH}",
                                              "Accept": "application/vnd.github+json",
                                              "User-Agent": "cima"})
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            return json.loads(base64.b64decode(json.load(r)["content"]))
    except Exception:
        return None


def put(repo, path, text, msg, binary=False):
    url = f"https://api.github.com/repos/{repo}/contents/{urllib.parse.quote(path)}"
    hdr = {"Authorization": f"Bearer {GH}", "Content-Type": "application/json",
           "User-Agent": "cima", "Accept": "application/vnd.github+json"}
    sha = None
    try:
        req = urllib.request.Request(url, headers=hdr)
        sha = json.loads(urllib.request.urlopen(req, timeout=60).read()).get("sha")
    except Exception:
        sha = None
    body = {"message": msg, "branch": "main",
            "content": text if binary else base64.b64encode(text.encode()).decode()}
    if sha:
        body["sha"] = sha
    req = urllib.request.Request(url, method="PUT", data=json.dumps(body).encode(), headers=hdr)
    urllib.request.urlopen(req, timeout=180)
    print(f"  ✅ {repo}/{path}", flush=True)


def head(url):
    try:
        req = urllib.request.Request(url, headers={"Range": "bytes=0-99", "User-Agent": "cima"})
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status < 400
    except Exception:
        return False


def _nkey(s):
    """مفتاح مطابقة متسامح: بلا نوع العمل ولا تشكيل ولا رموز."""
    t = re.sub(r"^\s*(فيلم|مسلسل)\s*[|]?\s*", "", s or "").strip()
    t = re.sub(r"[()\[\]{}«»\"'،,·•—–-]", " ", t)
    t = re.sub(r"\b(مدبلج|مدبلجة|مترجم|مترجمة)\b", " ", t)
    t = re.sub(r"\s+", " ", t)
    return norm(t)


def enforce_catalog(works, videos):
    """★ طبقة حماية قبل النشر: تضمن ألا يظهر عمل بلا حلقات، وأن الاسم
    المصحّح والبوسنر المثبّت يغلبان أي بناء خاطئ، وأن اسم الكارت = اسم
    حلقاته في videos.json (كانت 87 بطاقة بلا حلقات)."""
    # أسماء مصحّحة من المالك
    try:
        _ren = json.load(open(os.path.join(HERE, "data", "name_overrides.json"),
                              encoding="utf-8")).get("rename") or {}
    except Exception:
        _ren = {}
    try:
        _ov = json.load(open(os.path.join(HERE, "data", "poster_overrides.json"),
                             encoding="utf-8"))
    except Exception:
        _ov = {}

    for w in works:
        w["name"] = _ren.get(w["name"], w["name"])
        rec = _ov.get(w["name"])
        if isinstance(rec, dict) and rec.get("kind") == "file":
            rel = rec.get("path") or ""
            if rel.startswith("posters/") and os.path.exists(os.path.join(DOCS, rel)):
                w["poster"] = rel

    # اربط كل حلقة ببطاقتها عبر مفتاح متسامح، واسم البطاقة يغلب
    by_key = {}
    for w in works:
        by_key.setdefault(_nkey(w["name"]), w)
        by_key.setdefault(_nkey(w.get("base_name") or ""), w)
    def _base(k):
        return re.sub(r"\s*(الموسم|الجزء)\s*\d+\s*", " ", k).strip()

    _bases = {}
    for w in works:
        _bases.setdefault(_base(_nkey(w["name"])), []).append(w)

    counts, orphans = {}, 0
    for e in videos:
        nm = e.get("series") or ""
        w = by_key.get(_nkey(nm))
        if w is not None:
            e["series"] = w["name"]
            e["title"] = f"{w['name']} الحلقة {e.get('episode')}"
            counts[w["name"]] = counts.get(w["name"], 0) + 1
        else:
            # محاولة ثانية: مطابقة اسم الأساس لو بطاقة واحدة فقط تحمله
            cand = _bases.get(_base(_nkey(nm))) or []
            if len(cand) == 1:
                w = cand[0]
                e["series"] = w["name"]
                e["title"] = f"{w['name']} الحلقة {e.get('episode')}"
                counts[w["name"]] = counts.get(w["name"], 0) + 1
            else:
                orphans += 1
    for w in works:
        n = counts.get(w["name"], 0)
        if n:
            w["eps"] = n
            w["episodes_count"] = n
    # ★ لا نُسقط عملًا له حلقات: نُنشئ بطاقة له لو ما لقاش بطاقة مطابقة
    _made = {}
    for e in videos:
        k = _nkey(e.get("series") or "")
        if k in _made:
            continue
        if k not in {_nkey(x["name"]) for x in works}:
            _made[k] = e.get("series") or ""
    for k, nm in _made.items():
        if not nm:
            continue
        base = re.sub(r"[^\w\u0600-\u06FF-]+", "-", nm)[:60]
        post = ""
        for cand in (f"posters/orig-{base}.jpg", f"posters/pin-{base}.jpg"):
            if os.path.exists(os.path.join(DOCS, cand)):
                post = cand
                break
        cnt = sum(1 for e in videos if _nkey(e.get("series") or "") == k)
        works.append({"name": nm, "base_name": nm, "season": 0, "slug": base,
                      "poster": post or "", "episodes_count": cnt, "eps": cnt,
                      "genre": "", "category": "", "source": "telegram",
                      "source_category": "", "origin": "", "is_movie": cnt <= 1,
                      "lang": "", "last_updated": "", "label": ""})
        counts[nm] = cnt
        print(f"   ➕ بطاقة مستعادة من الحلقات: {nm} ({cnt})", flush=True)

    kept = []
    dropped = []
    seen = set()
    for w in works:
        if not counts.get(w["name"]):
            dropped.append(w["name"])
            continue
        if w["name"] in seen:
            dropped.append(w["name"])
            continue
        seen.add(w["name"])
        kept.append(w)
    while len(kept) < 60 and len(dropped) > 0:
        # حاجز أمان: لا نحذف الكتالوج كله لو المطابقة فشلت
        return works, videos, [], orphans
    print(f"   🛡️ حماية النشر: كروت {len(works)}→{len(kept)} | "
          f"أُسقط بلا حلقات {len(dropped)} | حلقات بلا بطاقة {orphans}", flush=True)
    return kept, videos, dropped, orphans

def live_catalog():
    """الكتالوج المنشور حاليًا على الموقع — مرجع حماية قبل أي نشر."""
    try:
        base = POSTER_BASE.rsplit("/posters/", 1)[0]
        s = json.load(urllib.request.urlopen(base + "/series.json", timeout=45))
        v = json.load(urllib.request.urlopen(base + "/videos.json", timeout=45))
        return (s.get("series") or []), (v or [])
    except Exception as e:
        print(f"   ⚠️ تعذّر قراءة اللايف للمقارنة: {str(e)[:60]}")
        return None, None


def block_regression(works, videos):
    """★ حارس الكتالوج: يمنع نشر نتيجة بنى الكرنل بكود/بيانات قديمة.

    الكرنل كان يعيد البناء من مسح ناقص فيسقط عشرات الأعمال ويظهر أسماء
    بادئتها «فيلم ». أي نشر يُنقص الكروت أو الحلقات بأكثر من 10% يُرفض.
    """
    lw, lv = live_catalog()
    if not lw:
        return
    # ★ النشر الحيّ (publish_live) يضيف حلقات فقط ولا يعيد بناء الكروت،
    #   فلا معنى لحارس «فيلم » هناك (أسماء قديمة موجودة أصلًا في المنشور).
    _skip_film = os.environ.get("PUBLISH_SKIP_FILM_CHECK") == "1"
    # ★ أسماء «فيلم …» الموجودة في اللايف أصلًا سليمة (كروت أفلام حقيقية منشورة).
    #   المرفوض هو ظهور أسماء «فيلم …» جديدة لم تكن منشورة — علامة إعادة تسمية/بناء ناقص.
    _live_names = {str(w.get("name") or "").strip() for w in lw}
    films = [] if _skip_film else [
        w.get("name") for w in works
        if str(w.get("name") or "").startswith("فيلم ")
        and str(w.get("name") or "").strip() not in _live_names]
    lc, le = len(lw), len(lv)
    nc, ne = len(works), len(videos)
    problems = []
    if films:
        problems.append(f"{len(films)} اسم بادئته «فيلم »")
    if lc and nc < lc * 0.9:
        problems.append(f"كروت {nc} مقابل {lc} منشور")
    if le and ne < le * 0.9:
        problems.append(f"حلقات {ne} مقابل {le} منشورة")
    if problems:
        sys.exit("⛔ رفض النشر (بناء ناقص/قديم): " + " | ".join(problems))


def main():
    videos = json.load(open(os.path.join(DOCS, "videos.json"), encoding="utf-8"))
    works = json.load(open(os.path.join(DOCS, "series.json"), encoding="utf-8")).get("series") or []
    if not videos or not works:
        sys.exit("✗ كتالوج فارغ — رفض النشر")
    works, videos, _dropped, _orph = enforce_catalog(works, videos)
    block_regression(works, videos)

    # ★ ارفع صور البوسترات غير الموجودة على الاستضافة إلى مستودع الموقع
    #   (الصور تعيش في Cima/docs/posters، والنشر كان يرفع الملفات النصية فقط)
    uploaded = 0
    try:
        need = []
        for w in works:
            rel = (w.get("poster") or "")
            if not rel.startswith("posters/"):
                continue
            fn = rel.rsplit("/", 1)[-1]
            if not os.path.exists(os.path.join(DOCS, "posters", fn)):
                continue
            if head(POSTER_BASE + urllib.parse.quote(fn)):
                continue
            need.append(fn)
        for fn in need[:60]:
            with open(os.path.join(DOCS, "posters", fn), "rb") as fh:
                b64 = base64.b64encode(fh.read()).decode()
            put(REPOS[1][0], f"docs/posters/{fn}", b64, f"بوستر: {fn}", binary=True)
            uploaded += 1
        if uploaded:
            print(f"  ↑ رُفع {uploaded} بوسترًا جديدًا للاستضافة", flush=True)
    except Exception as e:
        print(f"  ⚠️ رفع البوسترات: {str(e)[:80]}", flush=True)

    prev = get_json(REPOS[0][0], "videos.json") or []
    if isinstance(prev, list) and len(prev) >= 50 and len(videos) < int(len(prev) * 0.6):
        sys.exit(f"✗ رفض النشر: الجديد {len(videos)} أقل من 60% من المنشور {len(prev)}")

    # ★ خريطة بوسترات مرجعية محفوظة في المستودع (لا نثق بالملف المنشور لأنه قد يُستبدل)
    old = []
    try:
        old = json.load(open(os.path.join(HERE, "data", "old_series_posters.json"),
                             encoding="utf-8"))
    except Exception:
        old_series = get_json(REPOS[0][0], "series.json") or {}
        old = old_series.get("series") if isinstance(old_series, dict) else (old_series or [])
    poster_by = {}
    for w in old or []:
        for k in (w.get("name"), w.get("slug")):
            if k:
                poster_by.setdefault(str(k), w.get("poster") or "")
        if w.get("name"):
            poster_by.setdefault("n:" + norm(w["name"]), w.get("poster") or "")
            poster_by.setdefault("l:" + loose(w["name"]), w.get("poster") or "")
        if w.get("base_name"):
            poster_by.setdefault("base:" + norm(w["base_name"]), w.get("poster") or "")

    # فهرس ملفات البوسترات المتاحة فعلاً في المستودع (للمطابقة عند غياب الاسم الدقيق)
    file_by = {}
    try:
        for fp in json.load(open(os.path.join(HERE, "data", "poster_files.json"),
                                 encoding="utf-8")):
            file_by.setdefault(fkey(fp.rsplit("/", 1)[-1]), fp.rsplit("/", 1)[-1])
    except Exception:
        pass

    live = {e.get("series") for e in videos}
    out, checked, missing = [], 0, []
    for w in works:
        if w.get("name") not in live:
            continue
        # ★ الأولوية للبوستر المثبّت في الكارت نفسه (poster_overrides) لأنه
        #   الأحدث والأدق؛ الخريطة القديمة/الفهرس مجرد احتياطي.
        _own = (w.get("poster") or "").strip()
        _own_file = os.path.join(DOCS, _own) if _own.startswith("posters/") else ""
        if _own_file and os.path.exists(_own_file) and "placeholder" not in _own:
            p = "posters/" + _own.rsplit("/", 1)[-1]
            poster_by[w.get("name") or ""] = p
        p = (poster_by.get(w.get("name")) or poster_by.get(str(w.get("slug")))
             or poster_by.get("n:" + norm(w.get("name") or ""))
             or poster_by.get("l:" + loose(w.get("name") or ""))
             or poster_by.get("base:" + norm(w.get("base_name") or "")) or "")
        if not p:
            cand_file = file_by.get(fkey(w.get("name") or ""))
            if cand_file:
                p = "posters/" + cand_file
        fn = p.rsplit("/", 1)[-1] if isinstance(p, str) and "/" in p else ""
        url = ""
        if fn:
            cand = POSTER_BASE + urllib.parse.quote(fn)
            if head(cand):
                url = cand
                checked += 1
        if not url:
            local = os.path.join(DOCS, "posters", fn) if fn else ""
            if fn and os.path.exists(local):
                url = POSTER_BASE + urllib.parse.quote(fn)
                checked += 1
            else:
                missing.append(w.get("name"))
                url = FALLBACK
        w = dict(w)
        w["poster"] = url
        out.append(w)

    print(f"كروت: {len(out)} | بوستر يعمل: {checked} | ناقص: {len(missing)}")
    if missing:
        print("  بلا بوستر (سيُجلب في الدورة القادمة):", ", ".join(missing[:8]))

    series_doc = {"built_at": json.load(open(os.path.join(DOCS, "series.json"),
                                             encoding="utf-8")).get("built_at", ""),
                  "series": out}
    txt_v = json.dumps(videos, ensure_ascii=False, indent=1)
    txt_s = json.dumps(series_doc, ensure_ascii=False, indent=1)
    for repo, prefix in REPOS:
        put(repo, prefix + "videos.json", txt_v, f"كتالوج {len(videos)} حلقة (قناة لكل حلقة)")
        put(repo, prefix + "series.json", txt_s, f"{len(out)} كارت + بوسترات ثابتة")
    # ★ تحديث الخدمة الحية تلقائيًا (بدون خطوة يدوية)
    try:
        rq = urllib.request.Request("https://web-production-fd654.up.railway.app/sync",
                                    method="POST", data=b"{}",
                                    headers={"User-Agent": "cima"})
        with urllib.request.urlopen(rq, timeout=180) as rr:
            print(f"  ↻ sync {rr.status}")
    except Exception as e:
        print(f"  ⚠️ sync: {str(e)[:70]}")
    print("تم النشر")


if __name__ == "__main__":
    main()
