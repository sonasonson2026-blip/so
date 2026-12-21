#!/usr/bin/env python3
"""
run_all.py — Shoof Automation v3.5

★ الترتيب الجديد:
    1) فحص Telegram
    2) زحف المصادر (للصور)
    3) بناء tg_series.json مع الصور
    4) بناء الموقع
    4.5) ★ Push وسيط — الموقع يصبح live فوراً
    5) ترتيب للتحميل
    6) تنزيل + ضغط + رفع
    7) Push نهائي (إذا كان هناك تغييرات)
"""
import argparse
import asyncio
import os
try:
    import pipeline_state as PSTATE
except Exception:
    PSTATE = None
import re
import sys
import json
import shutil
import subprocess
import threading
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path

from config import config, DATA_DIR, MEDIA_DIR, DOCS_DIR
from downloader import download_episode
import source_health
import epnums
import dedup_guard as _dedup
from names import (
    norm as _norm,
    base_norm as _base_norm,
    alias_key as _alias_key,
    similarity as _similarity,
    canonical_category as _canonical_category,
)
from telegram_checker import (
    fetch_existing_episodes,
    is_episode_uploaded,
    get_message_id,
    get_file_id,
    get_size,
    get_stats as tg_stats,
    _match_entry as _tg_match_entry,
    _get_episodes_set as _tg_episodes_set,
)
from uploader import uploader

STATE = DATA_DIR / "series.json"
UPLOADED = DATA_DIR / "uploaded.json"
SKIPPED_LOG = DATA_DIR / "skipped_episodes.json"
TG_SERIES = DATA_DIR / "tg_series.json"
# ★ كاش مطابقة أسماء الأعمال (name → {poster, category}) — يمنع طلبات
#   الشبكة المتكررة في كل دورة (كان يستهلك دقائق في _build_tg_series)
TG_MATCH_CACHE = DATA_DIR / "tg_match_cache.json"
TG_SEARCH_BUDGET = max(0, int(os.environ.get("TG_SEARCH_BUDGET", "60") or "60"))

SOURCE_ORDER = {"u3seq": 0, "yam": 1, "egybest": 2, "larooza": 3}

# ★ ترتيب الزحف (مختلف عن ترتيب الأولوية): الأسرع أولاً. كان larooza آخر من
#   يُزحف فلم يصل إليه الوقت أبدًا بعد أن صار yam يستغرق ~7 دقائق.
SCRAPE_ORDER = {"larooza": 0, "u3seq": 1, "egybest": 2, "yam": 3, "shahid4u": 4, "cima4u": 5}

# ★ سقف زمني لكل مصدر حتى لا يبتلع مصدرٌ واحد ميزانية الخطوة كاملة
SCRAPE_TIMEOUT_S = float(os.environ.get("SCRAPE_TIMEOUT_S", "0") or "0")
SCRAPE_TIMEOUT_BY_SRC = {
    "yam": float(os.environ.get("SCRAPE_TIMEOUT_YAM", "360") or "360"),
    "egybest": float(os.environ.get("SCRAPE_TIMEOUT_EGYBEST", "180") or "180"),
    "u3seq": float(os.environ.get("SCRAPE_TIMEOUT_U3SEQ", "180") or "180"),
    "larooza": float(os.environ.get("SCRAPE_TIMEOUT_LAROOZA", "180") or "180"),
    "shahid4u": float(os.environ.get("SCRAPE_TIMEOUT_SHAHID4U", "240") or "240"),
    "cima4u": float(os.environ.get("SCRAPE_TIMEOUT_CIMA4U", "240") or "240"),
}

# ★ التوازي: عدد المسلسلات المُعالَجة في وقت واحد (تحميل A يتداخل مع ضغط B)
SERIES_CONCURRENCY = max(1, int(os.environ.get("SERIES_CONCURRENCY", "2") or "2"))
# ★ دفع الموقع: بعد كل SITE_PUSH_EVERY حلقة (1 = بعد كل حلقة كما كان) أو كل مدة
SITE_PUSH_EVERY = max(1, int(os.environ.get("SITE_PUSH_EVERY", "1") or "1"))
SITE_PUSH_MIN_SEC = max(0, int(os.environ.get("SITE_PUSH_MIN_SEC", "0") or "0"))

# أقفال لمزامنة الدفع والبناء عند التوازي
_PUSH_LOCK = threading.Lock()
_push_state = {"episodes": 0, "last_ts": 0.0}


# ═══════════════════════════════════════════════════════════════
# Git push
# ═══════════════════════════════════════════════════════════════
def _union_uploaded_from_snapshot(snapshot):
    """إعادة اتحاد تسجيلات الرفع بعد تعارض push/إلغاء rebase.

    أي مفتاح مفقود من النسخة الحالية يُستعاد من اللقطة؛ وعند التضارب
    تفوز النسخة الأحدث زمنيًا. لا يُحذف أي مفتاح أبدًا.
    """
    if not snapshot:
        return
    try:
        cur = json.loads(UPLOADED.read_text(encoding="utf-8")) if UPLOADED.exists() else {}
    except Exception:
        cur = {}
    if not isinstance(cur, dict):
        cur = {}
    merged = dict(cur)
    for key, rec in snapshot.items():
        old = merged.get(key)
        if old is None:
            merged[key] = rec
            continue
        ta = str(old.get("at") or "") if isinstance(old, dict) else ""
        tb = str(rec.get("at") or "") if isinstance(rec, dict) else ""
        if tb > ta:
            merged[key] = rec
    try:
        with open(UPLOADED, "w", encoding="utf-8") as fh:
            json.dump(merged, fh, ensure_ascii=False, indent=1)
        subprocess.run(["git", "add", "-f", str(UPLOADED)],
                       capture_output=True, timeout=30)
    except Exception:
        pass


def _git_push_docs(force=False):
    """
    يدفع data/ و docs/ إلى GitHub.
    يُستدعى بعد بناء الموقع (قبل التحميل) وبعد النهاية.
    """
    # ★ لقطة قبل أي push: تعارض الدفع كان يعيد نسخة قديمة من uploaded.json
    #   فيظهر التكرار «ناقصًا» ويُرفع مرة ثانية على التليجرام.
    try:
        _up_snapshot = json.loads(UPLOADED.read_text(encoding="utf-8")) if UPLOADED.exists() else {}
    except Exception:
        _up_snapshot = {}
    # ★ تعطيل كامل للدفع عند الطلب (لتجنّب إعادة النشر أثناء التشغيل)
    if os.environ.get("NO_GIT_PUSH", "").lower() == "true":
        print("   ℹ️  NO_GIT_PUSH=true — تخطي push", flush=True)
        return False
    # ★ الدفع يعمل في GitHub Actions أو عند تفعيل GIT_PUSH_ENABLED (Railway)
    _gh_actions = os.environ.get("GITHUB_ACTIONS") == "true"
    _push_enabled = os.environ.get("GIT_PUSH_ENABLED", "").lower() == "true"
    if not (_gh_actions or _push_enabled):
        print("   ℹ️  الدفع معطّل (لا GitHub Actions ولا GIT_PUSH_ENABLED=true) — تخطي push",
              flush=True)
        return False

    try:
        _user = os.environ.get("GIT_USER_NAME", "github-actions[bot]")
        _email = os.environ.get(
            "GIT_USER_EMAIL", "github-actions[bot]@users.noreply.github.com"
        )
        subprocess.run(
            ["git", "config", "user.name", _user],
            capture_output=True, timeout=10,
        )
        subprocess.run(
            ["git", "config", "user.email", _email],
            capture_output=True, timeout=10,
        )

        # إضافة انتقائية: docs/ بالكامل + ملفات data/*.json و data/*.log فقط
        # (لتجنّب إضافة الوسائط الكبيرة في data/media/)
        subprocess.run(
            ["git", "add", "-f", "docs/"],
            capture_output=True, timeout=30,
        )
        import glob as _glob
        for _f in (sorted(_glob.glob("data/*.json"))
                   + sorted(_glob.glob("data/*.log"))):
            subprocess.run(
                ["git", "add", "-f", _f],
                capture_output=True, timeout=30,
            )
        subprocess.run(
            ["git", "reset", "-q", "--", "data/media"],
            capture_output=True, timeout=30,
        )

        r = subprocess.run(
            ["git", "diff", "--staged", "--quiet"],
            capture_output=True, timeout=10,
        )
        if r.returncode == 0:
            print("   ℹ️  لا تغييرات لدفعها", flush=True)
            return False

        ts = time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime())
        subprocess.run(
            ["git", "commit", "-m", f"🤖 الموقع: {ts}"],
            capture_output=True, timeout=30,
        )

        for i in range(4):
            r = subprocess.run(
                ["git", "push"], capture_output=True, text=True, timeout=90,
            )
            if r.returncode == 0:
                print(f"   🚀 تم دفع الموقع إلى GitHub", flush=True)
                return True

            print(f"   ⚠️ محاولة push {i+1} فشلت، إعادة...", flush=True)
            # ★ استعادة أي تسجيل رفع ضاع قبل rebase/abort
            _union_uploaded_from_snapshot(_up_snapshot)
            # ★ لا نترك المستودع عالقًا في rebase/merge (كان يوقف الدورة كلها)
            for _cmd in (["git", "rebase", "--abort"],
                         ["git", "merge", "--abort"]):
                subprocess.run(_cmd, capture_output=True, timeout=30)
            subprocess.run(
                ["git", "pull", "--rebase", "--autostash", "--no-edit"],
                capture_output=True, timeout=90,
            )
            # ★ حل تعارضات data/ و docs/: نحتفظ بنسختنا المحلية.
            #   في git rebase كلمة "ours" تعني نسخة البعيد (upstream) — لذلك كان
            #   `checkout --ours data/` يرمي تسجيل الرفع المحلي في uploaded.json
            #   ويستبدله بنسخة البعيد ⇒ الحلقة تظهر «ناقصة» ⇒ تُرفع ثانية على
            #   التليجرام (تكرار). الآن نستخدم --theirs (= نسختنا أثناء rebase)،
            #   ونوحّد uploaded.json من الطرفين حتى لا نفقد تسجيلات أي جلسة.
            def _stage_text(stage, path):
                _r = subprocess.run(
                    ["git", "show", f":{stage}:{path}"],
                    capture_output=True, text=True, timeout=15,
                )
                return _r.stdout if _r.returncode == 0 else None

            _up_remote = _stage_text(2, "data/uploaded.json")
            _up_local = _stage_text(3, "data/uploaded.json")

            subprocess.run(
                ["git", "checkout", "--theirs", "data/"],
                capture_output=True, timeout=30,
            )
            subprocess.run(
                ["git", "checkout", "--theirs", "docs/"],
                capture_output=True, timeout=30,
            )

            # اتحاد سجلات الرفع: نسختنا تفوز عند تضارب المفتاح، ولا يُحذف أي مفتاح.
            if _up_remote or _up_local:
                _merged = {}
                for _blob in (_up_remote, _up_local):
                    try:
                        _parsed = json.loads(_blob) if _blob else {}
                        if isinstance(_parsed, dict):
                            _merged.update(_parsed)
                    except Exception:
                        pass
                if _merged:
                    try:
                        with open("data/uploaded.json", "w", encoding="utf-8") as _f:
                            json.dump(_merged, _f, ensure_ascii=False, indent=1)
                        print("   🧬 دمج سجلات الرفع من الطرفين (لا تكرار)", flush=True)
                    except Exception:
                        pass

            subprocess.run(
                ["git", "add", "-f", "data/"],
                capture_output=True, timeout=30,
            )
            subprocess.run(
                ["git", "add", "-f", "docs/"],
                capture_output=True, timeout=30,
            )
            subprocess.run(
                ["git", "rebase", "--continue"],
                capture_output=True, timeout=30,
                env={**os.environ, "GIT_EDITOR": "true"},
            )
            time.sleep(3)

        for _cmd in (["git", "rebase", "--abort"], ["git", "merge", "--abort"]):
            subprocess.run(_cmd, capture_output=True, timeout=30)
        # ★ بعد إلغاء rebase قد تعود نسخة قديمة من uploaded.json؛ اتحادها
        #   مع اللقطة يمنع إعادة رفع الحلقات التي تمت قبل التعارض.
        _union_uploaded_from_snapshot(_up_snapshot)
        print("   ❌ فشل push — أُلغي rebase والمستودع سليم", flush=True)
        return False

    except Exception as e:
        print(f"   ⚠️ خطأ في git push: {str(e)[:150]}", flush=True)
        return False


# ═══════════════════════════════════════════════════════════════
# تنظيف شامل
# ═══════════════════════════════════════════════════════════════
def _clean_all():
    print("\n" + "═" * 60, flush=True)
    print("🧹 تنظيف شامل...", flush=True)
    print("═" * 60, flush=True)

    targets = [
        DATA_DIR / "media",
        DATA_DIR / "state.json",
        DATA_DIR / "state.backup.json",
        DATA_DIR / "series.json",
        DATA_DIR / "uploaded.json",
        DATA_DIR / "missing_report.json",
        DATA_DIR / "skipped_episodes.json",
        DATA_DIR / "tg_series.json",
        DOCS_DIR / "watch",
        DOCS_DIR / "posters",
        DOCS_DIR / "index.html",
        DOCS_DIR / "series.json",
        DOCS_DIR / "videos.json",
    ]

    for t in targets:
        try:
            if t.exists():
                if t.is_dir():
                    shutil.rmtree(t)
                    print(f"   🗑️  حذف مجلد: {t.name}", flush=True)
                else:
                    t.unlink()
                    print(f"   🗑️  حذف ملف: {t.name}", flush=True)
        except Exception as e:
            print(f"   ⚠️  فشل حذف {t}: {str(e)[:80]}", flush=True)

    for d in (MEDIA_DIR, DOCS_DIR / "watch", DOCS_DIR / "posters"):
        d.mkdir(parents=True, exist_ok=True)

    print("   ✅ تم التنظيف\n", flush=True)


# ═══════════════════════════════════════════════════════════════
# أدوات
# ═══════════════════════════════════════════════════════════════
def _load(p, default):
    if p.exists():
        try:
            with open(p, encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    return default


def _save(p, data):
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + ".tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    os.replace(tmp, p)


def _fetch(src):
    t0 = time.time()
    try:
        if src == "u3seq":
            from sources.u3seq import fetch
            items = fetch() or []
        elif src == "yam":
            from sources.yam import fetch
            items = fetch() or []
        elif src == "egybest":
            from sources.egybest import fetch
            items = fetch() or []
        elif src == "larooza":
            from sources.larooza import fetch
            items = fetch() or []
        elif src == "shahid4u":
            from sources.shahid4u import fetch
            items = fetch() or []
        elif src == "cima4u":
            from sources.cima4u import fetch
            items = fetch() or []
        else:
            # محاولة تحميل مصدر ديناميكي إن وُجد
            try:
                mod = __import__(f"sources.{src}", fromlist=["fetch"])
                items = mod.fetch() or []
            except Exception:
                return []
        ok = len(items) > 0
        source_health.record(
            src, ok=ok, items=len(items), ms=(time.time() - t0) * 1000,
            err="" if ok else "empty",
        )
        return items
    except Exception as e:
        print(f"   ⚠️ {src}: {str(e)[:120]}", flush=True)
        source_health.record(
            src, ok=False, ms=(time.time() - t0) * 1000, err=str(e),
        )
    return []


def _norm_legacy(s):
    import re
    if not s:
        return ""
    n = s.strip().lower()
    n = re.sub(r"^مسلسل\s+", "", n)
    n = re.sub(r"\s+", " ", n)
    n = re.sub(r"[^\w\s\u0600-\u06FF]", "", n)
    return n.strip()


def _find_source_match(tg_name, all_series):
    """يبحث عن مصدر مطابق لاسم Telegram (poster + category).

    مستويات المطابقة بالترتيب:
      1) تطبيع كامل (يتضمّن الموسم)
      2) تطبيع بدون الموسم (base_norm)
      3) احتواء نصّي
      4) تشابه الكلمات (Jaccard) ≥ 0.75
    """
    tg_norm = _norm(tg_name)
    tg_base = _base_norm(tg_name)
    if not tg_norm:
        return None

    # 1) مطابقة كاملة
    for s in all_series:
        if _norm(s.get("name", "")) == tg_norm:
            return s

    # 2) مطابقة بدون الموسم
    if tg_base:
        for s in all_series:
            if _base_norm(s.get("name", "")) == tg_base:
                return s

    # 3) احتواء نصّي
    if len(tg_base) >= 5:
        for s in all_series:
            s_base = _base_norm(s.get("name", ""))
            if len(s_base) >= 5 and (s_base in tg_base or tg_base in s_base):
                return s

    # 4) تشابه الكلمات
    best, best_score = None, 0.0
    for s in all_series:
        sc = _similarity(tg_name, s.get("name", ""))
        if sc > best_score:
            best_score, best = sc, s
    if best_score >= 0.75:
        return best

    return None


def _source_hint(src) -> str:
    """نص أدلة من المصدر (اسم/تصنيف خام/روابط حلقات) لكشف الدبلجة والترجمة."""
    if not src:
        return ""
    parts = [
        src.get("name", ""),
        src.get("category", ""),
        src.get("source", "") or src.get("_src", ""),
    ]
    for e in (src.get("episodes") or [])[:12]:
        parts.append(e.get("url", ""))
    return " ".join(str(p) for p in parts if p)


def _search_enabled():
    """هل نستخدم البحث المباشر في yam كطبقة احتياطية للمطابقة؟"""
    return os.environ.get("YAM_SEARCH_FALLBACK", "true").lower() != "false"


def _find_source_match_with_search(tg_name, all_series):
    """مطابقة عادية + طبقة احتياطية عبر البحث المباشر في yam (لجلب الصور + التصنيف)."""
    m = _find_source_match(tg_name, all_series)
    # إن توفّرت الصورة والتصنيف معاً فلا حاجة للبحث
    if m and m.get("poster") and m.get("category"):
        return m

    if _search_enabled():
        try:
            from sources.yam import search_series
            sm = search_series(tg_name)
            # إن لم نجد، نجرّب الاسم بدون لاحقة الموسم/الرقم
            if not sm:
                base = re.sub(r"\s+الموسم\s+\d+\s*$", "", tg_name).strip()
                base = re.sub(r"\s+\d+\s*$", "", base).strip()
                if base and base != tg_name:
                    sm = search_series(base)
            # ★ نقبل نتيجة البحث إن توفّر فيها صورة أو تصنيف (سابقاً كان يشترط الصورة فيُفقد التصنيف)
            if sm and (sm.get("poster") or sm.get("category")):
                if m:
                    merged = dict(m)
                    if not merged.get("poster"):
                        merged["poster"] = sm.get("poster", "") or ""
                    if not merged.get("category"):
                        merged["category"] = sm.get("category", "") or ""
                    return merged
                return sm
        except Exception as e:
            print(f"      ⚠️ search fallback '{tg_name}': {str(e)[:80]}", flush=True)

        # ★ طبقة أخيرة للصور: بحث البوستر المباشر (يدعم الأفلام بلا حلقات)
        if not (m and m.get("poster")):
            poster_url = ""
            for modname in ("sources.yam", "sources.u3seq", "sources.elcinema"):
                if poster_url:
                    break
                try:
                    mod = __import__(modname, fromlist=["search_poster"])
                    poster_url = mod.search_poster(tg_name) or ""
                except Exception as e:
                    print(f"      ⚠️ poster search {modname} '{tg_name}': "
                          f"{str(e)[:80]}", flush=True)
            if poster_url:
                if m:
                    merged = dict(m)
                    merged["poster"] = merged.get("poster") or poster_url
                    m = merged
                else:
                    m = {"name": tg_name, "poster": poster_url, "category": ""}

    return m


# ═══════════════════════════════════════════════════════════════
# الخطوة 1: فحص Telegram
# ═══════════════════════════════════════════════════════════════
async def _scan_telegram():
    print("\n" + "═" * 60, flush=True)
    print("📡 [الخطوة 1] فحص قنوات Telegram أولاً...", flush=True)
    print("═" * 60, flush=True)

    existing = await fetch_existing_episodes()
    stats = tg_stats(existing)
    print(f"   📊 Telegram: {stats['series']} مسلسل | "
          f"{stats['episodes']} حلقة", flush=True)
    return existing


# ═══════════════════════════════════════════════════════════════
# الخطوة 2: زحف المصادر
# ═══════════════════════════════════════════════════════════════
def _fetch_with_timeout(src):
    """يزحف مصدرًا واحدًا بمهلة. عند التجاوز: نسجّل timeout ونكمل بغيره.

    الخيط المعلّق يُترك daemon (يُنهى مع العملية) ولا يعطّل بقية المصادر،
    وبذلك تصل الخطوة دائمًا إلى حفظ الطابور بدل أن تُقتل في منتصف الزحف.
    """
    import threading
    cap = SCRAPE_TIMEOUT_BY_SRC.get(src, SCRAPE_TIMEOUT_S)
    if not cap or cap <= 0:
        return _fetch(src)

    box = {}

    def _run():
        try:
            box["items"] = _fetch(src)
        except BaseException as e:  # noqa: BLE001
            box["err"] = f"{e.__class__.__name__}: {str(e)[:120]}"

    t0 = time.time()
    th = threading.Thread(target=_run, daemon=True)
    th.start()
    th.join(cap)
    if th.is_alive():
        el = time.time() - t0
        print(f"      ⏱️  تجاوز المهلة ({cap:.0f}ث) بعد {el:.0f}ث — متابعة بمصدر آخر",
              flush=True)
        source_health.record(src, ok=False, items=0, ms=el * 1000,
                            err=f"timeout>{cap:.0f}s")
        return []
    if "err" in box:
        print(f"      ⚠️  فشل: {box['err']}", flush=True)
        return []
    return box.get("items") or []


def _scrape_sources():
    print("\n" + "═" * 60, flush=True)
    print("📡 [الخطوة 2] زحف المصادر (لجلب الصور)...", flush=True)
    print("═" * 60, flush=True)

    enabled = [
        s.strip() for s in getattr(config, "ENABLED_SOURCES", "larooza,u3seq,yam,shahid4u,cima4u").split(",")
        if s.strip()
    ]
    ordered = sorted(
        [s for s in enabled if s in SCRAPE_ORDER],
        key=lambda s: SCRAPE_ORDER.get(s, 9),
    )
    ordered += [s for s in enabled if s not in SCRAPE_ORDER]
    print(f"   📋 المصادر المُفعّلة: {', '.join(ordered) or '—'}", flush=True)

    # فحص صحة المصادر (تخطي 404/403/غير متاح)
    try:
        healthy = _filter_healthy_sources(ordered)
        if healthy:
            ordered = healthy
        else:
            print("   ⚠️ فحص الصحة لم يُرجع مصادر — متابعة بالقائمة الأصلية بحذر", flush=True)
    except Exception as e:
        print(f"   ⚠️ فشل فحص المصادر: {str(e)[:120]}", flush=True)

    per_source_batch = int(getattr(config, "PER_SOURCE_BATCH", 10) or 10)

    all_series = []
    for src in ordered:
        print(f"\n   [{src}]", flush=True)
        if not source_health.is_available(src):
            st = source_health.snapshot(src)
            print(
                f"      ⏭️  متخطّى (فشل متكرر ×{st.get('fails', 0)}، "
                f"آخر خطأ: {st.get('last_error', '') or '—'})",
                flush=True,
            )
            continue
        try:
            items = _fetch_with_timeout(src)
        except Exception as e:
            print(f"      ⚠️ فشل جلب {src}: {str(e)[:140]}", flush=True)
            items = []
        for s in items:
            s["_src"] = src
        print(f"      ✅ {len(items)} مسلسل", flush=True)
        all_series.extend(items)

    merged = _apply_season_splits(_align_numbers_with_urls(_dedupe_episodes(all_series)))
    return merged


# ═══════════════════════════════════════════════════════════════
# الخطوة 3: بناء tg_series.json مع صور من المصادر
# ═══════════════════════════════════════════════════════════════
def _dedupe_episodes(all_series):
    """
    ★ إزالة تكرار الحلقات بالرابط — بلا أي إعادة ترقيم.

    سبب المشكلة القديمة: كانت الدالة تعيد ترقيم الحلقات 1..N بعد حذف
    الروابط المكرّرة، فيصبح رقم الحلقة المعروض مخالفًا لرقم الحلقة الحقيقي
    في صفحة المصدر (مثال حقيقي: «الوريث» حلقة 1 كان محتواها حلقة 16،
    و«أنت من أحببت» حلقة 1 كان محتواها حلقة 60).
    القاعدة الآن: رقم الحلقة الأصلي لا يُمسّ إطلاقًا.
    """
    fixed_works = 0
    removed_total = 0
    for s in all_series or []:
        eps = s.get("episodes") or []
        if len(eps) < 2:
            continue
        seen = set()
        kept = []
        for e in sorted(eps, key=lambda x: int(x.get("num") or 0)):
            u = (e.get("url") or "").strip()
            key = u or f"num:{e.get('num')}"
            if key in seen:
                continue
            seen.add(key)
            kept.append(e)                      # ★ الرقم يبقى كما هو
        if len(kept) != len(eps):
            removed_total += len(eps) - len(kept)
            fixed_works += 1
            s["episodes"] = kept
            try:
                print(f"   🧹 {s.get('name')}: {len(eps)} → {len(kept)} حلقة "
                      f"(تكرار روابط، الأرقام الأصلية محفوظة)", flush=True)
            except Exception:
                pass
    if fixed_works:
        print(f"   ✅ نُظّفت {fixed_works} عملاً، حُذف {removed_total} تكرارًا "
              f"بلا إعادة ترقيم", flush=True)
    return all_series


def _align_numbers_with_urls(all_series):
    """★ يجعل رقم كل حلقة مطابقًا لرقمها في رابط المصدر (المرجع النهائي).

    المنطق: الفيديو هو محتوى صفحة المصدر، فرقم الصفحة هو الصحيح دائمًا.
      · رابط فيه sXXeYY  ⇒ رقم الحلقة = YY (والموسم = XX).
      · رابط فيه episode-16 / ep-08 / الحلقة-12 ⇒ رقم الحلقة = الرقم.
      · روابط بلا رقم (egybest / laroza / yam تستخدم vid=...) ⇒ تُترك كما هي.

    أي حلقة يختلف رقمها عن رقم رابطها تُصحَّح ويُسجَّل التصحيح في
    data/number_alignment.json للشفافية، ويُحذف التكرار الناتج عن التصحيح.
    """
    report = {"aligned_at": datetime.now(timezone.utc).isoformat(),
              "works": 0, "episodes_fixed": 0, "duplicates_removed": 0,
              "samples": []}
    for s in all_series or []:
        eps = s.get("episodes") or []
        if not eps:
            continue
        fixed = 0
        for e in eps:
            got = epnums.from_url(e.get("url"))
            if not got:
                continue
            season, num = got
            try:
                cur = int(e.get("num"))
            except Exception:
                cur = None
            if cur is None or cur != num:
                if len(report["samples"]) < 60:
                    report["samples"].append({
                        "series": s.get("name"), "old_num": cur, "url_num": num,
                        "url": str(e.get("url"))[:160],
                    })
                if cur is not None:
                    e["wrong_num"] = cur
                e["num"] = num
                if season:
                    e["url_season"] = season
                fixed += 1
        if not fixed:
            continue
        # إزالة أي تكرار ناتج عن التصحيح (نفس الرقم مرتين)
        seen = {}
        keep = []
        for e in sorted(eps, key=lambda x: int(x.get("num") or 0)):
            n = int(e.get("num") or 0)
            u = (e.get("url") or "").strip()
            if n in seen:
                if u and u == seen[n]:
                    report["duplicates_removed"] += 1
                    continue
                # نفس الرقم بروابط مختلفة: نبقي الأول ونضع الثاني في رقم مجاور؟
                report["duplicates_removed"] += 1
                continue
            seen[n] = u
            keep.append(e)
        s["episodes"] = keep
        report["works"] += 1
        report["episodes_fixed"] += fixed
        print(f"   🔢 {s.get('name')}: صُحّح رقم {fixed} حلقة من رابط المصدر",
              flush=True)
    if report["episodes_fixed"]:
        try:
            os.makedirs(DATA_DIR, exist_ok=True)
            with open(DATA_DIR / "number_alignment.json", "w", encoding="utf-8") as f:
                json.dump(report, f, ensure_ascii=False, indent=1)
        except Exception:
            pass
        print(f"   ✅ مطابقة الأرقام بالروابط: {report['episodes_fixed']} حلقة "
              f"في {report['works']} عمل", flush=True)
    return all_series


SEASON_OVERRIDES_PATH = "data/season_overrides.json"


def _season_key(name):
    """مفتاح تطبيع بسيط لمطابقة أسماء الأعمال في ملف الحدود."""
    k = _norm_key(name)
    return k


def _norm_key(name):
    s = (name or "").replace("مسلسل", " ").replace("فيلم", " ")
    for w in ("مدبلج", "مدبلجة", "مترجم", "مترجمة"):
        s = s.replace(w, " ")
    s = re.sub(r"(الموسم|الجزء)\s*\S+", " ", s)
    tr = {"أ": "ا", "إ": "ا", "آ": "ا", "ة": "ه", "ى": "ي", "ئ": "ي", "ؤ": "و"}
    s = "".join(tr.get(c, c) for c in s)
    s = "".join(c for c in s if c.isalnum() or c == " ")
    return re.sub(r"\s+", " ", s).strip().lower().replace(" ", "")


def _apply_season_splits(all_series):
    """
    ★ تقسيم عمل واحد إلى مواسم عندما يأتي من المصدر بترقيم متصل.
    الحدود تُقرأ من data/season_overrides.json: {مفتاح: {"season1_end": N}}
    فيصبح لكل موسم ترقيم محلي 1..M ويظهر في العنوان «الموسم X».
    """
    try:
        with open(SEASON_OVERRIDES_PATH, encoding="utf-8") as f:
            overrides = {k: v for k, v in json.load(f).items() if not k.startswith("_")}
    except Exception:
        return all_series

    if not overrides:
        return all_series

    out = []
    for s in all_series:
        key = _norm_key(s.get("name", ""))
        ov = overrides.get(key)
        eps = s.get("episodes") or []
        if not ov or len(eps) < 2:
            out.append(s)
            continue
        end1 = int(ov.get("season1_end") or 0)
        if end1 <= 0 or end1 >= len(eps):
            out.append(s)
            continue
        first, second = eps[:end1], eps[end1:]
        for idx, chunk in enumerate((first, second), start=1):
            if not chunk:
                continue
            copy = dict(s)
            copy["name"] = f"{s.get('name')} الموسم {idx}"
            # ★ لا إعادة ترقيم: رقم الحلقة الأصلي هو المرجع (يوافق محتوى الفيديو)
            first_num = min(int(e.get("num") or 0) for e in chunk)
            copy["episodes"] = [dict(e, local_num=(int(e.get("num") or 0) - first_num + 1))
                                for e in chunk]
            copy["season"] = idx
            out.append(copy)
        print(f"   🗂️ {s.get('name')}: قُسّم إلى موسمين ({len(first)} + {len(second)})", flush=True)
    return out


def _build_tg_series(existing_tg, all_series=None):
    if all_series is None:
        all_series = []

    series_list = []
    channel_id = config.CHANNEL_ID.lstrip('@')
    matched = 0

    # ★ كاش مطابقة المستمر — الأعمال التي حُسمت سابقاً لا تستهلك شبكة
    match_cache = _load(TG_MATCH_CACHE, {})
    # ★ زرع أولي من tg_series.json السابق: كل اسم لديه صورة/تصنيف محسومة
    #   يُحفظ عكسياً في الكاش — دورة قادمة لن تلمس الشبكة إطلاقاً لهذه الأسماء
    if not match_cache:
        try:
            prev = _load(TG_SERIES, {}).get("series", [])
            for s in prev:
                p = s.get("poster") or ""
                c = s.get("category") or ""
                if p or c:
                    match_cache[s["name"]] = {"poster": p, "category": c}
            if match_cache:
                _save(TG_MATCH_CACHE, match_cache)
                print(f"   🌱 زُرع الكاش الأولي من tg_series ({len(match_cache)})", flush=True)
        except Exception:
            match_cache = {}
    cache_dirty = False
    # ميزانية البحث الحيّة: عدد الأسماء الجديدة المسموح بفحصها شبكياً في هذه الدورة
    search_budget = TG_SEARCH_BUDGET

    for norm_name, entry in existing_tg.items():
        if isinstance(entry, dict):
            display_name = entry.get("display_name", norm_name)
            episodes = sorted(entry.get("episodes", set()))
            message_ids = entry.get("message_ids", {})
            file_ids = entry.get("file_ids", {})
            sizes = entry.get("sizes", {})
            kind = entry.get("kind", "")
            hint = entry.get("category_hint", "")
        else:
            display_name = norm_name
            episodes = sorted(entry)
            message_ids = {}
            file_ids = {}
            sizes = {}
            kind = ""
            hint = ""

        # ★ مطابقة محلية (بلا شبكة) لاستخراج أدلة الدبلجة/الترجمة من المصدر،
        #   حتى لو كان التصنيف في الكاش قديماً أو خاطئاً.
        offline_match = _find_source_match(display_name, all_series)
        src_hint = _source_hint(offline_match)

        # مطابقة المصدر لجلب poster + category (مع كاش دائم)
        poster = ""
        source_category = ""
        cached = match_cache.get(display_name)
        if cached and (cached.get("poster") or cached.get("category")):
            src_match = cached
        else:
            src_match = None
            if search_budget > 0:
                src_match = _find_source_match_with_search(display_name, all_series)
                if src_match is None:
                    src_match = {"name": display_name, "poster": "", "category": ""}
                search_budget -= 1
                prev = match_cache.get(display_name) or {}
                merged = {"name": display_name,
                          "poster": src_match.get("poster", "") or prev.get("poster", ""),
                          "category": src_match.get("category", "") or prev.get("category", "")}
                if merged != prev:
                    match_cache[display_name] = merged
                    cache_dirty = True
                if merged.get("poster") or merged.get("category"):
                    src_match = merged
                else:
                    src_match = None
        if src_match:
            poster = src_match.get("poster", "") or ""
            source_category = src_match.get("category", "") or ""
            if poster:
                matched += 1
        if not source_category and offline_match:
            source_category = offline_match.get("category", "") or ""

        # ★ تصنيف عربي موحّد (الاسم له الأولوية عند التعارض مع تصنيف المصدر)
        # ★ الأفلام المُلتقطة من التليجرام (kind=movie) تُصنّف أفلاماً صراحةً،
        #   مع وسم اللغة المستخرج من التعليق (مدبلج/مترجم)
        if kind == "movie":
            category = _canonical_category(
                display_name, ("فيلم " + hint).strip(), kind="movie",
                hint=src_hint)
        elif kind == "series":
            category = _canonical_category(
                display_name, source_category, kind="series", hint=src_hint)
        else:
            category = _canonical_category(
                display_name, source_category, hint=src_hint)

        eps_list = []
        for ep in episodes:
            mid = message_ids.get(ep, 0) if isinstance(message_ids, dict) else 0
            fid = file_ids.get(ep, "") if isinstance(file_ids, dict) else ""
            sz = sizes.get(ep, 0) if isinstance(sizes, dict) else 0
            try:
                mid = int(mid or 0)
            except Exception:
                mid = 0
            try:
                sz = int(sz or 0)
            except Exception:
                sz = 0
            eps_list.append({
                "num": ep,
                "url": f"https://t.me/{channel_id}/{mid}" if mid else "",
                "file_id": fid or "",
                "size": sz,
                "mid": mid,
            })

        series_list.append({
            "name": display_name,
            "display_name": display_name,
            "poster": poster,
            "category": category,
            "genre": "",
            "source": "telegram",
            "source_name": ((offline_match or src_match or {}).get("name", "")
                            or display_name),
            "source_category": source_category,
            "source_hint": src_hint,
            "episodes": eps_list,
            "episodes_count": len(eps_list),
        })

    # ★ حاجز أمان: مسح قناة فارغ (فشل جلسة/شبكة) كان يكتب ملفًا فارغًا،
    #   وrebuild_docs يبني منه كتالوجًا فارغًا فيختفي التطبيق.
    if not series_list:
        try:
            _prev = _load(TG_SERIES, {})
            _prev = _prev.get("series", []) if isinstance(_prev, dict) else []
        except Exception:
            _prev = []
        if _prev:
            print(f"   ⛔ مسح القناة رجع فارغًا — الإبقاء على tg_series.json "
                  f"السابق ({len(_prev)} مسلسل)", flush=True)
            return _prev

    _save(TG_SERIES, {
        "series": series_list,
        "built_at": datetime.now(timezone.utc).isoformat(),
    })
    if cache_dirty:
        _save(TG_MATCH_CACHE, match_cache)
    print(f"   ✅ tg_series.json: {len(series_list)} مسلسل "
          f"({matched} مع صور | كاش {len(match_cache)} نقطة)", flush=True)
    return series_list


# ═══════════════════════════════════════════════════════════════
# الخطوة 4: بناء الموقع
# ═══════════════════════════════════════════════════════════════
def _build_site_from_tg():
    print("\n" + "═" * 60, flush=True)
    print("🏗️  [الخطوة 4] بناء الموقع من بيانات Telegram...", flush=True)
    print("═" * 60, flush=True)

    try:
        # ★ البناء الصارم: نص الرسالة على تليجرام هو العمل والرقم (بلا دمج/استنتاج)
        import subprocess as _sp
        for _t in ("tools/build_strict_from_tg.py", "tools/publish_strict.py"):
            _r = _sp.run([sys.executable, _t], capture_output=True, text=True, timeout=1800)
            print((_r.stdout or "").strip()[-400:] or (_r.stderr or "")[-300:], flush=True)
        _sp.run([sys.executable, "-c",
                 "import sys;sys.path.insert(0,'tools');import catalog_rules as R;R.apply_to_docs()"],
                capture_output=True, text=True, timeout=900)
        print("   ✅ تم بناء الموقع", flush=True)
    except Exception as e:
        print(f"   ❌ فشل build_site: {e}", flush=True)
        traceback.print_exc()
        raise


# ══════════════════════════════════════════════════════════════
# ★ التحديث التدريجي للموقع بعد كل حلقة جديدة في قناة التليجرام
# ══════════════════════════════════════════════════════════════
def _register_uploaded_episode(existing_tg, name, ep_num, info):
    """
    يضيف الحلقة المرفوعة إلى بنية existing_tg (نفس بنية telegram_checker:
    display_name / episodes / message_ids / file_ids / sizes) حتى يعكسها الموقع فوراً.
    """
    if existing_tg is None or not name:
        return
    try:
        from telegram_checker import _normalize_name, _match_entry
    except Exception:
        return

    try:
        ep_num = int(ep_num)
    except Exception:
        return

    entry = _match_entry(existing_tg, name)
    if not isinstance(entry, dict):
        key = _normalize_name(name) or name
        entry = {
            "display_name": name,
            "episodes": set(),
            "message_ids": {},
            "file_ids": {},
            "sizes": {},
        }
        existing_tg[key] = entry

    eps = entry.get("episodes")
    if not isinstance(eps, set):
        eps = set(eps or [])
        entry["episodes"] = eps
    eps.add(ep_num)

    for field, val in (
        ("message_ids", info.get("message_id")),
        ("file_ids", info.get("file_id")),
        ("sizes", info.get("size")),
    ):
        d = entry.get(field)
        if not isinstance(d, dict):
            d = {}
            entry[field] = d
        if val is not None:
            d[ep_num] = val


def _should_push():
    """★ يقرر هل ندفع الموقع الآن: كل SITE_PUSH_EVERY حلقة أو كل SITE_PUSH_MIN_SEC.
    الافتراضي = دفع بعد كل حلقة (يحافظ على السلوك السابق)."""
    st = _push_state
    st["episodes"] += 1
    if st["episodes"] >= SITE_PUSH_EVERY:
        return True
    if SITE_PUSH_MIN_SEC > 0 and (time.time() - st["last_ts"]) >= SITE_PUSH_MIN_SEC:
        return True
    return False


def _mark_pushed():
    _push_state["episodes"] = 0
    _push_state["last_ts"] = time.time()


def _publish_site_incremental(existing_tg, all_series=None, label=""):
    """
    ★ المطلوب: تحديث الموقع بعد كل حلقة جديدة في قناة التليجرام.
    يعيد بناء tg_series.json ثم الموقع ثم يدفع docs/ إلى GitHub فوراً.
    """
    tag = f" [{label}]" if label else ""
    try:
        _build_tg_series(existing_tg, all_series or [])
    except Exception as e:
        print(f"   ⚠️ تعذّر تحديث tg_series.json{tag}: {str(e)[:120]}", flush=True)
        return False
    try:
        _build_site_from_tg()
    except Exception as e:
        print(f"   ⚠️ تعذّر إعادة بناء الموقع{tag}: {str(e)[:120]}", flush=True)
        return False

    pushed = _git_push_docs(force=True)
    if pushed:
        print(f"   🌐 تم تحديث الموقع بعد الحلقة الجديدة{tag}", flush=True)
    return pushed


# ═══════════════════════════════════════════════════════════════
# الخطوة 5: ترتيب للتحميل
# ═══════════════════════════════════════════════════════════════
_UPLOADED_IDX = {"sig": None, "index": {}}


def _uploaded_eps_index(uploaded):
    """★ فهرس {اسم مُطبَّع: {أرقام الحلقات}} يُبنى مرة واحدة.

    كان كل نداء يمرّ على كل مفاتيح uploaded.json ويُطبّع كل اسم (O(n) مع
    مُطبِّع مكلف) لكل مسلسل على حدة ⇒ ٣٠٠٠ × ٢٠٠٠٠ عملية تطبيع = ساعات.
    """
    sig = (id(uploaded), len(uploaded))
    if _UPLOADED_IDX["sig"] == sig:
        return _UPLOADED_IDX["index"]
    index = {}
    for k in list(uploaded.keys()):
        if "|ep" not in k:
            continue
        kname, ep_s = k.rsplit("|ep", 1)
        if not ep_s.isdigit():
            continue
        num = int(ep_s)
        for key in (_norm(kname), _base_norm(kname)):
            if key:
                index.setdefault(key, set()).add(num)
    _UPLOADED_IDX["sig"] = sig
    _UPLOADED_IDX["index"] = index
    return index


def _series_channel_eps(existing_tg, uploaded, name):
    """★ الحلقات المرفوعة بالفعل للمسلسل (من فحص التليجرام + uploaded.json)."""
    eps = set()
    if existing_tg:
        entry = _tg_match_entry(existing_tg, name)
        if entry is not None:
            eps |= {int(x) for x in _tg_episodes_set(entry) if str(x).isdigit()}
        else:
            bn = _base_norm(name)
            for k, val in existing_tg.items():
                if isinstance(val, dict):
                    disp = val.get("display_name", k)
                    if _base_norm(k) == bn or _base_norm(disp) == bn:
                        eps |= {int(x) for x in _tg_episodes_set(val) if str(x).isdigit()}
                        break

    if uploaded:
        idx = _uploaded_eps_index(uploaded)
        for key in (_norm(name), _base_norm(name)):
            if key:
                got = idx.get(key)
                if got:
                    eps |= got
    return eps


def _merge_incomplete_telegram_series(all_series, existing_tg, state, uploaded):
    """
    ★ دمج المسلسلات الناقصة من التليجرام:
    يضمن عدم تفويت أي مسلسل مرفوع جزئياً على القنوات حتى لو كان في صفحات قديمة من المصادر.
    """
    if not existing_tg:
        return all_series

    existing_in_all = set()
    for s in all_series:
        n = s.get("name", "")
        existing_in_all.add(_norm(n))
        existing_in_all.add(_base_norm(n))

    cached_series = (state or {}).get("series", [])
    cached_map = {}
    for s in cached_series:
        sn = s.get("name", "")
        cached_map.setdefault(_norm(sn), s)
        cached_map.setdefault(_base_norm(sn), s)

    added = 0
    merged = list(all_series)

    for key, entry in existing_tg.items():
        if not isinstance(entry, dict):
            continue
        display_name = entry.get("display_name", key)
        have = _series_channel_eps(existing_tg, uploaded, display_name)
        if not have:
            continue

        norm_name = _norm(display_name)
        base_name = _base_norm(display_name)

        cached_item = cached_map.get(norm_name) or cached_map.get(base_name)
        if cached_item:
            c_eps = {e.get("num") for e in cached_item.get("episodes", []) if e.get("num")}
            missing = c_eps - have
            if missing:
                if norm_name not in existing_in_all and base_name not in existing_in_all:
                    item_copy = dict(cached_item)
                    item_copy["_src"] = item_copy.get("source", "cached")
                    merged.append(item_copy)
                    existing_in_all.add(norm_name)
                    existing_in_all.add(base_name)
                    added += 1

    if added > 0:
        print(f"   🔄 استعادة {added} مسلسل ناقص من الأرشيف لإكمال حلقاته", flush=True)

    return merged


def _sort_for_download(all_series, existing_tg=None, uploaded=None):
    """
    ★ ترتيب التنزيل (طلب المستخدم):
        1) أولاً: إكمال الحلقات الناقصة لمسلسلات مرفوعة بالفعل على القنوات
           (تركي ← عربي ← الباقي).
        2) ثم: باقي الأعمال (تركي ← عربي ← الباقي).
    """

    # ★ أولويات يدوية من لوحة التحكم (data/sources.json → priority_works)
    _prio_names = set()
    try:
        import json as _j
        _pw = (_j.load(open(str(DATA_DIR / "sources.json"), encoding="utf-8")) or {}).get("priority_works") or []
        _prio_names = {(_n.get("name") or "").strip() for _n in _pw if (_n.get("status") or "pending") in ("pending","queued")}
        _prio_names.discard("")
    except Exception:
        _prio_names = set()

    def info(s):
        name = s.get("name", "")
        src_eps = {e.get("num") for e in s.get("episodes", []) if e.get("num")}
        have = _series_channel_eps(existing_tg, uploaded, name)
        missing = src_eps - have
        on_channel = len(have) > 0
        incomplete = on_channel and len(missing) > 0
        return name, src_eps, have, missing, on_channel, incomplete

    meta = {id(s): info(s) for s in all_series}

    def sort_key(s):
        name, src_eps, have, missing, on_channel, incomplete = meta[id(s)]
        # ★ نسبة النقص: عمل ينقصه موسم كامل (مثلاً 31/34) يتقدّم قبل عمل ينقصه 5/80
        ratio = (len(missing) / max(1, len(src_eps))) if incomplete else 0.0
        manual = 0 if (name or "").strip() in _prio_names else 1
        return (
            manual,                                 # ★ أولوية يدوية من لوحة التحكم
            0 if incomplete else 1,                 # الناقصة أولاً
            -round(ratio, 2),                       # الأكثر نقصًا أولاً
            config.completion_priority(s),          # تركي ← عربي ← الباقي
            SOURCE_ORDER.get(s.get("_src", "z"), 9),
            name,
        )


    all_series.sort(key=sort_key)

    # ★ ترتيب تبادلي (Round-Robin) بين التصنيفات: في كل مرة نأخذ عملاً واحداً
    #   من تصنيف مختلف بالتناوب (طلب المالك: مسلسل واحد من كل تصنيف بالتبادل).
    def _rr_interleave(items):
        if not items:
            return items
        def _cat_of(s):
            c = (s.get("category") or s.get("source_category") or "").strip()
            if c:
                return c
            try:
                return _canonical_category(s.get("name",""), s.get("source_category",""),
                                           hint=_source_hint(s)) or "غير مصنف"
            except Exception:
                return "غير مصنف"
        preferred = [
            "مسلسلات تركية مدبلجة", "مسلسلات كورية مدبلجة",
            "أفلام عربية", "أفلام أجنبية مدبلجة",
            "مسلسلات عربية", "مسلسلات هندية مدبلجة",
            "مسلسلات تركية مترجمة", "أفلام أجنبية مترجمة",
        ]
        buckets = {}
        order_seen = []
        for s in items:
            c = _cat_of(s)
            if c not in buckets:
                buckets[c] = []
                order_seen.append(c)
        for s in items:
            buckets[_cat_of(s)].append(s)
        cat_order = [c for c in preferred if c in buckets] + [c for c in order_seen if c not in preferred]
        out = []
        idx = {c: 0 for c in cat_order}
        active = True
        while active:
            active = False
            for c in cat_order:
                i = idx[c]
                if i < len(buckets[c]):
                    out.append(buckets[c][i])
                    idx[c] = i + 1
                    active = True
        return out

    if os.environ.get("ROUND_ROBIN_CATEGORIES", "true").lower() != "false":
        all_series = _rr_interleave(all_series)

    incomplete_list = [s for s in all_series if meta[id(s)][5]]
    new_list = [s for s in all_series if not meta[id(s)][5]]

    cp_counts = {1: 0, 2: 0, 3: 0}
    for s in all_series:
        cp = config.completion_priority(s)
        cp_counts[cp] = cp_counts.get(cp, 0) + 1

    print(f"\n\U0001F4CA إجمالي: {len(all_series)} عمل", flush=True)
    print(f"   \U0001F527 مسلسلات ناقصة (مرفوعة جزئياً): {len(incomplete_list)}", flush=True)
    print(f"   \U0001F195 باقي الأعمال: {len(new_list)}", flush=True)
    print(f"   ── الأولوية: تركي={cp_counts.get(1, 0)} | عربي={cp_counts.get(2, 0)} | الباقي={cp_counts.get(3, 0)}", flush=True)

    if incomplete_list:
        print(f"\n   \U0001F527 ★ قائمة الإكمال (أولاً) — {len(incomplete_list)} مسلسل:", flush=True)
        for s in incomplete_list[:60]:
            name, src_eps, have, missing, on_channel, incomplete = meta[id(s)]
            miss = sorted(m for m in missing if m)
            shown = ", ".join(str(m) for m in miss[:12])
            more = f" (+{len(miss) - 12})" if len(miss) > 12 else ""
            tier = {1: "تركي", 2: "عربي", 3: "الباقي"}.get(config.completion_priority(s), "?")
            print(f"      · [{tier}] {name} — ناقص {len(miss)}/{len(src_eps)}: {shown}{more}", flush=True)
        print(flush=True)

    return all_series


def _uploaded_urls(uploaded):
    """★ روابط الحلقات المرفوعة فعليًا (لمنع رفع نفس الحلقة باسم عمل آخر)."""
    out = set()
    for v in uploaded.values():
        if isinstance(v, dict) and v.get("done"):
            u = (v.get("url") or "").strip()
            if u:
                out.add(u)
    return out


def _filter_new_episodes(series, existing_tg, uploaded, skipped_log):
    name = series.get("name", "")
    eps = series.get("episodes", [])
    new_eps = []
    newly_marked = []
    done_urls = _uploaded_urls(uploaded)   # ★ منع التكرار بين أسماء العمل المختلفة

    try:
        import blocklist as _blk
    except Exception:
        _blk = None

    for e in eps:
        n = e.get("num", 0)
        if not n:
            continue
        local_key = f"{name}|ep{n}"

        if local_key in uploaded or _dedup.is_done(
                uploaded, name, n, e.get("url", "")):
            # ★ الهوية الموحّدة تمنع إعادة إدراج حلقة رُفعت باسم عمل مختلف
            #   أو بعد تعارض git push أعاد نسخة قديمة من uploaded.json.
            continue

        # ★ قائمة منع: صفحة المصدر نفسها خاطئة (حلقة مكرّرة برقم جديد)
        if _blk is not None and _blk.is_blocked(e.get("url", ""), local_key,
                                                name=name, num=n):
            skipped_log.setdefault(name, []).append({
                "episode": n, "reason": "blocked",
                "why": _blk.reason_for(e.get("url", ""), local_key,
                                       name=name, num=n),
            })
            continue

        if existing_tg and is_episode_uploaded(existing_tg, name, n):
            # ★ نسجّل file_id/size/mid حتى تكون الحلقة قابلة للبث مباشرة من التليجرام
            uploaded[local_key] = {
                "url": e.get("url", ""),
                "done": True,
                "source": "telegram",
                "message_id": get_message_id(existing_tg, name, n),
                "file_id": get_file_id(existing_tg, name, n),
                "size": get_size(existing_tg, name, n),
            }
            newly_marked.append(local_key)
            continue

        if not e.get("url"):
            skipped_log.setdefault(name, []).append({
                "episode": n,
                "reason": "no_url",
            })
            continue

        # ★ نفس رابط الحلقة مرفوع بالفعل تحت اسم آخر (قصة عشق/مدبلج/جزء 2)
        if e.get("url", "").strip() in done_urls:
            uploaded[local_key] = {
                "url": e.get("url", ""), "done": True, "source": "dup_url",
                "message_id": 0, "file_id": "", "size": 0,
            }
            newly_marked.append(local_key)
            continue

        new_eps.append(e)

    all_eps = [
        {
            "num": e.get("num"),
            "url": uploaded.get(f"{name}|ep{e.get('num')}", {}).get(
                "url", e.get("url", "")
            ),
        }
        for e in eps
    ]

    return new_eps, all_eps, newly_marked


# ═══════════════════════════════════════════════════════════════
# معالجة مسلسل
# ═══════════════════════════════════════════════════════════════
async def _process_series(series, existing_tg, uploaded, skipped_log, all_series=None):
    name = series.get("name", "")
    src = series.get("_src", "?")
    poster = series.get("poster", "")
    genre = series.get("genre", "")

    new_eps, all_eps, newly_marked = _filter_new_episodes(
        series, existing_tg, uploaded, skipped_log
    )

    if newly_marked:
        print(f"   🎯 [{src}] {name}: {len(newly_marked)} حلقة موجودة على Telegram",
              flush=True)

    if not new_eps:
        return {
            "name": name,
            "poster": poster,
            "genre": genre,
            "source": src,
            "episodes": all_eps,
            "episodes_count": len(all_eps),
        }

    new_eps.sort(key=lambda e: int(e.get("num", 0)))
    nums = [e.get("num") for e in new_eps]

    print(f"\n{'═' * 60}", flush=True)
    print(f"📺 [{src}] {name}", flush=True)
    print(f"   🆕 {len(new_eps)}/{len(all_eps)} حلقة جديدة", flush=True)
    print(f"   🔢 الأرقام: {nums[:20]}{'...' if len(nums) > 20 else ''}",
          flush=True)
    print(f"{'═' * 60}", flush=True)

    if name in skipped_log and skipped_log[name]:
        skipped_nums = [s["episode"] for s in skipped_log[name]]
        print(f"   ⚠️  حلقات بدون URL: {skipped_nums}", flush=True)

    ok_count = 0

    for ep in new_eps:
        n = ep.get("num", 0)
        u = ep.get("url", "")

        print(f"\n   ── الحلقة {n} ──", flush=True)

        # ★ التحميل: في خيط منفصل حتى لا يحجب الحلقة الرئيسية (يسمح بالتوازي بين المسلسلات)
        try:
            r = await asyncio.to_thread(
                download_episode, name, n, u, "series", None, ep.get("urls"),
            )
        except Exception as e:
            print(f"   ⚠️ استثناء في تحميل الحلقة {n}: {str(e)[:150]}", flush=True)
            r = None

        if not r or not Path(r).exists():
            print(f"   ⚠️ فشل تحميل الحلقة {n} — تخطّي ومتابعة", flush=True)
            skipped_log.setdefault(name, []).append({
                "episode": n, "reason": "download_failed",
            })
            continue

        # ★ الرفع: عند فشل حلقة نُسجّل ونتابع
        try:
            info = await uploader.upload(
                file_path=r,
                item_name=name,
                media_type="series",
                part_number=n,
            )
        except Exception as e:
            print(f"   ⚠️ فشل رفع الحلقة {n}: {str(e)[:150]}", flush=True)
            skipped_log.setdefault(name, []).append({
                "episode": n, "reason": "upload_failed",
            })
            continue

        uploaded[f"{name}|ep{n}"] = {
            "url": u,
            "done": True,
            "message_id": info.get("message_id"),
            "file_id": info.get("file_id"),
            "size": info.get("size"),
            "at": datetime.now(timezone.utc).isoformat(),
        }
        ok_count += 1
        print(f"   ✅ تمت + رُفعت (msg={info.get('message_id')})", flush=True)

        # ★ المطلوب: تحديث الموقع فوراً بعد كل حلقة جديدة في القناة
        try:
            _register_uploaded_episode(existing_tg, name, n, info)
            _save(UPLOADED, uploaded)
            # ★ دفع الموقع (مُجمَّع اختيارياً) + قفل لتفادي تعارض git عند التوازي
            if _should_push():
                with _PUSH_LOCK:
                    _publish_site_incremental(
                        existing_tg, all_series, label=f"{name} — حلقة {n}"
                    )
                _mark_pushed()
        except Exception as e:
            print(f"   ⚠️ تعذّر التحديث التدريجي للموقع: {str(e)[:150]}", flush=True)

    return {
        "name": name,
        "poster": poster,
        "genre": genre,
        "source": src,
        "episodes": all_eps,
        "episodes_count": len(all_eps),
        "is_new": ok_count > 0,
    }


# ═══════════════════════════════════════════════════════════════
# Main
# ═══════════════════════════════════════════════════════════════

# ═══════════════════════════════════════════════════════════════
# حراسة الخطوات / فحص المصادر
# ═══════════════════════════════════════════════════════════════
async def _run_step_guarded(name, fn, *args, timeout_s=None, retries=1, default=None, **kwargs):
    """يشغّل خطوة مع مهلة قصوى وإعادة محاولة واحدة عند التعليق/التجاوز."""
    timeout_s = int(timeout_s or getattr(config, "STEP_TIMEOUT_S", 600) or 600)
    last_err = None
    for attempt in range(1, retries + 2):
        try:
            print(f"⏱️  [{name}] بدء (مهلة {timeout_s}ث، محاولة {attempt}/{retries+1})", flush=True)
            if asyncio.iscoroutinefunction(fn):
                coro = fn(*args, **kwargs)
            else:
                coro = asyncio.to_thread(fn, *args, **kwargs)
            res = await asyncio.wait_for(coro, timeout=timeout_s)
            print(f"✅ [{name}] اكتملت", flush=True)
            return res
        except asyncio.TimeoutError:
            last_err = f"timeout>{timeout_s}s"
            print(f"⚠️ [{name}] تجاوزت {timeout_s}ث — {'إعادة محاولة' if attempt <= retries else 'تخطي'}", flush=True)
        except Exception as e:
            last_err = f"{e.__class__.__name__}: {str(e)[:180]}"
            print(f"⚠️ [{name}] خطأ: {last_err} — {'إعادة محاولة' if attempt <= retries else 'تخطي'}", flush=True)
        await asyncio.sleep(2)
    print(f"❌ [{name}] فشلت بعد المحاولات: {last_err}", flush=True)
    return default


def _probe_source(src):
    """فحص سريع للمصدر: هل يستجيب بدون 403/404 واضح؟"""
    try:
        from curl_cffi import requests as cffi
    except Exception:
        return True, "no_curl_cffi"
    base_map = {
        "u3seq": [getattr(config, "SOURCE_BASE_URL", "https://u.3seq.cam")],
        "yam": [getattr(config, "YAM_BASE_URL", "https://yam.ahwaktv.net")],
        "egybest": [getattr(config, "EGYBEST_BASE_URL", "https://egybesstt.baby")],
        "larooza": [getattr(config, "LAROOZA_BASE_URL", "https://laroza1.cyou"),
                    "https://laroza-tv.lat", "https://laroza1.study"],
        "shahid4u": [getattr(config, "SHAHID4U_BASE_URL", "https://shahid4u.bid"),
                     "https://shahed4u.here", "https://shahid4u.link",
                     "https://shahid4u.day"],
        "cima4u": [getattr(config, "CIMA4U_BASE_URL", "https://cima4u.college"),
                   "https://cima4u.media", "https://cima4u.mov"],
    }
    candidates = [u.rstrip("/") + "/" for u in base_map.get(src, []) if u]
    if not candidates:
        return True, "no_base"
    timeout = int(getattr(config, "SOURCE_PROBE_TIMEOUT", 20) or 20)
    headers = {"User-Agent": "Mozilla/5.0", "Accept-Language": "ar,en;q=0.9"}
    last = "probe_failed"
    for url in candidates:
        for imp in ("chrome124", "chrome120", "safari17_0"):
            for verify in (True, False):
                try:
                    r = cffi.get(url, headers=headers, impersonate=imp,
                                 timeout=timeout, verify=verify, allow_redirects=True)
                    code = getattr(r, "status_code", 0) or 0
                    text = getattr(r, "text", "") or ""
                    body = text[:200].lower()
                    if code in (403, 404, 410):
                        last = f"http_{code}"
                        continue
                    if code >= 200 and code < 400:
                        # صفحة JS/إعلانات ليست محتوى حقيقياً (المصادر الجديدة)
                        if src in ("shahid4u", "cima4u", "larooza") and (
                                len(text) < 20000 or "redirecting..." in body):
                            last = "js_redirect"
                            continue
                        if "access denied" in body or "forbidden" in body:
                            last = "forbidden_body"
                            continue
                        return True, f"http_{code}"
                    last = f"http_{code}"
                except Exception:
                    continue
    return False, last


def _filter_healthy_sources(sources):
    ok = []
    for src in sources:
        healthy, reason = _probe_source(src)
        if healthy:
            print(f"   ✅ مصدر جاهز: {src} ({reason})", flush=True)
            ok.append(src)
        else:
            print(f"   ⛔ تخطي مصدر غير متاح: {src} ({reason})", flush=True)
    return ok

async def _main_async(clean=False):
    print("╔" + "═" * 58 + "╗")
    print("║" + " " * 9 + "شوف — Shoof Automation v3.5" + " " * 17 + "║")
    print("╚" + "═" * 58 + "╝", flush=True)

    try:
        config.validate()
        print("✅ الإعدادات صحيحة", flush=True)
    except Exception as e:
        print(f"❌ {e}")
        return 1

    if clean:
        _clean_all()

    # ═══ 1) فحص Telegram ═══
    existing_tg = await _run_step_guarded('scan_telegram', _scan_telegram, timeout_s=getattr(config,'STEP_TIMEOUT_S',600), retries=1, default={})

    # ═══ 2) زحف المصادر (للصور) ═══
    all_series = await _run_step_guarded('scrape_sources', _scrape_sources, timeout_s=max(600,int(getattr(config,'STEP_TIMEOUT_S',600)*2)), retries=1, default=[])
    if not all_series:
        print("⚠️ لا مسلسلات من المصادر — الموقع سيبني بدون صور", flush=True)

    # ═══ 3) بناء tg_series.json مع الصور ═══
    print("\n" + "═" * 60, flush=True)
    print("🏗️  [الخطوة 3] بناء tg_series.json...", flush=True)
    print("═" * 60, flush=True)
    await _run_step_guarded('build_tg_series', _build_tg_series, existing_tg, all_series, timeout_s=getattr(config,'STEP_TIMEOUT_S',600), retries=1, default=None)

    # ═══ 4) بناء الموقع ═══
    await _run_step_guarded('build_site', _build_site_from_tg, timeout_s=getattr(config,'STEP_TIMEOUT_S',600), retries=1, default=None)

    # ═══ 4.5) ★★★ Push وسيط — الموقع يصبح live فوراً ═══
    print("\n" + "═" * 60, flush=True)
    print("📤 [الخطوة 4.5] دفع الموقع إلى GitHub فوراً...", flush=True)
    print("═" * 60, flush=True)
    await _run_step_guarded('git_push_docs', _git_push_docs, force=True, timeout_s=300, retries=1, default=None)

    # ★ تخطّي التنزيل عند التشغيل على Railway (التنزيل مُدار على GitHub Actions)
    if os.environ.get("SKIP_DOWNLOAD", "").lower() == "true":
        print("⏭️  SKIP_DOWNLOAD=true — تخطّي التنزيل/الرفع (مُدار على GitHub)",
              flush=True)
        return 0

    # ═══ 5) ترتيب للتحميل ═══
    # ★ نحمّل الحالة المرفوعة قبل الترتيب حتى نعرف المسلسلات الناقصة على القنوات
    state = _load(STATE, {"series": []})
    uploaded = _load(UPLOADED, {})
    skipped_log = _load(SKIPPED_LOG, {})

    # ★ دمج وإدراج مسلسلات التليجرام الناقصة أولاً لضمان إكمالها
    all_series = _merge_incomplete_telegram_series(all_series, existing_tg, state, uploaded)

    if all_series:
        all_series = _sort_for_download(all_series, existing_tg, uploaded)

    print(
        f"\n💾 محلي: {len(state.get('series', []))} مسلسل | "
        f"📤 {len(uploaded)} حلقة مُسجّلة",
        flush=True,
    )

    if not all_series:
        print("\n⚠️ لا مصادر — توقف بعد بناء الموقع", flush=True)
        return 0

    # بناء out_series للمصادر
    out_series = []
    for series in all_series:
        name = series.get("name", "")
        eps = series.get("episodes", [])
        all_eps = [
            {"num": e.get("num"),
             "url": uploaded.get(f"{name}|ep{e.get('num')}", {}).get(
                 "url", e.get("url", ""))}
            for e in eps
        ]
        out_series.append({
            "name": name,
            "poster": series.get("poster", ""),
            "genre": series.get("genre", ""),
            # ★ نحفظ التصنيف حتى لا يُفقد بين التشغيلات (كان يُحذف سابقاً)
            "category": series.get("category", ""),
            "source": series.get("_src", "?"),
            "episodes": all_eps,
            "episodes_count": len(all_eps),
        })

    _save(STATE, {
        "series": out_series,
        "last_update": datetime.now(timezone.utc).isoformat(),
    })

    # ═══ 6) تنزيل + رفع (عمل واحد، دفعات 5، استئناف/تدوير تصنيفات) ═══
    print("\n" + "═" * 60, flush=True)
    print("⬇️  [الخطوة 6] تنزيل + ضغط + رفع (دفعات=5، عمل واحد في كل مرة)...", flush=True)
    print("═" * 60, flush=True)

    if PSTATE and PSTATE.is_paused_manual():
        print("⏸️  خط التشغيل متوقف يدويًا — تخطي خطوة التنزيل/الرفع.", flush=True)
        return 0

    await uploader.start()

    start = time.time()
    max_sec = config.MAX_RUNTIME_SECONDS
    ok_total = 0
    batch_size = 5
    series_index = {s["name"]: i for i, s in enumerate(out_series)}
    per_source_batch = int(getattr(config, "PER_SOURCE_BATCH", 10) or 10)
    source_batch_counts = {}  # src -> episodes selected this run

    def _take_source_quota(src, n=1):
        src = (src or "unknown").strip() or "unknown"
        used = int(source_batch_counts.get(src, 0))
        if used >= per_source_batch:
            return False
        source_batch_counts[src] = used + n
        return True

    def _series_category(s):
        c = (s.get("category") or s.get("source_category") or "").strip()
        if c:
            return c
        try:
            return _canonical_category(s.get("name", ""), s.get("source_category", ""), hint=_source_hint(s)) or "غير مصنف"
        except Exception:
            return "غير مصنف"

    def _pending_for(series):
        # يحدّث uploaded/skipped عبر منطق التصفية الحالي (يشمل الموجود على تليجرام/روابط مكررة/بدون URL)
        new_eps, all_eps, newly_marked = _filter_new_episodes(series, existing_tg, uploaded, skipped_log)
        if newly_marked:
            # حفظ ما وُسِم كموجود على تليجرام
            _save(UPLOADED, uploaded)
        # استبعاد المحظور/غير القابل
        try:
            import blocklist as _blk
        except Exception:
            _blk = None
        filtered = []
        for ep in (new_eps or []):
            n = ep.get("num", 0)
            u = ep.get("url", "")
            if not n or not u:
                continue
            local_key = f"{series.get('name','')}|ep{n}"
            if _blk is not None and _blk.is_blocked(u, local_key, name=series.get('name',''), num=n):
                continue
            filtered.append(ep)
        filtered.sort(key=lambda e: int(e.get("num", 0)))
        return filtered, all_eps

    def _is_work_complete(series):
        pend, _ = _pending_for(series)
        return len(pend) == 0

    def _is_work_blocked_by_failures(name, cat=""):
        if not PSTATE:
            return False
        try:
            pst = PSTATE.load_state()
            blocked = PSTATE.work_blocked(pst, name, cat, reset=True)
            if blocked:
                return True
            # إن صُنّف العمل كـ skipped قبل التحديث نحفظ إعادة التنشيط فورًا
            ent = ((pst.get("work_status") or {}).get(PSTATE.work_key(name, cat)) or {})
            if ent.pop("cooldown_reset_at", None):
                PSTATE.save_state(pst)
        except Exception:
            return False
        return False
    def _pick_active_work():
        # يحترم العمل النشط إن وجد ولم يكتمل
        if PSTATE:
            pst = PSTATE.load_state()
            aw = pst.get("active_work") or {}
            aw_name = (aw.get("name") or "").strip() if isinstance(aw, dict) else ""
            if aw_name:
                for s in all_series:
                    if s.get("name") == aw_name and not _is_work_complete(s):
                        if not _is_work_blocked_by_failures(s.get('name',''), _series_category(s)):
                            return s, pst
                        # علّم كمتخطّى وأفرغ العمل النشط
                        try:
                            wkey = PSTATE.work_key(s.get('name',''), _series_category(s))
                            ent = PSTATE.get_work_entry(pst, wkey)
                            if ent.get('status') not in ('skipped_download_failures','skipped_upload_failures'):
                                ent['status'] = 'skipped_download_failures'
                                ent['skipped_at'] = PSTATE.now_iso()
                            PSTATE.advance_category_cursor(pst)
                            pst['active_work'] = None
                            PSTATE.save_state(pst)
                        except Exception:
                            pass
                        break
                # العمل النشط اكتمل/اختفى
                if aw_name:
                    # ثبّت اكتمالاً وانتقل للتصنيف التالي
                    for s in all_series:
                        if s.get("name") == aw_name:
                            cat = _series_category(s)
                            wkey = PSTATE.work_key(aw_name, cat)
                            ent = PSTATE.get_work_entry(pst, wkey)
                            ent["status"] = "completed"; ent["completed_at"] = PSTATE.now_iso()
                            PSTATE.advance_category_cursor(pst)
                            pst["active_work"] = None
                            PSTATE.save_state(pst)
                            break
            # اختيار عمل جديد حسب تدوير التصنيفات مع الحفاظ على ترتيب الأولوية داخل التصنيف
            order = pst.get("category_order") or PSTATE.DEFAULT_CATEGORY_ORDER
            start_idx = int(pst.get("category_cursor") or 0) % (len(order) or 1)
            for step in range(len(order) or 1):
                ci = (start_idx + step) % (len(order) or 1)
                target_cat = (order[ci] or "").strip() if order else ""
                for s in all_series:
                    scat = _series_category(s)
                    if target_cat and scat != target_cat:
                        continue
                    if _is_work_complete(s):
                        continue
                    if _is_work_blocked_by_failures(s.get('name',''), scat):
                        continue
                    pst["category_cursor"] = ci
                    pst["active_work"] = {"name": s.get("name", ""), "category": scat, "key": PSTATE.work_key(s.get("name", ""), scat)}
                    PSTATE.save_state(pst)
                    return s, pst
            # fallback: أول عمل غير مكتمل وغير محظور بالفشل المتكرر
            for s in all_series:
                if _is_work_complete(s):
                    continue
                scat = _series_category(s)
                if _is_work_blocked_by_failures(s.get('name',''), scat):
                    continue
                pst["active_work"] = {"name": s.get("name", ""), "category": scat, "key": PSTATE.work_key(s.get("name", ""), scat)}
                PSTATE.save_state(pst)
                return s, pst
            return None, pst
        else:
            for s in all_series:
                if not _is_work_complete(s):
                    return s, {}
            return None, {}

    def _alt_urls_for(work_name, num, primary_url=""):
        """يجمع روابط بديلة لنفس الحلقة من كل المصادر المتاحة (بحث عن رابط جديد/بديل)."""
        urls = []
        def add(u):
            u = (u or "").strip()
            if u and u not in urls:
                urls.append(u)
        add(primary_url)
        nn = _norm(work_name); bn = _base_norm(work_name)
        for s in (all_series or []):
            sn = s.get('name', '')
            if not sn:
                continue
            if _norm(sn) != nn and _base_norm(sn) != bn:
                continue
            for e in (s.get('episodes') or []):
                try:
                    if int(e.get('num') or 0) != int(num):
                        continue
                except Exception:
                    continue
                add(e.get('url'))
                for exu in (e.get('urls') or []):
                    add(exu)
        return urls

    async def _process_active_work(series):
        nonlocal ok_total
        name = series.get("name", "")
        src = series.get("_src", "?")
        poster = series.get("poster", "")
        genre = series.get("genre", "")
        scat = _series_category(series)
        print(f"\n{'═'*60}\n🎯 العمل النشط: [{src}] {name}\n   التصنيف: {scat or '—'} | دفعة: {batch_size}\n{'═'*60}", flush=True)
        if not poster:
            print(f"   ⚠️ تنبيه: لا بوستر مسجل لـ «{name}» — المتابعة مع البيانات المتاحة.", flush=True)

        upload_fail_count = 0
        download_fail_count = 0
        if PSTATE:
            try:
                pst = PSTATE.load_state(); wkey = PSTATE.work_key(name, scat)
                ent = PSTATE.get_work_entry(pst, wkey)
                upload_fail_count = int(ent.get('upload_fail_count') or 0)
                download_fail_count = int(ent.get('download_fail_count') or 0)
            except Exception:
                upload_fail_count = 0
                download_fail_count = 0

        def _bump_upload_fail(reason="upload_failed"):
            nonlocal upload_fail_count
            upload_fail_count += 1
            if PSTATE:
                try:
                    pst = PSTATE.load_state(); wkey = PSTATE.work_key(name, scat)
                    ent = PSTATE.get_work_entry(pst, wkey)
                    ent['upload_fail_count'] = upload_fail_count
                    ent['last_upload_fail_at'] = PSTATE.now_iso()
                    ent['last_upload_fail_reason'] = str(reason)[:200]
                    PSTATE.save_state(pst)
                except Exception:
                    pass
            return upload_fail_count

        while True:
            if PSTATE and PSTATE.is_paused_manual():
                print("⏸️  إيقاف يدوي — حفظ الحالة والخروج.", flush=True)
                return "paused"
            if time.time() - start > max_sec:
                print("⏰ بلغنا الحد الزمني — حفظ الحالة للاستئناف لاحقاً.", flush=True)
                return "timeout"

            pending, all_eps = _pending_for(series)
            idx = series_index.get(name)
            if idx is not None:
                out_series[idx]["episodes"] = all_eps
                out_series[idx]["episodes_count"] = len(all_eps)

            # حدّ لكل مصدر (PER_SOURCE_BATCH) في الدورة
            src_name = (series.get('_src') or series.get('source') or 'unknown')
            src_used = int(source_batch_counts.get(src_name, 0))
            src_left = max(0, per_source_batch - src_used)
            if src_left <= 0:
                print(f"   ⏭️  تم بلوغ حد المصدر {src_name} ({per_source_batch} حلقة/دورة) — الانتقال للعمل التالي.", flush=True)
                return "move_next"
            if pending:
                pending = pending[:src_left]

            if not pending:
                print(f"✅ اكتمل العمل: {name}", flush=True)
                if PSTATE:
                    pst = PSTATE.load_state()
                    wkey = PSTATE.work_key(name, scat)
                    ent = PSTATE.get_work_entry(pst, wkey)
                    ent["status"] = "completed"; ent["completed_at"] = PSTATE.now_iso()
                    ent.pop('upload_fail_count', None)
                    PSTATE.advance_category_cursor(pst)
                    pst["active_work"] = None
                    PSTATE.save_state(pst)
                _save(STATE, {"series": out_series, "last_update": datetime.now(timezone.utc).isoformat()})
                _save(UPLOADED, uploaded); _save(SKIPPED_LOG, skipped_log)
                try:
                    with _PUSH_LOCK:
                        _publish_site_incremental(existing_tg, all_series, label=f"اكتمل: {name}")
                    _mark_pushed()
                except Exception:
                    pass
                return "completed"

            batch = pending[:batch_size]
            src_name = (series.get('_src') or series.get('source') or 'unknown')
            source_batch_counts[src_name] = int(source_batch_counts.get(src_name, 0)) + len(batch)
            nums = [ep.get("num") for ep in batch]
            print(f"\n📦 دفعة {name}: {nums} (متبقٍ {max(0,len(pending)-len(batch))} بعد الدفعة) | حصة مصدر {src_name}: {source_batch_counts[src_name]}/{per_source_batch}", flush=True)

            downloaded = []  # (ep, path)
            for ep in batch:
                if PSTATE and PSTATE.is_paused_manual():
                    return "paused"
                if time.time() - start > max_sec:
                    return "timeout"
                n = ep.get("num", 0); u = ep.get("url", "")
                print(f"\n   ── الحلقة {n} (تنزيل) ──", flush=True)
                cand_urls = _alt_urls_for(name, n, u)
                if len(cand_urls) > 1:
                    print(f"   🔎 روابط بديلة متاحة لهذه الحلقة: {len(cand_urls)}", flush=True)
                try:
                    r = await asyncio.wait_for(
                        asyncio.to_thread(download_episode, name, n, cand_urls[0] if cand_urls else u, "series", None, cand_urls[1:] if len(cand_urls) > 1 else ep.get("urls")),
                        timeout=int(os.environ.get("DL_TIMEOUT_S", "900") or "900"),
                    )
                except asyncio.TimeoutError:
                    print(f"   ⏱️ تجاوز مهلة تحميل الحلقة {n} — تخطٍّ", flush=True)
                    r = None
                except Exception as ex:
                    print(f"   ⚠️ استثناء في تحميل الحلقة {n}: {str(ex)[:150]}", flush=True)
                    r = None
                if not r or not Path(r).exists():
                    print(f"   ⚠️ فشل تحميل الحلقة {n} — تخطّي ومتابعة (سيُبحث عن روابط أحدث في الدورات/المصادر القادمة).", flush=True)
                    skipped_log.setdefault(name, []).append({"episode": n, "reason": "download_failed"})
                    _save(SKIPPED_LOG, skipped_log)
                    dl_fails = 0
                    if PSTATE:
                        pst = PSTATE.load_state(); wkey = PSTATE.work_key(name, scat)
                        rec = PSTATE.mark_episode(pst, wkey, n, "failed", "download_failed")
                        try:
                            rec['attempts'] = int(rec.get('attempts') or 0) + 1
                        except Exception:
                            rec['attempts'] = 1
                        # update stored episode rec with attempts
                        ent = PSTATE.get_work_entry(pst, wkey)
                        ent.setdefault('episodes', {})[str(int(n))] = rec
                        ent['download_fail_count'] = int(ent.get('download_fail_count') or 0) + 1
                        ent['last_download_fail_at'] = PSTATE.now_iso()
                        dl_fails = int(ent['download_fail_count'])
                        PSTATE.save_state(pst)
                    if dl_fails >= 3:
                        print(f"   ⏭️  فشل التحميل {dl_fails} مرات لهذا العمل — الانتقال إلى العمل التالي.", flush=True)
                        if PSTATE:
                            pst = PSTATE.load_state(); wkey = PSTATE.work_key(name, scat)
                            ent = PSTATE.get_work_entry(pst, wkey)
                            ent['status'] = 'skipped_download_failures'
                            ent['skipped_at'] = PSTATE.now_iso()
                            PSTATE.advance_category_cursor(pst)
                            pst['active_work'] = None
                            PSTATE.save_state(pst)
                        _save(UPLOADED, uploaded); _save(SKIPPED_LOG, skipped_log)
                        _save(STATE, {"series": out_series, "last_update": datetime.now(timezone.utc).isoformat()})
                        return "move_next"
                    continue
                if PSTATE:
                    pst = PSTATE.load_state(); wkey = PSTATE.work_key(name, scat)
                    PSTATE.mark_episode(pst, wkey, n, "downloaded"); PSTATE.save_state(pst)
                downloaded.append((ep, r))

            if not downloaded:
                print("   ⚠️ لم ينجح تنزيل أي عنصر في هذه الدفعة — إيقاف مؤقت لهذا العمل (للبحث عن روابط جديدة لاحقًا).", flush=True)
                _save(UPLOADED, uploaded); _save(SKIPPED_LOG, skipped_log)
                _save(STATE, {"series": out_series, "last_update": datetime.now(timezone.utc).isoformat()})
                return "stalled"

            for idx_u, (ep, rpath) in enumerate(downloaded, start=1):
                if PSTATE and PSTATE.is_paused_manual():
                    return "paused"
                if time.time() - start > max_sec:
                    return "timeout"
                n = ep.get("num", 0); u = ep.get("url", "")
                print(f"   ── الحلقة {n} (رفع {idx_u}/{len(downloaded)}) ──", flush=True)
                try:
                    info = await asyncio.wait_for(
                        uploader.upload(file_path=rpath, item_name=name, media_type="series", part_number=n),
                        timeout=int(os.environ.get("UP_TIMEOUT_S", "600") or "600"),
                    )
                except asyncio.TimeoutError:
                    reason = "upload_timeout>600s"
                    ex = TimeoutError(reason)
                    print(f"   ⏱️ تجاوز مهلة رفع الحلقة {n} — تخطٍّ", flush=True)
                    skipped_log.setdefault(name, []).append({"episode": n, "reason": "upload_failed", "err": reason[:200]})
                    _save(SKIPPED_LOG, skipped_log)
                    if PSTATE:
                        pst = PSTATE.load_state(); wkey = PSTATE.work_key(name, scat)
                        PSTATE.mark_episode(pst, wkey, n, "failed", "upload_failed"); PSTATE.save_state(pst)
                    fails = _bump_upload_fail(reason)
                    if fails >= 3:
                        print(f"   ⏭️  فشل الرفع {fails} مرات لهذا العمل — الانتقال إلى العمل التالي.", flush=True)
                        if PSTATE:
                            pst = PSTATE.load_state(); wkey = PSTATE.work_key(name, scat)
                            ent = PSTATE.get_work_entry(pst, wkey)
                            ent['status'] = 'skipped_upload_failures'
                            ent['skipped_at'] = PSTATE.now_iso()
                            PSTATE.advance_category_cursor(pst)
                            pst['active_work'] = None
                            PSTATE.save_state(pst)
                        _save(UPLOADED, uploaded); _save(SKIPPED_LOG, skipped_log)
                        _save(STATE, {"series": out_series, "last_update": datetime.now(timezone.utc).isoformat()})
                        return "move_next"
                    continue
                except Exception as ex:
                    reason = str(ex)[:200]
                    print(f"   ⚠️ فشل رفع الحلقة {n}: {reason[:150]}", flush=True)
                    skipped_log.setdefault(name, []).append({"episode": n, "reason": "upload_failed", "err": reason[:200]})
                    _save(SKIPPED_LOG, skipped_log)
                    if PSTATE:
                        pst = PSTATE.load_state(); wkey = PSTATE.work_key(name, scat)
                        PSTATE.mark_episode(pst, wkey, n, "failed", "upload_failed"); PSTATE.save_state(pst)
                    fails = _bump_upload_fail(reason)
                    if fails >= 3:
                        print(f"   ⏭️  فشل الرفع {fails} مرات لهذا العمل — الانتقال إلى العمل التالي.", flush=True)
                        if PSTATE:
                            pst = PSTATE.load_state(); wkey = PSTATE.work_key(name, scat)
                            ent = PSTATE.get_work_entry(pst, wkey)
                            ent['status'] = 'skipped_upload_failures'
                            ent['skipped_at'] = PSTATE.now_iso()
                            PSTATE.advance_category_cursor(pst)
                            pst['active_work'] = None
                            PSTATE.save_state(pst)
                        _save(UPLOADED, uploaded); _save(SKIPPED_LOG, skipped_log)
                        _save(STATE, {"series": out_series, "last_update": datetime.now(timezone.utc).isoformat()})
                        return "move_next"
                    continue
                uploaded[f"{name}|ep{n}"] = {
                    "url": u, "done": True,
                    "message_id": info.get("message_id"), "file_id": info.get("file_id"),
                    "size": info.get("size"), "at": datetime.now(timezone.utc).isoformat(),
                }
                ok_total += 1
                print(f"   ✅ تمت + رُفعت (msg={info.get('message_id')})", flush=True)
                # حذف الملف المحلي بعد تأكيد الرفع لتقليل الكاش
                if not getattr(config, "KEEP_MEDIA", False):
                    try:
                        pth = Path(rpath)
                        if pth.exists():
                            pth.unlink()
                        for extra in pth.parent.glob(f"{pth.stem}*"):
                            try: extra.unlink()
                            except Exception: pass
                    except Exception:
                        pass
                if PSTATE:
                    pst = PSTATE.load_state(); wkey = PSTATE.work_key(name, scat)
                    PSTATE.mark_episode(pst, wkey, n, "uploaded"); PSTATE.save_state(pst)
                try:
                    _register_uploaded_episode(existing_tg, name, n, info)
                    _save(UPLOADED, uploaded)
                    _save(STATE, {"series": out_series, "last_update": datetime.now(timezone.utc).isoformat()})
                    if _should_push():
                        with _PUSH_LOCK:
                            _publish_site_incremental(existing_tg, all_series, label=f"{name} — حلقة {n}")
                        _mark_pushed()
                except Exception as ex:
                    print(f"   ⚠️ تعذّر التحديث التدريجي: {str(ex)[:150]}", flush=True)

            _save(UPLOADED, uploaded); _save(SKIPPED_LOG, skipped_log)
            _save(STATE, {"series": out_series, "last_update": datetime.now(timezone.utc).isoformat()})

        return "stopped"

    try:
        # معالجة عمل تلو الآخر حتى النفاد/الوقت/الإيقاف
        while True:
            if PSTATE and PSTATE.is_paused_manual():
                print("⏸️  إيقاف يدوي — خروج.", flush=True)
                break
            if time.time() - start > max_sec:
                print("⏰ انتهاء الحد الزمني — خروج.", flush=True)
                break
            series, _pst = _pick_active_work()
            if not series:
                print("✅ لا توجد أعمال معلقة للمعالجة.", flush=True)
                break
            result = await _process_active_work(series)
            if result in ("completed", "move_next"):
                # اكتمل العمل أو تم تجاوزه بسبب فشل الرفع المتكرر -> انتقل للعمل التالي
                continue
            # paused/timeout/stalled -> أوقف هذه الدورة (استئناف لاحق)
            break
    finally:
        try:
            await uploader.stop()
        except Exception:
            pass

    _save(STATE, {
        "series": out_series,
        "last_update": datetime.now(timezone.utc).isoformat(),
    })
    _save(UPLOADED, uploaded)
    _save(SKIPPED_LOG, skipped_log)

    total_skipped = sum(len(v) for v in skipped_log.values())
    if total_skipped > 0:
        print(f"\n⚠️  إجمالي الحلقات المتخطاة/الفاشلة المسجلة: {total_skipped} "
              f"({len(skipped_log)} عمل)", flush=True)

    # ═══ 7) Push نهائي ═══
    print("\n" + "═" * 60, flush=True)
    print("📤 [الخطوة 7] دفع التحديثات النهائية...", flush=True)
    print("═" * 60, flush=True)
    await _run_step_guarded('git_push_docs', _git_push_docs, force=True, timeout_s=300, retries=1, default=None)

    elapsed = (time.time() - start) / 60
    print(f"\n{'═' * 60}")
    print(f"⏱️  انتهى في {elapsed:.1f}د | ✅ {ok_total} مسلسل جديد")
    print(f"{'═' * 60}", flush=True)
    return 0


def _fill_alternates():
    """★ يملأ الحلقات الناقصة من yam ثم قصة عشق (بديل فقط عند الغياب)."""
    try:
        import subprocess, sys as _s
        subprocess.run([_s.executable, "tools/fill_missing_from_alternates.py"], timeout=900, check=False)
    except Exception as _e:
        print("⚠️ تخطي بدائل المصادر:", _e)


def _maybe_tg_login():
    """وضع خاص: إنشاء جلسة تليجرام جديدة، يعمل قبل أي شيء آخر."""
    import json as _j
    req = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "tg_login.json")
    if not os.path.exists(req):
        return False
    print("🔑 وضع تسجيل جلسة تليجرام — تشغيل tools/tg_login.py", flush=True)
    import subprocess as _sp
    _sp.run([sys.executable, os.path.join(os.path.dirname(os.path.abspath(__file__)), "tools", "tg_login.py")])
    return True


def main():
    if _maybe_tg_login():
        return 0
    parser = argparse.ArgumentParser()
    parser.add_argument("--clean", action="store_true",
                        help="تنظيف كل شيء قبل البدء")
    args = parser.parse_args()

    try:
        return asyncio.run(_main_async(clean=args.clean))
    except Exception as e:
        print(f"\n❌ فشل حرج: {str(e)[:300]}", flush=True)
        traceback.print_exc()

        # ★ محاولة push أخيرة قبل الفشل
        print("\n📤 محاولة push أخيرة بعد الفشل...", flush=True)
        _git_push_docs(force=True)
        return 1


if __name__ == "__main__":
    sys.exit(main())