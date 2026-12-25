#!/usr/bin/env python3
"""
dlup.py — سكربت التنزيل + الضغط + الرفع (Download + Upload).

يقرأ data/queue.json، ينزّل كل حلقة (مع الضغط)، يرفعها إلى Telegram،
ثم يعلّمها في uploaded.json ويحذف كاش الحلقة فوراً. يستأنف من حيث توقف
ويحفظ الحالة دورياً (داخل GitHub Actions).
"""

import asyncio
import json
import os
import shutil
import signal
import subprocess
import sys
import time
import traceback
from pathlib import Path

from config import config, MEDIA_DIR
import epnums
import names as _names
import run_all as R
import dedup_guard as _dedup
from downloader import download_episode, _safe, _get_duration
from uploader import uploader
from state import (
    RETRYABLE,
    STATUS_FAILED,
    item_key,
    now_iso,
    queue_load,
    queue_save,
    save,
)

# حالة خط التشغيل (عمل واحد، دفعات، استئناف/إيقاف يدوي)
try:
    import pipeline_state as PSTATE
except Exception:
    PSTATE = None


# ★ سقف زمني لكل حلقة تنزيل (ثانية) — يمنع تنزيلًا معلّقًا من تجميد الجلسة
# ★ الحلقات الطويلة (146 دقيقة) كانت تُقتل بحد 15 دقيقة أثناء الضغط
#   فيُسجَّل timeout>900s وتُتخطّى للأبد. السقف الآن 45 دقيقة على الأقل،
#   ولا نسمح لقيمة بيئة قديمة (900) بإرجاعه للخلف.
_FLOOR_S = 1800
try:
    DL_TIMEOUT_S = max(float(_FLOOR_S),
                       float(os.environ.get("DL_TIMEOUT_S", _FLOOR_S) or _FLOOR_S))
except ValueError:
    DL_TIMEOUT_S = float(_FLOOR_S)
# ★ مهلة الحلقة الداخلية (EPISODE_TIMEOUT=2400) يجب أن تسبق المهلة الخارجية
#   (DL_TIMEOUT_S=2700 في dlup.yml) حتى لا تُترك خيوط/عمليات يتيمة.

CONCURRENCY = max(1, int(os.environ.get("SERIES_CONCURRENCY", "1") or "1"))  # 1 = ترتيب الحلقات مضمون
MAX_RUNTIME = max(60, int(os.environ.get("DLUP_MAX_RUNTIME", "9000") or "9000"))
PUSH_INTERVAL = max(0, int(os.environ.get("DLUP_PUSH_INTERVAL", "600") or "600"))
CLEAN_ORPHANS_H = float(os.environ.get("CLEAN_ORPHANS_HOURS", "6") or "6")
# ★ تأخير بين الحلقات بعد كل رفع ناجح (ثوانٍ) لتقليل FloodWait من تيليجرام.
#   UPLOAD_DELAY=المدة الأساسية، UPLOAD_DELAY_JITTER=عشوائية إضافية (0..J).
UPLOAD_DELAY = max(0.0, float(os.environ.get("UPLOAD_DELAY", "6") or "6"))
UPLOAD_DELAY_JITTER = max(0.0, float(os.environ.get("UPLOAD_DELAY_JITTER", "4") or "4"))


def _log_numbering_fix(name, before, after, url):
    """يسجّل كل تصحيح لرقم حلقة حتى يسهل تتبّع أي رفع خاطئ سابق."""
    try:
        from pathlib import Path
        import datetime as _dt
        p = Path("data") / "numbering_fixes.log"
        p.parent.mkdir(parents=True, exist_ok=True)
        with p.open("a", encoding="utf-8") as f:
            f.write(f"{_dt.datetime.now(_dt.timezone.utc).isoformat()} | {name} | "
                    f"{before} -> {after} | {url}\n")
    except Exception:
        pass


def _episode_prefix(num) -> str:
    try:
        return f"ep{int(num):03d}"
    except Exception:
        return f"ep{num}"


def _canon_work(name):
    """(الاسم الأساسي، الموسم) — نفس منطق فحص تليجرام لكن محليًا.

    ضروري لأن المصادر تسمّي العمل نفسه بأشكال مختلفة:
      «مسلسل احتمال حب» / «احتمال حب» / «مسلسل احتمال حب الموسم 1».
    بدون هذا كانت uploaded.json تُطابق بالاسم الحرفي فقط، فيُعاد رفع الحلقة
    تحت الاسم الجديد كلما تغيّر اسم المصدر.
    """
    raw = str(name or "").strip()
    try:
        base = _names.base_norm(raw) or raw.lower()
    except Exception:
        base = raw.lower()
    try:
        season = int(_names.season_of(raw) or 1)
    except Exception:
        season = 1
    return base, season


def _canon_episode(name, num):
    """مفتاح فريد للحلقة: (العمل الأساسي، الموسم، رقم الحلقة)."""
    try:
        ep = int(num)
    except Exception:
        return None
    base, season = _canon_work(name)
    return base, season, ep


def _uploaded_index(uploaded):
    """فهرس uploaded.json بالمفتاح المطبَّع + فهرس روابط الحلقات المرفوعة."""
    by_ep, by_url = {}, {}
    for key, rec in (uploaded or {}).items():
        if not isinstance(rec, dict):
            continue
        if rec.get("done") is False:
            continue
        nm, sep, ep = str(key).rpartition("|")
        if not sep:
            continue
        ep = ep[2:] if ep.startswith("ep") else ep
        ck = _canon_episode(nm, ep)
        if ck and ck not in by_ep:
            by_ep[ck] = (key, rec)
        url = (rec.get("url") or "").strip()
        if url and url not in by_url:
            by_url[url] = (key, rec)
    return by_ep, by_url


def _remember_uploaded(index, urls, key, rec):
    """يُحدّث الفهارس فور الرفع حتى لا يرفع تنزيلٌ متوازٍ نفس الحلقة."""
    nm, sep, ep = str(key).rpartition("|")
    if sep:
        ep = ep[2:] if ep.startswith("ep") else ep
        ck = _canon_episode(nm, ep)
        if ck:
            index[ck] = (key, rec)
    url = (rec.get("url") or "").strip()
    if url:
        urls[url] = (key, rec)


def _project_episode_url(template_url, tpl_num, target_num):
    """يولّد رابط حلقة برقم مختلف من نفس قالب المسار (استقراء بين المصادر)."""
    import re
    tpl = str(tpl_num)
    try:
        pat = re.compile(r"(?<!\d)0*" + re.escape(tpl) + r"(?!\d)")
    except Exception:
        return None
    m = pat.search(template_url or "")
    if not m:
        return None
    repl = str(target_num).zfill(len(m.group(0)))
    return template_url[:m.start()] + repl + template_url[m.end():]


def _build_url_index(all_series):
    """nkey(alias) -> num -> [{src,url,projected}] عبر كل المصادر (failover)."""
    idx = {}
    templates = {}
    for s in all_series:
        name = s.get("name", "")
        nkey = R._alias_key(name) or R._base_norm(name) or name
        src = s.get("source") or s.get("_src") or "?"
        for e in (s.get("episodes") or []):
            u = e.get("url", "")
            if not u:
                continue
            try:
                n = int(e.get("num"))
            except Exception:
                continue
            bucket = idx.setdefault(nkey, {}).setdefault(n, [])
            if all(x["url"] != u for x in bucket):
                bucket.append({"src": src, "url": u, "projected": False})
            templates.setdefault(nkey, {}).setdefault(src, (u, n))
    # ★ تعطيل الروابط المُستقرأة (projected): كانت تولّد رابطًا "متوقعًا"
    #   لحلقة عند مصدر آخر، وعند فشل الأساسي كان يُنزّل محتوى حلقة مختلفة
    #   ويُرفعها برقم الحلقة المطلوبة (سبب مباشر لاختلاف رقم الحلقة عن
    #   الفيديو عند التشغيل). البدائل الآن من روابط المصادر الحقيقية فقط.
    return idx


def _enrich_urls(todo):
    """★ يُثري urls كل عنصر من data/series.json الحالي (failover بين المصادر).

    يعالج مشكلة أن الطابور المخزّن قد يكون قديماً (رابط مصدر واحد) — فيجلب
    عند التنزيل كل الروابط المتاحة للعمل نفسه من كل المصادر (بأسماء مكافئة)."""
    try:
        import json
        data = R._load(R.STATE, {})
        all_series = data.get("series") if isinstance(data, dict) else data
        if not all_series:
            return todo
        idx = _build_url_index(all_series)
    except Exception as e:
        print(f"   ⚠️ تعذّر إثراء الروابط: {str(e)[:120]}", flush=True)
        return todo
    try:
        import source_health
    except Exception:
        source_health = None
    enriched = 0
    for it in todo:
        # ★ مصادر يوتيوب الموثّقة (tabii) لا تُثراء بروابط مصدر أخرى:
        #   روابط almeshkah القديمة للوصال كانت تشير لمحتوى حلقة خاطئة،
        #   فإضافتها كبديل قد ترفع حلقة برقم حلقة أخرى.
        if str(it.get("source") or "").startswith("youtube"):
            continue
        nkey = R._alias_key(it.get("name", "")) or R._base_norm(it.get("name", ""))
        try:
            num = int(it.get("num"))
        except Exception:
            continue
        cand = idx.get(nkey, {}).get(num, [])
        if not cand:
            continue
        primary = it.get("url") or ""

        def rank(c):
            if c["url"] == primary:
                return 0
            if c.get("projected"):
                return 3
            if source_health and not source_health.is_available(c.get("src", "?")):
                return 2
            return 1
        urls = []
        for c in sorted(cand, key=rank):
            u = c.get("url")
            if u and u not in urls:
                urls.append(u)
        if primary and primary not in urls:
            urls.insert(0, primary)
        for u in (it.get("urls") or []):
            if u and u not in urls:
                urls.append(u)
        if len(urls) > len(it.get("urls") or []):
            enriched += 1
        it["urls"] = urls
    if enriched:
        print(f"   🌐 إثراء الروابط: {enriched} حلقة حصلت على مصادر بديلة",
              flush=True)
    return todo


def _cleanup_item(name: str, num):
    """حذف كاش الحلقة المرفوعة فوراً (الفيديو + الصورة المصغّرة + أي raw)."""
    if config.KEEP_MEDIA:
        return
    try:
        d = MEDIA_DIR / _safe(name)
        if not d.exists():
            return
        prefix = _episode_prefix(num)
        removed = 0
        for p in d.glob(f"{prefix}*"):
            try:
                if p.is_dir():
                    shutil.rmtree(p, ignore_errors=True)
                else:
                    p.unlink()
                removed += 1
            except Exception:
                pass
        try:
            if not any(d.iterdir()):
                d.rmdir()
        except Exception:
            pass
        if removed:
            print(f"   🧹 تنظيف كاش {name} — {prefix}", flush=True)
    except Exception as e:
        print(f"   ⚠️ تعذّر التنظيف: {str(e)[:100]}", flush=True)


def _clean_orphans():
    """حذف ملفات الوسائط اليتيمة الأقدم من CLEAN_ORPHANS_H ساعات."""
    if config.KEEP_MEDIA:
        return
    cutoff = time.time() - CLEAN_ORPHANS_H * 3600
    removed = 0
    try:
        for p in MEDIA_DIR.rglob("*"):
            try:
                if p.is_file() and p.stat().st_mtime < cutoff:
                    p.unlink()
                    removed += 1
            except Exception:
                pass
    except Exception:
        pass
    if removed:
        print(f"   🧹 حذف {removed} ملف يتيم من MEDIA_DIR", flush=True)


HEARTBEAT = Path("data/runner_heartbeat.json")


def _touch_heartbeat():
    """★ يحدّث عمر القفل أثناء الخطوات الطويلة (dlup) حتى لا يبدو مهجورًا."""
    try:
        hb = json.loads(HEARTBEAT.read_text(encoding="utf-8"))
    except Exception:
        return
    if hb.get("closed"):
        return
    hb["ts"] = int(time.time())
    try:
        HEARTBEAT.write_text(json.dumps(hb, ensure_ascii=False, indent=2),
                             encoding="utf-8")
    except Exception:
        pass


def _session_guard():
    """★ يمنع جلستين تعملان معًا (ازدواج الرفع على تليجرام).

    القاعدة: الجلسة الأقدم (ts أصغر) تفوز. إن كنت أنا الأحدث وجدت جلسة
    أقدم حيّة → أوقف جلستي فورًا (SIGKILL للأب) قبل أي تنزيل أو رفع.
    """
    if os.environ.get("SESSION_GUARD", "1").lower() not in ("1", "true", "yes"):
        return True
    try:
        own = json.loads(HEARTBEAT.read_text(encoding="utf-8"))
    except Exception:
        return True
    try:
        subprocess.run(["git", "fetch", "-q", "origin", "main"],
                       capture_output=True, timeout=60)
        r = subprocess.run(
            ["git", "show", "origin/main:data/runner_heartbeat.json"],
            capture_output=True, text=True, timeout=30)
        remote = json.loads(r.stdout) if r.returncode == 0 and r.stdout.strip() else None
    except Exception:
        remote = None
    if not remote or remote.get("closed"):
        return True
    if remote.get("session") == own.get("session"):
        return True
    try:
        mine = int(own.get("ts") or 0)
        theirs = int(remote.get("ts") or 0)
    except Exception:
        return True
    if theirs > mine and (time.time() - theirs) < 3 * 3600:
        print(f"⛔ جلسة أحدث تعمل بالفعل ({remote.get('session')}) — "
              f"أوقف جلستي لتجنّب رفع مكرر على تليجرام", flush=True)
        # ★ لا نقتل الأب (runner): قتله يمنع الدفع وself-push فتموت سلسلة الكِرنل.
        #   نخرج بهدوء فتستمر الجلسة الأحدث وحدها.
        return False
    return True


async def amain():
    print("╔" + "═" * 58 + "╗")
    print("║" + " " * 10 + "شوف — Download + Upload (dlup)" + " " * 12 + "║")
    print("╚" + "═" * 58 + "╝", flush=True)

    try:
        config.validate()
        print("✅ الإعدادات صحيحة", flush=True)
    except Exception as e:
        print(f"❌ {e}", flush=True)
        return 1

    if PSTATE and PSTATE.is_paused_manual():
        print("⏸️  خط التشغيل متوقف يدويًا (PIPELINE_PAUSED/paused_manual) — لن يتم الاستئناف تلقائيًا.", flush=True)
        print("   لاستئناف التشغيل: احذف data/PIPELINE_PAUSED أو اضبط paused_manual=false في data/pipeline_state.json", flush=True)
        return 0

    if not _session_guard():
        return 0

    pst = PSTATE.load_state() if PSTATE else {}
    batch_size = 5
    try:
        batch_size = max(1, int((pst or {}).get("batch_size") or 5))
    except Exception:
        batch_size = 5
    # ★ v22: الدُفعات الكبيرة كانت تُقتل بعد 10 دقائق أثناء التنزيل/الترميز
    #   قبل أول رفع، فتُعاد نفس الحلقات كل جلسة بلا أي رفع (توقف منذ الخميس).
    #   حلقة 30 دقيقة تحتاج ~3 دقائق ضغط ⇒ دفعتان كحد أقصى في سقف 10 دقائق.
    try:
        _mr = int(os.environ.get("DLUP_MAX_RUNTIME", "900") or 900)
        if _mr <= 600:
            # حلقة واحدة تحتاج حتى 4 دقائق تنزيل+ضغط؛ اثنتان تتجاوزان السقف.
            batch_size = min(batch_size, 1)
        elif _mr <= 900:
            batch_size = min(batch_size, 3)
    except Exception:
        pass

    q = queue_load()
    items = list(q.get("items", []))
    uploaded = R._load(R.UPLOADED, {})
    skipped = R._load(R.SKIPPED_LOG, {})
    done_index, done_urls = _uploaded_index(uploaded)
    done_keys = set()

    # بناء قائمة todo كما السابق (مع إزالة المرفوع/المكرر)
    todo, seen, seen_norm = [], set(), set()
    for it in items:
        name, num = it.get("name", ""), it.get("num")
        key = item_key(name, num)
        if key in seen or key in uploaded:
            continue
        seen.add(key)
        ck = _canon_episode(name, num)
        if it.get("num_verified") and ck and ck in done_index:
            _k, _rec = done_index[ck]
            print(f"   ⏭️  {name} — حلقة {num}: مرفوعة مسبقًا كـ {_k} — تخطي", flush=True)
            done_keys.add(key)
            continue
        url = (it.get("url") or "").strip()
        if url and url in done_urls:
            _k, _rec = done_urls[url]
            print(f"   ⏭️  {name} — حلقة {num}: رابطها مرفوع مسبقًا كـ {_k} — تخطي", flush=True)
            done_keys.add(key)
            continue
        if ck:
            if ck in seen_norm:
                done_keys.add(key)
                continue
            seen_norm.add(ck)
        if (it.get("status") in RETRYABLE
                or it.get("status") in ("downloaded", "uploading", "pending", None)):
            todo.append(it)

    failed = {}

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
    def _queue_remaining():
        out = []
        for _it in items:
            _name, _num = _it.get("name", ""), _it.get("num")
            _key = item_key(_name, _num)
            if _key in done_keys or _key in uploaded:
                continue
            if _key in failed:
                _it["status"] = STATUS_FAILED
                _it["error"] = failed[_key]
                _it["last_try"] = now_iso()
            out.append(_it)
        return out

    if not todo:
        queue_save(_queue_remaining())
        print("ℹ️  لا عناصر في الطابور — لا شيء لتنزيله", flush=True)
        await asyncio.to_thread(R._git_push_docs, True)
        return 0

    # إثراء الروابط
    todo = _enrich_urls(todo)

    # تجميع حسب العمل مع الحفاظ على ترتيب الظهور
    groups, gidx = [], {}
    def _work_meta(it):
        name = it.get("name", "")
        # التصنيف إن توفر في العنصر/المصدر
        cat = (it.get("category") or it.get("source_category") or "").strip()
        return name, cat
    for it in todo:
        name, cat = _work_meta(it)
        gkey = name  # الاسم هو مفتاح العمل الأساسي
        if gkey not in gidx:
            gidx[gkey] = {"name": name, "category": cat, "items": []}
            groups.append(gidx[gkey])
        else:
            if not gidx[gkey].get("category") and cat:
                gidx[gkey]["category"] = cat
        gidx[gkey]["items"].append(it)
    for g in groups:
        g["items"].sort(key=lambda it: int(it.get("num") or 0))

    # اختيار العمل النشط (استئناف إن وجد، وإلا حسب تدوير التصنيفات/الترتيب)
    active = None
    if PSTATE:
        pst = PSTATE.load_state()
        aw = pst.get("active_work") or {}
        aw_name = (aw.get("name") or "").strip() if isinstance(aw, dict) else ""
        if aw_name:
            for g in groups:
                if g["name"] == aw_name:
                    if _is_work_blocked_by_failures(aw_name, g.get("category","")):
                        print(f"⏭️  تخطي العمل المحظور بالفشل المتكرر: {aw_name}", flush=True)
                        try:
                            pst["active_work"] = None
                            PSTATE.advance_category_cursor(pst)
                            PSTATE.save_state(pst)
                        except Exception:
                            pass
                        break
                    pending_eps = [it for it in g["items"] if item_key(it.get("name"), it.get("num")) not in done_keys and item_key(it.get("name"), it.get("num")) not in uploaded]
                    if pending_eps:
                        active = g
                        print(f"▶️  استئناف العمل النشط: {aw_name} (متبقٍ {len(pending_eps)} حلقة)", flush=True)
                    break
        if not active:
            # اختيار عمل جديد بالتدوير على التصنيفات
            order = pst.get("category_order") or PSTATE.DEFAULT_CATEGORY_ORDER
            start_idx = int(pst.get("category_cursor") or 0) % (len(order) or 1)
            chosen = None
            for step in range(len(order) or 1):
                ci = (start_idx + step) % (len(order) or 1)
                target_cat = (order[ci] or "").strip() if order else ""
                # ابحث عن أول عمل في هذا التصنيف
                for g in groups:
                    gcat = (g.get("category") or "").strip()
                    if target_cat and gcat != target_cat:
                        continue
                    if _is_work_blocked_by_failures(g.get('name',''), gcat):
                        continue
                    pending_eps = [it for it in g["items"] if item_key(it.get("name"), it.get("num")) not in done_keys and item_key(it.get("name"), it.get("num")) not in uploaded]
                    if pending_eps:
                        chosen = g
                        pst["category_cursor"] = ci
                        break
                if chosen:
                    break
            if not chosen and groups:
                # fallback: أول عمل متاح وغير محظور
                for g in groups:
                    if _is_work_blocked_by_failures(g.get('name',''), g.get('category','')):
                        continue
                    pending_eps = [it for it in g["items"] if item_key(it.get("name"), it.get("num")) not in done_keys and item_key(it.get("name"), it.get("num")) not in uploaded]
                    if pending_eps:
                        chosen = g
                        break
            if chosen:
                active = chosen
                pst["active_work"] = {"name": active["name"], "category": active.get("category", ""), "key": PSTATE.work_key(active["name"], active.get("category", ""))}
                PSTATE.save_state(pst)
                print(f"🎯 العمل النشط: {active['name']} | التصنيف: {active.get('category') or '—'} | حلقات معلقة: {len([it for it in active['items'] if item_key(it.get('name'),it.get('num')) not in done_keys and item_key(it.get('name'),it.get('num')) not in uploaded])}", flush=True)

    if not active and groups:
        # fallback: اختر أول عمل متاح (حتى مع وجود pipeline_state) لتجنب توقف الطابور
        for g in groups:
            if _is_work_blocked_by_failures(g.get('name',''), g.get('category','')):
                continue
            pending_eps = [it for it in g["items"] if item_key(it.get("name"), it.get("num")) not in done_keys and item_key(it.get("name"), it.get("num")) not in uploaded]
            if pending_eps:
                active = g
                if PSTATE:
                    try:
                        pst = PSTATE.load_state()
                        pst["active_work"] = {"name": active["name"], "category": active.get("category", ""), "key": PSTATE.work_key(active["name"], active.get("category", ""))}
                        PSTATE.save_state(pst)
                    except Exception:
                        pass
                print(f"🎯 اختيار عمل بديل: {active['name']} | متبقٍ {len(pending_eps)}", flush=True)
                break

    if not active and groups:
        # ★ ملاذ أخير: لا نسمح لطابور فيه عمل واحد محجوب مؤقتًا أن يخرج بصفر رفع.
        #   الحجب يظل مفيدًا عندما توجد أعمال بديلة؛ أما إذا لم يتبقَّ إلا هذا
        #   العمل فإعادة المحاولة أفضل من توقف الأتمتة 24 ساعة.
        for g in groups:
            pending_eps = [it for it in g["items"] if item_key(it.get("name"), it.get("num")) not in done_keys and item_key(it.get("name"), it.get("num")) not in uploaded]
            if not pending_eps:
                continue
            active = g
            if PSTATE:
                try:
                    pst = PSTATE.load_state()
                    wkey = PSTATE.work_key(active["name"], active.get("category", ""))
                    ent = PSTATE.get_work_entry(pst, wkey)
                    ent["status"] = "active"
                    ent["download_fail_count"] = 0
                    ent["upload_fail_count"] = 0
                    ent.pop("skipped_at", None)
                    ent.pop("cooldown_reset_at", None)
                    pst["active_work"] = {"name": active["name"], "category": active.get("category", ""), "key": wkey}
                    PSTATE.save_state(pst)
                except Exception:
                    pass
            print(f"🎯 ملاذ أخير — رفع من العمل الوحيد المتاح: {active['name']} | متبقٍ {len(pending_eps)}", flush=True)
            break

    _clean_orphans()
    existing_tg = await R._scan_telegram()

    try:
        import telegram_checker as _tc
        await _tc.close_last()
    except Exception:
        pass
    await asyncio.sleep(2)

    await uploader.start()

    start = time.time()
    lock = asyncio.Lock()
    stop = asyncio.Event()
    state_dirty = {"v": False}
    last_push = {"t": time.time()}

    def _persist_state_sync():
        if PSTATE:
            try:
                pst2 = PSTATE.load_state()
                PSTATE.save_state(pst2)
            except Exception:
                pass

    async def _persist(force_push=False):
        async with lock:
            queue_save(_queue_remaining())
            save(R.UPLOADED, uploaded)
            save(R.SKIPPED_LOG, skipped)
            state_dirty["v"] = False
            if force_push or (PUSH_INTERVAL > 0 and time.time() - last_push["t"] >= PUSH_INTERVAL):
                last_push["t"] = time.time()
                _touch_heartbeat()
                await asyncio.to_thread(R._git_push_docs, True)
                if not await asyncio.to_thread(_session_guard):
                    stop.set()

    def _skip_reason(it, reason, err=""):
        name, num = it.get("name", ""), it.get("num")
        failed[item_key(name, num)] = reason
        rec = {"episode": num, "reason": reason, "at": now_iso()}
        if err:
            rec["err"] = err
        skipped.setdefault(name, []).append(rec)
        state_dirty["v"] = True
        if PSTATE:
            try:
                pst2 = PSTATE.load_state()
                wkey = (pst2.get("active_work") or {}).get("key") or PSTATE.work_key(name, it.get("category",""))
                PSTATE.mark_episode(pst2, wkey, num, "failed", err or reason)
                PSTATE.save_state(pst2)
            except Exception:
                pass

    async def _download_item(it):
        try:
            import blocklist as _blk
            _k = item_key(it.get("name", ""), it.get("num"))
            if _blk.is_blocked(it.get("url", ""), _k, name=it.get("name", ""), num=it.get("num")):
                print(f"   ⛔ حلقة {it.get('num')}: في قائمة المنع — تخطٍّ", flush=True)
                _skip_reason(it, "blocked")
                return None
        except Exception:
            pass
        # ★ يوتيوب: أرقام الطابور من قائمة القناة الرسمية (موثّقة) — لا نجلب
        #   صفحة المصدر (محجوبة من Runner) ولا نعيد الترقيم.
        if str(it.get("source") or "").startswith("youtube"):
            _real = None
        else:
            _real = epnums.number_from_url(it.get("url"))
            if _real is None:
                try:
                    _real = epnums.resolve(it.get("url"))
                except Exception:
                    _real = None
        if _real is not None:
            try:
                if int(it.get("num")) != _real:
                    print(f"   🔢 تصحيح رقم الحلقة: {it.get('num')} ← {_real} (حسب صفحة المصدر)", flush=True)
                    _log_numbering_fix(it.get("name", ""), it.get("num"), _real, it.get("url", ""))
                    it["wrong_num"] = it.get("num")
                    it["num"] = _real
            except Exception:
                it["num"] = _real
            it["num_verified"] = True
        name, num, url = it.get("name", ""), it.get("num"), it.get("url", "")
        _existing = _lookup_done(name, num, url, check_ep=bool(it.get("num_verified")) or item_key(name, num) in uploaded)
        if _existing is not None:
            _k, _rec = _existing
            print(f"   ⏭️  حلقة {num}: مرفوعة مسبقًا كـ {_k} — لم تُنزّل ولم تُرفع", flush=True)
            done_keys.add(item_key(name, num))
            if PSTATE:
                try:
                    pst2 = PSTATE.load_state(); wkey = (pst2.get("active_work") or {}).get("key") or PSTATE.work_key(name, it.get("category",""))
                    PSTATE.mark_episode(pst2, wkey, num, "exists"); PSTATE.save_state(pst2)
                except Exception: pass
            return None
        # ★ مسار يوتيوب غير متاح (لا WARP ولا بروكسي/كوكيز): لا نحرق المحاولات
        #   ولا نضخّم عداد فشل العمل — نؤجّل بصيغة youtube_route_down وتُعاد
        #   المحاولة في الدورة القادمة التي ينجح فيها المسار.
        try:
            from downloader import yt_route_unavailable as _yt_unavail
            if _yt_unavail(url) or any(_yt_unavail(u) for u in (it.get("urls") or [])):
                print(f"   ⛔ حلقة {num}: مسار يوتيوب غير متاح هذه الدورة — "
                      f"ستُعاد المحاولة لاحقًا", flush=True)
                _skip_reason(it, "youtube_route_down")
                return None
        except Exception:
            pass
        it["status"] = "downloading"
        gb_flag, dl_err = [], ""
        try:
            r = await asyncio.wait_for(
                asyncio.to_thread(download_episode, name, num, url, "series", None, it.get("urls"), gb_flag),
                timeout=DL_TIMEOUT_S,
            )
        except asyncio.TimeoutError:
            dl_err = f"timeout>{int(DL_TIMEOUT_S)}s"
            print(f"   ⏱️  حلقة {num}: تجاوز {int(DL_TIMEOUT_S)}ث — تخطٍّ", flush=True)
            r = None
        except Exception as e:
            dl_err = f"{e.__class__.__name__}: {str(e)[:160]}"
            print(f"   ⚠️ حلقة {num}: استثناء تنزيل {str(e)[:140]}", flush=True)
            r = None
        if not r or not Path(r).exists():
            if gb_flag:
                _skip_reason(it, "geoblocked")
                stop.set()
                return None
            print(f"   ⚠️ حلقة {num}: فشل تنزيل — تخطٍّ", flush=True)
            _skip_reason(it, "download_failed", dl_err)
            return None
        if PSTATE:
            try:
                pst2 = PSTATE.load_state(); wkey = (pst2.get("active_work") or {}).get("key") or PSTATE.work_key(name, it.get("category",""))
                PSTATE.mark_episode(pst2, wkey, num, "downloaded"); PSTATE.save_state(pst2)
            except Exception: pass
        return r

    def _refresh_uploaded_remote():
        """★ قبل الإرسال: جلب سجل الرفع من origin/main مباشرة.

        عند تداخل جلستين (كرنل قديم + جديد) تكون نسخة هذه العملية من
        uploaded.json قديمة، فيُعاد رفع حلقة رُفعت قبل دقائق بجلسة أخرى
        (مثال: العبقري ep5 → msg 4669 ثم 4670). الاتحاد هنا يمنع ذلك.
        """
        try:
            subprocess.run(["git", "fetch", "-q", "origin", "main"],
                           capture_output=True, timeout=60)
            r = subprocess.run(["git", "show", "origin/main:data/uploaded.json"],
                               capture_output=True, text=True, timeout=30)
            if r.returncode or not r.stdout.strip():
                return
            remote = json.loads(r.stdout) or {}
        except Exception:
            return
        for k, rec in remote.items():
            if not isinstance(rec, dict):
                continue
            cur = uploaded.get(k)
            if cur is None:
                uploaded[k] = rec
                continue
            mids = []
            for rr in (cur, rec):
                for m in (rr.get("all_message_ids") or []):
                    if m and m not in mids:
                        mids.append(m)
                if rr.get("message_id") and rr["message_id"] not in mids:
                    mids.append(rr["message_id"])
            if len(mids) > 1:
                merged = dict(cur)
                merged["all_message_ids"] = mids
                merged["message_id"] = mids[0]
                merged["duplicate_upload_count"] = len(mids) - 1
                uploaded[k] = merged

    async def _upload_item(it, path, idx, total):
        name, num, url = it.get("name", ""), it.get("num"), it.get("url", "")
        key = item_key(name, num)
        await asyncio.to_thread(_refresh_uploaded_remote)
        _existing = _lookup_done(name, num, url, check_ep=bool(it.get("num_verified")) or key in uploaded)
        if _existing is not None:
            _k, _rec = _existing
            print(f"   ♻️  [{idx}/{total}] حلقة {num}: مرفوعة مسبقًا كـ {_k} — لم تُرفع", flush=True)
            done_keys.add(key)
            _cleanup_item(name, num)
            return False
        # ★ حارس إضافي بالهوية الموحّدة (الاسم الأساسي + الموسم + رقم الحلقة + الرابط).
        #   يمنع رفع الحلقة مرة ثانية لو تغيّر اسم العمل في المصدر أو تعارض الدفع.
        if _dedup.is_done(uploaded, name, num, url):
            print(f"   ♻️  [{idx}/{total}] حلقة {num}: هوية مرفوعة مسبقًا — لم تُرفع", flush=True)
            done_keys.add(key)
            _cleanup_item(name, num)
            return False
        # ★ إيقاف فوري عند طلب المالك (data/PAUSE) قبل أي إرسال لتليجرام.
        if Path("data/PAUSE").exists():
            print("   ⏸️ data/PAUSE موجود — لا أرسل أي نسخة جديدة.", flush=True)
            stop.set()
            _cleanup_item(name, num)
            return False
        _dup = _dup_content(name, num, path)
        if _dup is not None:
            print(f"   ♻️  [{idx}/{total}] حلقة {num}: نفس مدة الحلقة {_dup} — مكرّر، لم تُرفع", flush=True)
            _skip_reason(it, "duplicate_content", f"duration≈ep{_dup}")
            return False
        # ★ قبل الإرسال الفعلي: تأكد أن هذه الجلسة ما زالت هي المالكة للقفل،
        #   وإلا توقف هنا بدل إرسال نسخة مكرّرة على التليجرام (جلستان + تعارض دفع).
        if not await asyncio.to_thread(_session_guard):
            print("   ⛔ فقدت الجلسة القفل قبل الرفع — لا أرسل نسخة مكرّرة.", flush=True)
            _cleanup_item(name, num)
            return False
        try:
            info = await uploader.upload(file_path=path, item_name=name, media_type="series", part_number=num)
        except Exception as e:
            print(f"   ⚠️ [{idx}/{total}] حلقة {num}: فشل الرفع {str(e)[:140]}", flush=True)
            _skip_reason(it, "upload_failed", str(e))
            return False
        _raw_rec = {"url": url, "done": True, "message_id": info.get("message_id"), "file_id": info.get("file_id"), "size": info.get("size"), "at": now_iso()}
        # ★ لا نكتب فوق تسجيل قديم: نحتفظ بكل message_ids ونُسجّل أي تكرار.
        _rec = _dedup.register(uploaded, key, _raw_rec)
        done_keys.add(key)
        _remember_uploaded(done_index, done_urls, key, _rec)
        _remember_media(name, num, path)
        try:
            R._register_uploaded_episode(existing_tg, name, num, info)
        except Exception:
            pass
        mb = (info.get("size") or 0) / 1048576
        print(f"   ✅ [{idx}/{total}] حلقة {num} رُفعت — {mb:.1f}MB msg={info.get('message_id')}", flush=True)
        _cleanup_item(name, num)
        state_dirty["v"] = True
        if PSTATE:
            try:
                pst2 = PSTATE.load_state(); wkey = (pst2.get("active_work") or {}).get("key") or PSTATE.work_key(name, it.get("category",""))
                PSTATE.mark_episode(pst2, wkey, num, "uploaded"); PSTATE.save_state(pst2)
            except Exception: pass
        await _persist()
        if UPLOAD_DELAY > 0:
            import random
            _d = UPLOAD_DELAY + (random.uniform(0, UPLOAD_DELAY_JITTER) if UPLOAD_DELAY_JITTER else 0.0)
            await asyncio.sleep(_d)
        return True

    def _lookup_done(name, num, url="", check_ep=True):
        if check_ep:
            ck = _canon_episode(name, num)
            if ck and ck in done_index:
                return done_index[ck]
        u = (url or "").strip()
        if u and u in done_urls:
            return done_urls[u]
        return None

    async def process_active_work(work_group):
        """معالجة عمل واحد على دفعات: تنزيل 5 ثم رفع 5 ... حتى يكتمل أو يتوقف."""
        name = work_group["name"]
        cat = work_group.get("category", "")
        if PSTATE:
            pst2 = PSTATE.load_state()
            pst2["active_work"] = {"name": name, "category": cat, "key": PSTATE.work_key(name, cat)}
            PSTATE.save_state(pst2)

        print(f"\n{'═'*60}\n🎬 العمل: {name} | التصنيف: {cat or '—'} | حجم الدفعة: {batch_size}\n{'═'*60}", flush=True)
        # تحقق بوستر (تحذير إن مفقود) — gate بسيط
        try:
            stdata = R._load(R.STATE, {"series": []}) or {}
            srec = None
            for s in (stdata.get("series") or []):
                if s.get("name") == name:
                    srec = s; break
            poster = (srec or {}).get("poster") or ""
            if not poster:
                print(f"   ⚠️ تنبيه: لا يوجد بوستر مسجل للعمل «{name}» — سيستمر الرفع مع الميتاداتا المتاحة.", flush=True)
        except Exception:
            pass

        while not stop.is_set():
            if PSTATE and PSTATE.is_paused_manual():
                print("⏸️  تم تفعيل الإيقاف اليدوي — توقف آمن.", flush=True)
                stop.set(); break
            if time.time() - start > MAX_RUNTIME:
                print("   ⏰ بلغنا الحد الزمني — حفظ الحالة والاستئناف لاحقاً", flush=True)
                stop.set(); break

            # جمع الحلقات المعلقة لهذا العمل بالترتيب
            pending = []
            for it in work_group["items"]:
                k = item_key(it.get("name"), it.get("num"))
                if k in done_keys or k in uploaded:
                    continue
                # تخطي إذا مرفوعة على تليجرام
                try:
                    if existing_tg and R.is_episode_uploaded(existing_tg, it.get("name"), it.get("num")):
                        info_tg = {
                            "message_id": R.get_message_id(existing_tg, it.get("name"), it.get("num")),
                            "file_id": R.get_file_id(existing_tg, it.get("name"), it.get("num")),
                            "size": R.get_size(existing_tg, it.get("name"), it.get("num")),
                        }
                        rec = {"url": it.get("url",""), "done": True, "source": "telegram", **info_tg, "at": now_iso()}
                        uploaded[k] = rec; done_keys.add(k)
                        _remember_uploaded(done_index, done_urls, k, rec)
                        if PSTATE:
                            pst2 = PSTATE.load_state(); wkey = (pst2.get("active_work") or {}).get("key") or PSTATE.work_key(name, cat)
                            PSTATE.mark_episode(pst2, wkey, it.get("num"), "exists"); PSTATE.save_state(pst2)
                        continue
                except Exception:
                    pass
                # تخطي ما فشل في هذه الدورة فقط. العودة للمحاولة تكون في
                # دورة/جلسة لاحقة، فلا نعيد نفس الحلقة فورًا حتى نهاية الوقت.
                if k in failed:
                    continue
                pending.append(it)
            pending.sort(key=lambda it: int(it.get("num") or 0))

            if not pending:
                # ★ لا نعتبر العمل مكتملًا إذا كان الخالي من pending سببه
                #   فشل حلقات في هذه الدورة. نتركها RETRYABLE لجلسة لاحقة.
                failed_left = []
                for it in work_group["items"]:
                    k = item_key(it.get("name"), it.get("num"))
                    if k in done_keys or k in uploaded:
                        continue
                    if k in failed:
                        failed_left.append(it)
                if failed_left:
                    print(f"⏸️  توقّف مؤقت في «{name}»: {len(failed_left)} حلقة فشلت في هذه الدورة — ستعاد في دورة لاحقة", flush=True)
                    if PSTATE:
                        pst2 = PSTATE.load_state()
                        wkey = (pst2.get("active_work") or {}).get("key") or PSTATE.work_key(name, cat)
                        ent = PSTATE.get_work_entry(pst2, wkey)
                        ent["status"] = "active"
                        ent.pop("skipped_at", None)
                        PSTATE.advance_category_cursor(pst2)
                        pst2["active_work"] = None
                        PSTATE.save_state(pst2)
                    await _persist(force_push=True)
                    return False
                print(f"✅ اكتمل العمل: {name}", flush=True)
                if PSTATE:
                    pst2 = PSTATE.load_state()
                    wkey = (pst2.get("active_work") or {}).get("key") or PSTATE.work_key(name, cat)
                    ent = PSTATE.get_work_entry(pst2, wkey)
                    ent["status"] = "completed"; ent["completed_at"] = now_iso()
                    # انتقل لتصنيف مختلف في المرة القادمة
                    PSTATE.advance_category_cursor(pst2)
                    pst2["active_work"] = None
                    PSTATE.save_state(pst2)
                await _persist(force_push=True)
                try:
                    if os.environ.get("LIVE_PUBLISH", "1") != "0":
                        await asyncio.wait_for(asyncio.to_thread(_live_publish_catalog), 240)
                except Exception:
                    pass
                return True

            batch = pending[:batch_size]
            bnums = [b.get("num") for b in batch]
            print(f"\n📦 دفعة: حلقات {bnums} (متبقٍ بعد الدفعة {max(0,len(pending)-len(batch))})", flush=True)

            # 1) تنزيل الدفعة
            print(f"   ⬇️  تنزيل الدفعة ({len(batch)})...", flush=True)
            dl_tasks = [asyncio.create_task(_download_item(it)) for it in batch]
            dl_results = await asyncio.gather(*dl_tasks, return_exceptions=True)
            downloaded = []  # (it, path)
            dl_fail_in_batch = 0
            for it, res in zip(batch, dl_results):
                if isinstance(res, Exception):
                    print(f"   ⚠️ حلقة {it.get('num')}: استثناء تنزيل {str(res)[:120]}", flush=True)
                    _skip_reason(it, "download_failed", str(res))
                    dl_fail_in_batch += 1
                    continue
                if res:
                    downloaded.append((it, res))
                else:
                    # _download_item returns None on failure/skip; count actual download failures
                    fk = item_key(it.get('name'), it.get('num'))
                    if failed.get(fk) in ("download_failed",):
                        dl_fail_in_batch += 1
                await _persist()
            if PSTATE and (dl_fail_in_batch > 0 or downloaded):
                try:
                    pst2 = PSTATE.load_state(); wkey = (pst2.get("active_work") or {}).get("key") or PSTATE.work_key(name, cat)
                    ent = PSTATE.get_work_entry(pst2, wkey)
                    # ★ أي نجاح في الدفعة يكسر سلسلة الفشل. العداد تراكمي فقط
                    #   على الفشل المتتابع، وليس على عمر العمل كله.
                    if downloaded:
                        ent['download_fail_count'] = 0
                        ent.pop('skipped_at', None)
                    if dl_fail_in_batch > 0:
                        ent['download_fail_count'] = int(ent.get('download_fail_count') or 0) + dl_fail_in_batch
                        ent['last_download_fail_at'] = now_iso()
                        if int(ent['download_fail_count']) >= 2:
                            # ★ لا نحجب العمل كله هنا. الحلقات الأخرى قد تكون سليمة،
                            #   وحجب العمل مع طابور أحادي العمل كان يوقف الرفع أيامًا.
                            print(f"   ⚠️  فشل التحميل {ent['download_fail_count']} مرات — سنكمل بقية حلقات العمل.", flush=True)
                    ent['status'] = 'active'
                    ent.pop('skipped_at', None)
                    PSTATE.save_state(pst2)
                except Exception:
                    pass
            if stop.is_set():
                await _persist(force_push=True)
                return False

            # 2) رفع الدفعة بالترتيب
            if downloaded:
                print(f"   ⬆️  رفع الدفعة ({len(downloaded)} ملف جاهز)...", flush=True)
                # تأكيد ترتيب بالرقم
                downloaded.sort(key=lambda x: int(x[0].get("num") or 0))
                total_up = len(downloaded)
                upload_fail_count = 0
                if PSTATE:
                    try:
                        pst2 = PSTATE.load_state(); wkey0 = (pst2.get("active_work") or {}).get("key") or PSTATE.work_key(name, cat)
                        upload_fail_count = int(PSTATE.get_work_entry(pst2, wkey0).get('upload_fail_count') or 0)
                    except Exception:
                        upload_fail_count = 0
                for idx, (it, path) in enumerate(downloaded, start=1):
                    if stop.is_set(): break
                    if PSTATE and PSTATE.is_paused_manual():
                        print("⏸️  إيقاف يدوي أثناء الرفع — توقف آمن.", flush=True)
                        stop.set(); break
                    try:
                        mb = Path(path).stat().st_size / 1048576
                        print(f"   ✔️  [{idx}/{total_up}] حلقة {it.get('num')}: جاهزة للرفع ({mb:.1f}MB)", flush=True)
                    except Exception:
                        pass
                    before_key = item_key(it.get('name'), it.get('num'))
                    before_done = before_key in done_keys or before_key in uploaded
                    await _upload_item(it, path, idx, total_up)
                    await _persist(force_push=True)
                    # إذا فشل الرفع ولم يُسجّل كمنجز، اعتبره فشل رفع لهذا العمل
                    now_done = before_key in done_keys or before_key in uploaded
                    if (not before_done) and (not now_done) and failed.get(before_key) == "upload_failed":
                        upload_fail_count += 1
                        if PSTATE:
                            try:
                                pst2 = PSTATE.load_state(); wkey = (pst2.get("active_work") or {}).get("key") or PSTATE.work_key(name, cat)
                                ent = PSTATE.get_work_entry(pst2, wkey)
                                ent['upload_fail_count'] = upload_fail_count
                                ent['last_upload_fail_at'] = now_iso()
                                PSTATE.save_state(pst2)
                            except Exception:
                                pass
                        if upload_fail_count >= 2:
                            # ★ لا نحجب بقية العمل بسبب حلقة واحدة فشل رفعها.
                            print(f"   ⚠️  فشل الرفع {upload_fail_count} مرات — سنكمل بقية حلقات العمل.", flush=True)
                    elif now_done and not before_done:
                        # ★ الرفع الناجح يصفّر سلسلة فشل الرفع.
                        upload_fail_count = 0
                        if PSTATE:
                            try:
                                pst2 = PSTATE.load_state(); wkey = (pst2.get("active_work") or {}).get("key") or PSTATE.work_key(name, cat)
                                ent = PSTATE.get_work_entry(pst2, wkey)
                                ent['upload_fail_count'] = 0
                                ent.pop('skipped_at', None)
                                PSTATE.save_state(pst2)
                            except Exception:
                                pass
                    try:
                        if os.environ.get("LIVE_PUBLISH", "1") != "0":
                            await asyncio.wait_for(asyncio.to_thread(_live_publish_catalog), 120)
                    except Exception:
                        pass
            else:
                print("   ⚠️ لم ينجح تنزيل أي عنصر في هذه الدفعة — استبعاد الفاشل والمتابعة للحلقات التالية.", flush=True)
                await _persist(force_push=True)
                # ★ لا نخرج هنا: الحلقة الفاشلة صارت في failed، والدورة التالية
                #   ستختار الحلقة التالية بدلًا من إعادة نفس الحلقة حتى نهاية الوقت.
                continue

            await _persist(force_push=True)
        return False

    try:
        if active:
            completed = await process_active_work(active)
            # إذا اكتمل العمل وبقي وقت، جرّب الانتقال لعمل تالي في هذه الجلسة
            while completed and not stop.is_set() and (time.time() - start <= MAX_RUNTIME):
                if PSTATE and PSTATE.is_paused_manual():
                    break
                pst2 = PSTATE.load_state() if PSTATE else {}
                # اختر عملاً تاليًا
                next_active = None
                groups2 = [g for g in groups if g["name"] != (active["name"] if active else "")]
                # أعد حساب المعلق
                valid_groups = []
                for g in groups2:
                    pend = [it for it in g["items"] if item_key(it.get("name"),it.get("num")) not in done_keys and item_key(it.get("name"),it.get("num")) not in uploaded]
                    if pend:
                        valid_groups.append(g)
                groups = valid_groups
                if not groups:
                    break
                if PSTATE:
                    order = pst2.get("category_order") or PSTATE.DEFAULT_CATEGORY_ORDER
                    start_idx = int(pst2.get("category_cursor") or 0) % (len(order) or 1)
                    chosen = None
                    for step in range(len(order) or 1):
                        ci = (start_idx + step) % (len(order) or 1)
                        target_cat = (order[ci] or "").strip() if order else ""
                        for g in groups:
                            gcat = (g.get("category") or "").strip()
                            if target_cat and gcat != target_cat:
                                continue
                            chosen = g; pst2["category_cursor"] = ci; break
                        if chosen: break
                    if not chosen: chosen = groups[0]
                    active = chosen
                    pst2["active_work"] = {"name": active["name"], "category": active.get("category",""), "key": PSTATE.work_key(active["name"], active.get("category",""))}
                    PSTATE.save_state(pst2)
                else:
                    active = groups[0]
                completed = await process_active_work(active)
        else:
            # توافق مع السلوك القديم إن لم تتوفر مجموعات
            print("ℹ️  لا يوجد عمل نشط محدد — لا عناصر قابلة للمعالجة.", flush=True)
    finally:
        try:
            await uploader.stop()
        except Exception:
            pass

    new_items = _queue_remaining()
    queue_save(new_items)
    save(R.UPLOADED, uploaded)
    save(R.SKIPPED_LOG, skipped)

    elapsed = (time.time() - start) / 60
    print(f"\n⏱️  انتهى في {elapsed:.1f}د | ✅ {len(done_keys)} حلقة مرفوعة | ❌ {len(failed)} فشل | متبقٍّ {len(new_items)}", flush=True)
    await asyncio.to_thread(R._git_push_docs, True)
    return 0


CAPTION_FLAG = "data/caption_repair.json"


def _live_publish_catalog():
    """ينشر الحلقات الجديدة في كتالوج التطبيق (cima-data) والموقع فورًا."""
    import subprocess as _sp
    here = os.path.dirname(os.path.abspath(__file__))
    # ★ --force: كل رفع جديد يجب أن يصل لكتالوج التطبيق فورًا، بلا انتظار
    #   الفاصل الزمني ولا انتظار إعادة بناء الموقع في نهاية الدورة.
    r = _sp.run([sys.executable, os.path.join(here, "tools", "publish_live.py"), "--force"],
                cwd=here, timeout=220)
    return r.returncode == 0


def _repair_captions_if_requested():
    """
    ★ إصلاح عناوين الرسائل القديمة على تليجرام (مرة واحدة، محدود لكل دورة).
    يُفعّل بوجود data/caption_repair.json {"limit": N}. بعد النجاح يُعاد
    تسميته إلى .done.json حتى لا يتكرر كل دورة.
    """
    import json as _json
    import os as _os
    if not _os.path.exists(CAPTION_FLAG):
        return
    try:
        cfg = _json.load(open(CAPTION_FLAG, encoding="utf-8")) or {}
    except Exception:
        cfg = {}
    limit = int(cfg.get("limit") or 150)
    print(f"🏷️  إصلاح عناوين تليجرام (حتى {limit} رسالة)…", flush=True)
    try:
        sys.path.insert(0, "tools")
        import repair_captions
        rc = repair_captions.main(["--limit", str(limit)])
        print(f"🏷️  نتيجة الإصلاح: rc={rc}", flush=True)
        remaining = 1 if rc == 2 else 0
        if not remaining:
            _os.replace(CAPTION_FLAG, CAPTION_FLAG.replace(".json", ".done.json"))
    except Exception as exc:
        print(f"⚠️ فشل إصلاح العناوين: {type(exc).__name__} {str(exc)[:160]}", flush=True)
    try:
        R._git_push_docs(force=True)
    except Exception:
        pass


NUMBER_FLAG = "data/fix_numbering.json"


MEDIA_DB = Path("data/episode_media.json")
_media_cache = None


def _media_db():
    global _media_cache
    if _media_cache is None:
        try:
            _media_cache = json.loads(MEDIA_DB.read_text(encoding="utf-8")) or {}
        except Exception:
            _media_cache = {}
    return _media_cache


def _duration_of(path):
    try:
        return float(_get_duration(str(path)) or 0)
    except Exception:
        return 0.0


def _file_sig(path):
    """(الحجم، بصمة md5) — البصمة تكشف إعادة نشر نفس الملف بأي اسم."""
    try:
        size = Path(path).stat().st_size
    except Exception:
        size = 0
    h = ""
    try:
        import hashlib
        md5 = hashlib.md5()
        with open(path, "rb") as fh:
            for chunk in iter(lambda: fh.read(1024 * 1024), b""):
                md5.update(chunk)
        h = md5.hexdigest()
    except Exception:
        h = ""
    return size, h


def _dup_content(name, num, path, tol=3.0):
    """★ يعيد رقم حلقة مرفوعة سابقًا تماثل هذا الملف، أو None.

    القاعدة (إصلاح 8 نوفمبر — النسخة 2): **بصمة md5 هي الحكم**.
      • md5 متطابق ⇒ نفس الملف حرفيًا ⇒ مكرّر.
      • سجل قديم بلا md5 ⇒ الحجم متطابق بايتًا + المدة ±1ث ⇒ مكرّر.
    لا تُستخدم مقارنة «الحجم ±1.5%» بعد الآن: الضغط ينتج أحجامًا متقاربة
    جدًا لنفس المسلسل (43.1–43.4MB)، فكانت تُسقط حلقات سليمة
    (89/92/93/94/95 من «مسلسل احتمال حب») وتُعلّمها duplicate_content.
    """
    dur = _duration_of(path)
    if dur < 60:
        return None
    try:
        num_i = int(num)
    except Exception:
        return None
    size, md5 = _file_sig(path)
    want_work = _canon_work(name)
    for key, rec in _media_db().items():
        nm, _, ep = key.partition("|")
        # ★ قارن العمل مطبَّعًا لا حرفيًا: «مسلسل احتمال حب» و«احتمال حب»
        #   عمل واحد، وكانت البصمة لا تكشف تكراره بين الاسمين.
        if _canon_work(nm) != want_work:
            continue
        try:
            epn = int(str(ep).replace("ep", ""))
        except Exception:
            continue
        if epn == num_i:
            continue
        rec_hash = str(rec.get("md5") or "")
        try:
            rec_size = int(rec.get("size") or 0)
            rec_dur = float(rec.get("dur") or 0)
        except Exception:
            rec_size, rec_dur = 0, 0.0
        if rec_hash and md5:
            if rec_hash == md5:
                return epn
            continue          # بصمتان مختلفتان ⇒ ملفان مختلفان حتمًا
        # سجل قديم بلا بصمة: تطابق حجم بايتي + مدة متقاربة جدًا
        if rec_size > 0 and size > 0 and rec_size == size and rec_dur > 0:
            if abs(rec_dur - dur) <= 1.0:
                return epn
    return None


def _remember_media(name, num, path):
    dur = _duration_of(path)
    if dur <= 0:
        return
    db = _media_db()
    try:
        _size, _md5 = _file_sig(path)
        db[f"{name}|ep{num}"] = {"dur": round(dur, 1),
                                 "size": _size,
                                 "md5": _md5,
                                 "at": now_iso()}
        MEDIA_DB.parent.mkdir(parents=True, exist_ok=True)
        MEDIA_DB.write_text(json.dumps(db, ensure_ascii=False, indent=1),
                            encoding="utf-8")
    except Exception:
        pass


def _fix_numbering_if_requested():
    """تصحيح أرقام الحلقات القديمة على تليجرام.

    يُفعَّل بوجود data/fix_numbering.json، مثال:
        {"limit": 400, "allow_delete": false}
    الافتراضي: تصحيح العناوين + تنظيف السجلات الوهمية فقط، بلا حذف أي رسالة.
    بعد النجاح يُعاد تسمية الملف إلى .done.json حتى لا يتكرر كل دورة.
    """
    import json as _json
    import os as _os
    if not _os.path.exists(NUMBER_FLAG):
        return
    try:
        cfg = _json.load(open(NUMBER_FLAG, encoding="utf-8")) or {}
    except Exception:
        cfg = {}
    limit = int(cfg.get("limit") or 400)
    args = ["--apply", "--limit", str(limit)]
    if cfg.get("allow_delete"):
        args.append("--allow-delete")
    print(f"🔢 تصحيح أرقام الحلقات على تليجرام (حتى {limit})…", flush=True)
    try:
        sys.path.insert(0, "tools")
        import fix_numbering
        rc = fix_numbering.main(args)
        print(f"🔢 نتيجة التصحيح: rc={rc}", flush=True)
        if rc == 0:
            _os.replace(NUMBER_FLAG, NUMBER_FLAG.replace(".json", ".done.json"))
    except Exception as exc:
        print(f"⚠️ فشل تصحيح الأرقام: {type(exc).__name__} {str(exc)[:160]}",
              flush=True)
    try:
        R._git_push_docs(force=True)
    except Exception:
        pass


def _apply_blocklist():
    """حذف الحلقات المدرجة في data/blocklist.json — يعمل في كل دورة.

    مستقل عن علم fix_numbering لأنه إجراء صريح ومحدود، ومتكرّر بأمان
    (لا شيء يُحذف بعد المرة الأولى).
    """
    import os as _os
    if not _os.path.exists("data/blocklist.json"):
        return
    try:
        sys.path.insert(0, "tools")
        import fix_numbering
        fix_numbering.main(["--apply", "--blocklist-only"])
    except Exception as exc:
        print(f"⚠️ فشل تطبيق قائمة المنع: {type(exc).__name__} {str(exc)[:140]}",
              flush=True)
        return
    try:
        R._git_push_docs(force=True)
    except Exception:
        pass


def _requeue_dubbed():
    """★ المدبلج أولًا: استبدال رابط كل حلقة pending بنسختها المدبلجة (u3seq)
    قبل قراءة الطابور — المصادر القديمة محذوفة/بطيئة، والمدبلج ينزل سريعًا."""
    try:
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        from tools import requeue_dubbed as _rq
        _rq.main()
    except Exception as _e:
        print(f"   ⚠️ إعادة التوجيه للمدبلج: {str(_e)[:110]}", flush=True)


def main():
    try:
        _apply_blocklist()
        _requeue_dubbed()
        _fix_numbering_if_requested()
        _repair_captions_if_requested()
        return asyncio.run(amain())
    except Exception as e:
        print(f"\n❌ فشل حرج: {str(e)[:300]}", flush=True)
        traceback.print_exc()
        try:
            R._git_push_docs(force=True)
        except Exception:
            pass
        return 1


if __name__ == "__main__":
    import steplog; steplog.start("dlup")
    sys.exit(main())
