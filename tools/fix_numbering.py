#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""fix_numbering.py — تصحيح أرقام الحلقات على تليجرام لتطابق محتوى الفيديو.

المبدأ: الرقم الحقيقي للحلقة = رقمها في رابط صفحة المصدر (epnums).
الحلقة مرفوعة بمحتوى تلك الصفحة بالضبط، فأي اختلاف بين رقم التعليق ورقم
الرابط خطأ يجب تصحيحه.

★ لماذا نقرأ التعليقات مباشرة من تليجرام؟
  لأن أي نسخة محلية (uploaded.json أو docs/videos.json) قد تكون قديمة:
  المفاتيح تبقى عالقة عند أرقام قديمة، وبناء الموقع يستخدم كاش مسح القناة.
  القراءة الحيّة هي المصدر الوحيد الموثوق لِما هو معروض فعلًا.

السلوك:
  · يقرأ تعليقات الرسائل دفعةً دفعة (get_messages) من كل قنوات المشروع.
  · يقارن رقم التعليق برقم رابط المصدر.
  · يصحّح التعليق ONLY عند اختلاف مؤكد (+ fallback بين القنوات).
  · لا يحذف شيئًا إلا بطلب صريح --allow-delete (تكرار نفس الرابط والمسلسل).
  · ينظّف السجلات الوهمية (بلا message_id) من data/uploaded.json.

الاستخدام:
  python3 tools/fix_numbering.py                  # عرض فقط (يحتاج جلسة)
  python3 tools/fix_numbering.py --dry-run        # عرض من النسخة المحلية
  python3 tools/fix_numbering.py --apply          # تنفيذ فعلي
  python3 tools/fix_numbering.py --apply --allow-delete
"""
import argparse
import asyncio
import json
import os
import re
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(HERE))
os.chdir(HERE)

import epnums  # noqa: E402

UPLOADED = Path("data/uploaded.json")
PLAN = Path("data/fix_numbering_plan.json")
SITE_DATA = Path("docs/videos.json")

EP_RE = re.compile(r"(?:الحلقة|حلقة|[Ee]pisode|Ep\.?)\s*(\d+)")


def load(path, default):
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except Exception:
        return default


def save(path, obj):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text(json.dumps(obj, ensure_ascii=False, indent=1),
                          encoding="utf-8")


# ══════════════════════ تحليل التعليقات ══════════════════════

def parse_caption(caption):
    """(اسم المسلسل, رقم الحلقة) من تعليق تليجرام."""
    text = (caption or "").strip()
    if not text:
        return None, None
    m = EP_RE.search(text)
    if not m:
        return None, None
    num = int(m.group(1))
    series = None
    for line in text.split("\n"):
        clean = re.sub(r"^[📺🎬🎥🎞️🔹\-•\s]+", "", line).strip()
        if not clean or EP_RE.search(clean):
            continue
        if "الموسم" in clean or "season" in clean.lower():
            continue
        if len(clean) > 2:
            series = clean
            break
    if not series:
        # تعليق من سطر واحد: كل ما قبل «الحلقة N» هو اسم المسلسل
        series = re.sub(r"[\s—–\-|:·]+$", "", text[:m.start()]).strip()
        series = re.sub(r"^[📺🎬🎥🎞️🔹\-•\s]+", "", series).strip() or None
    return series, num


def plan_from_entries(records, idx):
    """يبني الإجراءات: رقم التعليق الحيّ مقابل رقم رابط المصدر.

    records: [{"mid","url","real","key","size","file_id"}]
    idx:     {mid: [{chat, file_id, caption}]}
    """
    rows, unknown = [], []
    for r in records:
        e = match_entry(idx, r)
        if not e:
            unknown.append(r)
            continue
        series, shown = parse_caption(e["caption"])
        if shown is None:
            unknown.append(r)
            continue
        rows.append(dict(r, series=series or "", shown=shown, chat=e["chat"]))

    used = defaultdict(set)
    for r in rows:
        if r["series"] and r["shown"]:
            used[r["series"]].add(r["shown"])

    actions = []
    by_url = defaultdict(list)
    for r in rows:
        if r["url"]:
            by_url[(r["series"], r["url"])].append(r)
    dup = set()
    for _k, group in by_url.items():
        if len(group) < 2:
            continue
        group.sort(key=lambda x: x["mid"])
        for r in group[1:]:
            dup.add(r["mid"])
            actions.append({"key": r["key"], "name": r["series"],
                            "shown": r["shown"], "real": r["real"],
                            "url": r["url"], "message_id": r["mid"],
                            "chat": r["chat"], "size": r["size"],
                            "action": "delete",
                            "reason": f"نفس رابط الحلقة {r['real']} مكرّر"})

    for r in sorted(rows, key=lambda x: x["mid"]):
        if r["mid"] in dup:
            continue
        if r["shown"] == r["real"]:
            continue
        base = {"key": r["key"], "name": r["series"], "shown": r["shown"],
                "real": r["real"], "url": r["url"], "message_id": r["mid"],
                "chat": r["chat"], "size": r["size"]}
        if r["real"] in (used.get(r["series"], set()) - {r["shown"]}):
            actions.append(dict(base, action="conflict",
                                reason=f"الرقم {r['real']} مشغول برسالة أخرى"))
            continue
        actions.append(dict(base, action="relabel",
                            reason="رقم التعليق لا يطابق رابط المصدر"))
    return actions, unknown


def phantoms_from(uploaded):
    out = []
    for key, rec in uploaded.items():
        if not isinstance(rec, dict) or not rec.get("done"):
            continue
        try:
            mid = int(rec.get("message_id") or 0)
        except Exception:
            mid = 0
        if mid <= 0:
            if rec.get("source") == "dup_url":
                continue        # علامة تعارض روابط مقصودة، ليست رسالة
            out.append({"key": key, "url": rec.get("url", ""), "message_id": 0,
                        "action": "drop_phantom",
                        "reason": "سجل بلا رسالة (يمنع رفع الحلقة نهائيًا)"})
    return out


def candidates(uploaded):
    """السجلات التي يمكن التحقق منها: لها رسالة ورابط يحدد رقمًا."""
    out = []
    for key, rec in uploaded.items():
        if not isinstance(rec, dict) or not rec.get("done"):
            continue
        try:
            mid = int(rec.get("message_id") or 0)
        except Exception:
            mid = 0
        if mid <= 0:
            continue
        real = epnums.number_from_url(rec.get("url"))
        if real is None:
            continue
        out.append({"key": key, "mid": mid, "url": rec.get("url", ""),
                    "real": real, "size": rec.get("size"),
                    "file_id": rec.get("file_id") or ""})
    return out


def caption_for(name, num):
    try:
        from uploader import format_caption
        return format_caption(item_name=name, media_type="series",
                              part_number=int(num))
    except Exception:
        return f"{name} — الحلقة {num}"


def summarize(actions):
    counts = {k: sum(1 for a in actions if a["action"] == k)
              for k in ("relabel", "delete", "conflict", "drop_phantom")}
    return counts


def print_plan(actions, unknown=0):
    n_unknown = len(unknown) if isinstance(unknown, (list, tuple)) else (unknown or 0)
    counts = summarize(actions)
    print("📋 الخطة: " + " | ".join(f"{k}={v}" for k, v in counts.items() if v)
          + (f" | تعذّر قراءة تعليق {n_unknown}" if n_unknown else ""))
    per = defaultdict(int)
    for a in actions:
        per[a.get("name") or "—"] += 1
    for name, n in sorted(per.items(), key=lambda kv: -kv[1])[:12]:
        print(f"   · {name}: {n}")
    sample = [a for a in actions if a["action"] in ("relabel", "conflict")]
    for a in sample[:12]:
        print(f"   {a['action']:<9} {a['name']} | {a['shown']} → {a['real']}"
              f" | mid={a['message_id']}")


# ══════════════════════ تليجرام ══════════════════════

async def _resolve_chats(app):
    from config import config
    cands = []
    for c in (config.CHECK_CHANNELS or "").split(","):
        c = c.strip()
        if c:
            cands.append("@" + c.lstrip("@"))
    if config.CHANNEL_ID:
        cands.append(config.CHANNEL_ID)
    chats = []
    for cand in cands:
        try:
            chat = await app.get_chat(cand)
            chats.append((cand, chat.id))
            print(f"   🎯 {getattr(chat, 'title', '')} ({cand})", flush=True)
        except Exception as e:
            print(f"   ⚠️ تعذّر {cand!r}: {str(e)[:70]}", flush=True)
    return chats


def _file_id(msg):
    """معرّف الملف داخل الرسالة (فريد، يميّز نفس الرقم في قناتين)."""
    for attr in ("video", "document", "animation", "audio"):
        obj = getattr(msg, attr, None)
        fid = getattr(obj, "file_id", None)
        if fid:
            return fid
    return ""


async def _fetch_meta(app, chats, mids, chunk=100):
    """mid → [{chat, file_id, caption}] من كل القنوات.

    ★ الرسائل موزّعة على قناتين ومساحة الأرقام متداخلة، فمطابقة الرقم
      وحده غير آمنة. نطابق بـ file_id (فريد لكل فيديو).
    """
    idx = defaultdict(list)
    for cand, chat_id in chats:
        for i in range(0, len(mids), chunk):
            batch = mids[i:i + chunk]
            try:
                msgs = await app.get_messages(chat_id, list(batch))
            except Exception as e:
                print(f"   ⚠️ قراءة {cand} [{i}]: {str(e)[:80]}", flush=True)
                continue
            for m in (msgs or []):
                if not m or getattr(m, "empty", False):
                    continue
                idx[getattr(m, "id", 0)].append({
                    "chat": chat_id, "cand": cand,
                    "file_id": _file_id(m),
                    "caption": getattr(m, "caption", None) or "",
                })
            await asyncio.sleep(0.4)
    return idx


def match_entry(idx, rec):
    """يجد الرسالة المطابقة بالـfile_id (أو بالرقم إن غاب المعرّف)."""
    entries = idx.get(rec["mid"], [])
    fid = rec.get("file_id") or ""
    if fid:
        for e in entries:
            if e["file_id"] == fid:
                return e
        return None
    return entries[0] if len(entries) == 1 else None


async def _delete_blocked(app, chats, uploaded):
    """يحذف رسائل قائمة المنع (وحدها). يعيد العدد المحذوف."""
    try:
        import blocklist as _blk
    except ImportError:
        return 0
    shared = defaultdict(int)
    for _k, _r in uploaded.items():
        if isinstance(_r, dict) and _r.get("done"):
            shared[int(_r.get("message_id") or 0)] += 1
    victims = []
    for k, rec in list(uploaded.items()):
        if not isinstance(rec, dict) or not rec.get("done"):
            continue
        mid = int(rec.get("message_id") or 0)
        if not mid or shared.get(mid, 0) > 1:
            continue                    # مشتركة مع عمل آخر ⇒ لا نحذفها
        _name, _, _ep = k.partition("|")
        try:
            _num = int(str(_ep).replace("ep", ""))
        except Exception:
            _num = None
        if _blk.is_blocked(rec.get("url", ""), k, mid, name=_name, num=_num):
            victims.append((k, mid))
    n = 0
    for k, mid in victims:
        for _cand, chat_id in chats:
            try:
                await app.delete_messages(chat_id, mid)
                break
            except Exception as e:
                if "MESSAGE_ID_INVALID" in str(e):
                    continue
                break
        uploaded.pop(k, None)
        n += 1
        print(f"   🚫 حُذفت من قائمة المنع: {k} (msg={mid})", flush=True)
    if n:
        save(UPLOADED, uploaded)
    return n


async def main_async(args):
    uploaded = load(UPLOADED, {})
    if not uploaded:
        print("⚠️ data/uploaded.json فارغ")
        return 1

    phantoms = phantoms_from(uploaded)
    if args.dry_run:
        # عرض تقديري من نسخة الموقع المحلية (قد تكون قديمة)
        site = {int(r.get("mid") or 0): (r.get("title") or "")
                for r in load(SITE_DATA, []) if isinstance(r, dict)}
        recs = candidates(uploaded)
        idx = {int(r.get("mid") or 0): [{"chat": 0, "file_id": r.get("file_id") or "",
                                        "caption": r.get("title") or ""}]
               for r in load(SITE_DATA, []) if isinstance(r, dict)}
        actions, unknown = plan_from_entries(recs, idx) if idx else ([], len(recs))
        actions += phantoms
        print_plan(actions, unknown)
        save(PLAN, {"generated_at": datetime.now(timezone.utc).isoformat(),
                    "source": "local-cache(docs/videos.json)",
                    "counts": summarize(actions), "actions": actions})
        print(f"📝 {PLAN} (تقديري — للتنفيذ استخدم --apply)")
        return 0

    from pyrogram import Client
    from config import config
    app = Client("fix_numbering", api_id=config.API_ID, api_hash=config.API_HASH,
                 session_string=config.SESSION_STRING, in_memory=True,
                 no_updates=True)
    await app.start()
    ok = deleted = failed = dropped = blocked_deleted = 0
    try:
        chats = await _resolve_chats(app)
        if not chats:
            print("⛔ لا قناة متاحة — تحقّق من SESSION_STRING", flush=True)
            return 3
        if args.blocklist_only:
            _n = await _delete_blocked(app, chats, uploaded)
            print(f"🚫 قائمة المنع: حُذفت {_n} رسالة", flush=True)
            return 0
        recs = candidates(uploaded)
        mids = sorted({r["mid"] for r in recs})
        print(f"🔎 قراءة {len(mids)} رسالة حيّة من {len(chats)} قناة…", flush=True)
        idx = await _fetch_meta(app, chats, mids)
        print(f"   📥 قُرئت {len(idx)} رسالة", flush=True)
        actions, unknown = plan_from_entries(recs, idx)
        actions += phantoms
        print_plan(actions, unknown)
        save(PLAN, {"generated_at": datetime.now(timezone.utc).isoformat(),
                    "source": "live-telegram", "counts": summarize(actions),
                    "actions": actions})

        for a in phantoms:
            if uploaded.pop(a["key"], None) is not None:
                dropped += 1
        if dropped:
            save(UPLOADED, uploaded)
            print(f"🧹 حُذف {dropped} سجلًا وهميًا (بلا رسالة)", flush=True)

        blocked_deleted = await _delete_blocked(app, chats, uploaded)

        kinds = ("relabel", "delete") if args.allow_delete else ("relabel",)
        todo = [a for a in actions if a["action"] in kinds][:args.limit]
        skipped = sum(1 for a in actions if a["action"] == "delete")
        if skipped and not args.allow_delete:
            print(f"ℹ️ {skipped} تكرارًا لم يُحذف (يحتاج --allow-delete)",
                  flush=True)
        if args.dry_run or not todo:
            print("ℹ️ عرض فقط — لم يُعدّل شيء" if args.dry_run else
                  "ℹ️ لا تعديلات مطلوبة", flush=True)
            return 0

        for i, a in enumerate(todo, 1):
            mid = a["message_id"]
            cap = caption_for(a["name"], a["real"]) if a["action"] == "relabel" else None
            done_here, last_err = False, None
            order = ([a["chat"]] if a.get("chat") else []) + \
                    [c for _n, c in chats if c != a.get("chat")]
            for chat_id in order:
                try:
                    if a["action"] == "relabel":
                        await app.edit_message_caption(chat_id, mid, caption=cap)
                    else:
                        await app.delete_messages(chat_id, mid)
                    done_here = True
                    break
                except Exception as e:
                    last_err = e
                    if "MESSAGE_ID_INVALID" in str(e):
                        continue
                    break
            if done_here:
                if a["action"] == "relabel":
                    if a["key"] in uploaded:
                        uploaded[f"{a['name']}|ep{a['real']}"] = uploaded.pop(a["key"])
                    ok += 1
                    print(f"   🏷️ [{i}] {a['name']}: {a['shown']} → {a['real']}",
                          flush=True)
                else:
                    uploaded.pop(a["key"], None)
                    deleted += 1
                    print(f"   🗑️ [{i}] {a['name']}: حُذفت رسالة مكرّرة "
                          f"(رقمها {a['real']})", flush=True)
                if i % 10 == 0:
                    save(UPLOADED, uploaded)
            else:
                failed += 1
                print(f"   ⚠️ [{i}] {a['name']} ({mid}): {str(last_err)[:100]}",
                      flush=True)
    finally:
        try:
            await app.stop()
        except Exception:
            pass
        save(UPLOADED, uploaded)

    print(f"\n✅ النهاية: عُدّل {ok} | حُذف {deleted} | منع {blocked_deleted} | "
          f"وهمي {dropped} | فشل {failed}", flush=True)
    print("ℹ️ شغّل بعدها: python3 build_site.py (أو اتركه لدورة runner)",
          flush=True)
    return 0


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true", help="تنفيذ التعديلات")
    ap.add_argument("--dry-run", action="store_true",
                    help="عرض تقديري من نسخة محلية بدون تليجرام")
    ap.add_argument("--allow-delete", action="store_true",
                    help="حذف الرسائل المكرّرة (نفس المسلسل ونفس الرابط)")
    ap.add_argument("--limit", type=int, default=500)
    ap.add_argument("--blocklist-only", action="store_true",
                    help="حذف رسائل قائمة المنع فقط ثم الخروج")
    args = ap.parse_args(argv)
    if not args.apply and not args.dry_run:
        args.dry_run = True
    return asyncio.run(main_async(args))


if __name__ == "__main__":
    sys.exit(main())
