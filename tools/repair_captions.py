#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
repair_captions.py — يصحّح أسماء/أرقام الحلقات على تليجرام ليطابق الواقع.

المصدر: data/caption_map.json (يولّده tools/split_seasons_docs.py)
  {mid, file_id, old:{series,episode}, new:{series,episode}}

السلامة:
  · يتحقق أولًا من كابشن الرسالة الحالي: لا يعدّل إن كان الرقم لا يطابق
    المتوقع في الخريطة (يتجنّب لمس رسالة خطأ).
  · إن كان الكابشن صحيحًا مسبقًا ⇒ يسجّله كمنتهٍ بلا تعديل.
  · يتعامل مع FloodWait بالانتظار المطلوب، و«not modified» كنجاح.
  · only_renumbered=true ⇒ يعدّل فقط الحلقات التي تغيّر رقمها (الخطأ الفعلي)
    ويترك أسماء الموسم الأول كما هي لتقليل التعديلات.
  · السجل في data/caption_repair_state.json ⇒ قابل للاستكمال على دفعات.
"""
import argparse
import asyncio
import json
import os
import re
import sys
from pathlib import Path

MAP = Path("data/caption_map.json")
STATE = Path("data/caption_repair_state.json")
NUM_RE = re.compile(r"الحلقة\s*(\d+)")


def _env(name, default=""):
    return os.environ.get(name) or default


def _load_state():
    if STATE.exists():
        try:
            return json.loads(STATE.read_text(encoding="utf-8"))
        except Exception:
            pass
    return {}


def _save_state(d):
    STATE.write_text(json.dumps(d, ensure_ascii=False), encoding="utf-8")


def select(rows, state, limit, only_renumbered):
    out = []
    for r in rows:
        mid = str(r.get("mid") or "")
        if not mid or mid in state:
            continue
        if only_renumbered and r["old"]["episode"] == r["new"]["episode"]:
            continue
        out.append(r)
        if len(out) >= limit:
            break
    return out


async def _run(limit: int, dry: bool, only_renumbered: bool) -> int:
    from pyrogram import Client
    from pyrogram.errors import FloodWait

    if not MAP.exists():
        print("لا خريطة عناوين"); return 1
    rows = json.loads(MAP.read_text(encoding="utf-8"))
    state = _load_state()
    todo = select(rows, state, limit, only_renumbered)
    pending = [r for r in rows if str(r.get("mid")) not in state
               and (not only_renumbered or r["old"]["episode"] != r["new"]["episode"])]
    print(f"📝 تحتاج تصحيحًا: {len(pending)} | هذه الجلسة: {len(todo)}", flush=True)
    if dry or not todo:
        for r in todo[:8]:
            print(f"   {r['old']['series']} — {r['old']['episode']}  →  "
                  f"{r['new']['series']} — {r['new']['episode']}", flush=True)
        return 0

    app = Client("caption_repair", api_id=int(_env("API_ID", "0") or 0),
                 api_hash=_env("API_HASH"), session_string=_env("SESSION_STRING"),
                 in_memory=True)
    chat = int(_env("CHANNEL_ID", "0") or 0)
    ok = fixed = skipped = failed = 0

    async with app:
        for i in range(0, len(todo), 50):
            chunk = todo[i:i + 50]
            ids = [int(r["mid"]) for r in chunk]
            try:
                msgs = await app.get_messages(chat, ids)
            except FloodWait as e:
                await asyncio.sleep(int(e.value) + 2)
                msgs = await app.get_messages(chat, ids)
            for r, m in zip(chunk, msgs):
                mid = str(r["mid"])
                if m is None or getattr(m, "empty", False):
                    state[mid] = "MISSING"
                    skipped += 1
                    continue
                cur = (m.caption or "").strip()
                m_cur = NUM_RE.search(cur)
                cur_num = int(m_cur.group(1)) if m_cur else None
                want = f"{r['new']['series']} — الحلقة {r['new']['episode']}"
                if cur == want:
                    state[mid] = "ALREADY"
                    skipped += 1
                    continue
                if cur_num is not None and cur_num != int(r["old"]["episode"]):
                    state[mid] = f"MISMATCH cur={cur_num} old={r['old']['episode']}"
                    skipped += 1
                    continue
                for attempt in range(3):
                    try:
                        await app.edit_message_caption(chat, int(r["mid"]), caption=want)
                        state[mid] = want
                        fixed += 1
                        ok += 1
                        break
                    except FloodWait as e:
                        wait = int(getattr(e, "value", 30)) + 3
                        print(f"   ⏳ FloodWait {wait}s", flush=True)
                        await asyncio.sleep(wait)
                    except Exception as e:
                        msg = str(e)
                        if "not modified" in msg.lower():
                            state[mid] = want
                            skipped += 1
                            break
                        if attempt == 2:
                            state[mid] = f"ERR {type(e).__name__}"
                            failed += 1
                        else:
                            await asyncio.sleep(3)
                await asyncio.sleep(1.1)
            _save_state(state)
            print(f"   … دفعة {i//50 + 1}: صُحّح {fixed} | تُخطّي {skipped} | فشل {failed}", flush=True)

    _save_state(state)
    remaining = len([r for r in rows if str(r.get("mid")) not in state])
    print(f"✅ صُحّح {fixed} | تُخطّي {skipped} | فشل {failed} | متبقٍّ {remaining}", flush=True)
    return 0 if (failed == 0 and remaining == 0) else 2


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=200)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--all", action="store_true", help="يشمل أسماء الموسم الأول أيضًا")
    a = ap.parse_args(argv)
    loop = asyncio.new_event_loop()
    try:
        return loop.run_until_complete(_run(a.limit, a.dry_run, not a.all))
    finally:
        loop.close()


if __name__ == "__main__":
    sys.exit(main())
