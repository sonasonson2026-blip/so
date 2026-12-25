#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""scan_library.py — مسح كامل لقنوات تلجرام بالكابشن وتحديث قاعدة البيانات.

يعمل داخل الكرنل (صاحب الجلسة) حتى لا تتكرر الجلسة في مكانين.
  python3 tools/scan_library.py            # مسح كامل للقناتين ثم تصدير docs
  python3 tools/scan_library.py --limit 5000
"""
import asyncio, json, os, sys

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(HERE, "tools"))
import library_db as L

# (المعرّف الرقمي، اسم القناة) — الاسم ضروري: الجلسة الجديدة بلا كاش أقران
# فالمعرّف الرقمي يرمي ValueError: Peer id invalid
CHANNELS = {"ShoofCima": (os.environ.get("SHOFCIMA_ID", "-1003538733863"), "@shoofcima"),
            "ShoofFilm": (os.environ.get("SHOOFFILM_ID", "-1002135176428"), "@shoofFilm")}


def _media_size(msg):
    """حجم الملف الحقيقي: مستند/فيديو/صوت. كان يقرأ document فقط فيسجّل 0
    لأغلب الفيديوهات، فتفسد حسابات البث والحد الأقصى للحجم."""
    for attr in ("document", "video", "audio", "voice", "video_note", "animation"):
        m = getattr(msg, attr, None)
        if m is None:
            continue
        v = getattr(m, "file_size", None)
        if isinstance(v, int) and v > 0:
            return v
    return 0


async def _scan(app, cn, label, target, limit, total):
    """يمسح قناة واحدة ويحدّث القاعدة. الهدف رقمي أو @username."""
    batch = []
    async for msg in app.get_chat_history(target, limit=limit):
        cap = (msg.caption or msg.text or "").strip()
        if not cap and not getattr(msg, "media", None):
            continue
        batch.append({"mid": msg.id, "ch": label.lower(), "caption": cap,
                      "size": _media_size(msg),
                      "file_id": "", "date": msg.date.isoformat() if msg.date else "",
                      "has_media": bool(getattr(msg, "media", None))})
        if len(batch) >= 400:
            r = L.upsert_items(cn, batch)
            total += r["new"] + r["updated"]
            batch = []
            print(f"  … {label}: {total}", flush=True)
    if batch:
        r = L.upsert_items(cn, batch)
        total += r["new"] + r["updated"]
    print(f"✅ {label}: انتهى", flush=True)
    return total


async def run(limit):
    # ★ Pyrogram وليس Telethon: جلسة المستودع (data/tg_session.json) مُصدَّرة من
    #   Pyrogram، و Telethon يرفضها بـ ValueError: Not a valid string فيموت المسح
    #   كل دورة فتظل قاعدة المكتبة قديمة ويُرفض النشر.
    from pyrogram import Client
    session = os.environ["SESSION_STRING"]
    api_id = int(os.environ["API_ID"])
    api_hash = os.environ["API_HASH"]
    cn = L.connect()
    total = 0
    app = Client("scan_library", api_id=api_id, api_hash=api_hash,
                 session_string=session, in_memory=True, no_updates=True)
    async with app:
        for label, (cid, uname) in CHANNELS.items():
            # ★ الجلسة الجديدة بلا كاش محلي ⇒ «Peer id invalid: -100…» على المعرّف
            #   الرقمي فيفشل المسح كله (وتظل المكتبة قديمة فيُرفض النشر).
            #   نحلّ الاسم أولًا ليمتلئ الكاش، ولو فشل الحل نمسح بالاسم مباشرة.
            try:
                await app.get_chat(uname)
            except Exception as _re:
                print(f"⚠️ تعذّر حل {uname} ({type(_re).__name__}) — المسح بالاسم", flush=True)
            try:
                total = await _scan(app, cn, label, int(cid), limit, total)
            except Exception as e:
                print(f"⚠️ {label}: فشل بالمعرّف الرقمي ({type(e).__name__}: {e}) — إعادة بالاسم {uname}",
                      flush=True)
                total = await _scan(app, cn, label, uname, limit, total)
    print("قاعدة البيانات:", json.dumps(L.stats(cn), ensure_ascii=False))
    print("التصدير:", json.dumps(L.export_docs(cn), ensure_ascii=False))


if __name__ == "__main__":
    lim = None
    if "--limit" in sys.argv:
        lim = int(sys.argv[sys.argv.index("--limit") + 1])
    asyncio.run(run(lim))
