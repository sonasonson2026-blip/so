"""
state.py — حالة مشتركة بين سكربتات الأتمتة المنفصلة.

الملفات:
    data/queue.json   طابور التنزيل (عنصر لكل حلقة جديدة)
    data/health.json  نتيجة فحص الصحة
    data/lock.json    قفل عام (best-effort)
"""

import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

from config import DATA_DIR

QUEUE = DATA_DIR / "queue.json"
HEALTH = DATA_DIR / "health.json"
LOCK = DATA_DIR / "lock.json"

STATUS_PENDING = "pending"
STATUS_DOWNLOADING = "downloading"
STATUS_DOWNLOADED = "downloaded"
STATUS_UPLOADING = "uploading"
STATUS_UPLOADED = "uploaded"
STATUS_FAILED = "failed"

RETRYABLE = (STATUS_PENDING, STATUS_DOWNLOADING, STATUS_FAILED)


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def load(path, default):
    p = Path(path)
    if p.exists():
        try:
            with open(p, encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    return default


def save(path, data):
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + ".tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    os.replace(tmp, p)


def item_key(name: str, num) -> str:
    try:
        num = int(num)
    except Exception:
        pass
    return f"{name}|ep{num}"


def queue_load() -> dict:
    return load(QUEUE, {"items": [], "updated_at": ""})


def queue_save(items):
    save(QUEUE, {"items": list(items), "updated_at": now_iso()})


def lock_acquire(owner: str, stale_sec: int = 3600) -> bool:
    """قفل بسيط مع اعتبار الأقفال القديمة منتهية تلقائياً."""
    cur = load(LOCK, {})
    ts = float(cur.get("ts", 0) or 0)
    if cur and cur.get("owner") != owner and (time.time() - ts) < stale_sec:
        return False
    save(LOCK, {"owner": owner, "ts": time.time(), "at": now_iso()})
    return True


def lock_release():
    try:
        p = Path(LOCK)
        if p.exists():
            p.unlink()
    except Exception:
        pass


def health_block_publish() -> bool:
    """هل يجب منع نشر الموقع (صحة سيئة)؟"""
    return bool(load(HEALTH, {}).get("block_publish"))
