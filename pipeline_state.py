#!/usr/bin/env python3
"""pipeline_state.py — حالة خط التشغيل (عمل واحد، دفعات، استئناف/إيقاف يدوي)."""
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

try:
    from config import DATA_DIR
except Exception:
    DATA_DIR = Path("data")

STATE_FILE = Path(DATA_DIR) / "pipeline_state.json"
PAUSE_FILE = Path(DATA_DIR) / "PIPELINE_PAUSED"
STOP_FILE = Path(DATA_DIR) / "PIPELINE_STOP"

# تصنيفات التدوير الافتراضية (يمكن تعديلها لاحقاً)
DEFAULT_CATEGORY_ORDER = [
    "مسلسلات تركية مدبلجة",
    "مسلسلات كورية مدبلجة",
    "مسلسلات هندية مدبلجة",
    "مسلسلات تركية مترجمة",
    "أفلام عربية",
    "أفلام أجنبية مدبلجة",
    "مسلسلات عربية",
]


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _load_json(p, default):
    try:
        if Path(p).exists():
            with open(p, encoding="utf-8") as f:
                return json.load(f)
    except Exception:
        pass
    return default


def _save_json(p, data):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + ".tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    os.replace(tmp, p)


def load_state():
    st = _load_json(STATE_FILE, {})
    if not isinstance(st, dict):
        st = {}
    st.setdefault("category_cursor", 0)
    st.setdefault("category_order", list(DEFAULT_CATEGORY_ORDER))
    st.setdefault("active_work", None)      # {"name":..., "category":..., "key":...}
    st.setdefault("work_status", {})        # key -> {status, episodes:{num:{status,err,at}}, updated_at}
    st.setdefault("batch_size", 5)
    st.setdefault("paused_manual", False)
    st.setdefault("updated_at", None)
    return st


def save_state(st):
    st = dict(st or {})
    st["updated_at"] = now_iso()
    _save_json(STATE_FILE, st)
    return st


def is_paused_manual(st=None):
    # ملف الإيقاف اليدوي له الأولوية (سهل الإنشاء/الحذف من الخارج)
    if PAUSE_FILE.exists() or STOP_FILE.exists():
        return True
    st = st or load_state()
    return bool(st.get("paused_manual"))


def set_paused_manual(paused: bool):
    st = load_state()
    st["paused_manual"] = bool(paused)
    save_state(st)
    if paused:
        try:
            PAUSE_FILE.write_text(now_iso(), encoding="utf-8")
        except Exception:
            pass
    else:
        for p in (PAUSE_FILE, STOP_FILE):
            try:
                if p.exists():
                    p.unlink()
            except Exception:
                pass
    return st


def clear_pause_files():
    for p in (PAUSE_FILE, STOP_FILE):
        try:
            if p.exists():
                p.unlink()
        except Exception:
            pass


def work_key(name, category=""):
    # مفتاح مستقر للعمل النشط (الاسم كما في الطابور/الفهرس)
    return f"{(category or '').strip()}||{(name or '').strip()}"


# ════════════════════════════════════════════════════════════════════════
# ★ استعادة العمل المحجوب بعد فترة انتظار (cooldown)
#   المشكلة: عملٌ فشل تنزيل 3 حلقات في 24-11 فصار skipped_download_failures،
#   وظلّ الطابور يمتلئ به وحده، فيمنع dlup اختيار أي عمل آخر → صفر رفع أيامًا.
#   القاعدة: الحجب صالح لفترة محدودة فقط؛ بعدها يُعاد العمل تلقائيًا إلى
#   active وتُصفّر العدّادات (السجل التاريخي للمحاولات يبقى في episodes).
# ════════════════════════════════════════════════════════════════════════
FAILURE_COOLDOWN_H = max(1, int(os.environ.get("WORK_FAILURE_COOLDOWN_H", "24") or "24"))


def _iso_ts(value):
    try:
        return datetime.fromisoformat(str(value or "").replace("Z", "+00:00")).timestamp()
    except Exception:
        return 0.0


def work_blocked(st, name, category="", reset=True):
    """هل العمل محجوب بفشل متكرر؟ يُعيد ضبطه تلقائيًا بعد cooldown.

    يُعدّل `st` في الذاكرة فقط؛ على المستدعي حفظ الحالة مرة واحدة إن لزم.
    """
    key = work_key(name, category)
    ent = ((st or {}).get("work_status") or {}).get(key) or {}
    status = ent.get("status")
    dfail = int(ent.get("download_fail_count") or 0)
    ufail = int(ent.get("upload_fail_count") or 0)
    if status not in ("skipped_download_failures", "skipped_upload_failures") and max(dfail, ufail) < 3:
        return False
    mark = (ent.get("skipped_at") or ent.get("last_download_fail_at")
            or ent.get("last_upload_fail_at") or ent.get("updated_at") or "")
    ts = _iso_ts(mark)
    if ts and (datetime.now(timezone.utc).timestamp() - ts) >= FAILURE_COOLDOWN_H * 3600:
        if reset:
            ent["status"] = "active"
            ent["download_fail_count"] = 0
            ent["upload_fail_count"] = 0
            ent.pop("skipped_at", None)
            ent["cooldown_reset_at"] = now_iso()
            ent["updated_at"] = now_iso()
            if isinstance(st, dict) and isinstance(st.get("work_status"), dict):
                st["work_status"][key] = ent
        return False
    # بلا تاريخ موثّق → نبقى حذرين ونمنع العمل
    return True


def get_work_entry(st, key):
    ws = st.setdefault("work_status", {})
    ent = ws.get(key)
    if not isinstance(ent, dict):
        ent = {"status": "active", "episodes": {}, "created_at": now_iso()}
        ws[key] = ent
    ent.setdefault("episodes", {})
    ent.setdefault("status", "active")
    return ent


def mark_episode(st, key, num, status, err=None):
    ent = get_work_entry(st, key)
    eps = ent.setdefault("episodes", {})
    k = str(int(num))
    rec = eps.get(k) if isinstance(eps.get(k), dict) else {}
    rec.update({"status": status, "at": now_iso()})
    if err:
        rec["err"] = str(err)[:300]
    elif status in ("uploaded", "pending", "downloading", "downloaded", "uploading"):
        rec.pop("err", None)
    eps[k] = rec
    ent["updated_at"] = now_iso()
    return rec


def episode_status(st, key, num):
    ent = st.get("work_status", {}).get(key, {}) if isinstance(st, dict) else {}
    rec = (ent.get("episodes") or {}).get(str(int(num)))
    if isinstance(rec, dict):
        return rec.get("status")
    return None


def is_episode_done(st, key, num):
    return episode_status(st, key, num) in ("uploaded", "skipped", "exists")


def normalize_cat(c):
    return (c or "").strip()


def pick_next_category_index(st):
    order = st.get("category_order") or DEFAULT_CATEGORY_ORDER
    idx = int(st.get("category_cursor") or 0) % (len(order) or 1)
    return idx


def advance_category_cursor(st):
    order = st.get("category_order") or DEFAULT_CATEGORY_ORDER
    if not order:
        st["category_cursor"] = 0
    else:
        st["category_cursor"] = (int(st.get("category_cursor") or 0) + 1) % len(order)
    return st["category_cursor"]
