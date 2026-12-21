"""
steplog.py — حفظ مخرجات كل خطوة في ملف يُدفع مع الريبو.

المشكلة: سجلّ كِرنل Kaggle لا يُتاح إلا بعد انتهاء الجلسة، فنتعامل مع الأعطال
بدون أي دليل. هذا الملف يعمل tee: يطبع على الشاشة ويكتب أيضًا في
data/<step>.log، و`_git_push_docs` يدفع data/*.log كل 10 دقائق ⇒ سجل حيّ.

الاستخدام:
    import steplog
    steplog.start("dlup")     # قبل أي عمل
"""

import io
import os
import sys

MAX_BYTES = 4 * 1024 * 1024  # حماية: لا ندفع سجلًا ضخمًا


class _Tee(io.TextIOBase):
    def __init__(self, stream, fh):
        self._stream = stream
        self._fh = fh
        self._size = 0

    def write(self, data):
        try:
            self._stream.write(data)
        except Exception:
            pass
        if not data:
            return 0
        if self._size < MAX_BYTES:
            try:
                self._fh.write(data)
                self._fh.flush()
                self._size += len(data)
            except Exception:
                pass
        return len(data)

    def flush(self):
        for f in (self._stream, self._fh):
            try:
                f.flush()
            except Exception:
                pass

    def isatty(self):
        return False

    @property
    def encoding(self):
        return "utf-8"


def start(step: str, path_dir: str = "data") -> None:
    """يبدأ تسجيل مخرجات الخطوة في data/<step>.log (يُعيد التهيئة كل تشغيل)."""
    if os.environ.get("STEPLOG", "1").lower() in ("0", "false", "no"):
        return
    try:
        os.makedirs(path_dir, exist_ok=True)
        path = os.path.join(path_dir, f"{step}.log")
        fh = open(path, "w", encoding="utf-8", errors="replace")
    except Exception as e:  # لا نُفشل الخطوة بسبب السجل
        print(f"⚠️ steplog: تعذّر فتح السجل ({e})", flush=True)
        return
    fh.write(f"# steplog {step} — pid {os.getpid()}\n")
    fh.flush()
    sys.stdout = _Tee(sys.stdout, fh)
    sys.stderr = _Tee(sys.stderr, fh)
    print(f"📝 السجل: {path}", flush=True)
