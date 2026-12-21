# تشغيل خط Shoof على GitHub Actions

## الملف
`.github/workflows/dlup.yml` — ينزّل الحلقات من الطابور، يضغطها 240p، يرفعها إلى قناة Telegram، ثم يدفع `data/` إلى هذا المستودع.

## الأسرار المطلوبة
تُضاف من `Settings → Secrets and variables → Actions` (لا تُكتب في أي ملف):

| الاسم | الوصف |
|---|---|
| `API_ID` | Telegram API ID |
| `API_HASH` | Telegram API Hash |
| `SESSION_STRING` | جلسة Pyrogram |
| `CHANNEL_ID` | قناة الرفع |

اختيارية: `CHECK_CHANNELS`، `SOURCE_BASE_URL`، `SOURCE_CATEGORY`، `PROXY_URL`، `PROXY_HOSTS`.

## التشغيل
- يدويًا فقط حاليًا: `Actions → Shoof DLUP (تنزيل + رفع) → Run workflow`.
- تشغيل واحد في كل مرة (concurrency group `shoof-dlup`).
- سقف زمني: 90 دقيقة للمهمة و`DLUP_MAX_RUNTIME=5400` ثانية للخط الناعم.

## إعدادات آمنة (لتفادي تعليق الحساب)
- لا جدولة تلقائية مفتوحة: لا تشغيل 24/7.
- مستودع عام: لا استهلاك لدقائق الفوترة.
- استخدام مقتصر على أتمتة محتوى المشروع نفسه (تنزيل/رفع حلقاتك إلى قناتك).
- لا موازاة: تشغيل واحد فقط، مع إلغاء أي تشغيل قديم عالق يدويًا.
- لا طباعة لأي سرّ في السجلات؛ الـ `.env` يُنشأ داخل بيئة التشغيل فقط.

## ملاحظات
- إن ظهر `HTTP 422: Actions has been disabled for this user` فهذا تعطيل على مستوى الحساب من GitHub وليس إعدادًا في المستودع؛ يلزم مراجعة دعم GitHub.
