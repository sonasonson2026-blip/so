# تشغيل خط Shoof على GitHub Actions

## الملف
`.github/workflows/dlup.yml` — ينزّل الحلقات من الطابور، يضغطها 240p، يرفعها إلى قناة Telegram، ثم يزامن الكتالوج مع مستودع التطبيق ويدفع `data/` إلى هذا المستودع.

## الأسرار المطلوبة
تُضاف من `Settings → Secrets and variables → Actions` (لا تُكتب في أي ملف):

| الاسم | الوصف | إلزامي؟ |
|---|---|---|
| `API_ID` | Telegram API ID | نعم |
| `API_HASH` | Telegram API Hash | نعم |
| `SESSION_STRING` | جلسة Pyrogram | نعم |
| `CHANNEL_ID` | قناة الرفع | نعم |
| `APP_REPO_PAT` | توكن يملك push على `shoof-apk`/`cima-data` لنشر الكتالوج | لا (تُخطَّى الخطوة إن غاب) |
| `YT_PROXY` | بروكسي SOCKS5 ليوتيوب (إن توفر خارج WARP) | لا |
| `YT_COOKIES_B64` | كوكيز يوتيوب base64 (للفيديوهات المقيّدة) | لا |
| `PROXY_URL` / `PROXY_HOSTS` | بروكسي لمواقع المشغّلات المحجوبة | لا |

## يوتيوب وCloudflare WARP
- مخارج GitHub محجوبة من يوتيوب (`Sign in to confirm you're not a bot`)، وكذلك Tor.
- المسار المؤكَّد: **Cloudflare WARP** عبر `tools/warp_up.sh` (wgcf + wireproxy ⇒ SOCKS5 على `127.0.0.1:25344`).
- إن نجح WARP تُضبط `YT_PROXY` تلقائيًا؛ وإن فشل تُؤجَّل حلقات يوتيوب ببصمة `youtube_route_down` وتُعاد في الدورة القادمة (بلا حرق محاولات ولا ترميز).
- صيغة التنزيل: تفضيل H.264 + AAC ≤240p وب بتريت صوت منخفض (~40–60MB للحلقة) ⇒ استهلاك بيانات قليل للمشاهد وتفادي إعادة الترميز عند الرافع.

## التشغيل
- جدولة كل 8 ساعات (3 مرات يوميًا) + تشغيل يدوي: `Actions → Shoof DLUP → Run workflow`.
- تشغيل واحد فقط (concurrency group `shoof-dlup`).
- `SERIES_CONCURRENCY=2` ودفعة حلقتين: توازن بين السرعة واستقرار الذاكرة.
- `EPISODE_TIMEOUT=2400` (داخلية) < `DL_TIMEOUT_S=3600` (خارجية) — لا خيوط يتيمة.
- `DLUP_MAX_RUNTIME=9900` (سقف ناعم ~2س45د).

## تثبيت التصنيفات وفحص الأعمال الجديدة
- المرجع الوحيد: `data/series_categories.json` — يحوي التصنيفات الستة المعتمدة، تصنيف كل عمل مثبّت (`locked`)، الأسماء البديلة (`aliases`)، وسجل الأعمال الجديدة المسجّلة مسبقًا (`known_new_works`).
- عند كل مزامنة (`sync_app_catalog.py`) يُعاد فرض `category`/`poster`/`is_movie`/الاسم من السجل، فلا يتغيّر تصنيف عمل قائم أبدًا.
- **قاعدة منع التكرار:** لا يُضاف أي عمل جديد قبل تسجيل تصنيفه في `known_new_works` (ولو كان مسموحًا بالاسم). الأعمال التي تحوي «مترجم/ترجمة» تُستبعد تلقائيًا، والاستثناء الوحيد المسجّل هو «ابن سينا العبقري» ← `مسلسلات تركية مترجمة`.
- فحص مسبق قبل إدخال أي مصدر جديد:
  `python3 tools/category_check.py "اسم العمل"` أو `--scan` لكل الأسماء المعلّقة.
- تسجيل عمل جديد بعد التأكد من مدبلجه/عربيته:
  `python3 tools/category_check.py --add "اسم العمل" "التصنيف"` ثم دفع `data/series_categories.json`.
- لتطبيق قائمة تصنيفات/بوسترات جديدة على المستودعين: `python3 tools/apply_catalog_rules.py` (يتطلب `APP_REPO_PAT`).
- لتوليد السجل من الكتالوج بعد تحديث `data/series.json`: `python3 tools/build_category_registry.py`.

## فحص الأعمال التركية المدبلجة الجديدة
- الأداة: `python3 tools/scan_new_dubbed.py` (أو `--fast`) تفحص `yam` و`larooza` و`cima4u` و`egybest` و`u3seq` و`shahid4u` و`youtube-tabii`، وتكتب `data/new_dubbed_scan.json` بثلاث درجات: `confirmed` (مدبلج مؤكّد بتصنيف/رابط صريح)، `likely`، `hold` (غير مؤكّد — لا يُضاف).
- **لا تُضاف أي حلقة قبل تأكيد `dubbed=True`** عبر `yam.search_series` أو رابط `-مد/مترجم` مستبعد؛ ثم تُسجَّل في `known_new_works` وتُوضع في `data/queue.json` عبر `tools/queue_new_dubbed.py` (يرفع البوستر إلى المستودعين أولًا).
- حالة المصادر عند آخر فحص (2026-12-25): `yam` / `larooza` / `cima4u` / `egybest` / `youtube-tabii` تعمل؛ `u3seq` معطّل (يعيد توجيه إلى `wwv.3seq.*` غير موجود DNS)، و`shahid4u` لا يُرجع أعمالًا.

## البث وجدول العمل
- البث يعمل على Bot-Hosting بالاسم المألوف الثابت `https://shoof-stream.apps.bot-hosting.cloud`؛ `stream_config.json` في `shoof-apk` و`docs/config.js` يشيران إليه، و`/health` يُظهر `mtproto_connected: true`، و`/stream` يُرجع `206 video/mp4` مع Range. رابط Railway القديم متوقّف (`Application not found`).
- التجديد التلقائي: مهمة مجدولة كل 20 دقيقة تفحص `/health`، ثم تعيد تشغيل النشر أو تعيد بناءه بالكامل (نفس الـslug) عند الانقطاع، وتحوّل `stream_config.json` إلى احتياطي Hugging Face إن تفعّل وتعذّر إصلاح الأساسي. لا تتطلب إصدار APK جديد.
- جدول دورات التنزيل: `0 */8 * * *` (00:00 / 08:00 / 16:00 UTC = 02:00 / 10:00 / 18:00 بتوقيت مصر شتاءً)، مدة قصوى 180 دقيقة لكل دورة، وتُزامَن الكتالوج تلقائيًا بعد كل دورة. لا يوجد تجديد/إعادة تشغيل مجدولة للسكربت من جانبنا (يُقرأ من `main` في كل دورة)، ولا موعد انتهاء معروف لبث Railway من هذا المستودع.

## ملاحظات
- الضغط داخل حلقة الحلول البديلة: فشل المصدر/الضغط يجرّب المصدر التالي بدل حرق الحلقة.
- لا `pkill` عام — الإيقاف يستهدف عمليات الخيط نفسه فقط.
- أدوات الاستعادة موجودة في `tools/` (fix_numbering، publish_live، requeue_dubbed، sync_app_catalog …).
- Kaggle محذوف من المتطلبات ولا يُستخدم.
- إن ظهر `HTTP 422: Actions has been disabled for this user` فهذا تعطيل حساب من GitHub وليس إعدادًا بالمستودع.
