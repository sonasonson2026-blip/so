#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""tools/refresh_links.py — جلب روابط الحلقات المدبلجة الحديثة لعملين أو أكثر.

الاستخدام:  python tools/refresh_links.py "الوريث,الوصال"

- يبحث في u3seq (المصدر المدبلج) عن كل حلقات العمل.
- يقارن بما هو موجود في data/queue.json و data/uploaded.json.
- يكتب data/refresh_report.json بما وجده (بلا تعديل الطابور).
- لا يتصل بتليجرام ولا يحتاج أي سرّ.
"""
import json
import os
import re
import subprocess
import sys
import time
from datetime import datetime, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from sources import u3seq  # noqa: E402

# قوائم التشغيل الرسمية المدبلجة على يوتيوب
YT_PLAYLISTS = {
    'الوصال': 'https://www.youtube.com/playlist?list=PLhQ-0joa8ZrpRSgTgqOCLe6F7aL7ZoeBl',
}

QUEUE = os.path.join(ROOT, 'data', 'queue.json')
UPLOADED = os.path.join(ROOT, 'data', 'uploaded.json')
REPORT = os.path.join(ROOT, 'data', 'refresh_report.json')


def _clean(t):
    t = re.sub(r'<[^>]+>', '', t or '')
    return re.sub(r'\s+', ' ', t).strip()


def _core(name):
    return re.sub(r'^مسلسل\s+', '', (name or '').strip()).strip()


def dubbed_map(name, budget_s=180):
    """{رقم الحلقة: رابط} للنسخة المدبلجة من u3seq."""
    key = _core(name)
    out = {}
    deadline = time.monotonic() + budget_s
    for page in (1, 2, 3):
        if time.monotonic() > deadline:
            break
        try:
            posts = u3seq._api_get('/wp-json/wp/v2/posts',
                                   {'search': key, 'per_page': 100, 'page': page},
                                   retries=1) or []
        except Exception as e:
            print('   ⚠️ بحث %s صفحة %d: %s' % (key, page, str(e)[:100]), flush=True)
            break
        if not posts:
            break
        for p in posts:
            title = _clean((p.get('title') or {}).get('rendered', ''))
            link = (p.get('link') or '').strip()
            if key not in title or not link:
                continue
            if 'مترجم' in title:
                continue
            if 'مدبلج' not in title and 'modablaj' not in link:
                continue
            ep = u3seq._extract_ep(title) or u3seq._extract_ep(link)
            if ep:
                out.setdefault(int(ep), link)
    return out


def youtube_playlist(url, timeout=240):
    """{رقم الحلقة: video_id} من playlist عبر yt-dlp (بلا تنزيل)."""
    try:
        r = subprocess.run(
            [sys.executable, '-m', 'yt_dlp', '--flat-playlist', '--no-warnings',
             '--print', '%(id)s\t%(title)s', url],
            capture_output=True, text=True, timeout=timeout)
    except Exception as e:
        return {}, 'timeout/err ' + str(e)[:100], []
    if r.returncode != 0:
        return {}, (r.stderr or '').strip()[-200:], []
    out, raw = {}, []
    for line in r.stdout.splitlines():
        if '\t' not in line:
            continue
        vid, title = line.split('\t', 1)
        raw.append(vid.strip() + ' | ' + title.strip())
        m = re.search(r'الحلقة\s*(\d+)', title)
        if m:
            out.setdefault(int(m.group(1)), vid.strip())
    return out, '', raw


def uploaded_ep(uploaded, core, num):
    """هل الحلقة مرفوعة فعلًا (سجل حقيقي بملف) تحت أي اسم بديل؟"""
    for k, v in uploaded.items():
        if not isinstance(v, dict) or not v.get('file_id'):
            continue
        m = re.match(r'(.+)\|ep(\d+)$', k)
        if not m:
            continue
        if int(m.group(2)) == int(num) and core in m.group(1):
            return True
    return False


def main():
    names = [n.strip() for n in (sys.argv[1] if len(sys.argv) > 1 else '').replace('،', ',').split(',') if n.strip()]
    if not names:
        print('usage: refresh_links.py "الاسم1,الاسم2"')
        return 1
    queue = json.load(open(QUEUE, encoding='utf-8'))
    uploaded = json.load(open(UPLOADED, encoding='utf-8')) if os.path.exists(UPLOADED) else {}
    items = queue.get('items', [])
    in_queue = {(it.get('name'), int(it.get('num') or 0)): it for it in items}
    report = {'generated_at': datetime.now(timezone.utc).isoformat(), 'series': {}}

    for name in names:
        core = _core(name)
        print('=' * 12, name, '=' * 12, flush=True)
        links = dubbed_map(name)
        rep = {'found': sorted(links), 'new_episodes': [], 'missing_in_u3seq': [],
               'failed_in_queue': [], 'already_uploaded': []}
        if name in YT_PLAYLISTS:
            yt, yterr, ytraw = youtube_playlist(YT_PLAYLISTS[name])
            rep['youtube_playlist_count'] = len(yt)
            rep['youtube_playlist_error'] = yterr
            rep['youtube_playlist_raw'] = ytraw[:80]
            rep['youtube_new_vs_queue'] = [
                {'ep': ep, 'url': 'https://www.youtube.com/watch?v=' + vid}
                for ep, vid in sorted(yt.items())
                if (in_queue.get((name, ep)) or {}).get('url', '') not in
                   ('https://www.youtube.com/watch?v=' + vid, 'https://youtu.be/' + vid)
            ][:40]
        for ep, url in sorted(links.items()):
            if uploaded_ep(uploaded, core, ep):
                rep['already_uploaded'].append(ep)
                continue
            it = in_queue.get((name, ep))
            if it is None:
                rep['new_episodes'].append({'ep': ep, 'url': url})
            elif it.get('status') == 'failed':
                rep['failed_in_queue'].append({'ep': ep, 'old': it.get('url'), 'new': url,
                                               'same': it.get('url') == url})
        qnums = sorted(n for (nm, n) in in_queue if nm == name)
        if qnums:
            top = max(qnums)
            rep['missing_in_u3seq'] = [n for n in range(1, top + 1) if n not in links]
        report['series'][name] = rep
        print('  مدبلج على u3seq: %d حلقة' % len(links), flush=True)
        print('  جديدة غير موجودة في الطابور: %s' % [x['ep'] for x in rep['new_episodes']], flush=True)
        print('  فاشلة في الطابور: %s' % [(x['ep'], 'نفسها' if x['same'] else 'رابط مختلف') for x in rep['failed_in_queue']], flush=True)
        print('  مرفوعة مسبقًا: %s' % rep['already_uploaded'][:20], flush=True)
        if 'youtube_playlist_count' in rep:
            print('  playlist يوتيوب: %s حلقة | خطأ: %s' % (rep['youtube_playlist_count'], rep['youtube_playlist_error'][:120]), flush=True)
            print('  جديدة/مختلفة عن الطابور: %s' % [(x['ep']) for x in rep['youtube_new_vs_queue']], flush=True)

    os.makedirs(os.path.dirname(REPORT), exist_ok=True)
    with open(REPORT, 'w', encoding='utf-8') as f:
        json.dump(report, f, ensure_ascii=False, indent=1)
    print('report ->', REPORT, flush=True)
    return 0


if __name__ == '__main__':
    sys.exit(main())
