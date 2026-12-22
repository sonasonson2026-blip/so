#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""تشخيص يوتيوب: يجرّب عدة صيغ URL وعملاء extractor بـ yt-dlp (بلا تنزيل)."""
import re
import subprocess
import sys

url = sys.argv[1]
m = re.search(r'(?:v=|youtu\.be/|embed/|shorts/)([A-Za-z0-9_-]{11})', url)
vid = m.group(1) if m else ''
print('video id:', vid or '(none)', flush=True)
forms = []
if vid:
    forms = [('embed', 'https://www.youtube.com/embed/' + vid),
             ('mweb', 'https://m.youtube.com/watch?v=' + vid),
             ('watch', 'https://www.youtube.com/watch?v=' + vid)]
else:
    forms = [('given', url)]
variants = [
    ([], 'default'),
    (['--extractor-args', 'youtube:player_client=android_vr,tv_embedded,web_embedded'], 'clients'),
]
for label, u in forms:
    for extra, vl in variants:
        cmd = [sys.executable, '-m', 'yt_dlp', '--simulate', '--no-warnings', '--no-playlist',
               '--socket-timeout', '20', '--print', '%(id)s|%(title)s|%(duration)s'] + extra + [u]
        try:
            r = subprocess.run(cmd, capture_output=True, text=True, timeout=120)
            ok = r.returncode == 0
            out = (r.stdout.strip().split('\n')[-1] if r.stdout.strip()
                   else (r.stderr or '').strip().split('\n')[-1][:180])
            print(f'{label:6s} {vl:8s} rc={r.returncode} ok={ok} :: {out[:200]}', flush=True)
        except subprocess.TimeoutExpired:
            print(f'{label:6s} {vl:8s} TIMEOUT', flush=True)
