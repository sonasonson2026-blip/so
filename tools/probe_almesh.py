#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""تشخيص: يجلب صفحة الحلقة كما يراها الـ runner ويحفظها للمقارنة."""
import sys

sys.path.insert(0, '.')
import extractor  # noqa: E402

url = sys.argv[1]
r = extractor.http_get(url, timeout=30)
t = r.text if r else ''
print('URL:', url)
print('status:', getattr(r, 'status_code', None), 'len:', len(t))
for k in ('data-embed', '<iframe', 'player', 'm3u8', '.mp4', 'cf-challenge', 'Just a moment'):
    print('count', repr(k), t.count(k))
with open('data/probe_page.html', 'w', encoding='utf-8') as f:
    f.write(t[:300000])
print('saved data/probe_page.html')
