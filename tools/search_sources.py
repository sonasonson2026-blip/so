#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""tools/search_sources.py SOURCE — يبحث عن الوريث/الوصال في مصدر واحد ويكتب JSON.

المصادر: yam, cima4u, shahid4u, larooza, egybest
yam له بحث مباشر (search_series)؛ الباقي نستدعي fetch() ونفلتر.
"""
import importlib
import json
import os
import re
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

NAMES = ['الوريث', 'الوصال']


def norm(s):
    s = re.sub(r'<[^>]+>', '', s or '')
    s = re.sub(r'^(مسلسل|مسلسلات)\s+', '', s.strip())
    return re.sub(r'\s+', ' ', s)


def match(name):
    n = norm(name)
    return [t for t in NAMES if t in n]


def main():
    src = sys.argv[1]
    mod = importlib.import_module('sources.' + src)
    t0 = time.time()
    matches, err = [], ''
    if src == 'yam':
        for name in NAMES:
            try:
                s = mod.search_series(name)
            except Exception as e:
                s = None
                err = (err + ' ' + str(e)[:120]).strip()
            if s:
                eps = [e.get('num') for e in (s.get('episodes') or [])]
                matches.append({'target': name, 'name': s.get('name'), 'category': s.get('category'),
                                'episodes': len(eps), 'ep_nums': eps[:80],
                                'urls': [e.get('url') for e in (s.get('episodes') or [])][:3]})
    else:
        try:
            works = mod.fetch() or []
            for w in works:
                tg = match(w.get('name'))
                if not tg:
                    continue
                eps = [e.get('num') for e in (w.get('episodes') or [])]
                matches.append({'target': tg[0], 'name': w.get('name'), 'category': w.get('category'),
                                'episodes': len(eps), 'ep_nums': eps[:80],
                                'urls': [e.get('url') for e in (w.get('episodes') or [])][:3]})
        except Exception as e:
            err = str(e)[:200]
    print(json.dumps({'source': src, 'seconds': round(time.time() - t0, 1),
                      'error': err, 'matches': matches}, ensure_ascii=False, indent=1))


if __name__ == '__main__':
    main()
