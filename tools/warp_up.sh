#!/usr/bin/env bash
# warp_up.sh — Cloudflare WARP عبر wgcf + wireproxy (بروكسي SOCKS5 ليوتيوب فقط).
# محلي/على Runner: مخارج مراكز البيانات محجوبة من يوتيوب؛ WARP يعمل عادةً
# (مُختبر: yt-dlp نجح عبره لعملاء default/android_vr/tv_embedded).
# المحسّن: نافذة انتظار طويلة للمصافحة + إعادة تسجيل واحدة عند الفشل.
# لا يفشل أبداً: يكتب /tmp/warp/warp_ok (warp_ok=1 أو 0) ويخرج 0 دائمًا.
set -u

PORT="${WARP_SOCKS_PORT:-25344}"
DIR="${WARP_DIR:-/tmp/warp}"
WGCF_VER="2.3.1"
WP_VER="v1.1.3"
mkdir -p "$DIR"; cd "$DIR" || exit 1

echo "warp_ok=0" > warp_ok
up() { (echo > "/dev/tcp/127.0.0.1/$PORT") 2>/dev/null; }
ip_via_socks() {
  curl -sS -m 20 --socks5-hostname "127.0.0.1:$PORT" https://api.ipify.org 2>/dev/null || true
}

# تنزيل الأدوات مرة واحدة
if [ ! -x ./wgcf ]; then
  curl -fsSL -m 180 -o wgcf \
    "https://github.com/ViRb3/wgcf/releases/download/v${WGCF_VER}/wgcf_${WGCF_VER}_linux_amd64" || exit 0
  chmod +x wgcf
fi
if [ ! -x ./wireproxy ]; then
  curl -fsSL -m 180 -o wp.tar.gz \
    "https://github.com/pufferffish/wireproxy/releases/download/${WP_VER}/wireproxy_linux_amd64.tar.gz" || exit 0
  tar xzf wp.tar.gz || exit 0
fi

start_proxy() {
  # تأكد من وجود قسم SOCKS5 المحلي
  sed -i '/^\[Socks5\]/,/^\[/d' wgcf-profile.conf 2>/dev/null || true
  grep -q '^\[Socks5\]' wgcf-profile.conf || \
    printf '\n[Socks5]\nBindAddress = 127.0.0.1:%s\n' "$PORT" >> wgcf-profile.conf
  pkill -x wireproxy 2>/dev/null || true
  sleep 1
  nohup ./wireproxy -c wgcf-profile.conf > "$DIR/wireproxy.log" 2>&1 &
  for _ in $(seq 1 15); do up && return 0; sleep 1; done
  return 1
}

wait_ip() {  # $1 = ثانية
  local deadline=$(( $(date +%s) + ${1:-90} )) ip=""
  while [ "$(date +%s)" -lt "$deadline" ]; do
    ip="$(ip_via_socks)"
    if [ -n "$ip" ]; then echo "$ip"; return 0; fi
    sleep 3
  done
  return 1
}

register_fresh() {
  rm -f wgcf-account.toml wgcf-profile.conf
  ./wgcf register --accept-tos --name="shoof-$(date +%s)" >/dev/null 2>&1 || return 1
  ./wgcf generate >/dev/null 2>&1 || return 1
  [ -f wgcf-profile.conf ]
}

IP=""
# الجولة 1: تسجيل/ملف موجود مسبقًا
if [ ! -f wgcf-profile.conf ]; then
  register_fresh || { echo "WARP_OK=0 (register failed)"; tail -3 wireproxy.log 2>/dev/null; exit 0; }
fi
if start_proxy; then
  IP="$(wait_ip 90 || true)"
fi

# الجولة 2: إعادة تسجيل نظيفة (مفتاح/بروفايل جديد) إن لم تنجح المصافحة
if [ -z "$IP" ]; then
  echo "warp: إعادة محاولة بتسجيل جديد..." >&2
  pkill -x wireproxy 2>/dev/null || true
  if register_fresh && start_proxy; then
    IP="$(wait_ip 75 || true)"
  fi
fi

if [ -n "$IP" ]; then
  echo "warp_ok=1" > warp_ok
  echo "WARP_IP=$IP"
  echo "WARP_OK=1"
else
  echo "WARP_IP=none"
  echo "WARP_OK=0"
  echo "--- wireproxy.log (آخر 6 أسطر) ---" >&2
  tail -6 "$DIR/wireproxy.log" 2>/dev/null >&2 || true
fi
exit 0
