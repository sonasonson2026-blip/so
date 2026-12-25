#!/usr/bin/env bash
# warp_up.sh — يشغّل Cloudflare WARP محليًا عبر wgcf + wireproxy ويوفّر
# بروكسي SOCKS5 على 127.0.0.1:25344 ليوتيوب فقط.
# يُستخدم في GitHub Actions: مخارج مراكز البيانات محجوبة من يوتيوب،
# بينما WARP يعمل (مُختبر: yt-dlp نجح عبره لعملاء default/android_vr/tv_embedded).
# عند الفشل لا يوقف المهمة: يكتب warp_ok=0 ليتابع الخط بدون YT_PROXY.
set -u

PORT="${WARP_SOCKS_PORT:-25344}"
DIR="${WARP_DIR:-/tmp/warp}"
WGCF_VER="2.3.1"
WP_VER="v1.1.3"
mkdir -p "$DIR"
cd "$DIR" || exit 1

echo "warp_ok=0" > warp_ok

up() { (echo > "/dev/tcp/127.0.0.1/$PORT") 2>/dev/null; }

if ! up; then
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
  if [ ! -f wgcf-profile.conf ]; then
    ./wgcf register --accept-tos --name="shoof-$(date +%s)" >/dev/null 2>&1 || exit 0
    ./wgcf generate >/dev/null 2>&1 || exit 0
  fi
  # أضف/صحّح قسم SOCKS5 المحلي
  sed -i '/^\[Socks5\]/,/^$/d' wgcf-profile.conf 2>/dev/null || true
  printf '\n[Socks5]\nBindAddress = 127.0.0.1:%s\n' "$PORT" >> wgcf-profile.conf
  nohup ./wireproxy -c wgcf-profile.conf >/tmp/warp/wireproxy.log 2>&1 &
  for _ in $(seq 1 25); do
    up && break
    sleep 1
  done
fi

IP="$(curl -sS -m 25 --socks5-hostname 127.0.0.1:$PORT https://api.ipify.org 2>/dev/null || true)"
echo "WARP_IP=${IP:-none}"
if [ -n "$IP" ]; then
  echo "warp_ok=1" > warp_ok
  echo "WARP_OK=1"
else
  echo "WARP_OK=0"
  tail -5 /tmp/warp/wireproxy.log 2>/dev/null || true
fi
exit 0
