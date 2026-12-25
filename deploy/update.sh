#!/usr/bin/env bash
# Darslik Studiyasi: serverda (host) ishlaydigan yangilash skripti.
#   update.sh auto     - taymer: GitHub'ni tekshiradi va o'zgarishlar ro'yxatini yozadi. O'zi YANGILAMAYDI -
#                        faqat saytda "avtomatik yangilash" yoqilgan bo'lsa (auto.on fayli bor bo'lsa).
#   update.sh request  - saytdagi "Hozir yangilash"/"Tekshirish" tugmasi (request.json) bo'yicha
#   update.sh now      - serverda qo'lda: darhol yangilash
# Har yangilashda: yangi image -> baza zaxirasi -> yangi konteyner -> /health tekshiruvi -> ishlamasa
# eski konteyner avtomatik qaytariladi. Sozlamalar /etc/default/tarjima-update da.
set -uo pipefail

[ -f /etc/default/tarjima-update ] && . /etc/default/tarjima-update
BRANCH="${BRANCH:-fix/learning-studio-latency-errors}"
REPO="${REPO:-/opt/tarjima}"
STORE="${STORE:-/opt/tarjima-storage}"
DOCKERFILE="${DOCKERFILE:-/opt/tarjima-deploy/Dockerfile}"
ENVFILE="${ENVFILE:-/root/tarjima-current.env}"
BUILD="${BUILD:-/root/tarjima-build}"
BACKUPS="${BACKUPS:-/opt/tarjima-backups}"
APP="${APP:-tarjima-app}"
PREV="${APP}-prev"
BRIDGE="${BRIDGE:-tarjima-bridge}"
NETWORK="${NETWORK:-deploy_default}"
BOTAPI_VOLUME="${BOTAPI_VOLUME:-tarjima-bot-api-data}"
UPD="$STORE/update"
LOG="$UPD/update.log"
TRIGGER="${1:-auto}"

mkdir -p "$UPD"
exec 9>/run/tarjima-update.lock
if [ "$TRIGGER" != "auto" ]; then flock 9; else flock -n 9 || exit 0; fi  # tugma so'rovi navbat kutadi

# Log juda o'sib ketmasin.
if [ -f "$LOG" ] && [ "$(wc -l < "$LOG")" -gt 3000 ]; then tail -n 1500 "$LOG" > "$LOG.tmp" && mv "$LOG.tmp" "$LOG"; fi
log() { printf '%s  %s\n' "$(date '+%Y-%m-%d %H:%M:%S')" "$*" >> "$LOG"; }
js() { printf '%s' "$1" | tr -d '\r\n\t' | sed -e 's/\\/\\\\/g' -e 's/"/\\"/g'; }

CUR=""; CUR_SUBJ=""; REMOTE=""; REMOTE_SUBJ=""; BEHIND=0
write_status() {  # holat xabar
  local auto=false
  [ -f "$UPD/auto.on" ] && auto=true
  printf '{"state":"%s","message":"%s","branch":"%s","current":"%s","current_subject":"%s","remote":"%s","remote_subject":"%s","behind":%s,"auto":%s,"trigger":"%s","checked_at":"%s"}\n' \
    "$(js "$1")" "$(js "$2")" "$(js "$BRANCH")" "$(js "$CUR")" "$(js "$CUR_SUBJ")" "$(js "$REMOTE")" \
    "$(js "$REMOTE_SUBJ")" "${BEHIND:-0}" "$auto" "$(js "$TRIGGER")" "$(date -u +%FT%TZ)" > "$UPD/status.json.tmp"
  mv "$UPD/status.json.tmp" "$UPD/status.json"
}

# Nima qilish kerak: saytdan so'rov bo'lsa - o'shani, aks holda avtomatik rejim.
MODE="check"
if [ -f "$UPD/request.json" ]; then
  if grep -q '"mode": *"update"' "$UPD/request.json"; then MODE="update"; fi
  log "Saytdan so'rov: $(cat "$UPD/request.json")"
  rm -f "$UPD/request.json"
elif [ "$TRIGGER" = "now" ] || { [ "$TRIGGER" = "auto" ] && [ -f "$UPD/auto.on" ]; }; then
  MODE="update"
fi

image_of() { docker inspect "$1" --format '{{.Config.Image}}' 2>/dev/null; }
CUR="$(image_of "$APP" | sed 's/.*://')"
[ -n "$CUR" ] && CUR_SUBJ="$(git -C "$REPO" log -1 --format=%s "$CUR" 2>/dev/null || true)"

if ! git -C "$REPO" fetch -q origin "$BRANCH" 2>>"$LOG"; then
  write_status "error" "GitHub'dan olib bo'lmadi (internet yoki repo)."
  log "XATO: git fetch"
  exit 1
fi
REMOTE="$(git -C "$REPO" rev-parse --short=7 FETCH_HEAD)"
REMOTE_SUBJ="$(git -C "$REPO" log -1 --format=%s FETCH_HEAD)"
BEHIND="$(git -C "$REPO" rev-list --count "$CUR..FETCH_HEAD" 2>/dev/null || echo 1)"
# Nima yangi kelgani: commitlar va o'zgargan fayllar (saytda "Hozir yangilash"dan oldin ko'rinadi).
{
  git -C "$REPO" log --no-merges --format='%h|%ad|%s' --date=format:'%Y-%m-%d %H:%M' -n 60 "$CUR..FETCH_HEAD" 2>/dev/null \
    || git -C "$REPO" log --format='%h|%ad|%s' --date=format:'%Y-%m-%d %H:%M' -n 1 FETCH_HEAD
} > "$UPD/changes.txt.tmp"
git -C "$REPO" diff --stat=100 "$CUR" FETCH_HEAD 2>/dev/null | tail -n 80 > "$UPD/changed_files.txt.tmp" || true
mv "$UPD/changes.txt.tmp" "$UPD/changes.txt"; mv "$UPD/changed_files.txt.tmp" "$UPD/changed_files.txt"

if [ -n "$CUR" ] && [ "$CUR" = "$REMOTE" ]; then
  BEHIND=0
  : > "$UPD/changes.txt"; : > "$UPD/changed_files.txt"
  write_status "up_to_date" "Eng so'nggi versiya o'rnatilgan."
  exit 0
fi
if [ "$MODE" != "update" ]; then
  write_status "available" "Yangi versiya bor ($BEHIND ta o'zgarish)."
  exit 0
fi

NEW="$REMOTE"
log "=== Yangilash: ${CUR:-?} -> $NEW ($REMOTE_SUBJ)"
write_status "updating" "Yangi versiya qurilmoqda: $NEW"

rm -rf "$BUILD" && mkdir -p "$BUILD"
if ! git -C "$REPO" archive FETCH_HEAD | tar -x -C "$BUILD"; then
  write_status "error" "Kodni chiqarib bo'lmadi."; log "XATO: git archive"; exit 1
fi
if ! docker build -q -f "$DOCKERFILE" -t "tarjima-app:$NEW" "$BUILD" >>"$LOG" 2>&1; then
  write_status "error" "Image qurishda xato - log'ga qarang. Eski versiya ishlashda davom etmoqda."
  log "XATO: docker build"; exit 1
fi

# Muhit o'zgaruvchilari ishlab turgan konteynerdan (image'ning o'z qiymatlarisiz).
if docker inspect "$APP" >/dev/null 2>&1; then
  docker inspect "$APP" --format '{{range .Config.Env}}{{println .}}{{end}}' \
    | grep -vE '^(PATH|LANG|GPG_KEY|PYTHON_VERSION|PYTHON_SHA256|PYTHON_PIP_VERSION|PYTHON_GET_PIP_URL|PYTHON_GET_PIP_SHA256|APP_VERSION)=' \
    | grep -v '^$' > "$ENVFILE.new" && chmod 600 "$ENVFILE.new" && mv "$ENVFILE.new" "$ENVFILE"
fi

docker rm -f "$PREV" >/dev/null 2>&1
if docker inspect "$APP" >/dev/null 2>&1; then
  docker stop "$APP" >/dev/null && docker rename "$APP" "$PREV"
fi

# Baza zaxirasi - dastur to'xtagan paytda (izchil nusxa). Oxirgi 10 tasi saqlanadi.
B="$BACKUPS/auto-$(date +%Y%m%d-%H%M%S)-$NEW"
if mkdir -p "$B" && cp -a "$STORE"/database/app.db* "$B"/ 2>>"$LOG"; then
  log "Baza zaxirasi: $B"
else
  log "XATO: baza zaxirasini olib bo'lmadi - yangilash to'xtatildi, eski versiya qayta ishga tushirildi."
  if docker inspect "$PREV" >/dev/null 2>&1; then docker rename "$PREV" "$APP" && docker start "$APP" >/dev/null; fi
  docker restart "$BRIDGE" >/dev/null 2>&1
  write_status "error" "Baza zaxirasini olib bo'lmadi - yangilanmadi, eski versiya ishlayapti."
  exit 1
fi
ls -1dt "$BACKUPS"/auto-* 2>/dev/null | tail -n +11 | xargs -r rm -rf

run_app() {
  docker run -d --name "$APP" --restart unless-stopped --network "$NETWORK" --env-file "$ENVFILE" \
    -e "APP_VERSION=$1" -v "$STORE:/data" -v "$BOTAPI_VOLUME:/var/lib/telegram-bot-api" "tarjima-app:$1" >/dev/null
}
healthy() {
  for _ in $(seq 1 45); do
    sleep 2
    docker exec "$APP" python -c "import os, urllib.request; urllib.request.urlopen('http://127.0.0.1:%s/health' % os.environ.get('PORT', '8000'), timeout=3)" \
      >/dev/null 2>&1 && return 0
  done
  return 1
}

if run_app "$NEW" && healthy; then
  docker restart "$BRIDGE" >/dev/null 2>&1
  docker update --restart=no "$PREV" >/dev/null 2>&1
  CUR="$NEW"; CUR_SUBJ="$REMOTE_SUBJ"; BEHIND=0
  cp "$UPD/changes.txt" "$UPD/last_changes.txt" 2>/dev/null; : > "$UPD/changes.txt"; : > "$UPD/changed_files.txt"
  printf '%s %s %s\n' "$(date -u +%FT%TZ)" "$NEW" "$(js "$REMOTE_SUBJ")" > "$UPD/last_update"
  write_status "updated" "Yangilandi: $NEW"
  log "OK: $NEW ishga tushdi. Oldingisi $PREV nomi bilan to'xtatib saqlandi."
  # Skriptning o'zi ham yangi versiyaga almashadi (keyingi ishga tushishda kuchga kiradi).
  if git -C "$REPO" show FETCH_HEAD:deploy/update.sh > "$0.new" 2>/dev/null && [ -s "$0.new" ]; then
    chmod 700 "$0.new" && mv "$0.new" "$0"
  else rm -f "$0.new"; fi
  # Eski image'lar: joriy, oldingi va konteynerlar ishlatayotganlardan boshqasi o'chiriladi (oxirgi 4 tasi qoladi).
  docker image ls tarjima-app --format '{{.Tag}}' | grep -vE "^($NEW|latest)$" | tail -n +4 \
    | xargs -r -I{} docker rmi "tarjima-app:{}" >/dev/null 2>&1
  exit 0
fi

log "XATO: $NEW ishga tushmadi - eski versiya qaytarilmoqda. Yangi konteyner logi:"
docker logs --tail 60 "$APP" >>"$LOG" 2>&1
docker rm -f "$APP" >/dev/null 2>&1
if docker inspect "$PREV" >/dev/null 2>&1; then
  docker rename "$PREV" "$APP" && docker update --restart=unless-stopped "$APP" >/dev/null && docker start "$APP" >/dev/null
  docker restart "$BRIDGE" >/dev/null 2>&1
fi
write_status "rolled_back" "$NEW ishga tushmadi - eski versiya ($CUR) qaytarildi. Log'ga qarang."
exit 1
