#!/usr/bin/env bash
# Avtomatik yangilashni serverga BIR MARTA o'rnatadi (root sifatida):
#   cd /opt/tarjima && git fetch -q origin <branch> && git show FETCH_HEAD:deploy/install-updater.sh | bash -s -- <branch>
# Qiladi: update.sh ni /opt/tarjima-deploy ga qo'yadi, saytdagi tugma uchun .path unit'ni va GitHub'ni
# tekshiruvchi taymerni yoqadi. O'zi HECH NARSANI YANGILAMAYDI: avtomatik yangilash o'chiq turadi,
# yangilash faqat saytdagi "Hozir yangilash" tugmasi yoki `/opt/tarjima-deploy/update.sh now` bilan.
set -euo pipefail
BRANCH="${1:-fix/learning-studio-latency-errors}"
REPO=/opt/tarjima
[ "$(id -u)" = 0 ] || { echo "root sifatida ishga tushiring"; exit 1; }
for c in git docker flock systemctl; do command -v "$c" >/dev/null || { echo "$c topilmadi"; exit 1; }; done

git -C "$REPO" fetch -q origin "$BRANCH"
install -d -m 755 /opt/tarjima-deploy /opt/tarjima-storage/update
git -C "$REPO" show FETCH_HEAD:deploy/update.sh > /opt/tarjima-deploy/update.sh
chmod 700 /opt/tarjima-deploy/update.sh

cat > /etc/default/tarjima-update <<CONF
# Qaysi branch'dan yangilanadi (o'zgartirgach: systemctl restart tarjima-update.timer)
BRANCH=$BRANCH
CONF

cat > /etc/systemd/system/tarjima-update.service <<'UNIT'
[Unit]
Description=Darslik Studiyasi: saytdan so'ralgan yangilash/tekshirish
After=docker.service
[Service]
Type=oneshot
ExecStart=/opt/tarjima-deploy/update.sh request
UNIT

cat > /etc/systemd/system/tarjima-update.path <<'UNIT'
[Unit]
Description=Darslik Studiyasi: saytdagi "Yangilash" tugmasini kuzatish
[Path]
PathExists=/opt/tarjima-storage/update/request.json
MakeDirectory=yes
[Install]
WantedBy=multi-user.target
UNIT

cat > /etc/systemd/system/tarjima-update-auto.service <<'UNIT'
[Unit]
Description=Darslik Studiyasi: GitHub'dagi yangi versiyani tekshirish
After=docker.service
[Service]
Type=oneshot
ExecStart=/opt/tarjima-deploy/update.sh auto
UNIT

cat > /etc/systemd/system/tarjima-update-auto.timer <<'UNIT'
[Unit]
Description=Darslik Studiyasi: har 5 daqiqada yangilanish tekshiruvi
[Timer]
OnBootSec=2min
OnUnitInactiveSec=5min
[Install]
WantedBy=timers.target
UNIT

systemctl daemon-reload
systemctl enable --now tarjima-update.path tarjima-update-auto.timer
rm -f /opt/tarjima-storage/update/auto.on   # avtomatik yangilash o'chiq
echo "O'rnatildi. Branch: $BRANCH. Avtomatik yangilash O'CHIQ. Tekshirilmoqda..."
systemctl start tarjima-update-auto.service || true
echo "--- holat:"; cat /opt/tarjima-storage/update/status.json 2>/dev/null || true
echo "--- GitHub'da yangi (hali o'rnatilmagan):"; cat /opt/tarjima-storage/update/changes.txt 2>/dev/null || true
echo "Yangilash uchun: saytda Sozlamalar -> Dasturni yangilash, yoki: /opt/tarjima-deploy/update.sh now"
