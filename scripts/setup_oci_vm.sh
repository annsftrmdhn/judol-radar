#!/usr/bin/env bash
# Siapkan VM OCI Compute (Ubuntu 22.04/24.04 atau Oracle Linux 8/9) untuk menjalankan stack ini.
# Jalankan SEKALI di VM sebagai user biasa (bukan root) yang punya sudo:
#
#   git clone <url-repo> judol-radar && cd judol-radar
#   bash scripts/setup_oci_vm.sh
#   # keluar dan login ulang SSH supaya grup docker berlaku, lalu:
#   bash scripts/setup_environment.sh --docker
#
# Rekomendasi VM: 4 OCPU / 16-24 GB RAM (Ampere A1 Flex cukup, image ARM didukung semua layanan di compose).
# RAM 8 GB masih bisa dengan swap dan data diperkecil (--rows 500000).
set -euo pipefail

. /etc/os-release
echo "OS terdeteksi: $PRETTY_NAME ($(uname -m))"

case "$ID" in
  ubuntu|debian)
    sudo apt-get update -y
    sudo apt-get install -y ca-certificates curl git unzip ;;
  ol|rhel|centos|rocky|almalinux)
    sudo dnf install -y git curl unzip ;;
  *)
    echo "OS $ID belum diuji, lanjut dengan asumsi curl dan git sudah ada." ;;
esac

if ! command -v docker >/dev/null 2>&1; then
  curl -fsSL https://get.docker.com | sudo sh
fi
sudo systemctl enable --now docker
sudo usermod -aG docker "$USER"
docker --version || sudo docker --version
sudo docker compose version

# Swap 4 GB supaya Spark tidak mudah kena OOM
if [[ "$(swapon --show --noheadings | wc -l)" -eq 0 ]]; then
  sudo fallocate -l 4G /swapfile
  sudo chmod 600 /swapfile
  sudo mkswap /swapfile >/dev/null
  sudo swapon /swapfile
  grep -q '^/swapfile' /etc/fstab || echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab >/dev/null
  echo "[ok] swap 4 GB aktif"
fi

cat <<'EOF'

Langkah manual di OCI Console (tidak bisa dilakukan skrip ini):
  1. Networking > Virtual Cloud Network > Security List: buka ingress TCP port 3000 (Metabase) dari IP kamu saja.
     Jangan buka 5432 (Postgres) dan 29092 (Kafka) ke internet.
  2. Storage > Buckets: buat bucket (misal judol-radar), catat Namespace.
  3. Profile > User settings > Customer secret keys: buat kunci, isi OCI_ACCESS_KEY dan OCI_SECRET_KEY di .env,
     lalu ubah STORAGE_BACKEND=oci.
  4. Di VM Ubuntu bawaan OCI, firewall iptables mungkin memblokir port 3000:
       sudo iptables -I INPUT -p tcp --dport 3000 -j ACCEPT
     (Oracle Linux: sudo firewall-cmd --add-port=3000/tcp --permanent && sudo firewall-cmd --reload)
EOF
echo "Selesai. Login ulang SSH, lalu jalankan: bash scripts/setup_environment.sh --docker"
