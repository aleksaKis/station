#!/bin/sh
# Create the virtualenv and install Station plus the BME680 logger.
set -eu

ROOT=$(CDPATH= cd -- "$(dirname "$0")" && pwd)
USER_NAME=$(id -un)

if ! command -v python3 >/dev/null 2>&1; then
  echo "python3 is required" >&2
  exit 1
fi

python3 -m venv "$ROOT/venv"
"$ROOT/venv/bin/pip" install -r "$ROOT/requirements.txt"
mkdir -p "$ROOT/data"

install_unit() {
  name=$1
  sed \
    -e "s|@INSTALL_DIR@|$ROOT|g" \
    -e "s|@USER@|$USER_NAME|g" \
    "$ROOT/systemd/$name.in" | sudo tee "/etc/systemd/system/$name" >/dev/null
}

install_unit bme680-logger.service
install_unit station.service

sudo systemctl daemon-reload
sudo systemctl enable bme680-logger.service station.service
sudo systemctl restart bme680-logger.service station.service

echo "Station is on port 8090. Logger is writing $ROOT/data/readings.csv"
if ! id -nG "$USER_NAME" | tr " " "\n" | grep -qx i2c; then
  echo "Add this user to the i2c group, then log in again: sudo usermod -aG i2c,video $USER_NAME"
fi
if [ ! -e /dev/i2c-1 ]; then
  echo "I2C is off. Enable it with: sudo raspi-config nonint do_i2c 0"
fi
if [ ! -x /usr/local/bin/mediamtx ]; then
  echo "MediaMTX is not installed. The page will run without a camera until mediamtx/cam.yml is merged into /etc/mediamtx.yml."
fi
