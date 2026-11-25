# Station

A Raspberry Pi page for a BME680 and a camera. It shows the live picture, temperature, humidity, pressure, gas resistance, and host load.

The logger and the dashboard live in this repo. The GitHub project is private: the other Pi needs access to `aleksaKis/station` before it can clone. `logger.py` appends `data/readings.csv` once a minute. `server.py` serves the page on port 8090 and proxies the camera.

## Hardware

- Raspberry Pi with a camera that libcamera can open
- BME680 on I2C, at address `0x76` or `0x77`
- The user that runs the logger in the `i2c` and `video` groups

## Install

```sh
sudo apt update
sudo apt install -y python3-venv python3-pip i2c-tools
sudo raspi-config nonint do_i2c 0
sudo usermod -aG i2c,video "$USER"
git clone git@github.com:aleksaKis/station.git
cd station
./install.sh
```

Log out and back in if you were just added to `i2c`. Then open `http://<pi>:8090/`.

`install.sh` creates `venv/`, installs the sensor library, and installs two systemd units for the user and directory you cloned into:

- `bme680-logger.service` runs `logger.py`
- `station.service` runs the dashboard

## Camera

Station expects MediaMTX to publish a path named `cam`, with WHEP at `http://127.0.0.1:8889/cam/whep`.

1. Install MediaMTX and copy `systemd/mediamtx.service` to `/etc/systemd/system/` if you do not already have a unit.
2. Merge `mediamtx/cam.yml` into `/etc/mediamtx.yml`.
3. `sudo systemctl enable --now mediamtx.service`

If the image is mounted upside down, set `rpiCameraHFlip: true` and `rpiCameraVFlip: true` on that path.

## Settings

| Variable | Default | Used by |
| --- | --- | --- |
| `BME_CSV` | `data/readings.csv` | logger and dashboard |
| `BME_INTERVAL` | `60` | logger, seconds between rows |
| `WHEP_URL` | `http://127.0.0.1:8889/cam/whep` | dashboard camera proxy |
| `DASH_HOST` | `0.0.0.0` | dashboard bind address |
| `DASH_PORT` | `8090` | dashboard port |

The CSV columns are `timestamp`, `temperature_c`, `humidity_pct`, `pressure_hpa`, `gas_ohms`. Readings stay on the Pi; `data/*.csv` is not part of the git history.

## Services

```sh
systemctl status bme680-logger.service station.service
journalctl -u bme680-logger.service -f
```
