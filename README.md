# Babysense Local Sleep Tracker

<p align="center">
  <img src="docs/babysense-device.jpg" alt="Babysense Smart Breathing Monitor & Hub" width="360" />
</p>

> [!CAUTION]
> **IMPORTANT SAFETY & LEGAL DISCLAIMER — READ BEFORE INSTALLING**
>
> This project is **unofficial, experimental, third-party software** and is **not affiliated with, endorsed by, or supported by Babysense / Hisense Ltd.**
>
> - **Not a medical or safety device:** This software is provided strictly for informational and personal tracking purposes. It is **not** a medical device and **must never be used as a replacement for physically monitoring your child**, direct adult supervision, or recommended safe sleep practices.
> - **May affect device operation & alerts:** Installing modifications on the Babysense Hub (including disabling official OTA updates and running additional local services) can affect device stability, Bluetooth connectivity, battery/resource usage, and the hub's ability to trigger or deliver alarms and push notifications.
> - **No warranty & assumption of risk:** This software is provided **"AS IS"**, without warranty of any kind, express or implied. Modifying your device may void your manufacturer warranty. By installing or using this software, you assume all risk and responsibility, and the authors and contributors shall not be liable for any injury, loss, missed alert, or damage arising from its use.

Turn your Babysense Hub (Banana Pi M2 Zero) into a **100% local, privacy-friendly baby sleep, breathing, and heart rate tracker** — while keeping normal Babysense hub operation intact.

![Babysense Local Sleep Tracker — Overnight Sleep Summary](docs/sleep-summary-screenshot.jpg)

## Features
- **Live Monitor**: Real-time sleep state (`Asleep` / `Awake` / `Crib Empty`), raw motion waveform, breathing rate (RPM) and heart rate (BPM) via zero-dependency DSP — works even while the Babysense alarm is in **Standby**.
- **Automatic Sleep Tracking**: Detects crib placement, time to fall asleep, night wakings, total sleep/awake time, efficiency, and crib removal, saved locally in SQLite (`sleep.db`).
- **Interactive Sleep Summaries**: Hypnogram, Breathing & Heart Rate graph, and Motion Variance graph with synchronized hover/touch crosshair tooltips.
- **Manual Out-of-Crib Nap Logging**: Quick `+ Log Nap` form (time, duration, label, notes) for stroller, car, or contact naps.
- **Weekly & Monthly Trends**: Average bedtime (midnight-safe), average daily sleep (excluding the incomplete current day), average night sleep, daily nap count, and average nap duration with stacked daily charts.
- **Android & Desktop Push Notifications**: Self-signed Local Root CA + dual-stack IPv4/IPv6 HTTPS (`:443`) + native Web Push (RFC 8291/8292) for asleep, awake, rich sleep summaries, and alarms — with per-category toggles.
- **Built-in OTA Updates**: Update directly from your browser via GitHub Releases or `.tar.gz` upload, with SHA-256 verification, syntax validation, and automatic health-check rollback.

---

## Installation (Offline microSD Card — No SSH or Password Changes Needed)

All dependencies (Python 3.9, `aiohttp`, `ecdsa`, `sqlite3`, OpenSSL, Avahi) are already pre-installed on the Babysense Hub image.

### 1. Mount the Hub's microSD Card (`BPI-ROOT`, ext4)
Power off the Babysense Hub, remove the microSD card, and insert it into your computer:
- **Linux**: Plug in the SD card; `BPI-ROOT` auto-mounts (typically `/media/$USER/BPI-ROOT`).
- **Windows (WSL2)**: Run `wsl --mount \\.\PHYSICALDRIVE<N> --partition 2` in an elevated PowerShell prompt, then locate it under `/mnt/wsl/` inside WSL2.
- **macOS**: macOS cannot write `ext4` natively. Mount `BPI-ROOT` using a lightweight Linux VM (e.g., UTM / OrbStack / Lima with USB pass-through) or Paragon extFS for Mac.

### 2. Preview & Install
```bash
# Preview changes and verify firmware hook anchors (modifies nothing)
sudo python3 install_sdcard.py /path/to/BPI-ROOT --dry-run

# Install (OTA updates are pre-configured to Skitals/babysense-sleep-tracker by default)
sudo python3 install_sdcard.py /path/to/BPI-ROOT
```

### 3. Boot & Open Dashboard
Safely eject the microSD card, reinsert it into the Babysense Hub, power it on, and open:
- **HTTP**: `http://babysensehub.local/`
- **HTTPS (for Android Chrome/Brave Push Notifications)**: Open **Alerts & Settings**, download the hub's unique **Local CA Certificate**, install it as a CA certificate in Android Settings, then open `https://babysensehub.local/` and tap **Enable Push Notifications**.

> Each hub automatically generates its own unique Local Root CA, LAN IPv4/IPv6 TLS certificate, VAPID push keys, and `sleep.db` on first boot.

### Uninstalling (Revert to Stock)
```bash
sudo python3 install_sdcard.py /path/to/BPI-ROOT --uninstall
# Add --purge-data to also delete sleep.db and generated certificates
```

---

## Publishing & Installing OTA Updates

Once installed on a hub, you never need to pull the microSD card again:

1. Bump the version in `web/VERSION` (e.g., `1.1.0`).
2. Package a release archive:
   ```bash
   python3 scripts/build_release.py --notes "Describe what changed"
   ```
   This builds `dist/babysense-web-v1.1.0.tar.gz`, `dist/SHA256SUMS`, and `dist/manifest.json`.
3. Either:
   - **GitHub Releases**: Create a GitHub Release tagged `v1.1.0` and upload `babysense-web-v1.1.0.tar.gz` and `SHA256SUMS`. Users tap **Check for Updates → Install Update** in **Alerts & Settings** (or enable auto-install when the crib is empty).
   - **Direct Browser Upload**: Upload `babysense-web-v1.1.0.tar.gz` directly via **Alerts & Settings → Upload .tar.gz**.

Every OTA update verifies SHA-256, `py_compile`s all Python files before touching live files, backs up `sleep.db` and the previous code (`.prev_release/`), and **automatically rolls back** if the restarted web server fails its health check.

---

## Running Local Tests
```bash
python3 tests/test_sleep_tracker.py
python3 tests/test_ota_and_installer.py
```
