#!/usr/bin/env bash
# Linux installation of Telegram RS (minimalist Telegram client in Rust).
# Installs both binaries into ~/.local/bin, adds a menu entry, and configures
# background notifications through systemd --user or XDG autostart.
# Usage: ./install.sh
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
BIN="${TG_BIN:-$SCRIPT_DIR/target/release/telegram-rs}"
NOTIFYD_BIN="${TG_NOTIFYD_BIN:-$SCRIPT_DIR/target/release/telegram-rs-notifyd}"
PREFIX="${PREFIX:-$HOME/.local}"

# Release tarballs place the binaries next to this script; source checkouts
# place them under target/release.
if [[ -z "${TG_BIN:-}" && ! -x "$BIN" ]]; then
    BIN="$SCRIPT_DIR/telegram-rs"
fi
if [[ -z "${TG_NOTIFYD_BIN:-}" && ! -x "$NOTIFYD_BIN" ]]; then
    NOTIFYD_BIN="$SCRIPT_DIR/telegram-rs-notifyd"
fi
if [[ ! -x "$BIN" || ! -x "$NOTIFYD_BIN" ]]; then
    echo "Binaries not found: $BIN $NOTIFYD_BIN" >&2
    echo "Build them first: cargo build --release" >&2
    exit 1
fi

BINDIR="$PREFIX/bin"
APPDIR="$PREFIX/share/applications"
ICONDIR="$PREFIX/share/icons/hicolor/64x64/apps"
CONFIGDIR="${XDG_CONFIG_HOME:-$HOME/.config}"
SYSTEMD_USER_DIR="$CONFIGDIR/systemd/user"
AUTOSTARTDIR="$CONFIGDIR/autostart"
DEST="$BINDIR/telegram-rs"
NOTIFYD_DEST="$BINDIR/telegram-rs-notifyd"

install -d "$BINDIR" "$APPDIR" "$ICONDIR" "$SYSTEMD_USER_DIR" "$AUTOSTARTDIR"
install -m 0755 "$BIN" "$DEST"
install -m 0755 "$NOTIFYD_BIN" "$NOTIFYD_DEST"

cat > "$APPDIR/telegram-rs.desktop" <<EOF
[Desktop Entry]
Type=Application
Name=Telegram RS
Comment=Minimalist Telegram client in Rust
Exec=$DEST
Terminal=false
Categories=Network;Chat;
StartupNotify=true
EOF
chmod 0644 "$APPDIR/telegram-rs.desktop"

cat > "$SYSTEMD_USER_DIR/telegram-rs-notifyd.service" <<EOF
[Unit]
Description=Telegram RS notification daemon
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
ExecStart=$NOTIFYD_DEST
Restart=on-failure
RestartSec=5s

[Install]
WantedBy=default.target
EOF
chmod 0644 "$SYSTEMD_USER_DIR/telegram-rs-notifyd.service"

cat > "$AUTOSTARTDIR/telegram-rs-notifyd.desktop" <<EOF
[Desktop Entry]
Type=Application
Name=Telegram RS Notifications
Comment=Telegram RS background notification daemon
Exec=$NOTIFYD_DEST
Terminal=false
NoDisplay=true
X-GNOME-Autostart-enabled=true
EOF
chmod 0644 "$AUTOSTARTDIR/telegram-rs-notifyd.desktop"

# Icon: the app logo (accent disc + white send-plane), drawn as a small
# hand-written SVG so the .desktop entry never shows a blank image.
# Same geometry as assets/icon.svg / app-iced/src/icons.rs Icon::Logo.
ICON="$ICONDIR/telegram-rs.svg"
cat > "$ICON" <<'EOF'
<svg xmlns="http://www.w3.org/2000/svg" width="128" height="128" viewBox="0 0 128 128">
  <circle cx="64" cy="64" r="64" fill="#3390ec"/>
  <path transform="translate(25.6 24.32) scale(3.30667)"
        d="M2 21 L23 12 L2 3 L2 10 L16 12 L2 17 Z" fill="#ffffff"/>
</svg>
EOF
chmod 0644 "$ICON"

# Prefer systemd when a user manager is reachable. The autostart entry remains
# available for desktop sessions that do not run systemd --user.
if command -v systemctl >/dev/null 2>&1 &&
    systemctl --user daemon-reload &&
    systemctl --user enable --now telegram-rs-notifyd.service; then
    echo "Enabled: telegram-rs-notifyd.service (systemd --user)"
else
    echo "systemd --user unavailable; notification daemon will use XDG autostart."
fi

# Refresh the application menu if the tool is available.
if command -v update-desktop-database >/dev/null 2>&1; then
    update-desktop-database "$APPDIR" 2>/dev/null || true
fi

echo "Installed: $DEST"
echo "Installed: $NOTIFYD_DEST"
echo "Menu entry: $APPDIR/telegram-rs.desktop"
echo "Notification service: $SYSTEMD_USER_DIR/telegram-rs-notifyd.service"
echo "Notification autostart: $AUTOSTARTDIR/telegram-rs-notifyd.desktop"
echo "Launch with: telegram-rs (or from the application menu)."
