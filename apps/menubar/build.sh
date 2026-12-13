#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
APP_DIR="${HOME}/Applications/CloudBuild.app"
BIN_PATH="${APP_DIR}/Contents/MacOS/CloudBuildMenuBar"
PLIST_PATH="${APP_DIR}/Contents/Info.plist"
AGENT_PLIST="${HOME}/Library/LaunchAgents/dev.cloudbuild.menubar.plist"

mkdir -p "${APP_DIR}/Contents/MacOS" "${HOME}/Library/LaunchAgents"

echo "Compiling CloudBuildMenuBar.swift..."
swiftc -O \
  -framework AppKit \
  -framework Foundation \
  "${SCRIPT_DIR}/CloudBuildMenuBar.swift" \
  -o "${BIN_PATH}"

cat > "${PLIST_PATH}" <<'PLIST'
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>CFBundleExecutable</key>
    <string>CloudBuildMenuBar</string>
    <key>CFBundleIdentifier</key>
    <string>dev.cloudbuild.menubar</string>
    <key>CFBundleName</key>
    <string>CloudBuild</string>
    <key>CFBundlePackageType</key>
    <string>APPL</string>
    <key>CFBundleShortVersionString</key>
    <string>0.1.0</string>
    <key>LSMinimumSystemVersion</key>
    <string>13.0</string>
    <key>LSUIElement</key>
    <true/>
    <key>NSAppTransportSecurity</key>
    <dict>
        <key>NSAllowsLocalNetworking</key>
        <true/>
    </dict>
    <key>NSHighResolutionCapable</key>
    <true/>
</dict>
</plist>
PLIST

cat > "${AGENT_PLIST}" <<PLIST
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key>
    <string>dev.cloudbuild.menubar</string>
    <key>ProgramArguments</key>
    <array>
        <string>${BIN_PATH}</string>
    </array>
    <key>RunAtLoad</key>
    <true/>
    <key>KeepAlive</key>
    <true/>
</dict>
</plist>
PLIST

UID_NUM="$(id -u)"
if ! launchctl print "gui/${UID_NUM}/dev.cloudbuild.menubar" >/dev/null 2>&1; then
  launchctl bootstrap "gui/${UID_NUM}" "${AGENT_PLIST}"
fi
launchctl kickstart -k "gui/${UID_NUM}/dev.cloudbuild.menubar"

echo "Installed & launched: ${APP_DIR}"
echo "LaunchAgent active: dev.cloudbuild.menubar"
