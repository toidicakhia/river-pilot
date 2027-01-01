#!/usr/bin/env bash
# Creates an inert package-registration proof, never a published app release.
set -euo pipefail

if [ "$#" -ne 3 ] || ! [[ $1 =~ ^[A-Za-z0-9_-]+$ ]]; then
    echo "usage: $0 <registration-snippet> <eligible-certificate-sha256> <output.apk>" >&2
    exit 2
fi
snippet=$1
expected_certificate=$(printf '%s' "$2" | tr -d ':' | tr '[:upper:]' '[:lower:]')
if ! [[ $expected_certificate =~ ^[0-9a-f]{64}$ ]]; then
    echo "The eligible certificate must be a SHA-256 fingerprint" >&2
    exit 2
fi
output=$3
if [ -e "$output" ]; then
    echo "The output already exists; choose a new proof APK path" >&2
    exit 2
fi

# The caller supplies the existing release key; a new key cannot prove ownership.
. "$(dirname "$0")/env.sh"
for name in RIVER_PILOT_ANDROID_KEYSTORE_PATH RIVER_PILOT_ANDROID_KEYSTORE_PASSWORD RIVER_PILOT_ANDROID_KEY_ALIAS RIVER_PILOT_ANDROID_KEY_PASSWORD; do
    if [ -z "${!name:-}" ]; then
        echo "$name is required to sign the package-registration proof" >&2
        exit 1
    fi
done

build_tools="$ANDROID_HOME/build-tools/36.0.0"
android_jar="$ANDROID_HOME/platforms/android-36/android.jar"
for tool in aapt2 apksigner zipalign; do
    if [ ! -x "$build_tools/$tool" ]; then
        echo "Android SDK build-tools 36.0.0 is required" >&2
        exit 1
    fi
done
if [ ! -f "$android_jar" ]; then
    echo "Android SDK platform 36 is required" >&2
    exit 1
fi

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/assets"
printf '%s' "$snippet" > "$work/assets/adi-registration.properties"
cat > "$work/AndroidManifest.xml" <<'XML'
<?xml version="1.0" encoding="utf-8"?>
<manifest xmlns:android="http://schemas.android.com/apk/res/android"
    package="ai.river.pilot" android:versionCode="1" android:versionName="ownership-proof">
    <uses-sdk android:minSdkVersion="26" android:targetSdkVersion="36" />
    <application android:label="River Pilot ownership proof"
        android:hasCode="false" android:allowBackup="false" />
</manifest>
XML
"$build_tools/aapt2" link --manifest "$work/AndroidManifest.xml" -I "$android_jar" \
    -A "$work/assets" -o "$work/unsigned.apk"
"$build_tools/zipalign" -c 4 "$work/unsigned.apk"
"$build_tools/apksigner" sign \
    --ks "$RIVER_PILOT_ANDROID_KEYSTORE_PATH" \
    --ks-pass env:RIVER_PILOT_ANDROID_KEYSTORE_PASSWORD \
    --ks-key-alias "$RIVER_PILOT_ANDROID_KEY_ALIAS" \
    --key-pass env:RIVER_PILOT_ANDROID_KEY_PASSWORD \
    --out "$work/signed.apk" "$work/unsigned.apk"
certificate=$("$build_tools/apksigner" verify --print-certs "$work/signed.apk" \
    | sed -n 's/^.*certificate SHA-256 digest: //p' | sort -u)
if [ "$certificate" != "$expected_certificate" ]; then
    echo "The proof's signing certificate does not match the eligible certificate; no APK was exported" >&2
    exit 1
fi
python3 - "$work/signed.apk" "$snippet" <<'PY'
import sys
from zipfile import ZipFile

with ZipFile(sys.argv[1]) as archive:
    if archive.read("assets/adi-registration.properties") != sys.argv[2].encode("ascii"):
        raise SystemExit("The signed APK does not contain the registration snippet")
    if any(name.endswith(".dex") or name.startswith("lib/") for name in archive.namelist()):
        raise SystemExit("A package-registration proof must contain no executable code")
PY
badging=$("$build_tools/aapt2" dump badging "$work/signed.apk")
if ! [[ $badging == "package: name='ai.river.pilot' "* ]]; then
    echo "The signed proof has the wrong package name" >&2
    exit 1
fi
mkdir -p "$(dirname "$output")"
mv "$work/signed.apk" "$output"
printf 'certificate_sha256=%s\n' "$certificate"
printf 'apk=%s\n' "$output"
