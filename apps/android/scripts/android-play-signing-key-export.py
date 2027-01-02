#!/usr/bin/env python3
"""Encrypt the existing app-signing key for the reviewed Google Play recipient.

Only the encrypted ZIP leaves the temporary directory. The policy and public
recipient key beside this script must come from the app's Play Console flow;
neither can be supplied as a workflow-dispatch argument.
"""

import argparse
import base64
import hashlib
import json
import os
import ssl
import subprocess
import sys
import tempfile
from pathlib import Path
from urllib.request import urlopen
from zipfile import ZipFile

POLICY = Path(__file__).with_name("play-signing-key-export.json")
PEPK_URL = (
    "https://www.gstatic.com/play-apps-publisher-rapid/signing-tool/prod/pepk.jar"
)
SECRET_NAMES = (
    "RIVER_PILOT_ANDROID_KEYSTORE_BASE64",
    "RIVER_PILOT_ANDROID_KEYSTORE_PASSWORD",
    "RIVER_PILOT_ANDROID_KEY_ALIAS",
    "RIVER_PILOT_ANDROID_KEY_PASSWORD",
)

# PEPK's password prompts require System.console(), which CI does not have.
# Construct its password arguments inside the JVM, never in process arguments
# or a password file. The official, pinned PEPK implementation does the export.
LAUNCHER = """\
import com.google.wireless.android.vending.developer.signing.tools.extern.export.*;

class ExportPlaySigningKey {
    public static void main(String[] args) {
        ExportEncryptedPrivateKeyTool.main(new String[] {
            "--keystore=" + args[0],
            "--alias=" + System.getenv("RIVER_PILOT_ANDROID_KEY_ALIAS"),
            "--keystore-pass=" + System.getenv("RIVER_PILOT_ANDROID_KEYSTORE_PASSWORD"),
            "--key-pass=" + System.getenv("RIVER_PILOT_ANDROID_KEY_PASSWORD"),
            "--output=" + args[2],
            "--include-cert",
            "--rsa-aes-encryption",
            "--encryption-key-path=" + args[1]
        });
    }
}
"""


def check_digest(data, expected, label):
    if len(expected) != 64 or any(c not in "0123456789abcdef" for c in expected):
        raise ValueError(f"The reviewed {label} SHA-256 pin is invalid")
    if hashlib.sha256(data).hexdigest() != expected:
        raise ValueError(f"The {label} does not match its reviewed SHA-256 pin")


def run_private(command, environment, label):
    result = subprocess.run(command, env=environment, capture_output=True, check=False)
    if result.returncode:
        # A failed tool may echo its arguments or environment. Keep its output
        # off the Actions log, including when the export fails.
        raise RuntimeError(f"{label} failed with exit code {result.returncode}")


def export_key(output, policy_path=POLICY):
    output = Path(output)
    if output.exists():
        raise ValueError("Choose a new encrypted output path")
    policy_path = Path(policy_path)
    policy = json.loads(policy_path.read_text())
    if policy["pepk_url"] != PEPK_URL:
        raise ValueError("The export must use Google's PEPK download")
    recipient = policy_path.with_name(
        "google-play-encryption-public-key.pem"
    ).read_bytes()
    check_digest(recipient, policy["recipient_sha256"], "Google recipient key")
    with urlopen(PEPK_URL, timeout=30) as response:
        pepk = response.read()
    check_digest(pepk, policy["pepk_sha256"], "PEPK tool")

    for name in SECRET_NAMES:
        if not os.environ.get(name):
            raise ValueError(f"{name} is required")
    java_home = Path(os.environ["JAVA_HOME"])
    # The Java processes need passwords, but not the base64 keystore or any
    # unrelated CI credentials. The keystore is decoded only after pin checks.
    environment = {
        name: os.environ[name]
        for name in ("PATH", "JAVA_HOME", "HOME", "TMPDIR", *SECRET_NAMES[1:])
        if name in os.environ
    }
    with tempfile.TemporaryDirectory(
        prefix="river-pilot-play-key-", dir=os.environ.get("RUNNER_TEMP")
    ) as directory:
        work = Path(directory)
        keystore = work / "signing.jks"
        keystore.write_bytes(
            base64.b64decode(
                "".join(os.environ[SECRET_NAMES[0]].split()), validate=True
            )
        )
        keystore.chmod(0o600)
        certificate = work / "certificate.der"
        run_private(
            [
                str(java_home / "bin/keytool"),
                "-exportcert",
                "-keystore",
                str(keystore),
                "-alias",
                os.environ["RIVER_PILOT_ANDROID_KEY_ALIAS"],
                "-storepass:env",
                "RIVER_PILOT_ANDROID_KEYSTORE_PASSWORD",
                "-file",
                str(certificate),
            ],
            environment,
            "Signing-certificate verification",
        )
        check_digest(
            certificate.read_bytes(),
            policy["signing_certificate_sha256"],
            "app-signing certificate",
        )
        (work / "pepk.jar").write_bytes(pepk)
        (work / "recipient.pem").write_bytes(recipient)
        launcher = work / "ExportPlaySigningKey.java"
        launcher.write_text(LAUNCHER)
        encrypted = work / "encrypted-signing-key.zip"
        run_private(
            [
                str(java_home / "bin/java"),
                "--class-path",
                str(work / "pepk.jar"),
                str(launcher),
                str(keystore),
                str(work / "recipient.pem"),
                str(encrypted),
            ],
            environment,
            "PEPK encryption",
        )
        with ZipFile(encrypted) as archive:
            if sorted(archive.namelist()) != ["certificate.pem", "encryptedPrivateKey"]:
                raise ValueError(
                    "PEPK output must contain only the encrypted key "
                    "and public certificate"
                )
            if not archive.read("encryptedPrivateKey"):
                raise ValueError("PEPK produced an empty encrypted key")
            public_certificate = ssl.PEM_cert_to_DER_cert(
                archive.read("certificate.pem").decode("ascii")
            )
            check_digest(
                public_certificate,
                policy["signing_certificate_sha256"],
                "exported certificate",
            )
        payload = encrypted.read_bytes()
        output.parent.mkdir(parents=True, exist_ok=True)
        with output.open("xb") as destination:
            destination.write(payload)
        output.chmod(0o600)
    return hashlib.sha256(payload).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="New path for the encrypted ZIP")
    args = parser.parse_args()
    try:
        digest = export_key(args.output)
    except Exception as error:
        print(f"Play signing-key export failed: {error}", file=sys.stderr)
        return 1
    print(f"encrypted_key_zip={args.output}")
    print(f"sha256={digest}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
