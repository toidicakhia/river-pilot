"""Recipient pinning, secret handling, and artifact isolation for PEPK export."""

import base64
import hashlib
import importlib.util
import io
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from zipfile import ZipFile

SCRIPT = Path(__file__).resolve().parents[1] / "android-play-signing-key-export.py"
SPEC = importlib.util.spec_from_file_location("play_key_export", SCRIPT)
export = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(export)


def digest(value):
    return hashlib.sha256(value).hexdigest()


class ExportTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.policy = self.root / "policy.json"
        self.output = self.root / "artifacts" / "encrypted.zip"
        self.recipient = b"public recipient fixture"
        self.pepk = b"pinned tool fixture"
        self.certificate = b"public certificate fixture"
        self.policy_value = {
            "pepk_url": export.PEPK_URL,
            "pepk_sha256": digest(self.pepk),
            "recipient_sha256": digest(self.recipient),
            "signing_certificate_sha256": digest(self.certificate),
        }
        self.save_policy()
        (self.root / "google-play-encryption-public-key.pem").write_bytes(
            self.recipient
        )
        self.environment = {
            "JAVA_HOME": "/fixture/jdk",
            "RUNNER_TEMP": str(self.root),
            "RIVER_PILOT_ANDROID_KEYSTORE_BASE64": base64.b64encode(
                b"encrypted keystore fixture"
            ).decode(),
            "RIVER_PILOT_ANDROID_KEYSTORE_PASSWORD": "store-password-fixture",
            "RIVER_PILOT_ANDROID_KEY_ALIAS": "fixture-alias",
            "RIVER_PILOT_ANDROID_KEY_PASSWORD": "key-password-fixture",
            "UNRELATED_CREDENTIAL": "must-not-reach-java",
        }
        self.calls = []
        self.extra_entry = False
        self.fail_pepk = False

    def save_policy(self):
        self.policy.write_text(json.dumps(self.policy_value))

    def fake_tool(self, command, *, env, capture_output, check):
        self.assertTrue(capture_output)
        self.assertFalse(check)
        self.calls.append((command, env))
        if command[0].endswith("/keytool"):
            Path(command[-1]).write_bytes(self.certificate)
        elif self.fail_pepk:
            return subprocess.CompletedProcess(
                command, 1, b"", b"store-password-fixture"
            )
        else:
            with ZipFile(command[-1], "w") as archive:
                archive.writestr("encryptedPrivateKey", b"encrypted fixture")
                archive.writestr(
                    "certificate.pem",
                    "-----BEGIN CERTIFICATE-----\n"
                    + base64.b64encode(self.certificate).decode()
                    + "\n-----END CERTIFICATE-----\n",
                )
                if self.extra_entry:
                    archive.writestr("signing.jks", b"must not be exported")
        return subprocess.CompletedProcess(command, 0, b"", b"")

    def perform(self):
        with (
            patch.dict(os.environ, self.environment, clear=True),
            patch.object(export, "urlopen", return_value=io.BytesIO(self.pepk)),
            patch.object(export.subprocess, "run", side_effect=self.fake_tool),
        ):
            return export.export_key(self.output, self.policy)

    def assert_clean(self):
        self.assertEqual(list(self.root.glob("river-pilot-play-key-*")), [])

    def test_exports_only_encrypted_artifact_and_keeps_passwords_out_of_arguments(self):
        self.assertEqual(self.perform(), digest(self.output.read_bytes()))
        for command, environment in self.calls:
            self.assertNotIn(
                self.environment["RIVER_PILOT_ANDROID_KEYSTORE_PASSWORD"],
                " ".join(command),
            )
            self.assertNotIn(
                self.environment["RIVER_PILOT_ANDROID_KEY_PASSWORD"], " ".join(command)
            )
            self.assertNotIn("RIVER_PILOT_ANDROID_KEYSTORE_BASE64", environment)
            self.assertNotIn("UNRELATED_CREDENTIAL", environment)
        with ZipFile(self.output) as archive:
            self.assertEqual(
                set(archive.namelist()), {"encryptedPrivateKey", "certificate.pem"}
            )
        self.assertEqual(self.output.stat().st_mode & 0o777, 0o600)
        self.assert_clean()

    def test_recipient_substitution_never_reaches_signing_tools(self):
        (self.root / "google-play-encryption-public-key.pem").write_bytes(
            b"different recipient"
        )
        with self.assertRaisesRegex(ValueError, "recipient key"):
            self.perform()
        self.assertEqual(self.calls, [])
        self.assertFalse(self.output.exists())
        self.assert_clean()

    def test_changed_tool_never_reaches_signing_tools(self):
        self.pepk = b"different downloaded program"
        with self.assertRaisesRegex(ValueError, "PEPK tool"):
            self.perform()
        self.assertEqual(self.calls, [])
        self.assert_clean()

    def test_wrong_signing_certificate_is_not_encrypted(self):
        self.policy_value["signing_certificate_sha256"] = digest(
            b"different public certificate"
        )
        self.save_policy()
        with self.assertRaisesRegex(ValueError, "app-signing certificate"):
            self.perform()
        self.assertEqual(len(self.calls), 1)
        self.assertFalse(self.output.exists())
        self.assert_clean()

    def test_extra_archive_files_are_not_exported(self):
        self.extra_entry = True
        with self.assertRaisesRegex(ValueError, "only the encrypted key"):
            self.perform()
        self.assertFalse(self.output.exists())
        self.assert_clean()

    def test_tool_failure_redacts_output_and_removes_temporary_keystore(self):
        self.fail_pepk = True
        with self.assertRaisesRegex(RuntimeError, "PEPK encryption failed") as raised:
            self.perform()
        self.assertNotIn("store-password-fixture", str(raised.exception))
        self.assertFalse(self.output.exists())
        self.assert_clean()

    def test_existing_output_is_preserved(self):
        self.output.parent.mkdir()
        self.output.write_bytes(b"original encrypted artifact")
        with self.assertRaisesRegex(ValueError, "new encrypted output"):
            self.perform()
        self.assertEqual(self.output.read_bytes(), b"original encrypted artifact")
        self.assertEqual(self.calls, [])


class LauncherTests(unittest.TestCase):
    def test_java_launcher_delivers_environment_passwords_inside_the_jvm(self):
        java_home = Path(os.environ["JAVA_HOME"])
        with tempfile.TemporaryDirectory() as directory:
            work = Path(directory)
            fake = work / "ExportEncryptedPrivateKeyTool.java"
            fake.write_text("""\
package com.google.wireless.android.vending.developer.signing.tools.extern.export;
import java.util.*;
public class ExportEncryptedPrivateKeyTool {
    public static void main(String[] args) {
        List<String> values = Arrays.asList(args);
        if (!values.contains("--keystore-pass="
                + System.getenv("RIVER_PILOT_ANDROID_KEYSTORE_PASSWORD"))
            || !values.contains("--key-pass="
                + System.getenv("RIVER_PILOT_ANDROID_KEY_PASSWORD"))
            || !values.contains("--include-cert")
            || !values.contains("--rsa-aes-encryption")) {
            throw new IllegalStateException("missing export arguments");
        }
        String command = System.getProperty("sun.java.command");
        if (command.contains("store-password-fixture")
            || command.contains("key-password-fixture")) {
            throw new IllegalStateException("password reached process arguments");
        }
        System.out.print("launcher-ok");
    }
}
""")
            classes = work / "classes"
            subprocess.run(
                [str(java_home / "bin/javac"), "-d", str(classes), str(fake)],
                check=True,
                capture_output=True,
            )
            launcher = work / "ExportPlaySigningKey.java"
            launcher.write_text(export.LAUNCHER)
            output = work / "result"
            result = subprocess.run(
                [
                    str(java_home / "bin/java"),
                    "--class-path",
                    str(classes),
                    str(launcher),
                    "fixture.jks",
                    "recipient.pem",
                    str(output),
                ],
                env={
                    "RIVER_PILOT_ANDROID_KEY_ALIAS": "fixture",
                    "RIVER_PILOT_ANDROID_KEYSTORE_PASSWORD": "store-password-fixture",
                    "RIVER_PILOT_ANDROID_KEY_PASSWORD": "key-password-fixture",
                },
                capture_output=True,
                check=False,
            )
            self.assertEqual(result.returncode, 0, result.stderr.decode())
            self.assertEqual(result.stdout.decode(), "launcher-ok")


if __name__ == "__main__":
    unittest.main()
