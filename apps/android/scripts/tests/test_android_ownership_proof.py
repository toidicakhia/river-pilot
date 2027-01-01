"""Package-proof artifact boundaries and dispatch selection, without release keys."""

import os
import subprocess
import tempfile
import textwrap
import unittest
from pathlib import Path
from zipfile import ZipFile

SCRIPT = Path(__file__).resolve().parents[1] / "android-ownership-proof.sh"
CERTIFICATE = "ab" * 32
SNIPPET = "SYNTHETIC_REGISTRATION_SNIPPET"

FAKE_TOOL = textwrap.dedent(
    """\
    #!/usr/bin/env python3
    import os, shutil, sys
    from pathlib import Path
    from xml.etree import ElementTree
    from zipfile import ZipFile

    tool = Path(sys.argv[0]).name
    args = sys.argv[1:]
    def value(flag):
        return args[args.index(flag) + 1]
    if tool == "aapt2" and args[0] == "link":
        with ZipFile(value("-o"), "w") as archive:
            archive.write(value("--manifest"), "AndroidManifest.xml")
            archive.write(
                Path(value("-A")) / "adi-registration.properties",
                "assets/adi-registration.properties",
            )
    elif tool == "aapt2" and args[:2] == ["dump", "badging"]:
        with ZipFile(args[2]) as archive:
            manifest = ElementTree.fromstring(archive.read("AndroidManifest.xml"))
            package = manifest.attrib["package"]
        print(f"package: name='{package}' versionCode='1'")
    elif tool == "apksigner" and args[0] == "sign":
        shutil.copyfile(args[-1], value("--out"))
        if os.environ.get("FAKE_ADD_CODE"):
            with ZipFile(value("--out"), "a") as archive:
                archive.writestr("classes.dex", b"unexpected code")
    elif tool == "apksigner" and args[0] == "verify":
        if os.environ.get("FAKE_BAD_SIGNATURE"):
            sys.exit(1)
        print("Signer #1 certificate SHA-256 digest: " + "ab" * 32)
    elif tool != "zipalign":
        sys.exit("unexpected tool invocation")
    """
)


class OwnershipProofTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        sdk = self.root / "sdk"
        build_tools = sdk / "build-tools/36.0.0"
        build_tools.mkdir(parents=True)
        for name in ("aapt2", "apksigner", "zipalign"):
            tool = build_tools / name
            tool.write_text(FAKE_TOOL)
            tool.chmod(0o755)
        platform = sdk / "platforms/android-36"
        platform.mkdir(parents=True)
        (platform / "android.jar").touch()
        self.output = self.root / "proof.apk"
        self.env = {
            "PATH": os.environ["PATH"],
            "ANDROID_HOME": str(sdk),
            "RIVER_PILOT_ANDROID_KEYSTORE_PATH": str(self.root / "test-only.jks"),
            "RIVER_PILOT_ANDROID_KEYSTORE_PASSWORD": "test-only-password",
            "RIVER_PILOT_ANDROID_KEY_ALIAS": "test-only",
            "RIVER_PILOT_ANDROID_KEY_PASSWORD": "test-only-password",
        }

    def proof(self, snippet=SNIPPET, certificate=CERTIFICATE):
        return subprocess.run(
            [str(SCRIPT), snippet, certificate, str(self.output)],
            env=self.env,
            capture_output=True,
            text=True,
            check=False,
        )

    def test_exact_snippet_and_inert_package_are_exported(self):
        fingerprint = ":".join(["AB"] * 32)
        result = self.proof(certificate=fingerprint)
        assert result.returncode == 0, result.stderr
        with ZipFile(self.output) as archive:
            assert (
                archive.read("assets/adi-registration.properties") == SNIPPET.encode()
            )
            assert set(archive.namelist()) == {
                "AndroidManifest.xml",
                "assets/adi-registration.properties",
            }
        assert "test-only-password" not in result.stdout + result.stderr

    def test_wrong_certificate_never_exports_an_apk(self):
        result = self.proof(certificate="cd" * 32)
        assert result.returncode != 0
        assert not self.output.exists()

    def test_failed_signature_or_executable_content_never_exports_an_apk(self):
        for setting in ("FAKE_BAD_SIGNATURE", "FAKE_ADD_CODE"):
            with self.subTest(setting=setting):
                self.env[setting] = "1"
                result = self.proof()
                del self.env[setting]
                assert result.returncode != 0
                assert not self.output.exists()

    def test_invalid_snippet_and_missing_signing_credentials_fail_closed(self):
        assert self.proof(snippet="two\nlines").returncode == 2
        assert self.proof(certificate="not-a-fingerprint").returncode == 2
        del self.env["RIVER_PILOT_ANDROID_KEY_PASSWORD"]
        assert self.proof().returncode != 0
        assert not self.output.exists()

    def test_existing_output_is_preserved(self):
        self.output.write_bytes(b"keep me")
        assert self.proof().returncode != 0
        assert self.output.read_bytes() == b"keep me"


if __name__ == "__main__":
    unittest.main()
