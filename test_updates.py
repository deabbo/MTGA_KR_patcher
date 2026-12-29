import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from app import mtga_KR_patcher as app


class LegacyAndroidNoticeTests(unittest.TestCase):
    def test_legacy_startup_notice_opens_removal_guide(self):
        # The 1.0.0 client opens this link before the old app is removed.
        root = Path(__file__).resolve().parent
        notice = json.loads((root / "android/version.json").read_text(encoding="utf8"))
        self.assertGreater(tuple(map(int, notice["version"].split("."))), (1, 0, 0))
        self.assertEqual(notice["releaseUrl"],
                         "https://github.com/deabbo/MTGA_KR_patcher/blob/main/ANDROID.md")
        for text in ("MTGA 오역패치", "삭제", "MTGA 한국어 패처"):
            self.assertIn(text, notice["notes"])
        guide = (root / "ANDROID.md").read_text(encoding="utf8")
        self.assertIn("https://github.com/deabbo/MTGA_KR_patcher/releases/latest", guide)
        self.assertIn("com.deabbo.mtgakrpatcher.v2", guide)


class UpdateTests(unittest.TestCase):
    def setUp(self):
        self.release = dict(tag_name="v2.0.0", assets=[dict(name="test.exe", size=3,
                            digest="sha256:" + hashlib.sha256(b"abc").hexdigest())])
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.target = Path(directory.name) / "verified.exe"

    def test_windows_updater_requests_independent_restart(self):
        with patch.object(app.platform, "system", return_value="Windows"), \
                patch.object(app.sys, "executable", str(self.target)), \
                patch.dict(app.os.environ, SystemRoot="C:/Windows", PYINSTALLER_RESET_ENVIRONMENT="0"), \
                patch.object(app.subprocess, "CREATE_NO_WINDOW", 0x08000000, create=True), \
                patch.object(app, "verified_download", return_value="verified"), \
                patch.object(app.subprocess, "Popen") as spawn:
            app.install_update(self.release)
        spawn.assert_called_once()
        env = spawn.call_args.kwargs["env"]
        self.assertEqual(env["PYINSTALLER_RESET_ENVIRONMENT"], "1")
        self.assertEqual(env["MTGA_EXE"], str(self.target))

    @patch.object(app.requests, "get")
    def test_verify(self, get):
        response = get.return_value.__enter__.return_value
        response.status_code = 200
        response.is_redirect = False
        response.iter_content.return_value = [b"a", b"bc"]
        app.verified_download(self.release, "test.exe", self.target)
        self.assertEqual(self.target.read_bytes(), b"abc")
        self.assertIn("/download/v2.0.0/test.exe", get.call_args.args[0])

    @patch.object(app.requests, "get")
    def test_tampered(self, get):
        response = get.return_value.__enter__.return_value
        response.is_redirect = False
        response.status_code = 200
        response.iter_content.return_value = [b"xyz"]
        with self.assertRaises(ValueError):
            app.verified_download(self.release, "test.exe", self.target)

    @patch.object(app.requests, "get")
    def test_redirect_and_invalid_tag(self, get):
        response = get.return_value.__enter__.return_value
        response.is_redirect = True
        response.headers = {"Location": "https://github.com.invalid/test.exe"}
        with self.assertRaises(ValueError):
            app.verified_download(self.release, "test.exe", self.target)
        self.assertEqual(get.call_count, 1)
        self.release["tag_name"] = "v1/../other"
        with self.assertRaises(ValueError):
            app.release_asset(self.release, "test.exe")

    @patch.object(app.requests, "get")
    def test_reject_invalid_corrections(self, get):
        response = get.return_value.__enter__.return_value
        response.status_code = 200
        for bad in ([b"{"], [b"[{}]"], [b"x" * (4 * 1024 * 1024 + 1)]):
            response.iter_content.return_value = bad
            self.assertIsNone(app.fetch_json_from_url("client.json", lambda _: None))
        response.iter_content.return_value = [b'[{"Key":"a","KoKR":"b"}]']
        self.assertEqual(app.fetch_json_from_url("client.json", lambda _: None)[0]["KoKR"], "b")
