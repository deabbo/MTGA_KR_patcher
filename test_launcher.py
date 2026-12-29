"""Offline, disposable launcher and game-data tests."""
import os
import json
import sqlite3
import struct
import sys
import tempfile
import unittest
import zlib
from contextlib import closing
from pathlib import Path
from unittest.mock import patch
import lz4.block

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")
if os.environ["QT_QPA_PLATFORM"] == "offscreen":
    # Qt's offscreen backend looks in PySide6/lib/fonts by default on Windows.
    font_dir = Path(__file__).resolve().parent / "app" / "fonts" / "NanumGothic"
    os.environ.setdefault("QT_QPA_FONTDIR", str(font_dir))

from app import arena_launcher as launcher, arena_fonts
from app import mtga_KR_patcher as desktop


class LauncherTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.app = desktop.QApplication.instance() or desktop.QApplication([])

    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        self.root = Path(self.folder.name)
        self.game = self.root / "steamapps/common/MTGA"
        self.raw = self.game / "MTGA_Data/Downloads/Raw"
        self.raw.mkdir(parents=True)
        self.exe = self.game / "MTGA.exe"
        self.exe.touch()
        self.files = [self.raw / f"Raw_{name}_test.mtga" for name in ["CardDatabase", "ClientLocalization"]]
        for file in self.files:
            with closing(sqlite3.connect(file)) as db:
                db.executescript("CREATE TABLE data(value TEXT); INSERT INTO data VALUES ('original');")
        self.install = launcher.identify(self.game)
        self.before = [f.read_bytes() for f in self.files]
        self.opts = dict(translate=True)
        self.calls = 0
        running = patch.object(launcher, "running", return_value=False)
        self.running = running.start()
        self.addCleanup(running.stop)

    def apply(self, options=None):
        def modify(folder, translate, english, log):
            self.calls += 1
            for file in folder.glob("*.mtga"):
                with closing(sqlite3.connect(file)) as db:
                    db.execute("UPDATE data SET value='patched'")
                    db.commit()
        return launcher.update(self.install, options or self.opts, modify, lambda _: None, self.root / "backups")

    def test_steam_and_native(self):
        self.assertEqual(self.install, launcher.identify(self.raw))
        self.assertFalse(self.install.steam)
        with patch.object(launcher.subprocess, "Popen") as start:
            launcher.launch(self.install)
            start.assert_called_once_with([str(self.exe)], cwd=self.game)
        (self.game.parent.parent / "appmanifest_2141910.acf").touch()
        steam = launcher.identify(self.game)
        self.assertTrue(steam.steam)
        with patch.object(launcher, "QDesktopServices") as desktop_services:
            launcher.launch(steam)
            self.assertEqual(desktop_services.openUrl.call_args.args[0].toString(), "steam://rungameid/2141910")

    def test_mac_layout(self):
        bundle = self.root / "MTGA.app"
        (bundle / "Contents/MacOS").mkdir(parents=True)
        (bundle / "Contents/MacOS/MTGA").touch()
        raw = bundle / "Contents/Resources/Data/Downloads/Raw"
        raw.mkdir(parents=True)
        self.assertEqual(launcher.identify(raw).executable, bundle)

    def test_apply_skip_refresh_restore(self):
        self.assertTrue(self.apply())
        self.assertFalse(self.apply())
        self.assertEqual(self.calls, 1)
        self.assertFalse(self.apply(dict(translate=True, refresh=True)))
        self.assertEqual(self.calls, 2)
        self.assertTrue(self.apply(dict(restore=True)))
        self.assertEqual([f.read_bytes() for f in self.files], self.before)

    def test_already_translated_no_backup_or_write(self):
        storage = self.root / "backups"
        self.assertFalse(launcher.update(self.install, self.opts, self.fail, lambda _: None,
                                         storage, preflight=lambda paths, log: True))
        self.assertFalse(list(storage.glob("*.bak")))

    def test_updated_game_new_filenames(self):
        self.apply()
        for path, data in zip(self.files, self.before):
            path.unlink()
            path.with_name(path.name.replace("test", "new")).write_bytes(data)
        self.assertTrue(self.apply())

    def test_refuse_live_game_or_changed_db(self):
        self.running.return_value = True
        with self.assertRaises(ValueError):
            self.apply()
        self.running.return_value = False
        self.apply()
        self.files[0].write_bytes(b"outside change")
        with self.assertRaises(ValueError):
            self.apply()
        self.assertEqual(self.files[0].read_bytes(), b"outside change")

    def ui_fixture(self):
        root = self.raw.parent.parent
        files = [root / name for name in launcher.UI_FILES.values()]
        for f in files:
            f.write_bytes(f.name.encode())
        return files

    def game_font_fixture(self):
        self.ui_fixture()
        bundle_dir = self.raw.parent / "AssetBundle"
        bundle_dir.mkdir()
        output = dict(ui_resources=b"body", ui_shared=b"title")
        for key, prefix in (("fonts", "Fonts"), ("fields", "Bucket_Card.FieldFont_0")):
            meta = (zlib.crc32(key.encode()), b"UnityFS\0\0\0\0\x08test\0engine\0", b"CAB-" + b"1" * 32)
            file = bundle_dir / f"{prefix}_{meta[0]:08x}-fixture.mtga"
            file.write_bytes(arena_fonts.pack_bundle(meta, b"source", b"stream"))
            output[key] = arena_fonts.pack_bundle(meta, b"changed", b"stream")
        paths = launcher.collect(self.install, None, True) | launcher.ui_files(self.install)
        return paths, output

    def test_bundle_round_trip_preserves_stream_and_crc(self):
        paths, output = self.game_font_fixture()
        for key in launcher.FONT_KEYS:
            blob = paths[key].read_bytes()
            meta, asset, stream = arena_fonts.unpack_bundle(blob)
            self.assertEqual(asset, b"source")
            self.assertEqual(stream[:-4], b"stream")
            self.assertEqual(arena_fonts.unpack_bundle(output[key])[0], meta)
            self.assertEqual(arena_fonts.bundle_crc(blob), arena_fonts.bundle_crc(output[key]))
            with self.assertRaises(ValueError):
                arena_fonts.unpack_bundle(blob[:-1])

    def test_text_fallback_handles_latin_digits_and_preserves_unsupported_glyphs(self):
        tmp = launcher.arena_ui_fonts
        characters = "한Az9!? \t\ue010☯"
        selected, other = struct.pack("<iq", 2, 11), struct.pack("<iq", 2, 22)
        entries = [struct.pack("<IIIf", 1, ord(c), i, 1.) for i, c in enumerate(characters)]
        table = struct.pack("<I", len(entries)) + b"".join(entries)
        raw = table + struct.pack("<I", 2) + other + selected + b"tail"
        layout = tmp.TextLayout(0, 0, False, 0, len(table), 0)

        class Face:
            def supportsCharacter(self, code):
                return code != ord("☯")

        actual = tmp._route(raw, layout, Face(), selected)
        expected = struct.pack("<I", 4) + b"".join(entries[-4:])
        self.assertEqual(actual, expected + struct.pack("<I", 2) + selected + other + b"tail")

    def test_game_font_selection_passes_size_and_weight(self):
        self.game_font_fixture()
        window = desktop.PatcherWindow(interactive=False)
        self.addCleanup(window.close)
        window.add_install(self.install)
        window.locations.setCurrentIndex(0)
        window.fonts.setCurrentIndex(window.fonts.findData("마루 부리"))
        window.font_size.setCurrentIndex(window.font_size.findData(115))
        window.font_weight.setCurrentIndex(window.font_weight.findData(2))
        self.assertIn("Lightning Bolt", window.preview.text())
        self.assertEqual(window.font_apply.text(), "글꼴 적용")
        with patch.object(desktop.QMessageBox, "question", return_value=desktop.QMessageBox.Yes), \
                patch.object(desktop.PatchWorker, "start"):
            window.change_game_font(False)
        self.assertEqual(window.worker.options, dict(game_font=window.font_path(), size=115, weight=2))
        window.worker = None

    def test_game_font_transaction_and_style_do_not_touch_db(self):
        self.apply()
        after_db = [f.read_bytes() for f in self.files]
        paths, output = self.game_font_fixture()
        original = {k: f.read_bytes() for k, f in paths.items()}
        opts = dict(game_font=arena_fonts.preset("마루 부리"), translate=True)
        with patch.object(launcher.arena_ui_fonts, "build", return_value=output) as build:
            self.assertTrue(self.apply(opts))
            self.assertFalse(self.apply(opts))
            self.assertEqual(build.call_count, 1)
            self.assertFalse(self.apply(dict(opts, size=110, weight=1)))  # mock produces identical bytes
            self.assertEqual(build.call_args.args[2:], (110, 1))
            self.assertFalse(launcher.needs_font_repair(self.install, self.root / "backups"))
            self.assertEqual({k: f.read_bytes() for k, f in paths.items()}, output)
            self.assertTrue(self.apply(dict(restore_fonts=True)))
        self.assertEqual({k: f.read_bytes() for k, f in paths.items()}, original)
        self.assertEqual(self.calls, 1)
        self.assertEqual([f.read_bytes() for f in self.files], after_db)

    def test_192_ui_backup_survives_upgrade_and_restore(self):
        paths, output = self.game_font_fixture()
        original = {k: launcher.sha(f) for k, f in paths.items()}
        store = self.root / "backups"
        store.mkdir()
        state = {}
        for k in launcher.UI_FILES:
            f = paths[k]
            (store / (original[k] + ".bak")).write_bytes(f.read_bytes())
            f.write_bytes(b"1.9.2")
            state[k] = dict(name=f.name, original=original[k], patched=launcher.sha(f), option="ui1-old")
        (store / "installed.json").write_text(json.dumps(state), encoding="utf8")
        with patch.object(launcher.arena_ui_fonts, "build", return_value=output):
            self.assertTrue(self.apply(dict(game_font=arena_fonts.preset("마루 부리"))))
        self.assertTrue(self.apply(dict(restore_fonts=True)))
        self.assertEqual({k: launcher.sha(f) for k, f in paths.items()}, original)

    def test_restore_then_combined_reapply_verifies_every_installed_file(self):
        paths, output = self.game_font_fixture()
        record = self.root / "backups/installed.json"
        font = arena_fonts.preset("나눔손글씨 펜")
        opts = dict(game_font=font, size=110, weight=0, include_font=True, translate=True)
        requested = launcher.font_option(launcher.sha(font), 110, 0)

        def installed():
            return launcher.installed_font(paths, json.loads(record.read_text(encoding="utf8")))

        with patch.object(launcher.arena_ui_fonts, "build", return_value=output):
            self.assertTrue(self.apply(opts))
            self.assertEqual(installed(), requested)
            self.assertTrue(self.apply(dict(restore=True)))
            self.assertIsNone(installed())
            self.assertEqual([f.read_bytes() for f in self.files], self.before)
            self.assertTrue(self.apply())
            self.assertIsNone(installed())
            self.assertTrue(self.apply(dict(opts, refresh=True)))
            self.assertEqual(installed(), requested)
            self.assertNotEqual([f.read_bytes() for f in self.files], self.before)
            self.assertNotEqual(installed(), launcher.font_option(launcher.sha(font), 100, 0))
            paths["ui_shared"].write_bytes(b"external")
            self.assertEqual(installed(), "incomplete")

    def test_failed_combined_apply_preserves_both_databases(self):
        paths, output = self.game_font_fixture()
        original = {k: launcher.sha(f) for k, f in paths.items()}
        output["fields"] = b"invalid file"
        with patch.object(launcher.arena_ui_fonts, "build", return_value=output):
            with self.assertRaises(ValueError):
                self.apply(dict(game_font=arena_fonts.preset("나눔고딕"), include_font=True, translate=True))
        self.assertEqual({k: launcher.sha(f) for k, f in paths.items()}, original)
        self.assertEqual([f.read_bytes() for f in self.files], self.before)
        self.assertFalse((self.root / "backups/installed.json").exists())

    def test_ui_update_refuses_unknown_structures(self):
        paths, output = self.game_font_fixture()
        old = {k: f.read_bytes() for k, f in paths.items()}
        font = arena_fonts.preset("나눔고딕")
        with self.assertRaises(ValueError):
            self.apply(dict(game_font=font))
        for opts in (dict(size=10), dict(weight=4), dict(size=100.0)):
            with self.assertRaisesRegex(ValueError, "굵기"):
                self.apply(dict(game_font=font, **opts))
        output["fonts"] = output["fields"]
        with patch.object(launcher.arena_ui_fonts, "build", return_value=output):
            with self.assertRaisesRegex(ValueError, "CRC"):
                self.apply(dict(game_font=font))
        self.assertEqual({k: f.read_bytes() for k, f in paths.items()}, old)
        self.assertFalse((self.root / "backups/installed.json").exists())

    def test_game_font_rollback_on_fourth_file_and_external_change(self):
        paths, output = self.game_font_fixture()
        files = list(paths.values())
        old = [f.read_bytes() for f in files]
        opts = dict(game_font=arena_fonts.preset("마루 부리"))
        replace = os.replace

        def interrupted(src, dest):
            if Path(dest) == files[-1] and Path(src).name == files[-1].name:
                raise OSError("interrupted")
            return replace(src, dest)

        with patch.object(launcher.arena_ui_fonts, "build", return_value=output):
            with patch.object(launcher.os, "replace", interrupted), self.assertRaises(OSError):
                self.apply(opts)
            self.assertEqual([f.read_bytes() for f in files], old)
            self.assertTrue(self.apply(opts))
        files[-1].write_bytes(b"game update")
        with self.assertRaisesRegex(ValueError, "외부"):
            self.apply(dict(restore_fonts=True))
        self.assertEqual({k: f.read_bytes() for k, f in paths.items()}, dict(output, ui_shared=b"game update"))

    def test_rollback_on_second_file_error(self):
        replace = os.replace
        def interrupted(src, dest):
            if Path(dest) == self.files[1] and Path(src).suffix == ".mtga":
                raise OSError("write failed")
            return replace(src, dest)
        with patch.object(launcher.os, "replace", interrupted), self.assertRaises(OSError):
            self.apply()
        self.assertEqual([f.read_bytes() for f in self.files], self.before)

    def test_default_ui_font_is_available(self):
        # Loading TTF bytes via QRawFont still works with an empty UI font database.
        self.assertTrue(desktop.QFontDatabase.families())

    def test_fonts_and_unsupported_bundle(self):
        self.assertEqual(set(arena_fonts.FONTS), {
            "나눔고딕", "나눔명조", "마루 부리", "나눔손글씨 펜", "나눔손글씨 붓", "나눔바른펜", "나눔스퀘어"})
        for label in arena_fonts.FONTS:
            path = arena_fonts.preset(label)
            self.assertTrue(path.with_name("OFL.txt").exists())
            face = arena_fonts.validate_font(path.read_bytes())
            self.assertTrue(all(face.supportsCharacter(c) for c in range(0xAC00, 0xD7A4)))
        with self.assertRaises(ValueError):
            arena_fonts.bundle_crc(b"invalid")
        with self.assertRaises(ValueError):
            arena_fonts.validate_font(b"invalid")

    def test_launcher_fonts_never_enable_game_asset_writes(self):
        window = desktop.PatcherWindow(interactive=False)
        self.addCleanup(window.close)
        window.add_install(self.install)
        window.locations.setCurrentIndex(0)
        window.translate.setChecked(False)
        for label in arena_fonts.FONTS:
            window.fonts.setCurrentIndex(window.fonts.findData(label))
            self.assertGreaterEqual(window.preview_id, 0)
            self.assertIn("카드" if sys.platform == "win32" else "런처", window.font_note.text())
            self.assertNotIn("완성형", window.font_note.text())
            self.assertFalse(window.apply_button.isEnabled())
        with self.assertRaisesRegex(ValueError, "글꼴"):
            self.apply(dict(translate=True, font=window.font_path()))
        self.assertEqual(self.calls, 0)

    def old_fonts(self, bad_crc=False):
        assets = self.raw.parent / "AssetBundle"
        assets.mkdir()
        store = self.root / "backups"
        store.mkdir(exist_ok=True)
        record = store / "installed.json"
        state = json.loads(record.read_text(encoding="utf8")) if record.exists() else {}
        pairs = {}
        for key, prefix in (("fonts", "Fonts"), ("fields", "Bucket_Card.FieldFont_0")):
            data = key.encode() * 120
            crc = zlib.crc32(data) ^ int(bad_crc and key == "fields")
            path = assets / f"{prefix}_{crc:08x}-fixture.mtga"
            chunk = lz4.block.compress(data, store_size=False)
            info = bytes(16) + struct.pack(">IIIH", 1, len(data), len(chunk), 2)
            packed = lz4.block.compress(info, store_size=False)
            header = b"UnityFS\0\0\0\0\x08test\0engine\0"
            size = (len(header) + 35 & ~15) + (len(packed) + 15 & ~15) + len(chunk)
            header += struct.pack(">QIII", size, len(packed), len(info), 0x242)
            blob = header + bytes(-len(header) % 16) + packed + bytes(-len(packed) % 16) + chunk
            path.write_bytes(blob)
            original = launcher.sha(path)
            (store / (original + ".bak")).write_bytes(blob)
            path.write_bytes(b"old patch")
            state[key] = dict(original=original, patched=launcher.sha(path), name=path.name, option="old")
            pairs[path] = blob
        record.write_text(json.dumps(state), encoding="utf8")
        return pairs

    def test_repair_only_keeps_database_and_settings(self):
        self.apply()
        storage = self.root / "backups"
        record = storage / "installed.json"
        db_state = json.loads(record.read_text(encoding="utf8"))
        patched = [f.read_bytes() for f in self.files]
        pairs = self.old_fonts()
        self.assertTrue(launcher.needs_font_repair(self.install, storage))
        self.assertTrue(self.apply(dict(restore_fonts=True, translate=True, english=True, refresh=True)))
        self.assertEqual(self.calls, 1)
        self.assertEqual(json.loads(record.read_text(encoding="utf8")), db_state)
        self.assertEqual([f.read_bytes() for f in self.files], patched)
        self.assertTrue(all(f.read_bytes() == data for f, data in pairs.items()))
        self.assertFalse(launcher.needs_font_repair(self.install, storage))
        self.assertTrue(self.apply(dict(restore=True)))
        self.assertEqual([f.read_bytes() for f in self.files], self.before)

    def test_reject_incorrect_original_crc_before_either_write(self):
        pairs = self.old_fonts(bad_crc=True)
        with self.assertRaisesRegex(ValueError, "CRC"):
            self.apply(dict(restore_fonts=True))
        self.assertTrue(all(f.read_bytes() == b"old patch" for f in pairs))

    def test_legacy_patch_blocks_game_and_autostart(self):
        self.old_fonts()
        with patch.object(launcher, "store_path", return_value=self.root / "backups"):
            window = desktop.PatcherWindow(interactive=False)
            self.addCleanup(window.close)
            window.add_install(self.install)
            window.locations.setCurrentIndex(0)
            window.auto.setChecked(True)
            with patch.object(window, "start") as start, patch.object(window, "launch") as launch:
                window.autostart()
                start.assert_not_called()
                launch.assert_not_called()
            self.assertTrue(window.repair_needed)
            self.assertFalse(window.play.isEnabled())
            with self.assertRaisesRegex(ValueError, "게임 글꼴 복구"):
                launcher.launch(self.install)

    def test_manual_no_changes_opens_game_after_notice(self):
        paths, output = self.game_font_fixture()
        font = arena_fonts.preset("나눔고딕")
        rev = dict(client="c", cards="d")
        opts = dict(game_font=font, translate=True, include_font=True, correction_revisions=rev)
        with patch.object(launcher.arena_ui_fonts, "build", return_value=output) as build:
            self.assertTrue(self.apply(opts))
            times = {f: f.stat().st_mtime_ns for f in [*self.files, *paths.values()]}
            self.assertFalse(self.apply(opts))
            self.assertEqual(self.calls, 1)
            self.assertEqual(build.call_count, 1)
            self.assertTrue(all(f.stat().st_mtime_ns == v for f, v in times.items()))
            with patch.object(launcher, "store_path", return_value=self.root / "backups"), \
                    patch.object(desktop, "correction_snapshot", return_value=({}, rev)), \
                    patch.object(desktop.QMessageBox, "information") as info, \
                    patch.object(launcher, "launch") as launch:
                window = desktop.PatcherWindow(interactive=False)
                self.addCleanup(window.close)
                window.add_install(self.install)
                window.locations.setCurrentIndex(0)
                window.fonts.setCurrentIndex(window.fonts.findData("나눔고딕"))
                window.after.setChecked(False)
                window.apply_button.click()
                self.assertTrue(window.worker.wait(5000))
                self.app.processEvents()
                info.assert_called_once()
                launch.assert_called_once()
            self.apply(dict(opts, correction_revisions=dict(rev, cards="d2")))
            self.assertEqual(self.calls, 2)
            self.assertEqual(build.call_count, 1)
            self.apply(dict(opts, correction_revisions=dict(rev, cards="d2"), size=110))
            self.assertEqual(build.call_count, 2)
            self.assertEqual(self.calls, 2)

    def test_autostart_defaults_off_and_preserves_choice_across_updates(self):
        settings = desktop.QSettings(str(self.root / "launcher.ini"), desktop.QSettings.IniFormat)

        def open_launcher():
            start.reset_mock()
            window = desktop.PatcherWindow()
            self.addCleanup(window.close)
            self.app.processEvents()
            return window

        with patch.object(desktop, "QSettings", return_value=settings), \
                patch.object(launcher, "discover", return_value=[self.install]), \
                patch.object(launcher, "store_path", return_value=self.root / "backups"), \
                patch.object(desktop.PatcherWindow, "start") as start, \
                patch.object(launcher, "launch") as play:
            fresh = open_launcher()
            self.assertFalse(fresh.auto.isChecked())
            start.assert_not_called()

            # A pre-launcher upgrade has no "auto" setting. A separate
            # preference to play after a manual patch must not enable it.
            self.assertFalse(settings.contains("auto"))
            settings.setValue("after", True)
            upgraded = open_launcher()
            self.assertFalse(upgraded.auto.isChecked())
            self.assertTrue(upgraded.after.isChecked())
            start.assert_not_called()
            upgraded.auto.click()
            start.assert_not_called()

            # The original 1.9.5 key is shared by subsequent launcher versions.
            self.assertTrue(settings.value("auto", type=bool))
            with patch.object(desktop, "__version__", "99.0.0"):
                enabled = open_launcher()
                self.assertTrue(enabled.auto.isChecked())
                self.assertTrue(enabled.after.isChecked())
                start.assert_called_once_with(automatic=True)
                enabled.auto.click()
                self.assertFalse(settings.value("auto", type=bool))
            with patch.object(desktop, "__version__", "99.0.1"):
                disabled = open_launcher()
                self.assertFalse(disabled.auto.isChecked())
                start.assert_not_called()
                play.assert_not_called()

    @patch.object(desktop, "correction_snapshot", return_value=({}, {}))
    def test_automatic_launch_only_on_success(self, snapshot):
        window = desktop.PatcherWindow(interactive=False)
        window.add_install(self.install)
        window.locations.setCurrentIndex(0)
        window.auto.setChecked(True)
        with patch.object(launcher, "launch") as play:
            for fail in (True, False):
                with patch.object(launcher, "update", side_effect=ValueError("failed") if fail else None):
                    window.autostart()
                    self.assertTrue(window.worker.wait(5000))
                    self.app.processEvents()
                    self.assertEqual(play.call_count, int(not fail))
        window.close()

    def test_update_button_shows_results_and_unlocks_window(self):
        window = desktop.PatcherWindow(interactive=False)
        self.addCleanup(window.close)
        with patch.object(desktop.requests, "get") as get, \
                patch.object(desktop.QMessageBox, "information") as info, \
                patch.object(desktop.QMessageBox, "warning") as warning, \
                patch.object(desktop.QMessageBox, "question", return_value=desktop.QMessageBox.No) as question:
            response = get.return_value.__enter__.return_value
            for tag, code, popup, text in (
                ("v" + desktop.__version__, 200, info, "최신 버전을 사용 중"),
                ("v1.8.3", 200, info, "최신 공개 버전보다 높"),
                ("v10.0.0", 200, question, "v10.0.0"),
                ("invalid", 200, warning, "버전 정보"),
                ("", 403, warning, "HTTP 403"),
                ("", 404, warning, "HTTP 404"),
                ("", 0, warning, "시간이 초과"),
            ):
                with self.subTest(tag=tag, code=code):
                    response.status_code = code
                    get.side_effect = None if code else desktop.requests.Timeout()
                    response.json.return_value = {"tag_name": tag}
                    popup.reset_mock()
                    window.updates.click()
                    self.assertFalse(window.updates.isEnabled())
                    self.assertTrue(window.worker.wait(5000))
                    self.app.processEvents()
                    popup.assert_called_once()
                    self.assertIn(text, popup.call_args.args[2])
                    self.assertTrue(window.updates.isEnabled())
                    self.assertIsNone(window.worker)
