"""Arena discovery, launch and reversible updates. No writes during discovery."""
import hashlib
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path

from PySide6.QtCore import QStandardPaths, QUrl
from PySide6.QtGui import QDesktopServices

if __package__:
    from . import arena_fonts, arena_ui_fonts
else:
    import arena_fonts
    import arena_ui_fonts

STEAM_ID = "2141910"


@dataclass(frozen=True)
class Install:
    raw: Path
    executable: Path | None = None
    steam: bool = False

    @property
    def label(self):
        if self.steam:
            return "Steam"
        if self.executable:
            return "macOS" if self.executable.suffix == ".app" else "Arena"
        return "데이터 폴더"


def identify(path):
    root = Path(path).expanduser().absolute()
    if root.name.lower() == "mtga.exe":
        root = root.parent
    elif root.name == "MTGA_Data":
        root = root.parent
    if root.name == "Raw":
        if root.parent.parent.name == "MTGA_Data":
            root = root.parents[2]
        elif (root.parent.parent.name == "Data" and root.parents[4].suffix == ".app"):
            root = root.parents[4]
        elif root.is_dir() and next(root.glob("Raw_CardDatabase_*.mtga"), None):
            return Install(root)
        else:
            return None
    if root.suffix == ".app":
        raw = root / "Contents/Resources/Data/Downloads/Raw"
        if raw.is_dir() and (root / "Contents/MacOS/MTGA").is_file():
            return Install(raw, root)
    else:
        raw = root / "MTGA_Data/Downloads/Raw"
        exe = root / "MTGA.exe"
        if raw.is_dir():
            if not exe.is_file() or exe.is_symlink():
                return Install(raw)
            steam = root.parent.name.lower() == "common" and (root.parent.parent / f"appmanifest_{STEAM_ID}.acf").is_file()
            return Install(raw, exe, steam)
    return None


def candidates():
    if sys.platform == "win32":
        import winreg
        steam = []
        for hive, key, name in (
            (winreg.HKEY_CURRENT_USER, r"Software\Valve\Steam", "SteamPath"),
            (winreg.HKEY_LOCAL_MACHINE, r"SOFTWARE\WOW6432Node\Valve\Steam", "InstallPath"),
            (winreg.HKEY_LOCAL_MACHINE, r"SOFTWARE\WOW6432Node\Wizards Of The Coast\MTGA", "Path"),
            (winreg.HKEY_LOCAL_MACHINE, r"SOFTWARE\Microsoft\Windows\CurrentVersion\Uninstall\MTGA", "InstallLocation"),
        ):
            try:
                with winreg.OpenKey(hive, key) as handle:
                    location = Path(winreg.QueryValueEx(handle, name)[0])
                if "Valve" in key:
                    steam.append(location)
                else:
                    yield location
            except OSError:
                pass
        for var in ("ProgramFiles", "ProgramFiles(x86)", "LOCALAPPDATA"):
            if base := os.getenv(var):
                yield Path(base) / "Wizards of the Coast/MTGA"
                yield Path(base) / "Epic Games/MagicTheGathering"
                steam.append(Path(base) / "Steam")
        for base in steam:
            yield base / "steamapps/common/MTGA"
            try:
                vdf = (base / "steamapps/libraryfolders.vdf").read_text(encoding="utf8", errors="replace")
            except OSError:
                continue
            for folder in re.findall(r'"path"\s*"([^"]+)"', vdf):
                yield Path(folder.replace("\\\\", "\\")) / "steamapps/common/MTGA"
        log = Path.home() / "AppData/LocalLow/Wizards Of The Coast/MTGA/Player.log"
        if log.is_file():
            with log.open(encoding="utf8", errors="replace") as handle:
                match = re.search(r"Mono path\[0\] = '([^']+)/MTGA_Data/Managed'", handle.read(131072))
                if match:
                    yield Path(match[1])
    elif sys.platform == "darwin":
        for parent in [Path("/Applications"), Path.home() / "Applications", Path("/Users/Shared/Epic Games")]:
            for suffix in ["MTGA.app", "MagicTheGathering/MTGA.app", "MagicTheGathering/MTGA/MTGA.app"]:
                yield parent / suffix
    here = Path(sys.executable if getattr(sys, "frozen", False) else __file__).absolute()
    yield from list(here.parents)[:4]
    yield Path.cwd()


def discover(preferred=None):
    results = []
    for path in ([preferred] if preferred else []) + list(candidates()):
        try:
            install = identify(path)
            if install and install not in results:
                results.append(install)
        except OSError:
            continue
    return results


def running():
    if sys.platform == "win32":
        output = subprocess.check_output([str(Path(os.environ["SystemRoot"]) / "System32/tasklist.exe"), "/NH", "/FI", "IMAGENAME eq MTGA.exe"],
                                         creationflags=subprocess.CREATE_NO_WINDOW, timeout=6)
        return b"mtga.exe" in output.lower()
    if sys.platform == "darwin":
        return subprocess.run(["/usr/bin/pgrep", "-x", "MTGA"], timeout=6).returncode == 0
    return False


def launch(install):
    if not install.executable or not install.executable.exists():
        raise ValueError("Arena 설치 폴더를 다시 선택하세요.")
    if running():
        raise ValueError("이미 실행 중입니다.")
    if needs_font_repair(install):
        raise ValueError("이전 패처가 바꾼 글꼴이 남았습니다. 게임 글꼴 복구를 먼저 실행하세요.")
    if install.steam:
        if not QDesktopServices.openUrl(QUrl(f"steam://rungameid/{STEAM_ID}")):
            raise OSError("Steam을 열 수 없습니다. Steam 설치를 확인하세요.")
    elif install.executable.suffix == ".app":
        subprocess.Popen(["/usr/bin/open", str(install.executable)])
    elif install.executable.name.lower() == "mtga.exe" and not install.executable.is_symlink():
        subprocess.Popen([str(install.executable)], cwd=install.executable.parent)
    else:
        raise ValueError("실행할 수 없는 경로입니다.")


def sha(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def single(directory, pattern):
    matches = [path for path in directory.glob(pattern) if path.is_file() and not path.is_symlink()]
    if len(matches) != 1:
        raise ValueError(f"{pattern} 파일이 {len(matches)}개입니다. Arena를 업데이트한 뒤 다시 시도하세요.")
    return matches[0]


def store_path(install):
    key = hashlib.sha256(str(install.raw.resolve()).encode()).hexdigest()[:16]
    return Path(QStandardPaths.writableLocation(QStandardPaths.StandardLocation.AppLocalDataLocation)) / "backups" / key


def collect(install, database, fonts):
    paths = {}
    if database:
        paths["cards"] = single(install.raw, "Raw_CardDatabase_*.mtga")
        if database == "both":
            paths["client"] = single(install.raw, "Raw_ClientLocalization_*.mtga")
    if fonts:
        assets = install.raw.parent / "AssetBundle"
        paths["fonts"] = single(assets, "Fonts_*.mtga")
        paths["fields"] = single(assets, "Bucket_Card.FieldFont_0_*.mtga")
    return paths


FONT_KEYS = ("fonts", "fields")
UI_FILES = {"ui_resources": "resources.assets", "ui_shared": "sharedassets0.assets"}
GAME_FONTS = (*FONT_KEYS, *UI_FILES)
FONT_VERSION = "all-font-4:"


def font_option(digest, size, weight):
    arena_fonts.check_style(size, weight)
    return f"{FONT_VERSION}{size}:{weight}:{digest}"


def installed_font(paths, state):
    """Only show a selection as applied when all four files match on disk."""
    if not any(key in state for key in GAME_FONTS):
        return None
    options = set()
    for key in GAME_FONTS:
        saved = state.get(key)
        if (not saved or saved["name"] != paths[key].name or
                sha(paths[key]) != saved["patched"]):
            return "incomplete"
        options.add(saved["option"])
    return options.pop() if len(options) == 1 else "incomplete"


def ui_files(install):
    data = install.raw.parent.parent
    paths = {key: data / filename for key, filename in UI_FILES.items()}
    if (data.name != "MTGA_Data" or install.raw.name != "Raw" or install.raw.parent.name != "Downloads"
            or any(not f.is_file() or f.is_symlink() or f.stat().st_size > arena_fonts.LIMIT
                   for f in paths.values())):
        raise ValueError("지원하는 Windows Arena UI 파일 두 개를 확인할 수 없습니다.")
    return paths


def needs_font_repair(install, storage=None):
    """Only flag the old launcher's files for the current content version."""
    record = (storage or store_path(install)) / "installed.json"
    if not record.is_file():
        return False
    state = json.loads(record.read_text(encoding="utf8"))
    assets = install.raw.parent / "AssetBundle"
    for key in FONT_KEYS:
        saved = state.get(key)
        if not saved:
            continue
        name = saved["name"]
        if Path(name).name != name or not name.endswith(".mtga"):
            raise ValueError("글꼴 백업 기록을 확인하세요.")
        path = assets / name
        if path.is_file() and not path.is_symlink():
            digest = sha(path)
            if digest == saved["original"]:
                continue
            if digest != saved["patched"] or not saved.get("option", "").startswith((FONT_VERSION, "ko-font-3:")):
                return True
    return False


def valid_db(path):
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        if db.execute("PRAGMA quick_check").fetchone() != ("ok",):
            raise ValueError("임시 DB의 무결성 검사를 통과하지 못했습니다.")


def idle(path):
    for suffix in ("-wal", "-journal", "-shm"):
        if Path(str(path) + suffix).exists():
            raise ValueError(f"{path.name} 사용 중입니다. 게임을 완전히 종료하세요.")


def update(install, options, patch_databases, log, storage=None, preflight=None):
    """Stage every change first. Commit by rename on the same volume, with rollback."""
    if running():
        raise ValueError("Arena를 종료한 뒤 다시 시도하세요.")
    storage = storage or store_path(install)
    storage.mkdir(parents=True, exist_ok=True)
    record = storage / "installed.json"
    state = json.loads(record.read_text(encoding="utf8")) if record.exists() else {}
    restore = options.get("restore", False)
    game_font = options.get("game_font")
    fonts_only = not restore and (options.get("restore_fonts") or options.get("font") == "")
    restoring = restore or fonts_only
    if (game_font and restoring) or options.get("ui_font") or options.get("font"):
        raise ValueError("글꼴 적용과 복원은 각각 새 글꼴 메뉴에서 실행하세요.")
    if game_font and needs_font_repair(install, storage):
        raise ValueError("이전 패처의 글꼴을 복구한 뒤 다시 적용하세요.")
    translate, english = options.get("translate", False), options.get("english", False)
    db = "both" if translate else "cards" if english else None
    if restore:
        db = "both" if "client" in state else "cards" if "cards" in state else None
    if fonts_only or (game_font and not options.get("include_font")):
        db = None
    fonts = game_font or (restoring and any(key in state for key in FONT_KEYS))
    paths = collect(install, db, fonts)
    if game_font or (restoring and any(k in state for k in UI_FILES)):
        paths.update(ui_files(install))
    if not paths:
        raise ValueError("복원할 백업이 없거나 선택한 작업이 없습니다.")
    for path in paths.values():
        idle(path)
    actual = {key: sha(path) for key, path in paths.items()}
    targets = {"client": "ko-v2", "cards": f"v2-{translate}-{english}"}
    for key, revision in options.get("correction_revisions", {}).items():
        targets[key] += ":" + revision
    if game_font:
        size, weight = options.get("size", 100), options.get("weight", 0)
        arena_fonts.check_style(size, weight)
        if Path(game_font).stat().st_size > 32 * 1024 * 1024:
            raise ValueError("32MB 이내의 글꼴을 선택하세요.")
        content = Path(game_font).read_bytes()
        option = font_option(hashlib.sha256(content).hexdigest(), size, weight)
        targets.update(dict.fromkeys(GAME_FONTS, option))

    backups, live = {}, {}
    for key, path in paths.items():
        saved = state.get(key)
        if saved and saved["name"] == path.name:
            if not re.fullmatch("[0-9a-f]{64}", saved["original"]):
                raise ValueError("백업 기록이 손상되었습니다.")
            if actual[key] not in (saved["original"], saved["patched"]):
                raise ValueError(f"{path.name} 내용이 외부에서 변경됐습니다. 게임 파일을 확인하세요.")
            source = storage / (saved["original"] + ".bak")
            if source.parent != storage or source.is_symlink() or not source.is_file() or sha(source) != saved["original"]:
                raise ValueError("원본 백업을 검증하지 못했습니다.")
            backups[key] = source
            live[key] = not restoring and actual[key] == saved["patched"] and targets[key] == saved["option"]
        elif restoring:
            raise ValueError("현재 게임 버전에 맞는 백업이 없습니다.")
        else:
            backups[key] = path
            live[key] = False
        if key in FONT_KEYS:
            arena_fonts.verify_backup(backups[key], path.name)
    # Migrate matching 1.9.4 installs by inspecting translated rows once. Never
    # infer provenance or create a backup from an untracked translated database.
    legacy = (db == "both" and options.get("correction_revisions") and not english
              and all(key in state and state[key]["name"] == paths[key].name
                      and state[key]["patched"] == actual[key] and state[key]["option"] == old
                      for key, old in (("client", "ko-v2"), ("cards", "v2-True-False"))))
    migrated = False
    if (preflight and db and translate and not english and not restore and not options.get("refresh")
            and (legacy or not any(key in state for key in ("client", "cards")))):
        if preflight(paths, log):
            live["cards"] = live["client"] = True
            if legacy:
                for key in ("cards", "client"):
                    state[key]["option"] = targets[key]
                migrated = True
    if not restoring and all(live.values()) and not options.get("refresh") and not migrated:
        log("현재 설치 파일에 선택한 패치가 적용되어 있습니다.")
        return False
    build_fonts = game_font and not all(live[key] for key in GAME_FONTS)

    # Each replacement is adjacent to its destination. Do not trust paths from JSON.
    with tempfile.TemporaryDirectory(prefix=".mtga-", dir=install.raw.parent) as temp:
        work = Path(temp)
        staged = {}
        for key, path in paths.items():
            if key in GAME_FONTS and not restoring and not build_fonts:
                continue
            if not restoring and live[key] and key not in GAME_FONTS and not options.get("refresh"):
                continue
            source = backups[key]
            if source == path:
                backup = storage / (actual[key] + ".bak")
                if backup.is_symlink():
                    raise ValueError("백업 위치에 심볼릭 링크가 있습니다.")
                if not backup.exists() or sha(backup) != actual[key]:
                    tmp = backup.with_suffix(".part")
                    shutil.copyfile(path, tmp)
                    if sha(tmp) != actual[key]:
                        raise ValueError("원본 파일이 변경되었습니다.")
                    os.replace(tmp, backup)
                backups[key] = source = backup
            staged[key] = work / path.name
            if not game_font or key not in GAME_FONTS:
                shutil.copyfile(source, staged[key])

        if not restore:
            if any(k in staged for k in ("cards", "client")):
                patch_databases(work, translate, english and "cards" in staged, log)
                for key in ("cards", "client"):
                    if key in staged:
                        valid_db(staged[key])
        if build_fonts:
            log("게임 메뉴와 카드의 제목·본문 글꼴을 만들고 있습니다.")
            output = arena_ui_fonts.build({key: backups[key] for key in GAME_FONTS}, content, size, weight)
            for key in GAME_FONTS:
                data = output[key]
                staged[key].write_bytes(data)
                if sha(staged[key]) != hashlib.sha256(data).hexdigest():
                    raise ValueError("임시 글꼴 파일 검증에 실패했습니다.")
                if key in FONT_KEYS:
                    arena_fonts.verify_backup(staged[key], paths[key].name)
        elif restoring:
            for key in GAME_FONTS:
                if key in staged and sha(staged[key]) != state[key]["original"]:
                    raise ValueError("복원 중 글꼴 백업이 변경되었습니다.")

        if running():
            raise ValueError("게임이 실행되어 교체를 중단했습니다.")
        # Never rewrite a previously patched installation for an identical result.
        same = {key for key, temp_file in staged.items() if sha(temp_file) == actual[key]}
        if restore:
            state = {}
        else:
            for key, path in staged.items():
                if fonts_only:
                    state.pop(key, None)
                else:
                    state[key] = dict(name=path.name, original=backups[key].stem, patched=sha(path), option=targets[key])
        pending = storage / "installed.tmp"
        pending.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf8")
        swapped = []
        try:
            for key, dest in staged.items():
                path = paths[key]
                idle(path)
                if sha(path) != actual[key]:
                    raise ValueError("작업 중 원본이 변경되었습니다.")
                if key in same:
                    continue
                previous = work / (key + ".previous")
                os.replace(path, previous)
                swapped.append((path, previous))
                os.replace(dest, path)
            os.replace(pending, record)
        except BaseException:
            for path, previous in reversed(swapped):
                try:
                    os.replace(previous, path)
                except OSError:
                    shutil.copyfile(previous, storage / (path.name + ".recovery"))
            raise
    if not restoring and len(same) == len(staged):
        log("변경된 파일이 없어 기존 패치를 유지합니다.")
        return False
    if build_fonts and db:
        log("번역과 글꼴을 함께 적용했습니다.")
    elif build_fonts:
        log("게임 메뉴와 카드에 글꼴을 적용했습니다. 번역 DB는 유지했습니다.")
    elif fonts_only:
        log("게임 글꼴만 복구했습니다. 번역 DB는 변경하지 않았습니다.")
    else:
        log("원본 복원 완료" if restore else "선택한 작업을 완료했습니다.")
    return True
