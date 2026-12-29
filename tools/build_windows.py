"""Build the Windows one-file launcher, including restarts from the old update.bat."""
import argparse
import hashlib
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile

import PyInstaller
import requests


ROOT = Path(__file__).resolve().parents[1]
VERSION = "6.22.3"
ARCHIVE = f"pyinstaller-{VERSION}.tar.gz"
SHA256 = "05eb2f5615503e72939a7224d68b4aff572c6b0438ee4a17d0a4b481f399362d"
URL = f"https://files.pythonhosted.org/packages/source/p/pyinstaller/{ARCHIVE}"

# 1.8.x restarts the replacement at the same path with its old main process's
# environment. This app never runs Python workers via sys.executable. A launch
# from level 1 is a new instance. The actual onefile child inherits level 0
# and still goes through all of PyInstaller's normal security checks.
RESTART = """\
    wchar_t level[2];
    if (GetEnvironmentVariableW(L"_PYI_PARENT_PROCESS_LEVEL", level, 2) == 1 && level[0] == L'1') {
        if (_wputenv_s(L"PYINSTALLER_RESET_ENVIRONMENT", L"1") != 0) {
            return 1;
        }
    }
"""


def prepare_source(work):
    if PyInstaller.__version__ != VERSION:
        raise RuntimeError("Review the Windows entry point before changing PyInstaller versions")
    archive = ROOT / "build" / ARCHIVE
    if not archive.exists():
        response = requests.get(URL, timeout=(10, 60))
        response.raise_for_status()
        archive.write_bytes(response.content)
    if hashlib.sha256(archive.read_bytes()).hexdigest() != SHA256:
        raise ValueError(f"Unexpected source digest: {archive}")
    with tarfile.open(archive) as package:
        package.extractall(work, filter="data")
    root = work / f"pyinstaller-{VERSION}"
    entry = root / "bootloader/src/main.c"
    source = entry.read_text(encoding="utf-8")
    anchor = "    global_pyi_ctx->argc = __argc;"
    if source.count(anchor) != 1:
        raise ValueError("Unexpected PyInstaller Windows entry point")
    entry.write_text("#include <stdlib.h>\n" + source.replace(anchor, RESTART + anchor), encoding="utf-8")
    return root


def build_bootloader(root, zig):
    boot = root / "bootloader"
    target = root / "PyInstaller/bootloader" / PyInstaller.PLATFORM / "runw.exe"
    if zig is None:
        # Use the upstream Windows build with MSVC on GitHub Actions.
        subprocess.run([sys.executable, "waf", "configure", "build_releasew", "install_releasew"],
                       cwd=boot, check=True)
    else:
        # Local x64 development on PCs without Visual Studio C++ Build Tools.
        target.parent.mkdir(parents=True, exist_ok=True)
        sources = [str(p.relative_to(boot)) for d in ("src", "zlib") for p in sorted((boot / d).glob("*.c"))]
        subprocess.run([str(zig.resolve()), "cc", "-O2", "-s", "-Wl,--subsystem,windows", "-municode",
                        "-DWIN32", "-DWINDOWED", "-DNTDDI_VERSION=0x06010000", "-U_WIN32_WINNT",
                        "-D_WIN32_WINNT=0x0601", "-DHAVE_WCSDUP", "-Isrc", "-Izlib", *sources,
                        "-luser32", "-lcomctl32", "-lkernel32", "-ladvapi32", "-lgdi32", "-o", str(target)],
                       cwd=boot, check=True)
    if not target.is_file():
        raise RuntimeError("Windows bootloader was not built")


def verify_package(exe):
    """Check the shipped executable itself, before any Python hook can intervene."""
    env = {k: v for k, v in os.environ.items() if not k.startswith(("_PYI_", "PYINSTALLER_"))}
    env["QT_QPA_PLATFORM"] = "offscreen"
    print("Checking normal startup", flush=True)
    subprocess.run([exe, "--self-test"], check=True, timeout=90, env=env)
    # update.bat has replaced the file at this exact path and the old unpack
    # directory is gone. There is no reset flag in the legacy environment.
    with tempfile.TemporaryDirectory() as tmp:
        env.update(_PYI_ARCHIVE_FILE=str(exe), _PYI_PARENT_PROCESS_LEVEL="1",
                   _PYI_APPLICATION_HOME_DIR=str(Path(tmp) / "_MEI84562"))
        print("Checking restart from a legacy update", flush=True)
        subprocess.run([exe, "--self-test"], check=True, timeout=90, env=env)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--zig", type=Path, help="Optional path to Zig 0.14.1 instead of MSVC")
    parser.add_argument("--distpath", type=Path, default=ROOT / "dist")
    args = parser.parse_args()
    if sys.platform != "win32":
        parser.error("Run this build on Windows")
    (ROOT / "build").mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=ROOT / "build") as tmp:
        work = Path(tmp)
        source = prepare_source(work)
        build_bootloader(source, args.zig)
        # Use the isolated source tree. Leave the installed wheel and other projects untouched.
        subprocess.run([sys.executable, "-m", "PyInstaller", "--noconfirm", "--onefile", "--windowed",
                        "--specpath", str(work), "--workpath", str(work / "work"),
                        "--distpath", str(args.distpath.resolve()), "--add-data", f"{ROOT / 'app/fonts'}:fonts",
                        f"--icon={ROOT / 'app/logo.ico'}", "app/mtga_KR_patcher.py"],
                       check=True, cwd=ROOT, env=dict(os.environ, PYTHONPATH=str(source)))
    verify_package(args.distpath.resolve() / "mtga_KR_patcher.exe")


if __name__ == "__main__":
    main()
