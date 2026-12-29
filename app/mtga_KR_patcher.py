import platform
import sqlite3
import glob
import os
import sys
import unicodedata
import requests
import re
import traceback
import json
import subprocess
import hashlib
import tempfile
import webbrowser
from pathlib import Path
from urllib.parse import urljoin, urlsplit

from PySide6.QtWidgets import (
    QApplication, QWidget, QVBoxLayout, QHBoxLayout, QFrame, QLabel, QComboBox, QFileDialog,
    QCheckBox, QPushButton, QPlainTextEdit, QMessageBox
)
from PySide6.QtCore import Signal, QThread, QTimer, Qt, QSettings, QLockFile, QStandardPaths
from PySide6.QtGui import QFont, QFontDatabase, QPainter, QPen, QColor

if __package__:
    from . import arena_launcher as launcher, arena_fonts
else:
    import arena_launcher as launcher
    import arena_fonts

# --- Auto-Update Logic ---
__version__ = "2.0.0"
VERSION_CHECK_URL = "https://api.github.com/repos/deabbo/MTGA_KR_patcher/releases/latest"
RELEASE_ROOT = "https://github.com/deabbo/MTGA_KR_patcher/releases"
DOWNLOAD_HOSTS = {"github.com", "release-assets.githubusercontent.com", "objects.githubusercontent.com"}


def release_asset(release, name):
    tag = release["tag_name"]
    if not re.fullmatch(r"v[0-9]+(?:\.[0-9]+){2}", tag) or release.get("draft") or release.get("prerelease"):
        raise ValueError("Invalid release")
    asset, = [item for item in release["assets"] if item["name"] == name]
    if not 0 < asset["size"] <= 512 * 1024 * 1024 or not re.fullmatch(r"sha256:[0-9a-f]{64}", asset.get("digest") or ""):
        raise ValueError("Missing asset digest or invalid size")
    return f"{RELEASE_ROOT}/download/{tag}/{name}", asset["size"], asset["digest"][7:]


def verified_download(release, name, target):
    url, size, expected = release_asset(release, name)
    for _ in range(5):
        parsed = urlsplit(url)
        if parsed.scheme != "https" or parsed.netloc not in DOWNLOAD_HOSTS:
            raise ValueError("Unexpected download host")
        with requests.get(url, timeout=(8, 45), stream=True, allow_redirects=False) as response:
            if response.is_redirect:
                url = urljoin(url, response.headers["Location"])
                continue
            if response.status_code != 200:
                raise ValueError("Release download failed")
            digest = hashlib.sha256()
            with target.open("xb") as out:
                for chunk in response.iter_content(65536):
                    if out.tell() + len(chunk) > size:
                        raise ValueError("Release too large")
                    digest.update(chunk)
                    out.write(chunk)
            if target.stat().st_size != size or digest.hexdigest() != expected:
                raise ValueError("Release digest mismatch")
            return expected
    raise ValueError("Redirect limit exceeded")


def check_for_updates():
    with requests.get(VERSION_CHECK_URL, timeout=(5, 10), allow_redirects=False) as response:
        if response.status_code != 200:
            raise RuntimeError(f"GitHub에서 버전 정보를 가져올 수 없습니다. (HTTP {response.status_code})")
        release = response.json()
    if (not isinstance(release, dict) or release.get("draft") or release.get("prerelease")
            or not isinstance(release.get("tag_name"), str)
            or not re.fullmatch(r"v[0-9]{1,9}(?:\.[0-9]{1,9}){2}", release["tag_name"])):
        raise ValueError("Invalid release")
    return release


def install_update(release):
    exe = Path(sys.executable).absolute()
    if platform.system() == "Windows":
        stage = Path(tempfile.mkdtemp(prefix=".mtga-update-", dir=exe.parent))
        target = stage / "patcher.exe"
        digest = verified_download(release, "mtga_KR_patcher.exe", target)
        # Pass paths as data. ReplaceFile keeps a fallback and never pre-deletes the running app.
        script = """
$ErrorActionPreference = 'Stop'
Wait-Process -Id $env:MTGA_PID -Timeout 30 -ErrorAction SilentlyContinue
if ((Get-FileHash -LiteralPath $env:MTGA_NEW).Hash -ne $env:MTGA_HASH) { exit 1 }
[IO.File]::Replace($env:MTGA_NEW, $env:MTGA_EXE, $env:MTGA_BACKUP)
Start-Process -FilePath $env:MTGA_EXE
"""
        shell = Path(os.environ["SystemRoot"]) / "System32/WindowsPowerShell/v1.0/powershell.exe"
        subprocess.Popen([str(shell), "-NoProfile", "-NonInteractive", "-Command", script],
                         env=dict(os.environ, MTGA_EXE=str(exe), MTGA_NEW=str(target),
                                  MTGA_BACKUP=str(stage / "previous.exe"), MTGA_HASH=digest,
                                  MTGA_PID=str(os.getpid()), PYINSTALLER_RESET_ENVIRONMENT="1"),
                         creationflags=subprocess.CREATE_NO_WINDOW)
    else:
        current = exe.parents[2]
        if current.suffix != ".app":
            raise ValueError("Expected a macOS app bundle")
        stage = Path(tempfile.mkdtemp(prefix=".mtga-update-", dir=current.parent))
        archive = stage / "update.zip"
        verified_download(release, "mtga_KR_patcher_mac.zip", archive)
        subprocess.run(["/usr/bin/ditto", "-x", "-k", str(archive), str(stage)], check=True)
        replacement = stage / "mtga_KR_patcher.app"
        if replacement.is_symlink() or not os.access(replacement / "Contents/MacOS/mtga_KR_patcher", os.X_OK):
            raise ValueError("Incomplete macOS update")
        subprocess.run(["/usr/bin/codesign", "--verify", "--deep", str(replacement)], check=True)
        archive.unlink()
        swap = """sleep 2
/bin/mv "$1" "$3" || exit 1
if ! /bin/mv "$2" "$1"; then
/bin/mv "$3" "$1"
exit 1
fi
/usr/bin/open "$1"
"""
        subprocess.Popen(["/bin/sh", "-c", swap, "update", str(current), str(replacement),
                          str(stage / "previous.app")], start_new_session=True)


class UpdateWorker(QThread):
    """Network and verification run here. Only the UI thread opens dialogs."""

    def __init__(self, parent, release=None):
        super().__init__(parent)
        self.release = release
        self.installing = release is not None
        self.failure = None

    def run(self):
        try:
            if self.installing:
                install_update(self.release)
            else:
                self.release = check_for_updates()
        except requests.exceptions.Timeout:
            self.failure = "GitHub 응답 시간이 초과됐습니다. 잠시 후 다시 시도하세요."
        except requests.exceptions.JSONDecodeError:
            self.failure = "GitHub 버전 정보를 읽을 수 없습니다."
        except requests.exceptions.RequestException:
            self.failure = "GitHub에 연결할 수 없습니다. 인터넷 연결을 확인하세요."
        except RuntimeError as exc:
            self.failure = str(exc) if not self.installing else "업데이트를 준비할 수 없습니다."
        except Exception:
            self.failure = ("업데이트 파일을 검증하거나 준비할 수 없습니다." if self.installing
                            else "GitHub의 최신 공개 버전 정보를 확인할 수 없습니다.")

# --- End Auto-Update Logic ---


application_path = None # 패치 시작 시 동적으로 경로 설정

def find_and_set_mtga_path(log_callback):
    global application_path
    log_callback("MTG 아레나 설치 경로를 찾는 중...")
    
    # 1. 윈도우(Windows)일 때만 Player.log 자동 탐색 실행[cite: 1]
    if platform.system() == "Windows":
        try:
            log_file_path = os.path.normpath(
                os.path.join(os.getenv('APPDATA', ''), '..', 'LocalLow', 'Wizards Of The Coast', 'MTGA', 'Player.log')
            )
            if os.path.exists(log_file_path):
                with open(log_file_path, 'r', encoding='utf-8', errors='ignore') as f:
                    content = f.read()
                match = re.search(r"Mono path\[0\] = '(.+?)/MTGA_Data/Managed'", content)
                if match:
                    mtga_base_path = os.path.normpath(match.group(1))
                    raw_path = os.path.join(mtga_base_path, "MTGA_Data", "Downloads", "Raw")
                    if os.path.isdir(raw_path):
                        log_callback(f"성공: 자동으로 경로를 찾았습니다: {raw_path}")
                        application_path = raw_path
                        return True
        except Exception as e:
            log_callback(f"오류: Player.log 분석 중 예외 발생: {e}")

    # 2. 맥(Darwin)이거나 윈도우 자동 탐색 실패 시: 앱/스크립트 위치 기준으로 DB 탐색
    log_callback("정보: 프로그램 위치를 기준으로 카드 데이터베이스 파일(.mtga)을 찾습니다.")
    
    if getattr(sys, 'frozen', False):
        exe_path = os.path.abspath(sys.executable)
        
        # [맥 전용 핵심 수정] .app 패키지 구조 처리
        # exe_path 예시: /Users/.../Raw/mtga_KR_patcher.app/Contents/MacOS/mtga_KR_patcher
        if platform.system() == "Darwin" and ".app/Contents/MacOS" in exe_path:
            # .app 패키지 자체의 경로를 추출한 뒤, 그 .app이 들어있는 상위 폴더(Raw)를 base_path로 지정
            app_bundle_path = exe_path.rsplit('.app/Contents/MacOS', 1)[0] + '.app'
            base_path = os.path.dirname(app_bundle_path)
        else:
            base_path = os.path.dirname(exe_path)
    else:
        base_path = os.path.dirname(os.path.abspath(__file__))

    # 탐색할 후보 경로들 (base_path, 현재 작업 디렉터리 os.getcwd() 포함)
    paths_to_check = [
        base_path,
        os.getcwd(),
        os.path.dirname(base_path),
        os.path.dirname(os.path.dirname(base_path))
    ]

    # 중복 경로를 제거하면서 Raw_CardDatabase_*.mtga 파일 검색
    for path in dict.fromkeys(paths_to_check):
        abs_path = os.path.abspath(path)
        if glob.glob(os.path.join(abs_path, 'Raw_CardDatabase_*.mtga')):
            log_callback(f"성공: 프로그램 근처 폴더에서 게임 데이터를 찾았습니다: {abs_path}")
            application_path = abs_path
            return True

    log_callback("실패: MTG 아레나 데이터 경로를 찾을 수 없습니다.")
    log_callback("팁: 맥에서는 이 패쳐 앱(.app)을 'MTGA/MTGA_Data/Downloads/Raw' 폴더 안에 직접 넣고 실행해보세요.")
    return False

def get_target_card_data(log_callback):
    db_file_pattern = os.path.join(application_path, 'Raw_CardDatabase_*.mtga')
    db_files = glob.glob(db_file_pattern)
    if not db_files:
        return []
    db_path = db_files[0]
    card_data_list = []
    try:
        conn = sqlite3.connect(db_path)
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        query_cards = """SELECT ArtId, GrpId, ExpansionCode, InterchangeableTitleId, titleId FROM Cards 
                       WHERE (InterchangeableTitleId IS NOT NULL AND InterchangeableTitleId != 0)
                          OR (ExpansionCode glob 'OM[0-9]*') OR ExpansionCode = 'OMB'"""
        cursor.execute(query_cards)
        initial_results = cursor.fetchall()
        query_loc = "SELECT Loc FROM Localizations_enUS WHERE LocId = ? ORDER BY Formatted ASC LIMIT 1"
        
        for row in initial_results:
            interchange_id = row['InterchangeableTitleId']
            title_id = row['titleId']
            
            # Get name associated with titleId
            title_name_result = None
            if title_id:
                cursor.execute(query_loc, (title_id,))
                title_name_result = cursor.fetchone()

            # Get name associated with InterchangeableTitleId
            interchange_name_result = None
            if interchange_id and interchange_id != 0:
                cursor.execute(query_loc, (interchange_id,))
                interchange_name_result = cursor.fetchone()

            # We need at least one name to proceed.
            # The 'CardName' field will hold the name that the OLD logic would have found, for compatibility.
            # But we will also store both names in new fields.
            primary_loc_id = interchange_id if interchange_id and interchange_id != 0 else title_id
            primary_name = None
            if primary_loc_id == interchange_id:
                primary_name = interchange_name_result['Loc'] if interchange_name_result else (title_name_result['Loc'] if title_name_result else None)
            else: # primary_loc_id was title_id
                primary_name = title_name_result['Loc'] if title_name_result else (interchange_name_result['Loc'] if interchange_name_result else None)

            if primary_name:
                card_data_list.append({
                    'ArtId': row['ArtId'], 
                    'GrpId': row['GrpId'], 
                    'ExpansionCode': row['ExpansionCode'], 
                    'CardName': primary_name, # For compatibility with existing code that uses this.
                    'titleId': row['titleId'], 
                    'InterchangeableTitleId': row['InterchangeableTitleId'],
                    'titleName': title_name_result['Loc'] if title_name_result else None,
                    'interchangeName': interchange_name_result['Loc'] if interchange_name_result else None
                })

    except sqlite3.Error as e:
        log_callback(f"데이터베이스 오류 발생: {e}")
        raise
    finally:
        if conn: conn.close()
    return card_data_list

def normalize_name(name):
    return re.sub(r'[^a-z0-9]', '', name.lower()) if name else ""


def has_final_consonant(char):
    if '가' <= char <= '힣': return (ord(char) - ord('가')) % 28 > 0
    return True

def run_english_name_patch(log_callback):
    log_callback("=== 카드 이름 영문화 패치 시작 ===")
    db_file_pattern = os.path.join(application_path, 'Raw_CardDatabase_*.mtga')
    db_files = glob.glob(db_file_pattern)
    if not db_files:
        log_callback("  - 카드 데이터베이스 파일을 찾지 못해 건너뜁니다.")
        return
    db_path = db_files[0]
    conn = None
    try:
        conn = sqlite3.connect(db_path)
        cursor = conn.cursor()

        # 1. Get all LocIds that are purely card titles from the Cards table's titleId column, excluding tokens.
        # Also exclude IDs that are used for abilities with Category = 3 as requested.
        log_callback("  - 카드 테이블에서 순수 카드 제목 ID를 수집하는 중 (토큰 제외)...")
        query = """
            SELECT DISTINCT titleId FROM Cards 
            WHERE titleId IS NOT NULL AND isToken = 0
            AND titleId NOT IN (SELECT TextId FROM Abilities WHERE Category = 3 AND TextId IS NOT NULL)
        """
        cursor.execute(query)
        card_title_ids = {str(row[0]) for row in cursor.fetchall()}
        
        if not card_title_ids:
            log_callback("  - 카드 테이블에서 타이틀 ID를 찾을 수 없습니다.")
            return
        log_callback(f"  - {len(card_title_ids)}개의 고유한 카드 타이틀 ID를 찾았습니다.")

        # 2. Get English localizations for only the collected card title IDs.
        log_callback("  - 영어 로컬라이제이션 데이터를 읽는 중...")
        placeholders = ', '.join('?' * len(card_title_ids))
        cursor.execute(f"SELECT LocId, Loc FROM Localizations_enUS WHERE LocId IN ({placeholders})", list(card_title_ids))
        
        updates = []
        for loc_id, loc_text in cursor.fetchall():
            updates.append((loc_text, str(loc_id)))
        
        if not updates:
            log_callback("  - 업데이트할 카드 이름을 찾지 못했습니다.")
            return

        # 3. Execute the update on the Korean localization table, with special handling for "A-" cards.
        log_callback(f"  - {len(updates)}개의 카드 이름을 영어로 덮어씁니다...")
        
        a_minus_sprite_tag = '<sprite="SpriteSheet_MiscIcons" name="arena_a">'
        total_updated_rows = 0
        a_minus_cards_count = 0

        for loc_text, loc_id in updates:
            # First, update all formatted versions for this LocId with the English name.
            cursor.execute("UPDATE Localizations_koKR SET Loc = ? WHERE LocId = ?", (loc_text, loc_id))
            total_updated_rows += cursor.rowcount

            # If the name starts with "A-", replace the prefix with a sprite for Formatted = 1.
            if loc_text.startswith("A-"):
                a_minus_cards_count += 1
                
                # Replace only the "A-" prefix with the sprite tag.
                new_loc_text = a_minus_sprite_tag + loc_text[2:]
                
                # This is a specific override for a single formatted version.
                cursor.execute(
                    "UPDATE Localizations_koKR SET Loc = ? WHERE LocId = ? AND Formatted = 1",
                    (new_loc_text, loc_id)
                )

        conn.commit()
        
        log_callback(f"  - 총 {total_updated_rows}개 항목이 업데이트되었습니다.")
        if a_minus_cards_count > 0:
            log_callback(f"  - 그 중 {a_minus_cards_count}개의 'A-' 카드를 특별 아이콘으로 처리했습니다.")
        log_callback("=== 카드 이름 영문화 패치 완료 ===")

    except sqlite3.Error as e:
        log_callback(f"  - 카드 이름 영어로 변경 중 데이터베이스 오류 발생: {e}")
        raise
    finally:
        if conn: conn.close()

   
def fetch_json_from_url(url, log_callback):
    try:
        with requests.get(url, timeout=(8, 30), allow_redirects=False, stream=True) as response:
            if response.status_code != 200:
                raise ValueError("Unexpected response")
            raw = bytearray()
            for chunk in response.iter_content(65536):
                if len(raw) + len(chunk) > 4 * 1024 * 1024:
                    raise ValueError("Corrections too large")
                raw.extend(chunk)
            rows = json.loads(raw)
            fields = ("Key", "KoKR") if url.endswith("client.json") else ("LocId", "Formatted_0")
            if not isinstance(rows, list) or not rows or not all(
                isinstance(row, dict) and all(row.get(key) is not None for key in fields) for row in rows
            ):
                raise ValueError("Invalid corrections")
            return rows
    except (requests.exceptions.RequestException, ValueError):
        log_callback("교정 데이터를 받거나 검증하지 못했습니다.")
        return None


def formatting_for_2(text): return unicodedata.normalize('NFD', text)

def patch_card_text(log_callback, data_URL, edits=None):
    """사용자 정의 JSON 파일을 읽어 DB에 패치를 적용합니다."""
    log_callback(f"=== 카드 텍스트 변경시작 ===")

    card_file_pattern = os.path.join(application_path, 'Raw_CardDatabase_*.mtga')
    card_files = glob.glob(card_file_pattern)
    if not card_files:
        log_callback(f"카드 텍스트 변경실패")
    else:
        log_callback("카드 번역 데이터 불러오는중...")
        card_values_to_update = edits if edits is not None else fetch_json_from_url(data_URL, log_callback)
        if not card_values_to_update:
            raise ValueError("카드 교정 다운로드 실패")

        for card_file in card_files:
            # log_callback(f"카드 데이터베이스 처리 중: {card_file}")
            try:
                card_conn = sqlite3.connect(card_file)
                card_cursor = card_conn.cursor()
                
                card_cursor.execute("SELECT LocId, Loc, Formatted FROM Localizations_koKR WHERE Loc LIKE '%&lt;%' OR Loc LIKE '%&gt;%'" )
                rows_to_update = card_cursor.fetchall()
                for loc_id, loc_text, formatted in rows_to_update:
                    new_loc_text = loc_text.replace('&lt;', '<').replace('&gt;', '>')
                    if formatted == 2: new_loc_text = formatting_for_2(new_loc_text)
                    else: new_loc_text = unicodedata.normalize('NFC', new_loc_text)
                    if new_loc_text != loc_text:
                        card_cursor.execute("UPDATE Localizations_koKR SET Loc = ? WHERE LocId = ? AND Formatted = ?", (new_loc_text, loc_id, formatted))

                if card_values_to_update:
                    for card in card_values_to_update:
                        search_value = card['LocId']
                        value_for_0 = card['Formatted_0']
                        value_for_1 = card['Formatted_1']
                        value_for_2 = formatting_for_2(card['Formatted_0'])
                        
                        card_cursor.execute("SELECT Formatted FROM Localizations_koKR WHERE LocId = ?", (search_value,))
                        rows = card_cursor.fetchall()

                        if not rows:
                            continue
                        
                        for row in rows:
                            formatted_value = row[0]
                            new_value = None
                            if formatted_value == 0: new_value = value_for_0
                            elif formatted_value == 1: new_value = value_for_1 if value_for_1 else value_for_0
                            elif formatted_value == 2: new_value = value_for_2
                            
                            if new_value:
                                card_cursor.execute("UPDATE Localizations_koKR SET Loc = ? WHERE LocId = ? AND Formatted = ?", (new_value, search_value, formatted_value))

                card_conn.commit()
                log_callback("  - 카드 데이터베이스 수정 완료.")

            except sqlite3.Error as e:
                log_callback(f"    - 에러 발생: {e}")
                raise
            finally:
                if card_conn: card_conn.close()
        


def run_localization_patch(log_callback, snapshot=None):
    """메인 한글패치 로직"""
    log_callback("=== 한글 오역 패치 시작 ===")
    
    # 1. UI 오역 수정
    client_file_pattern = os.path.join(application_path, 'Raw_ClientLocalization_*.mtga')
    client_files = glob.glob(client_file_pattern)
    
    if not client_files:
        log_callback(f"클라이언트 파일을 찾지 못했습니다. UI 관련 패치를 건너뜁니다.")
    else:
        log_callback("UI 번역 데이터 불러오는중...")
        client_json_url = "https://raw.githubusercontent.com/deabbo/MTGAPI_Ko/main/corrections/client.json"
        client_values_to_update = snapshot["client"] if snapshot else fetch_json_from_url(client_json_url, log_callback)
        
        if client_values_to_update:
            for client_file in client_files:
                # log_callback(f"  - 파일 처리 중: {client_file}")
                try:
                    client_conn = sqlite3.connect(client_file)
                    client_cursor = client_conn.cursor()
                    for client in client_values_to_update:
                        client_cursor.execute("UPDATE Loc SET koKR = ? WHERE key = ?", (client['KoKR'], client['Key']))
                    client_conn.commit()
                except sqlite3.Error as e:
                    log_callback(f"    - 에러 발생: {e}")
                    raise
                finally:
                    if 'client_conn' in locals() and client_conn: client_conn.close()
            log_callback("UI 번역 업데이트 완료.")
        else:
            raise ValueError("UI 교정 다운로드 실패")

    # 2. 카드 오역 수정
    if not glob.glob(os.path.join(application_path, "Raw_CardDatabase_*.mtga")):
        return
    patch_card_text(log_callback, "https://raw.githubusercontent.com/deabbo/MTGAPI_Ko/main/corrections/cards.json",
                    snapshot["cards"] if snapshot else None)

    patch_sneak_keyword(log_callback)
    patch_vanishing_keyword(log_callback)
    patch_no_translation_needed(log_callback)
    log_callback("=== 한글 오역 패치 완료 ===")

def patch_vanishing_keyword(log_callback):
    log_callback("  - '소실' -> '사라짐' 키워드 패치 시작...")
    db_files = glob.glob(os.path.join(application_path, 'Raw_CardDatabase_*.mtga'))
    if not db_files:
        log_callback("    - 카드 데이터베이스를 찾을 수 없어 건너뜁니다.")
        return

    db_path = db_files[0]
    conn = None
    try:
        conn = sqlite3.connect(db_path)
        cursor = conn.cursor()

        # 1. AbilityWord = 394 인 항목의 Id와 TextId 조회
        try:
            cursor.execute("SELECT Id, TextId FROM Abilities WHERE AbilityWord = 53")
            ability_rows = cursor.fetchall()
        except sqlite3.OperationalError:
            log_callback("    - 'Abilities' 테이블에 'AbilityWord' 컬럼이 없거나 쿼리 오류.")
            return
        

        if not ability_rows:
            log_callback("    - '소실' 관련 능력 텍스트 ID를 찾지 못했습니다.")
            return

        target_loc_ids = set()
        redirect_check_ability_ids = set()

        # 2. TextId 수집 및 #NoTranslationNeeded 확인
        text_ids_to_check = {str(row[1]) for row in ability_rows if row[1]}
        
        loc_lookup = {}
        if text_ids_to_check:
            placeholders = ', '.join('?' * len(text_ids_to_check))
            cursor.execute(f"SELECT LocId, Loc FROM Localizations_koKR WHERE LocId IN ({placeholders})", list(text_ids_to_check))
            
            rows = cursor.fetchall()
            for row in rows:
                loc_id = str(row[0])
                loc_text = row[1]
                if loc_id not in loc_lookup or loc_text == "#NoTranslationNeeded":
                    loc_lookup[loc_id] = loc_text

        # 3. 분류
        for ab_id, text_id in ability_rows:
            if not text_id: continue
            
            val = loc_lookup.get(str(text_id))
            if val == "#NoTranslationNeeded":
                redirect_check_ability_ids.add(ab_id)
            elif val:
                target_loc_ids.add(str(text_id))


        # 4. 리다이렉트 처리 (Cards 테이블 스캔)
        if redirect_check_ability_ids:
            cursor.execute("SELECT AbilityIds FROM Cards WHERE AbilityIds IS NOT NULL AND AbilityIds LIKE '%:%'")
            
            card_rows = cursor.fetchall()
            found_redirects = 0
            
            for (ab_ids_str,) in card_rows:
                if not ab_ids_str: continue
                for segment in ab_ids_str.split(','):
                    segment = segment.strip()
                    if ':' in segment:
                        parts = segment.split(':', 1)
                        if len(parts) == 2:
                            try:
                                a_id = int(parts[0].strip())
                                b_id = parts[1].strip()
                                
                                if a_id in redirect_check_ability_ids:
                                    target_loc_ids.add(str(b_id))
                                    found_redirects += 1
                            except ValueError:
                                pass

        if not target_loc_ids:
            log_callback("    - 수정할 텍스트 ID를 찾지 못했습니다.")
            return

        # 5. 최종 수정 실행
        placeholders = ', '.join('?' * len(target_loc_ids))
        query = f"SELECT LocId, Loc, Formatted FROM Localizations_koKR WHERE LocId IN ({placeholders})"
        cursor.execute(query, list(target_loc_ids))

        updates = []
        
        target_nfc = "소실"
        replace_nfc = "사라짐"
        target_nfd = unicodedata.normalize('NFD', target_nfc)
        replace_nfd = unicodedata.normalize('NFD', replace_nfc)

        for loc_id, loc_text, formatted in cursor.fetchall():
            new_text = loc_text
            
            if formatted == 2:
                if target_nfd in loc_text:
                    new_text = loc_text.replace(target_nfd, replace_nfd)
            else:
                if target_nfc in loc_text:
                    new_text = loc_text.replace(target_nfc, replace_nfc)

            if new_text != loc_text:
                updates.append((new_text, loc_id, formatted))

        if updates:
            cursor.executemany("UPDATE Localizations_koKR SET Loc = ? WHERE LocId = ? AND Formatted = ?", updates)
            conn.commit()
            log_callback(f"  - 총 {len(updates)}개 항목에서 '소실'을 '사라짐'으로 변경했습니다.")
        else:
            log_callback("  - 변경할 '소실' 텍스트가 없거나 이미 패치되었습니다.")

    except sqlite3.Error as e:
        log_callback(f"    - '소실' 패치 중 데이터베이스 오류 발생: {e}")
        raise
    finally:
        if conn: conn.close()

# Cards entries are abilityId:displayTextId. Shared abilities can have different
# translations. Only use unanimous Korean with equivalent English templates.
RECOVERY_SQL = """
WITH RECURSIVE
lists(title, rest) AS (
    SELECT TitleId, AbilityIds || ',' FROM Cards WHERE AbilityIds <> ''
    UNION ALL
    SELECT TitleId, HiddenAbilityIds || ',' FROM Cards WHERE HiddenAbilityIds <> ''
),
pairs(title, pair, rest) AS (
    SELECT title, '', rest FROM lists
    UNION ALL
    SELECT title, substr(rest, 1, instr(rest, ',') - 1), substr(rest, instr(rest, ',') + 1)
    FROM pairs WHERE rest <> ''
),
edges AS (
    SELECT DISTINCT title, CAST(substr(pair, 1, instr(pair, ':') - 1) AS INTEGER) AS aid,
           CAST(substr(pair, instr(pair, ':') + 1) AS INTEGER) AS target
    FROM pairs WHERE instr(pair, ':') > 1
      AND pair NOT GLOB '*[^0-9:]*' AND pair NOT LIKE '%:%:%' AND pair NOT LIKE '%:'
),
candidates AS (
    SELECT a.TextId AS id, lower(replace(e.Loc, char(10), '')) AS template,
           lower(replace(t.Loc, char(10), '')) AS rendered,
           lower(n.Loc) AS card_name, k.Loc AS translation,
           (length(e.Loc) - length(replace(e.Loc, 'CARDNAME', ''))) / 8 AS slots
    FROM edges x
    JOIN Abilities a ON a.Id = x.aid
    JOIN Localizations_koKR dest ON dest.LocId = a.TextId AND dest.Formatted = 1
    JOIN Localizations_enUS e ON e.LocId = a.TextId AND e.Formatted = 1
    LEFT JOIN Localizations_enUS t ON t.LocId = x.target AND t.Formatted = 1
    LEFT JOIN Localizations_koKR k ON k.LocId = x.target AND k.Formatted = 1
    LEFT JOIN Localizations_enUS n ON n.LocId = x.title AND n.Formatted = 1
    WHERE (dest.Loc = '#NoTranslationNeeded' OR dest.Loc = e.Loc)
      AND x.target <> a.TextId AND e.Loc <> '' AND e.Loc NOT LIKE '#%'
),
bindings AS (
    SELECT *, substr(rendered, instr(template, 'cardname'),
           8 + (length(rendered) - length(template)) / nullif(slots, 0)) AS token
    FROM candidates
),
exact_sentences AS (
    SELECT e.Loc AS sentence, min(k.Loc) AS korean
    FROM Localizations_enUS e JOIN Localizations_koKR k USING (LocId, Formatted)
    WHERE e.Formatted = 1 AND k.Loc GLOB '*[가-힣]*' AND k.Loc NOT LIKE '#%'
      AND e.Loc NOT LIKE '%CARDNAME%' AND e.Loc LIKE '%.'
    GROUP BY e.Loc HAVING count(DISTINCT k.Loc) = 1
),
matched AS (
SELECT id, min(translation) AS korean
FROM bindings
GROUP BY id
HAVING count(DISTINCT translation) = 1 AND min(CASE
    WHEN translation GLOB '*[가-힣]*' AND translation NOT LIKE '#%'
     AND (template = rendered OR (slots > 0 AND length(token) > 0
          AND replace(template, 'cardname', token) = rendered
          AND (token = card_name OR substr(card_name, 1, length(token) + 1) = token || ','
               OR (length(token) >= 3 AND substr(card_name, 1, length(token) + 1) = token || ' ')
               OR token IN ('this creature','this artifact','this land','this enchantment',
                            'this equipment','this vehicle','this token','this saga','this case',
                            'this siege','this class','this aura','this room','this spacecraft'))))
    THEN 1 ELSE 0 END) = 1
)
SELECT id, korean FROM matched
UNION ALL
SELECT DISTINCT a.TextId, x.korean
FROM Abilities a
JOIN Localizations_enUS e ON e.LocId = a.TextId AND e.Formatted = 1
JOIN Localizations_koKR k ON k.LocId = a.TextId AND k.Formatted = 1
JOIN exact_sentences x ON x.sentence = e.Loc
WHERE (k.Loc = '#NoTranslationNeeded' OR k.Loc = e.Loc)
  AND a.TextId NOT IN (SELECT id FROM matched)
"""
RECOVERY_UPDATE = """
UPDATE Localizations_koKR SET Loc = ?
WHERE LocId = ? AND Formatted = 1
  AND (Loc = '#NoTranslationNeeded' OR Loc = (
      SELECT e.Loc FROM Localizations_enUS e
      WHERE e.LocId = Localizations_koKR.LocId AND e.Formatted = 1
  ))
"""
ENGLISH_FALLBACK = """
UPDATE Localizations_koKR
SET Loc = (
    SELECT e.Loc FROM Localizations_enUS e
    WHERE e.LocId = Localizations_koKR.LocId AND e.Formatted = Localizations_koKR.Formatted
)
WHERE Loc = '#NoTranslationNeeded'
  AND EXISTS (
    SELECT 1 FROM Localizations_enUS e
    WHERE e.LocId = Localizations_koKR.LocId AND e.Formatted = Localizations_koKR.Formatted
      AND trim(e.Loc) <> '' AND e.Loc NOT LIKE '#%'
  )
"""


def recover_translations(conn):
    columns = {row[1] for row in conn.execute("PRAGMA table_info(Cards)")}
    query = RECOVERY_SQL
    if "HiddenAbilityIds" not in columns:
        query = query.replace("HiddenAbilityIds", "NULL")
    candidates = conn.execute(query).fetchall() if "AbilityIds" in columns else []
    before = conn.total_changes
    conn.executemany(RECOVERY_UPDATE, [(text, loc) for loc, text in candidates])
    korean = conn.total_changes - before
    english = conn.execute(ENGLISH_FALLBACK).rowcount
    return korean, english


def patch_no_translation_needed(log_callback):
    from contextlib import closing

    for path in glob.glob(os.path.join(application_path, "Raw_CardDatabase_*.mtga")):
        try:
            with closing(sqlite3.connect(path)) as db, db:
                db.execute("BEGIN IMMEDIATE")
                korean, english = recover_translations(db)
            log_callback(f"  - 누락 문구 복구 완료 (한국어 {korean}건, 영어 대체 {english}건)")
        except sqlite3.Error as error:
            log_callback(f"  - 누락 문구 복구 실패: {error}")
            raise


def patch_sneak_keyword(log_callback):
    log_callback("  - '기습' -> '잠행' 키워드 패치 시작...")
    db_files = glob.glob(os.path.join(application_path, 'Raw_CardDatabase_*.mtga'))
    if not db_files:
        log_callback("    - 카드 데이터베이스를 찾을 수 없어 건너뜁니다.")
        return

    db_path = db_files[0]
    conn = None
    try:
        conn = sqlite3.connect(db_path)
        cursor = conn.cursor()

        # 1. 394 관련 Ability 조회 (Id와 TextId)
        cursor.execute("SELECT Id, TextId FROM Abilities WHERE Id = 394 OR BaseId = 394 OR ReferencedAbilityIds LIKE '%394%'")
        ability_rows = cursor.fetchall()
        
        
        if not ability_rows:
            log_callback("    - '기습' 관련 능력을 찾지 못했습니다.")
            return

        target_loc_ids = set()
        redirect_check_ability_ids = set() # #NoTranslationNeeded 인 AbilityId들

        # 2. TextId 수집
        text_ids_to_check = {str(row[1]) for row in ability_rows if row[1]}
        
        loc_lookup = {}
        if text_ids_to_check:
            placeholders = ', '.join('?' * len(text_ids_to_check))
            # Formatted 조건 없이 모든 관련 텍스트 조회 (디버깅 및 누락 방지)
            cursor.execute(f"SELECT LocId, Loc FROM Localizations_koKR WHERE LocId IN ({placeholders})", list(text_ids_to_check))
            
            rows = cursor.fetchall()

            for row in rows:
                loc_id = str(row[0])
                loc_text = row[1]
                # 이미 저장된 값이 없거나, 현재 값이 #NoTranslationNeeded라면 덮어씀 (우선순위 부여)
                if loc_id not in loc_lookup or loc_text == "#NoTranslationNeeded":
                    loc_lookup[loc_id] = loc_text

        # 3. 분류: 일반 수정 vs 리다이렉트 필요
        for ab_id, text_id in ability_rows:
            if not text_id: continue
            
            val = loc_lookup.get(str(text_id))
            if val == "#NoTranslationNeeded":
                # 3-1. #NoTranslationNeeded 인 경우 -> 리다이렉트 목록(AbilityId)에 추가
                redirect_check_ability_ids.add(ab_id)
            elif val:
                # 3-2. 일반 텍스트인 경우 -> 수정 대상(TextId)에 바로 추가
                target_loc_ids.add(str(text_id))
            else:
                # DB에 없는 경우 로그 남김
                # log_callback(f"    [DEBUG] TextId {text_id} not found in koKR DB.")
                pass


        # 4. 리다이렉트 처리 (Cards 테이블 스캔)
        if redirect_check_ability_ids:
            cursor.execute("SELECT AbilityIds FROM Cards WHERE AbilityIds IS NOT NULL AND AbilityIds LIKE '%:%'")
            
            card_rows = cursor.fetchall()
            found_redirects = 0
            
            for (ab_ids_str,) in card_rows:
                if not ab_ids_str: continue
                # AbilityIds 포맷 예: "123, 394:99999, 456"
                for segment in ab_ids_str.split(','):
                    segment = segment.strip()
                    if ':' in segment:
                        parts = segment.split(':', 1)
                        if len(parts) == 2:
                            try:
                                a_id = int(parts[0].strip()) # AbilityId
                                b_id = parts[1].strip()      # New Target LocId
                                
                                # A 자리에 있는 값이 리다이렉트 대상 AbilityId라면 B 값을 타겟으로 추가
                                if a_id in redirect_check_ability_ids:
                                    target_loc_ids.add(str(b_id))
                                    found_redirects += 1
                            except ValueError:
                                pass

        if not target_loc_ids:
            log_callback("    - 수정할 텍스트 ID를 찾지 못했습니다.")
            return

        # 5. 최종 수정 실행 (Formatted 0, 1, 2 모두 처리)
        placeholders = ', '.join('?' * len(target_loc_ids))
        query = f"SELECT LocId, Loc, Formatted FROM Localizations_koKR WHERE LocId IN ({placeholders})"
        cursor.execute(query, list(target_loc_ids))

        updates = []
        
        # 검색어 (NFC)
        target_nfc = "기습"
        replace_nfc = "잠행"
        # 검색어 (NFD) - Formatted=2 용
        target_nfd = unicodedata.normalize('NFD', target_nfc)
        replace_nfd = unicodedata.normalize('NFD', replace_nfc)

        for loc_id, loc_text, formatted in cursor.fetchall():
            new_text = loc_text
            
            if formatted == 2:
                # Formatted=2 (NFD) 처리
                if target_nfd in loc_text:
                    new_text = loc_text.replace(target_nfd, replace_nfd)
            else:
                # Formatted=0, 1 (NFC) 처리
                if target_nfc in loc_text:
                    new_text = loc_text.replace(target_nfc, replace_nfc)

            if new_text != loc_text:
                updates.append((new_text, loc_id, formatted))

        if updates:
            cursor.executemany("UPDATE Localizations_koKR SET Loc = ? WHERE LocId = ? AND Formatted = ?", updates)
            conn.commit()
            log_callback(f"  - 총 {len(updates)}개 항목에서 '기습(Sneak)'을 '잠행'으로 변경했습니다.")
        else:
            log_callback("  - 변경할 '기습(Sneak)' 텍스트가 없거나 이미 패치되었습니다.")

    except sqlite3.Error as e:
        log_callback(f"    - '기습(Sneak)' 패치 중 데이터베이스 오류 발생: {e}")
        raise
    finally:
        if conn: conn.close()

def correction_snapshot(log):
    log("최신 교정 데이터와 설치 파일을 비교합니다.")
    base = "https://raw.githubusercontent.com/deabbo/MTGAPI_Ko/main/corrections/"
    snapshot = {key: fetch_json_from_url(base + key + ".json", log) for key in ("cards", "client")}
    if not all(snapshot.values()):
        raise ValueError("최신 교정 데이터를 확인할 수 없습니다. 기존 파일을 유지합니다.")
    revisions = {key: hashlib.sha256(json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
                 for key, rows in snapshot.items()}
    return snapshot, revisions


def already_translated(paths, log, snapshot=None):
    """Recognize a prior installation without claiming its files as our backups."""
    from contextlib import closing
    base = "https://raw.githubusercontent.com/deabbo/MTGAPI_Ko/main/corrections/"
    for key in ("client", "cards"):
        path = paths[key]
        edits = snapshot[key] if snapshot else fetch_json_from_url(base + key + ".json", log)
        if not edits:
            raise ValueError("교정본을 확인할 수 없습니다. 네트워크를 확인하세요.")
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            if key == "client":
                for row in edits:
                    value = db.execute("SELECT koKR FROM Loc WHERE key=?", (row["Key"],)).fetchone()
                    if not value or value[0] != row["KoKR"]:
                        return False
            else:
                for row in edits:
                    values = db.execute(
                        "SELECT Formatted, Loc FROM Localizations_koKR WHERE LocId=? AND Formatted IN (0,1)",
                        (row["LocId"],)).fetchall()
                    if not values or any(text != ((row.get("Formatted_1") if fmt else None) or row["Formatted_0"])
                                         for fmt, text in values):
                        return False
                if db.execute("""SELECT 1 FROM Localizations_koKR k JOIN Localizations_enUS e
                    ON k.LocId=e.LocId AND k.Formatted=e.Formatted
                    WHERE k.Loc='#NoTranslationNeeded' AND trim(e.Loc)<>'' AND e.Loc NOT LIKE '#%' LIMIT 1""").fetchone():
                    return False
    return True


def patch_databases(folder, korean, english, log, snapshot=None):
    global application_path
    old = application_path
    application_path = str(folder)
    try:
        if korean:
            run_localization_patch(log, snapshot)
        if english:
            run_english_name_patch(log)
    finally:
        application_path = old


class PatchWorker(QThread):
    message = Signal(str)

    def __init__(self, install, options, parent):
        super().__init__(parent)
        self.install = install
        self.options = options
        self.failure = None
        self.changed = None

    def run(self):
        try:
            options = self.options.copy()
            snapshot = None
            if options.get("translate") and not (options.get("restore") or options.get("restore_fonts")):
                snapshot, options["correction_revisions"] = correction_snapshot(self.message.emit)
            self.changed = launcher.update(
                self.install, options, lambda *args: patch_databases(*args, snapshot=snapshot), self.message.emit,
                preflight=lambda paths, log: already_translated(paths, log, snapshot))
        except Exception as error:
            self.failure = str(error) or type(error).__name__


STYLE = """
QWidget { background:#151e26; color:#f4f2eb; font-size:14px; }
QLabel#title { font-size:26px; font-weight:700; }
QLabel#section { color:#e5be86; font-weight:600; }
QLabel#muted, QLabel#version { color:#a6b5bf; font-size:13px; }
QLabel#preview { background:#202d38; padding:14px; border-radius:5px; font-size:19px; }
QFrame#rule { background:#34434e; max-height:1px; }
QPushButton, QComboBox { border:1px solid #465560; border-radius:5px; padding:8px 14px; background:#202d38; }
QComboBox { padding-right:24px; }
QPushButton:hover, QComboBox:hover { background:#30404b; border-color:#809098; }
QPushButton:pressed { background:#111b21; }
QPushButton#primary { background:#e8bf85; color:#182129; font-weight:700; border:0; padding:13px 24px; }
QPushButton#primary:hover { background:#f6d29e; }
QPushButton#link { background:transparent; color:#bccbd4; padding:5px 0px; border:0; }
QPushButton#link:hover { color:white; text-decoration:underline; }
QPushButton:disabled, QPushButton#primary:disabled, QComboBox:disabled { color:#8796a2; background:#23303a; }
QCheckBox { spacing:10px; padding:5px 0; }
QCheckBox::indicator { width:18px; height:18px; border:0; }
QCheckBox:disabled { color:#8796a2; }
QAbstractItemView { padding:5px; selection-background-color:#425261; }
QPlainTextEdit { background:#101820; border:0; padding:6px; color:#c9d5dc; }
"""


class Option(QCheckBox):
    def paintEvent(self, event):
        super().paintEvent(event)
        painter = QPainter(self)
        painter.setRenderHint(QPainter.RenderHint.Antialiasing)
        color = QColor("#e8bf85" if self.isChecked() else "#8193a1")
        if not self.isEnabled():
            color = QColor("#5e6b75")
        painter.setPen(QPen(color, 1.3))
        painter.setBrush(color if self.isChecked() else QColor("#151e26"))
        painter.translate(1, (self.height() - 16) // 2)
        painter.drawRoundedRect(0, 0, 16, 16, 3, 3)
        if self.isChecked():
            painter.setPen(QPen(QColor("#151e26"), 2))
            painter.drawLine(3, 8, 7, 12)
            painter.drawLine(7, 12, 13, 4)


class PatcherWindow(QWidget):
    def __init__(self, interactive=True):
        super().__init__()
        self.interactive = interactive
        self.initializing = True
        self.settings = QSettings("deabbo", "ArenaLauncher") if interactive else None
        self.worker = None
        self.preview_id = -1
        self.default_font = self.font()
        self.repair_needed = False
        self.game_fonts_available = False
        self.game_font_backup = False
        self.applied_font = None
        self.font_digest = None
        self.setWindowTitle("MTG Arena · 한국어 패처")
        self.setStyleSheet(STYLE)
        self.resize(736, 654)
        self.setMinimumWidth(580)
        outer = QVBoxLayout(self)
        outer.setContentsMargins(32, 26, 32, 24)
        outer.setSpacing(15)

        def row():
            layout = QHBoxLayout()
            layout.setSpacing(10)
            outer.addLayout(layout)
            return layout

        def label(text, kind=""):
            widget = QLabel(text)
            widget.setTextFormat(Qt.TextFormat.PlainText)
            widget.setObjectName(kind)
            return widget

        def button(text, slot, kind=""):
            widget = QPushButton(text)
            widget.setObjectName(kind)
            widget.setCursor(Qt.CursorShape.PointingHandCursor)
            widget.clicked.connect(slot)
            return widget

        def rule():
            line = QFrame()
            line.setObjectName("rule")
            line.setFixedHeight(1)
            outer.addWidget(line)

        def checked(key, default=False):
            return self.settings.value(key, default, type=bool) if self.settings else default

        top = row()
        top.addWidget(label("MTG Arena", "title"))
        top.addWidget(label("한국어 패처", "muted"))
        top.addStretch()
        top.addWidget(label(f"v{__version__}", "version"))
        self.updates = button("업데이트 확인", self.check_updates, "link")
        top.addWidget(self.updates)
        rule()
        paths = row()
        paths.addWidget(label("설치 위치", "section"))
        self.locations = QComboBox()
        self.locations.setMinimumContentsLength(18)
        self.locations.setSizeAdjustPolicy(QComboBox.SizeAdjustPolicy.AdjustToMinimumContentsLengthWithIcon)
        paths.addWidget(self.locations, 1)
        self.browse = button("폴더 선택", self.select_folder)
        paths.addWidget(self.browse)
        previous = self.settings.value("raw", "") if interactive else ""
        for install in launcher.discover(previous) if interactive else []:
            self.add_install(install)
        self.locations.setPlaceholderText("Arena 설치 폴더를 선택하세요")
        outer.addWidget(label("패치 옵션", "section"))
        options = row()
        self.translate = Option("한글 오역 교정")
        self.translate.setChecked(checked("translate", True))
        self.english = Option("카드 이름은 영어로")
        self.english.setChecked(checked("english"))
        options.addWidget(self.translate)
        options.addSpacing(24)
        options.addWidget(self.english)
        options.addStretch()
        fonts = row()
        fonts.addWidget(label("글꼴 선택", "section"))
        self.fonts = QComboBox()
        self.fonts.addItem("시스템 기본 글꼴", None)
        for name in arena_fonts.FONTS:
            self.fonts.addItem(name, name)
        self.custom = self.settings.value("custom", "") if interactive else ""
        if self.custom:
            self.fonts.addItem(Path(self.custom).name, "custom")
        selected = self.settings.value("launcherFont", "keep") if interactive else "keep"
        self.fonts.setCurrentIndex(max(0, self.fonts.findData(selected)))
        fonts.addWidget(self.fonts, 1)
        self.choose_font = button("글꼴 추가", self.select_font)
        fonts.addWidget(self.choose_font)
        style = row()
        style.addWidget(label("크기"))
        self.font_size = QComboBox()
        for size in arena_fonts.SIZES:
            self.font_size.addItem(f"{size}%", size)
        style.addWidget(self.font_size)
        style.addWidget(label("굵기"))
        self.font_weight = QComboBox()
        for name, weight in arena_fonts.WEIGHTS.items():
            self.font_weight.addItem(name, weight)
        style.addWidget(self.font_weight)
        for box, key, default in ((self.font_size, "fontSize", 100), (self.font_weight, "fontWeight", 0)):
            value = self.settings.value(key, default, type=int) if interactive else default
            box.setCurrentIndex(box.findData(value if box.findData(value) >= 0 else default))
        style.addStretch()
        self.font_revert = button("글꼴 복원", lambda: self.change_game_font(True))
        self.font_apply = button("글꼴 적용", lambda: self.change_game_font(False))
        style.addWidget(self.font_revert)
        style.addWidget(self.font_apply)
        self.preview = label("", "preview")
        self.preview.setWordWrap(True)
        outer.addWidget(self.preview)
        self.font_note = label("", "muted")
        self.font_note.setWordWrap(True)
        outer.addWidget(self.font_note)
        rule()
        outer.addWidget(label("실행 설정", "section"))
        self.after = Option("패치가 끝나면 Arena 실행")
        self.after.setChecked(checked("after"))
        self.auto = Option("패처를 열면 적용 상태를 확인하고 필요한 패치 후 Arena 실행")
        # New installs and pre-launcher versions have no saved preference.
        self.auto.setChecked(checked("auto", False))
        outer.addWidget(self.after)
        outer.addWidget(self.auto)
        outer.addStretch()
        rule()
        status = row()
        self.status = label("게임을 종료한 상태에서 패치를 적용하세요." if self.current()
                            else "Arena 설치 폴더 또는 Raw 폴더를 선택하세요.", "muted")
        self.status.setWordWrap(True)
        status.addWidget(self.status, 1)
        self.details = button("작업 기록", self.toggle_log, "link")
        status.addWidget(self.details)
        self.log = QPlainTextEdit()
        self.log.setReadOnly(True)
        self.log.setMaximumBlockCount(300)
        self.log.setFixedHeight(134)
        self.log.hide()
        outer.addWidget(self.log)
        actions = row()
        self.revert = button("전체 복원", self.restore, "link")
        actions.addWidget(self.revert)
        self.repair = button("게임 글꼴 복구", self.restore_fonts)
        actions.addWidget(self.repair)
        actions.addStretch()
        self.play = button("게임 실행", self.launch)
        self.apply_button = button("패치 적용", self.manual_patch, "primary")
        actions.addWidget(self.play)
        actions.addWidget(self.apply_button)
        self.inputs = [self.locations, self.browse, self.translate, self.english, self.fonts, self.choose_font,
                       self.font_size, self.font_weight, self.after, self.auto, self.updates]
        self.locations.currentIndexChanged.connect(self.save)
        self.locations.currentIndexChanged.connect(self.check_fonts)
        self.fonts.currentIndexChanged.connect(self.font_changed)
        self.font_size.currentIndexChanged.connect(self.style_changed)
        self.font_weight.currentIndexChanged.connect(self.style_changed)
        for check in (self.translate, self.english, self.after, self.auto):
            check.toggled.connect(self.save)
        self.font_changed()
        self.initializing = False
        self.check_fonts()
        if interactive and self.auto.isChecked() and self.current() and self.current().executable:
            if previous and Path(previous) != self.current().raw:
                self.auto.setChecked(False)
                self.status.setText("설치 위치가 바뀌었습니다. 위치를 확인하고 자동 실행을 다시 켜세요.")
            else:
                QTimer.singleShot(0, self.autostart)

    def add_install(self, install):
        full_path = install.executable or install.raw
        short = str(full_path.parent if full_path.suffix == ".exe" else full_path)
        if len(short) > 48:
            short = short[:12] + "…" + short[-33:]
        self.locations.addItem(f"{install.label}    {short}", install)
        self.locations.setItemData(self.locations.count()-1, str(full_path), Qt.ItemDataRole.ToolTipRole)

    def current(self):
        return self.locations.currentData()

    def select_folder(self):
        path = QFileDialog.getExistingDirectory(self, "Arena 설치 폴더 또는 Raw 폴더")
        if not path:
            return
        install = launcher.identify(path)
        if not install:
            self.status.setText("게임 데이터를 찾지 못했습니다. Arena에서 다운로드를 완료하세요.")
            return
        self.add_install(install)
        self.locations.setCurrentIndex(self.locations.count() - 1)
        if not self.repair_needed:
            self.status.setText("설치 위치를 선택했습니다.")

    def select_font(self):
        path, _ = QFileDialog.getOpenFileName(self, "한글 글꼴 선택", "", "글꼴 (*.ttf *.otf)")
        if not path:
            return
        try:
            if Path(path).stat().st_size > 32 * 1024 * 1024:
                raise ValueError("32MB 이내의 글꼴을 선택하세요.")
            arena_fonts.validate_font(Path(path).read_bytes())
        except (OSError, ValueError) as error:
            self.status.setText(str(error))
            return
        self.custom = path
        current = self.fonts.findData("custom")
        if current < 0:
            self.fonts.addItem(Path(path).name, "custom")
            current = self.fonts.count() - 1
        self.fonts.setItemText(current, Path(path).name)
        self.fonts.setCurrentIndex(current)
        self.font_changed()

    def font_path(self):
        name = self.fonts.currentData()
        if name == "custom":
            return self.custom
        return str(arena_fonts.preset(name)) if name else name

    def font_changed(self):
        if self.preview_id >= 0:
            QFontDatabase.removeApplicationFont(self.preview_id)
            self.preview_id = -1
        path = self.font_path()
        font = QFont(self.default_font)
        self.font_digest = None
        if path:
            try:
                if Path(path).stat().st_size > 32 * 1024 * 1024:
                    raise ValueError("글꼴 크기를 확인하세요.")
                content = Path(path).read_bytes()
                arena_fonts.validate_font(content)
                self.preview_id = QFontDatabase.addApplicationFont(path)
                families = QFontDatabase.applicationFontFamilies(self.preview_id)
                if not families:
                    raise ValueError("글꼴을 불러올 수 없습니다.")
                font.setFamily(families[0])
                self.font_digest = hashlib.sha256(content).hexdigest()
            except (ValueError, OSError):
                self.preview_id = -1
        self.setFont(font)
        self.preview.setFont(font)
        self.preview.setText("Lightning Bolt   ·   번개는 원하는 목표에게 피해 3점을 입힌다." if path else
                             "한글 글꼴을 선택하면 여기에 미리 표시됩니다.")
        self.style_changed()

    def selected_font_option(self):
        if self.font_digest:
            return launcher.font_option(self.font_digest, self.font_size.currentData(), self.font_weight.currentData())
        return None

    def show_font_status(self):
        if self.font_path() and not self.font_digest:
            note = "글꼴을 열 수 없습니다. 파일을 다시 선택하세요."
        elif sys.platform != "win32":
            note = "이 환경에서는 런처에서 글꼴을 미리 볼 수 있습니다."
        elif not self.game_fonts_available or self.repair_needed:
            note = "메뉴와 카드 글꼴을 적용하려면 Arena 설치 위치와 게임 파일을 확인하세요."
        elif self.applied_font and self.applied_font == self.selected_font_option():
            note = ""
        elif self.applied_font == "incomplete":
            note = "게임 글꼴 파일이 일부 변경됐습니다. 게임을 종료하고 글꼴을 다시 적용하세요."
        elif self.applied_font and not self.font_digest:
            note = "게임에 적용된 글꼴이 있습니다. 원래대로 되돌리려면 글꼴 복원을 누르세요."
        elif not self.font_digest:
            note = "글꼴을 고르면 메뉴와 카드에 적용하기 전에 미리 볼 수 있습니다."
        else:
            note = "선택한 글꼴 설정은 미적용 상태입니다. 게임에 반영하려면 글꼴 적용을 누르세요."
        self.font_note.setText(note)
        self.font_note.setVisible(bool(note))

    def style_changed(self):
        size = round(19 * self.font_size.currentData() / 100)
        weight = 400 + self.font_weight.currentData() * 150
        self.preview.setStyleSheet(f"QLabel#preview {{ font-size:{size}px; font-weight:{weight}; }}")
        self.show_font_status()
        self.save()

    def save(self):
        if self.sender() == self.locations and self.current():
            self.status.setText("설치 위치를 선택했습니다.")
        if self.settings and not self.initializing:
            for key in ("translate", "english", "after", "auto"):
                self.settings.setValue(key, getattr(self, key).isChecked())
            if self.current():
                self.settings.setValue("raw", str(self.current().raw))
            self.settings.setValue("custom", self.custom)
            name = self.fonts.currentData()
            self.settings.setValue("launcherFont", "keep" if name is None else name)
            self.settings.setValue("fontSize", self.font_size.currentData())
            self.settings.setValue("fontWeight", self.font_weight.currentData())
            self.settings.setValue("font", "keep")
        self.refresh()

    def refresh(self):
        idle = self.worker is None
        for control in self.inputs:
            control.setEnabled(idle)
        available = idle and self.current() is not None
        playable = available and bool(self.current().executable)
        self.revert.setEnabled(available)
        self.repair.setVisible(self.repair_needed)
        self.repair.setEnabled(available and self.repair_needed)
        self.font_apply.setVisible(sys.platform == "win32")
        self.font_apply.setEnabled(available and self.game_fonts_available and not self.repair_needed
                                   and self.preview_id >= 0)
        self.font_revert.setVisible(self.game_font_backup and not self.repair_needed)
        self.font_revert.setEnabled(available and self.game_font_backup)
        self.play.setEnabled(playable and not self.repair_needed)
        self.auto.setEnabled(playable)
        self.after.setEnabled(playable)
        self.apply_button.setEnabled(available and not self.repair_needed and
                                     (self.translate.isChecked() or self.english.isChecked()))

    def check_fonts(self):
        self.game_fonts_available = self.game_font_backup = False
        self.applied_font = None
        try:
            self.repair_needed = bool(self.current() and launcher.needs_font_repair(self.current()))
            if self.repair_needed:
                self.status.setText("이전 글꼴 패치로 로딩이 멈출 수 있습니다. 게임 글꼴을 복구하세요.")
            if sys.platform == "win32" and self.current() and self.current().executable:
                install = self.current()
                record = launcher.store_path(install) / "installed.json"
                state = json.loads(record.read_text(encoding="utf8")) if record.is_file() else {}
                self.game_font_backup = all(key in state for key in launcher.UI_FILES)
                try:
                    paths = launcher.ui_files(install) | launcher.collect(install, None, True)
                except ValueError as error:
                    self.font_apply.setToolTip(str(error))
                else:
                    self.applied_font = launcher.installed_font(paths, state)
                    self.game_fonts_available = True
                    self.font_apply.setToolTip("메뉴와 카드의 제목·본문을 함께 변경합니다.")
        except (OSError, ValueError, KeyError, TypeError, AttributeError) as error:
            self.repair_needed = True
            self.status.setText(f"백업 기록을 확인하세요. {error}")
        self.show_font_status()
        self.refresh()

    def manual_patch(self):
        self.check_fonts()
        if not self.apply_button.isEnabled():
            return
        selected = self.selected_font_option()
        if self.game_fonts_available and selected and selected == self.applied_font:
            self.start(game_font=self.font_path(), include_font=True)
            return
        if self.game_fonts_available and selected:
            dialog = QMessageBox(self)
            dialog.setWindowTitle("패치 적용")
            dialog.setText("번역과 함께 선택한 글꼴도 적용할까요?")
            dialog.setInformativeText(f"{self.fonts.currentText()}  ·  {self.font_size.currentText()}  ·  "
                                      f"{self.font_weight.currentText()}\n게임 메뉴와 카드가 함께 바뀝니다.")
            both = dialog.addButton("함께 적용", QMessageBox.ButtonRole.AcceptRole)
            only_db = dialog.addButton("번역만 적용", QMessageBox.ButtonRole.ActionRole)
            dialog.addButton(QMessageBox.StandardButton.Cancel)
            dialog.setDefaultButton(both)
            dialog.exec()
            if dialog.clickedButton() == both:
                self.start(game_font=self.font_path(), include_font=True)
                return
            if dialog.clickedButton() != only_db:
                return
        self.start()

    def change_game_font(self, restore):
        if restore:
            title = "글꼴 복원"
            message = "패처가 변경한 게임 글꼴을 모두 원본으로 복원할까요?"
        else:
            title = "글꼴 적용"
            message = (f"게임 메뉴와 카드에 다음 글꼴을 적용할까요?\n{self.fonts.currentText()}  ·  "
                       f"{self.font_size.currentText()}  ·  {self.font_weight.currentText()}\n\n"
                       "게임 업데이트 후에는 원래 글꼴로 돌아갈 수 있습니다. "
                       "글자가 잘리거나 로딩 문제가 생기면 글꼴 복원을 이용하세요.")
        message += "\n\nArena를 종료한 상태에서 진행하세요. 번역 DB는 유지합니다."
        if QMessageBox.question(self, title, message, QMessageBox.Yes | QMessageBox.No,
                                QMessageBox.No) == QMessageBox.Yes:
            self.start(game_font=None if restore else self.font_path(), restore_fonts=restore)

    def restore_fonts(self):
        answer = QMessageBox.question(self, "게임 글꼴 복구",
            "패처가 변경한 게임 글꼴을 원본으로 복구할까요?\n번역 DB는 유지합니다. Arena가 다음 실행 때 파일을 다시 검사할 수 있습니다.",
            QMessageBox.Yes | QMessageBox.No, QMessageBox.No)
        if answer == QMessageBox.Yes:
            self.start(restore_fonts=True)

    def toggle_log(self):
        self.log.setVisible(not self.log.isVisible())
        self.details.setText("기록 닫기" if self.log.isVisible() else "작업 기록")
        self.resize(self.width(), self.height() + (147 if self.log.isVisible() else -147))

    def check_updates(self):
        self.start_update()

    def start_update(self, release=None):
        if self.worker is not None:
            return
        self.worker = UpdateWorker(self, release)
        self.worker.finished.connect(self.update_finished)
        self.updates.setText("확인 중…" if release is None else "다운로드 중…")
        self.report("GitHub에서 최신 공개 버전을 확인합니다." if release is None else "업데이트 파일을 받고 있습니다.")
        self.refresh()
        self.worker.start()

    def update_finished(self):
        worker, self.worker = self.worker, None
        worker.deleteLater()
        self.updates.setText("업데이트 확인")
        self.refresh()
        if worker.failure:
            self.report(worker.failure)
            QMessageBox.warning(self, "업데이트 설치 실패" if worker.installing else "업데이트 확인 실패", worker.failure)
            return
        if worker.installing:
            QApplication.quit()
            return

        tag = worker.release["tag_name"]
        current = tuple(map(int, __version__.split(".")))
        latest = tuple(map(int, tag[1:].split(".")))
        versions = f"설치된 버전  v{__version__}\nGitHub 최신 공개 버전  {tag}"
        if latest <= current:
            message = ("최신 버전을 사용 중입니다." if latest == current
                       else "설치된 버전이 최신 공개 버전보다 높습니다. 업데이트가 필요 없습니다.")
            self.report(message)
            QMessageBox.information(self, "업데이트 확인", f"{message}\n\n{versions}")
            return
        frozen = getattr(sys, "frozen", False) and platform.system() in ("Windows", "Darwin")
        question = "업데이트를 설치할까요?" if frozen else "GitHub 릴리스 페이지를 열까요?"
        self.report(f"새 버전 {tag}이 있습니다.")
        if QMessageBox.question(self, "새 버전 알림", f"{versions}\n\n{question}",
                                QMessageBox.Yes | QMessageBox.No, QMessageBox.No) == QMessageBox.Yes:
            if frozen:
                self.start_update(worker.release)
            elif not webbrowser.open(f"{RELEASE_ROOT}/tag/{tag}"):
                QMessageBox.warning(self, "업데이트 확인", "브라우저를 열 수 없습니다.")

    def autostart(self):
        if not self.auto.isChecked() or self.repair_needed:
            return
        if self.apply_button.isEnabled():
            self.start(automatic=True)
        else:
            self.launch()

    def restore(self):
        answer = QMessageBox.question(self, "전체 복원", "번역과 게임 글꼴을 모두 원본으로 되돌릴까요?\n선택한 글꼴은 미리보기에만 남고 자동 실행은 해제됩니다.",
                                      QMessageBox.Yes | QMessageBox.No, QMessageBox.No)
        if answer == QMessageBox.Yes:
            self.auto.setChecked(False)
            self.start(restore=True)

    def launch(self):
        try:
            launcher.launch(self.current())
            self.status.setText("Arena 실행을 요청했습니다.")
        except Exception as error:
            self.status.setText(str(error))

    def start(self, automatic=False, restore=False, restore_fonts=False, game_font=None, include_font=False):
        if self.worker or not self.current():
            return
        self.log.clear()
        self.manual_run = not (automatic or restore or restore_fonts or (game_font and not include_font))
        self.status.setText("설치 파일과 백업을 확인하고 있습니다…")
        self.open_after = (not (restore or restore_fonts or (game_font and not include_font)) and
                           (automatic or self.after.isChecked()) and bool(self.current().executable))
        options = (dict(game_font=game_font, size=self.font_size.currentData(),
                        weight=self.font_weight.currentData()) if game_font else
                   dict(translate=self.translate.isChecked(), english=self.english.isChecked(),
                        restore_fonts=restore_fonts, restore=restore))
        if include_font:
            options.update(translate=self.translate.isChecked(), english=self.english.isChecked(),
                           include_font=True)
        self.worker = PatchWorker(self.current(), options, self)
        self.worker.message.connect(self.report)
        self.worker.finished.connect(self.complete)
        self.refresh()
        self.worker.start()

    def report(self, text):
        self.status.setText(text)
        self.log.appendPlainText(text)

    def complete(self):
        failure = self.worker.failure
        unchanged = self.worker.changed is False
        self.worker.deleteLater()
        self.worker = None
        self.refresh()
        if failure:
            self.report("작업 중단 · " + failure)
        else:
            self.check_fonts()
            if self.manual_run and unchanged:
                self.open_after = bool(self.current().executable) and not self.repair_needed
                message = "변경 사항이 없습니다. 선택한 패치가 이미 적용되어 있습니다."
                if self.open_after:
                    message += "\n확인을 누르면 Arena를 실행합니다."
                QMessageBox.information(self, "패치 확인", message)
            if self.open_after and not self.repair_needed:
                self.launch()

    def closeEvent(self, event):
        if self.worker:
            event.ignore()
            self.status.setText("진행 중인 작업이 끝난 뒤 닫을 수 있습니다.")
        else:
            super().closeEvent(event)


if __name__ == "__main__":
    app = QApplication(sys.argv)
    app.setApplicationName("MTGA Korean Launcher")
    app.setOrganizationName("deabbo")
    if sys.argv[1:] == ["--self-test"]:
        from smoke_patch import verify
        try:
            verify(sys.modules[__name__])
        except Exception:
            traceback.print_exc()
            sys.exit(1)
        sys.exit(0)
    lock = QLockFile(str(Path(QStandardPaths.writableLocation(QStandardPaths.StandardLocation.TempLocation)) /
                         "deabbo-mtga-launcher.lock"))
    if not lock.tryLock(0):
        QMessageBox.information(None, "한국어 패처", "이미 실행 중인 패처를 확인하세요.")
        sys.exit(0)
    window = PatcherWindow()
    window.show()
    sys.exit(app.exec())
