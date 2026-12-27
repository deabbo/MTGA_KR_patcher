"""Exercise the packaged application on disposable databases only."""
import os
import sqlite3
import tempfile
from contextlib import closing
from pathlib import Path


def verify(patcher):
    window = patcher.PatcherWindow(interactive=False)
    for label in patcher.arena_fonts.FONTS:
        face = patcher.arena_fonts.validate_font(patcher.arena_fonts.preset(label).read_bytes())
        if not all(face.supportsCharacter(ord(c)) for c in "굑떄힣"):
            raise RuntimeError(f"Missing Hangul in {label}")
    window.show()
    patcher.QApplication.processEvents()
    window.close()
    with tempfile.TemporaryDirectory(prefix="MTGA test ") as folder:
        root = Path(folder)
        cards = root / "Raw_CardDatabase_test.mtga"
        client = root / "Raw_ClientLocalization_test.mtga"
        with closing(sqlite3.connect(cards)) as db:
            db.executescript("""
                CREATE TABLE Cards(TitleId, AbilityIds, HiddenAbilityIds);
                CREATE TABLE Abilities(Id, TextId, BaseId, ReferencedAbilityIds, AbilityWord);
                CREATE TABLE Localizations_koKR(LocId INT, Formatted INT, Loc TEXT);
                CREATE TABLE Localizations_enUS(LocId INT, Formatted INT, Loc TEXT);
                INSERT INTO Cards VALUES (1, '10:20', '11:21');
                INSERT INTO Abilities VALUES (10,100,0,NULL,0),(11,101,0,NULL,0);
                INSERT INTO Localizations_enUS VALUES (1,1,'Drake'),(100,1,'Tap CARDNAME.'),
                  (20,1,'Tap Drake.'),(101,1,'CARDNAME attacks.'),(21,1,'This creature attacks.'),
                  (102,1,'Unknown ability.');
                INSERT INTO Localizations_koKR VALUES (100,1,'#NoTranslationNeeded'),
                  (20,1,'드레이크를 탭한다.'),(101,1,'CARDNAME attacks.'),(21,1,'이 생물이 공격한다.'),
                  (102,1,'#NoTranslationNeeded'),(811472,1,'쥐');
            """)
        with closing(sqlite3.connect(client)) as db:
            db.executescript("""
                CREATE TABLE Loc(Key TEXT, koKR TEXT);
                INSERT INTO Loc VALUES ('AbilityHanger/Keyword/Conjure_Title', 'test');
            """)
        originals = {f: f.read_bytes() for f in (cards, client)}
        previous = os.getcwd()
        previous_path = patcher.application_path
        appdata = os.environ.get("APPDATA")
        try:
            os.environ["APPDATA"] = str(root / "Roaming")
            os.chdir(root)
            if not patcher.find_and_set_mtga_path(print) or not root.samefile(patcher.application_path):
                raise RuntimeError("Test folder discovery failed. No changes made.")
            for _ in range(2):
                messages = []
                patcher.run_localization_patch(messages.append)
                with closing(sqlite3.connect(cards)) as db:
                    rows = dict(db.execute("SELECT LocId,Loc FROM Localizations_koKR"))
                    if (rows[100] != "드레이크를 탭한다." or rows[101] != "이 생물이 공격한다."
                            or rows[102] != "Unknown ability." or "생쥐" not in rows[811472]
                            or db.execute("PRAGMA integrity_check").fetchone()[0] != "ok"):
                        raise RuntimeError(f"Card verification failed: {messages}")
                with closing(sqlite3.connect(client)) as db:
                    if db.execute("SELECT koKR FROM Loc").fetchone()[0] != "부른다":
                        raise RuntimeError(f"Client verification failed: {messages}")
            if not any("한국어 0건, 영어 대체 0건" in m for m in messages):
                raise RuntimeError("Repeated recovery changed data")
        finally:
            os.chdir(previous)
            patcher.application_path = previous_path
            if appdata is None:
                os.environ.pop("APPDATA", None)
            else:
                os.environ["APPDATA"] = appdata
            for path, data in originals.items():
                path.write_bytes(data)
                if path.read_bytes() != data:
                    raise RuntimeError("Failed to restore disposable database")
