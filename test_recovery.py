"""Run with python -m unittest test_recovery in the patcher repository."""
import sqlite3
import unittest
from pathlib import Path

from app import mtga_KR_patcher as patch


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.executescript("""
            CREATE TABLE Cards(TitleId, AbilityIds, HiddenAbilityIds);
            CREATE TABLE Abilities(Id PRIMARY KEY, TextId);
            CREATE TABLE Localizations_enUS(LocId, Formatted, Loc, PRIMARY KEY(LocId, Formatted));
            CREATE TABLE Localizations_koKR(LocId, Formatted, Loc, PRIMARY KEY(LocId, Formatted));
            INSERT INTO Cards VALUES(1,'10:20,11:21','12:22,13:23'), (2,'11:24','');
            INSERT INTO Abilities VALUES(10,100),(11,101),(12,102),(13,103);
            INSERT INTO Localizations_enUS VALUES
                (1,1,'Drake'), (2,1,'Token'),
                (100,1,'Tap CARDNAME.'),(20,1,'Tap Drake.'),
                (101,1,'Sacrifice CARDNAME.'),(21,1,'Sacrifice this creature.'),
                (24,1,'Sacrifice this token.'),
                (102,1,'CARDNAME attacks.'),(22,1,'This creature attacks.'),
                (103,1,'Draw a card.'),(23,1,'When this creature dies, draw a card.'),
                (104,1,'Draw a card.'), (105,1,'#Deprecated'), (106,1,'');
            INSERT INTO Localizations_koKR VALUES
                (100,1,'#NoTranslationNeeded'),(20,1,'드레이크를 탭한다.'),
                (101,1,'#NoTranslationNeeded'),(21,1,'이 생물을 희생한다.'),
                (24,1,'이 토큰을 희생한다.'),
                (102,1,'CARDNAME attacks.'),(22,1,'이 생물이 공격한다.'),
                (103,1,'#NoTranslationNeeded'),(23,1,'이 생물이 죽을 때, 카드를 뽑는다.'),
                (104,1,'카드를 한 장 뽑는다.'),(105,1,'#NoTranslationNeeded'),
                (106,1,'#NoTranslationNeeded'),(100,2,'사용자 교정');
        """)

    def test_match_and_repeat(self):
        self.assertEqual(patch.recover_translations(self.db), (3, 1))
        rows = dict(self.db.execute("SELECT LocId, Loc FROM Localizations_koKR WHERE Formatted=1"))
        self.assertEqual(rows[100], "드레이크를 탭한다.")
        self.assertEqual(rows[101], "Sacrifice CARDNAME.")
        self.assertEqual(rows[102], "이 생물이 공격한다.")
        self.assertEqual(rows[103], "카드를 한 장 뽑는다.")
        self.assertEqual(rows[105], "#NoTranslationNeeded")
        self.assertEqual(rows[106], "#NoTranslationNeeded")
        self.assertEqual(patch.recover_translations(self.db), (0, 0))
        self.assertEqual(self.db.execute("SELECT Loc FROM Localizations_koKR WHERE Formatted=2").fetchone()[0],
                         "사용자 교정")

    def test_no_partial_sentence_or_manual_overwrite(self):
        self.db.execute("UPDATE Localizations_koKR SET Loc='직접 교정' WHERE LocId=100")
        self.db.execute("DELETE FROM Localizations_koKR WHERE LocId=104")
        patch.recover_translations(self.db)
        rows = dict(self.db.execute("SELECT LocId,Loc FROM Localizations_koKR WHERE Formatted=1"))
        self.assertEqual(rows[100], "직접 교정")
        self.assertEqual(rows[103], "Draw a card.")

    def test_android_parity(self):
        kotlin = Path(__file__).parent / "android/app/src/main/java/com/deabbo/mtgakrpatcher/LocalizationPatcher.kt"
        source = kotlin.read_text(encoding="utf8")
        for name in ("RECOVERY_SQL", "RECOVERY_UPDATE", "ENGLISH_FALLBACK"):
            self.assertIn(f'const val {name} = """{getattr(patch, name)}"""', source)
