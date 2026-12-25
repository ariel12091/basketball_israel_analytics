from __future__ import annotations

import importlib.util
import re
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
MIGRATION = ROOT / "sql" / "074_player_rating.sql"
BEFORE = ROOT / "sql" / "074_player_rating_before.sql"
READERS = (
    "get_player_traditional_pergame",
    "get_player_traditional_standard_clutch",
    "get_player_traditional_custom_clutch",
)
RATING_COLS = ("pf", "fd", "blka", "used_poss", "val_raw", "lev_raw", "lev_abs_w", "val_abs")


def load_contract():
    path = ROOT / "scripts" / "euroleague_function_contract.py"
    spec = importlib.util.spec_from_file_location("euroleague_function_contract", path)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


class PlayerRatingMigrationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.sql = MIGRATION.read_text(encoding="utf-8")
        cls.upper = cls.sql.upper()

    def function_body(self, name: str) -> str:
        start = self.upper.index(f"FUNCTION EUROLEAGUE.{name.upper()}(")
        end = self.upper.index("$FUNCTION$;", start)
        return self.upper[start:end]

    def test_readers_return_the_three_columns_last_and_stay_app_readers(self) -> None:
        contract = load_contract()
        for reader in READERS:
            self.assertIn(reader, contract.DIRECT_APP_READERS)
            body = self.function_body(reader)
            start = body.index("RETURNS TABLE(")
            returns = body[start:body.index(")\n", start)]
            self.assertTrue(returns.rstrip().endswith("PIR NUMERIC, VALUE NUMERIC, LEV_VALUE NUMERIC"), reader)
            self.assertIn("BASKETBALL_TEST.PLAYER_RATING_FINISH(", body)
            self.assertIn("EUROLEAGUE.PLAYER_RATING_CONSTANTS(", body)
            self.assertIn("SECURITY DEFINER", body)
            self.assertRegex(self.upper, rf"GRANT EXECUTE ON FUNCTION EUROLEAGUE\.{reader.upper()}\([^)]*\) TO APP_READONLY;")

    def test_helpers_are_not_app_executable(self) -> None:
        for helper in ("player_rating_credits", "player_rating_constants", "refresh_player_rating_actions_for_games"):
            self.assertNotRegex(self.upper, rf"GRANT EXECUTE ON FUNCTION EUROLEAGUE\.{helper.upper()}\([^)]*\) TO APP_READONLY")
            self.assertRegex(self.upper, rf"REVOKE ALL ON FUNCTION EUROLEAGUE\.{helper.upper()}\([^)]*\) FROM PUBLIC;")

    def test_constants_follow_the_clutch_window(self) -> None:
        readers = {r: self.function_body(r) for r in READERS}
        self.assertIn("PLAYER_RATING_CONSTANTS((SELECT COMPETITION FROM NORMALIZED), P_GAME_YEAR)", readers[READERS[0]])
        self.assertIn("PLAYER_RATING_CONSTANTS(P_COMPETITION, P_GAME_YEAR, 5, 'ALL', 300, FALSE)", readers[READERS[1]])
        self.assertIn("P_MAX_MARGIN, P_MARGIN_STATUS, P_MAX_TIME_REMAINING, P_OT_MARGIN_FILTER)", readers[READERS[2]])

    def test_tables_gain_the_eight_columns(self) -> None:
        self.assertNotIn("ALTER TABLE EUROLEAGUE.PLAYER_STATS_ACTIONS_BY_GAME", self.upper)
        side = re.search(r"CREATE TABLE IF NOT EXISTS EUROLEAGUE\.PLAYER_RATING_ACTIONS \((.*?)\n\);", self.upper, re.S)
        self.assertIsNotNone(side)
        self.assertIn("PRIMARY KEY (GAME_ID, SOURCE_EVENT_ORDER, TEAM_ID)", side.group(1))
        self.assertIn("LEFT JOIN EUROLEAGUE.PLAYER_RATING_ACTIONS R USING (GAME_ID, SOURCE_EVENT_ORDER, TEAM_ID)", self.upper)
        for table in ("default_clutch_player_totals_by_game", "player_traditional_by_game"):
            alter = re.search(rf"ALTER TABLE EUROLEAGUE\.{table.upper()}(.*?);", self.upper, re.S)
            self.assertIsNotNone(alter, table)
            self.assertEqual(
                re.findall(r"ADD COLUMN IF NOT EXISTS (\w+)", alter.group(1)),
                [c.upper() for c in RATING_COLS],
            )

    def test_refreshes_write_the_columns_in_table_order(self) -> None:
        self.assertIn("PERFORM EUROLEAGUE.REFRESH_PLAYER_RATING_ACTIONS_FOR_GAMES(TARGET_IDS);",
                      self.function_body("refresh_player_stats_actions_for_games"))
        for fn in ("refresh_player_rating_actions_for_games", "refresh_default_clutch_player_for_games",
                   "refresh_player_traditional_by_game_for_games"):
            body = self.function_body(fn)
            insert = body[body.index("INSERT INTO"):]
            columns = insert[insert.index("(") + 1:insert.index(")")]
            self.assertTrue(re.sub(r"\s+", "", columns).endswith(",".join(c.upper() for c in RATING_COLS)), fn)

    def test_season_view_keeps_its_grant_and_indexes(self) -> None:
        self.assertIn("DROP MATERIALIZED VIEW IF EXISTS EUROLEAGUE.PLAYER_TRADITIONAL_STATS_MV;", self.upper)
        self.assertIn("CREATE UNIQUE INDEX EUROLEAGUE_PLAYER_TRADITIONAL_STATS_MV_PK", self.upper)
        self.assertIn("CREATE INDEX EUROLEAGUE_PLAYER_TRADITIONAL_STATS_MV_TEAM_IDX", self.upper)
        self.assertIn("GRANT SELECT ON EUROLEAGUE.PLAYER_TRADITIONAL_STATS_MV TO APP_READONLY;", self.upper)

    def test_rollback_file_holds_the_live_bodies(self) -> None:
        before = BEFORE.read_text(encoding="utf-8").upper()
        for name in READERS + ("refresh_player_stats_actions_for_games", "refresh_default_clutch_player_for_games",
                               "refresh_player_traditional_by_game_for_games"):
            self.assertIn(f"FUNCTION EUROLEAGUE.{name.upper()}(", before)
        self.assertNotIn("LEV_VALUE", before)
        self.assertNotIn("PLAYER_RATING_FINISH", before)
        self.assertIn("DROP TABLE IF EXISTS EUROLEAGUE.PLAYER_RATING_ACTIONS;", before)


if __name__ == "__main__":
    unittest.main()
