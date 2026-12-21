#!/usr/bin/env python
"""Check, and with CONFIRM_EL_070_APPLY=1 apply, EuroLeague migration 070
(team floor time stored once).

The checks change nothing and lock nothing the site uses: the migration file is
executed with team_four_factors_by_game swapped for a temporary copy and its
functions created in pg_temp, inside a transaction that always rolls back.
(Running the ALTER on the live table, even to roll it back, would block every
EuroLeague Team Ratings and Game Logs read meanwhile.)

Gates:
1. Stored seconds: one value per row, every team-game equal to its lineup rows.
2. The new refresh, on sampled games: every column equal to the live table's
   and to the backfill; with no lineup rows written yet it raises.
3. Both readers, every competition-season and filter set: identical to the live
   definition with action_span_seconds read as seconds, and every column other
   than minutes identical to the live reader.
4. The Game Logs query reading the stored column: identical rows.
Then each team's pace and minutes before and after, and timings.

Apply runs only when every gate passed: the file on the live table in one short
transaction (gate 1 and the grants checked again before COMMIT), then VACUUM
FULL, because the backfill rewrites every row. Not while a load is running.
"""

from __future__ import annotations

import json
import os
import re
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO / "src"))

from euroleague_possessions.postgres_backend import (  # noqa: E402
    _split_sql_statements,
    connect_from_env_file,
)

DDL = (REPO / "sql" / "070_team_floor_seconds.sql").read_text(encoding="utf-8")
LIVE = (REPO / "sql" / "070_team_floor_seconds_before.sql").read_text(encoding="utf-8")
TABLE = r"euroleague\.team_four_factors_by_game\b"
READERS = ("get_team_minutes_pergame", "get_team_traditional_pergame")
COMMON = ("", ",p_home_away=>'home'", ",p_last_n_games=>5", ",p_outcome=>'win'",
          ",p_opp_rank_side=>'top',p_opp_rank_n=>5", ",p_min_gn=>2,p_max_gn=>9")
FILTERS = {
    "get_team_minutes_pergame": COMMON + (",p_num_starters_off_min=>4", ",p_num_starters_def_max=>2"),
    "get_team_traditional_pergame": COMMON + (",p_side=>'defense'",),
}
GAME_LOGS_OLD = """SELECT f.*, m.seconds / 60.0 AS minutes
 FROM euroleague.team_four_factors_by_game f
 JOIN euroleague.final_schedule_mv s ON s.game_id=f.game_id AND s.team_id=f.team_id
 LEFT JOIN (SELECT game_id, team_id, own_starters, opp_starters, SUM(seconds) AS seconds
 FROM euroleague.lineup_totals_by_game WHERE type_lineup='offense'
 AND competition='{c}' AND game_year={y}
 GROUP BY game_id,team_id,own_starters,opp_starters) m
 ON m.game_id=f.game_id AND m.team_id=f.team_id
 AND m.own_starters=f.own_starters AND m.opp_starters=f.opp_starters
 WHERE s.competition='{c}' AND s.game_year={y}"""


def functions(sql: str) -> dict[str, str]:
    found = re.findall(r"(CREATE OR REPLACE FUNCTION euroleague\.(\w+)\(.*?\$function\$.*?\$function\$;)", sql, re.S)
    return {name: text for text, name in found}


def in_temp(sql: str, table: str = "pg_temp.tffg") -> str:
    sql = re.sub(TABLE, table, sql)
    return re.sub(r"FUNCTION euroleague\.", "FUNCTION pg_temp.", sql)


def apply() -> None:
    connection = connect_from_env_file(REPO.parent / "etl" / ".Renviron", direct_port=5432)
    cur = connection.cursor()

    def one(sql: str) -> tuple:
        cur.execute(sql)
        return cur.fetchone()

    grants = ("SELECT string_agg(proname || coalesce(proacl::text, ''), ' ' ORDER BY proname) FROM pg_proc "
              "WHERE pronamespace='euroleague'::regnamespace AND proname IN "
              "('get_team_minutes_pergame','get_team_traditional_pergame','refresh_team_four_factors_by_game_for_games')")
    try:
        cur.execute("BEGIN")
        cur.execute("SET LOCAL lock_timeout='5s'")
        cur.execute("SET LOCAL statement_timeout='60s'")
        before = one(grants)
        t0 = time.perf_counter()
        for statement in _split_sql_statements(DDL):
            cur.execute(statement)
        wrong = one("""SELECT count(*) FROM
            (SELECT game_id, team_id, sum(floor_seconds) s FROM euroleague.team_four_factors_by_game GROUP BY 1,2) f
            FULL JOIN (SELECT game_id, team_id, sum(seconds) s FROM euroleague.lineup_totals_by_game
                        WHERE type_lineup='offense' GROUP BY 1,2) l USING (game_id, team_id)
            WHERE f.s IS DISTINCT FROM l.s""")[0]
        if wrong or one(grants) != before:
            raise RuntimeError(f"live check failed: {wrong} team-games differ, or grants changed")
        cur.execute("COMMIT")
        print(f"APPLIED in {time.perf_counter() - t0:.1f}s; every team-game matches, grants unchanged")
    except Exception:
        cur.execute("ROLLBACK")
        raise
    connection.autocommit = True
    cur.execute("SET lock_timeout='10s'")
    cur.execute("VACUUM (FULL, ANALYZE) euroleague.team_four_factors_by_game")
    print("table rewritten: " + one("SELECT pg_size_pretty(pg_table_size('euroleague.team_four_factors_by_game'))")[0])
    cur.close()
    connection.close()


def main() -> int:
    connection = connect_from_env_file(REPO.parent / "etl" / ".Renviron", direct_port=5432)
    cur = connection.cursor()
    failed: list[str] = []

    def rows(sql: str) -> list:
        cur.execute(sql)
        return list(cur.fetchall())

    def gate(ok: bool, label: str) -> None:
        print(("  ok     " if ok else "  FAILED ") + label)
        if not ok:
            failed.append(label)

    def differ(a: str, b: str) -> int:
        return rows(f"SELECT (SELECT count(*) FROM (({a}) EXCEPT ALL ({b})) x) + "
                    f"(SELECT count(*) FROM (({b}) EXCEPT ALL ({a})) y)")[0][0]

    def cost(sql: str) -> str:
        times, pages = [], 0
        for _ in range(4):
            plan = rows("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql)[0][0]
            plan = (json.loads(plan) if isinstance(plan, str) else plan)[0]
            times.append(plan["Execution Time"])
            pages = sum(plan["Plan"].get(k, 0) for k in ("Shared Hit Blocks", "Shared Read Blocks",
                                                       "Local Hit Blocks", "Local Read Blocks"))
        return f"{sorted(times[1:])[1]:.0f} ms, {pages} page reads"

    try:
        cur.execute("BEGIN")
        cur.execute("SET LOCAL statement_timeout='90s'")
        cur.execute("CREATE TEMP TABLE tffg (LIKE euroleague.team_four_factors_by_game INCLUDING ALL)")
        cur.execute("INSERT INTO tffg SELECT * FROM euroleague.team_four_factors_by_game")
        t0 = time.perf_counter()
        for statement in _split_sql_statements(in_temp(DDL)):
            cur.execute(statement)
        cur.execute("ANALYZE tffg")
        print(f"migration file ran on the temporary copy in {time.perf_counter() - t0:.1f}s")

        print("1. stored seconds")
        lineups = ("SELECT game_id, team_id, sum(seconds) FROM euroleague.lineup_totals_by_game "
                   "WHERE type_lineup='offense' GROUP BY 1,2")
        n, empty = rows("SELECT count(*), count(*) FILTER (WHERE s <= 0) FROM "
                        "(SELECT sum(floor_seconds) s FROM pg_temp.tffg GROUP BY game_id, team_id) x")[0]
        gate(n > 0 and differ("SELECT game_id, team_id, sum(floor_seconds) FROM pg_temp.tffg GROUP BY 1,2", lineups) == 0,
             f"all {n} team-games equal their lineup rows")
        gate(empty == 0, "no team-game is without floor time")

        print("2. refresh")
        sample = "(SELECT array_agg(game_id) FROM (SELECT DISTINCT game_id FROM euroleague.schedule WHERE home_points IS NOT NULL " \
                 "AND game_id % 45 = 7) g)"
        cur.execute("CREATE TEMP TABLE backfilled AS SELECT * FROM pg_temp.tffg")
        refreshed = rows(f"SELECT pg_temp.refresh_team_four_factors_by_game_for_games({sample}::bigint[])")[0][0]
        gate(refreshed > 0 and differ("SELECT * FROM pg_temp.tffg", "SELECT * FROM pg_temp.backfilled") == 0,
             f"{refreshed} refreshed rows match the live table and the backfill, every column")
        cur.execute("SAVEPOINT wrong_order")
        cur.execute("CREATE TEMP TABLE no_lineups (LIKE euroleague.lineup_totals_by_game)")
        cur.execute(in_temp(functions(DDL)["refresh_team_four_factors_by_game_for_games"])
                    .replace("euroleague.lineup_totals_by_game", "pg_temp.no_lineups"))
        try:
            rows(f"SELECT pg_temp.refresh_team_four_factors_by_game_for_games({sample}::bigint[])")
            raised = False
        except Exception as error:  # noqa: BLE001
            raised = "team floor time missing" in str(error)
        cur.execute("ROLLBACK TO SAVEPOINT wrong_order")
        gate(raised, "the wrong load order raises instead of storing nothing")

        print("3. readers")
        seasons = rows("SELECT DISTINCT competition, season FROM euroleague.schedule WHERE home_points IS NOT NULL ORDER BY 1,2")
        for name in READERS:
            expected = in_temp(functions(LIVE)[name], "euroleague.team_four_factors_by_game")
            cur.execute(expected.replace(f"pg_temp.{name}(", f"pg_temp.{name}_expected(")
                        .replace("action_span_seconds", "seconds"))
            bad = other = compared = 0
            for c, y in seasons:
                for f in FILTERS[name]:
                    args = f"(p_competition=>'{c}',p_game_year=>{y}{f})"
                    new = f"SELECT * FROM pg_temp.{name}{args}"
                    compared += rows(f"SELECT count(*) FROM ({new}) x")[0][0]
                    bad += differ(new, f"SELECT * FROM pg_temp.{name}_expected{args}")
                    drop = "SELECT to_jsonb(r) - 'minutes' FROM {} r"
                    other += differ(drop.format(f"pg_temp.{name}{args}"), drop.format(f"euroleague.{name}{args}"))
            gate(compared > 0 and bad == 0, f"{name}: {compared} rows equal measured floor time, every filter")
            gate(other == 0, f"{name}: nothing but minutes changes")

        print("4. Game Logs")
        for c, y in seasons:
            old = GAME_LOGS_OLD.format(c=c, y=y)
            new = (f"SELECT f.*, f.floor_seconds / 60.0 AS minutes FROM pg_temp.tffg f JOIN euroleague.final_schedule_mv s "
                   f"ON s.game_id=f.game_id AND s.team_id=f.team_id WHERE s.competition='{c}' AND s.game_year={y}")
            pick = "SELECT to_jsonb(r) - 'floor_seconds' FROM ({}) r"
            gate(differ(pick.format(old), pick.format(new)) == 0, f"{c} {y}: identical rows")

        for c, y in [s for s in seasons if s[1] == seasons[-1][1]]:
            print(f"\n{'EuroLeague' if c == 'E' else 'EuroCup'} {y}-{(y + 1) % 100}: team | pace before | after | minutes per game before | after")
            for r in rows(f"""
                WITH p AS (SELECT f.team_id, sum(f.off_poss) poss, count(DISTINCT f.game_id) gp FROM pg_temp.tffg f
                             JOIN euroleague.final_schedule_mv s USING (game_id, team_id)
                            WHERE s.competition='{c}' AND s.game_year={y} GROUP BY 1)
                SELECT t.team_name, round(40*p.poss/o.minutes,1), round(40*p.poss/n.minutes,1),
                       round(o.minutes/p.gp,2), round(n.minutes/p.gp,2)
                  FROM p JOIN euroleague.get_team_minutes_pergame('{c}',{y}) o USING (team_id)
                  JOIN pg_temp.get_team_minutes_pergame('{c}',{y}) n USING (team_id)
                  JOIN (SELECT team_id, min(team_name) team_name FROM euroleague.final_schedule_mv
                         WHERE competition='{c}' AND game_year={y} GROUP BY 1) t USING (team_id) ORDER BY 3 DESC"""):
                print("  " + " | ".join(str(v) for v in r))

        print("\ntimings (warm, EuroLeague, latest season)")
        y = seasons[-1][1]
        for name in READERS:
            print(f"  {name}: {cost(f'SELECT * FROM euroleague.{name}($$E$$,{y})')} -> {cost(f'SELECT * FROM pg_temp.{name}($$E$$,{y})')}")
        new = (f"SELECT f.*, f.floor_seconds / 60.0 AS minutes FROM pg_temp.tffg f JOIN euroleague.final_schedule_mv s "
               f"ON s.game_id=f.game_id AND s.team_id=f.team_id WHERE s.competition='E' AND s.game_year={y}")
        print(f"  Game Logs season read: {cost(GAME_LOGS_OLD.format(c='E', y=y))} -> {cost(new)}")
    finally:
        cur.execute("ROLLBACK")
        cur.close()
        connection.close()
        print("\nrolled back; only temporary copies were written")
    print("FAILED: " + "; ".join(failed) if failed else "every gate passed")
    if failed:
        return 1
    if os.environ.get("CONFIRM_EL_070_APPLY") == "1":
        apply()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
