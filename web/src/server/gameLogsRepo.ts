import "server-only";
import { withSnapshot, Deadline, type Query } from "./db";
import { readVersion, VERSION_SQL } from "./dataVersion";
import { VersionedCache } from "./versionedCache";
import { logEvent } from "../lib/logEvent";
export { readVersion } from "./dataVersion";
import type { GameLogParams, Row, SeasonInput } from "../rules/gameLogs";

// The existing Shiny readers, unchanged: gl_query_* in svc_game_logs.R,
// euro_fetch_game_log_rows in global_euro.R, fetch_scoreless_games in global.R.
export const QUERIES = {
  schedule:
    "SELECT * FROM basketball_test.final_schedule_mv WHERE game_year = $1",
  summary: `SELECT team_id, lineup_hash, type_lineup, g_date, game_id, game_year,
 total_poss, total_pts, fg2_made, fg2_att, fg3_made, fg3_att, minutes, num_starters
 FROM basketball_test.mv_lineup_totals_by_day WHERE game_year = $1`,
  ff: `SELECT lineup_hash, team_id, game_id, game_year, type_lineup,
 total_points, total_poss, ts_poss_count, oreb_count, oreb_opportunities, tov_count,
 total_ft_attempts, total_fga, total_fgm, total_fg3_made, minutes, num_starters
 FROM basketball_test.lineup_four_factors_by_game WHERE game_year = $1`,
  euro: `SELECT f.*, s.round_number, s.phase, s.game_date, s.opp_team_id,
 s.is_home, s.has_won, s.team_points, s.opp_points, s.team_name, s.opp_team_name,
 m.seconds / 60.0 AS minutes
 FROM euroleague.team_four_factors_by_game f
 JOIN euroleague.final_schedule_mv s ON s.game_id=f.game_id AND s.team_id=f.team_id
 LEFT JOIN (SELECT game_id, team_id, own_starters, opp_starters, SUM(seconds) AS seconds
 FROM euroleague.lineup_totals_by_game WHERE type_lineup='offense'
 AND competition=$1::text AND game_year=$2::int4
 GROUP BY game_id,team_id,own_starters,opp_starters) m
 ON m.game_id=f.game_id AND m.team_id=f.team_id
 AND m.own_starters=f.own_starters AND m.opp_starters=f.opp_starters
 WHERE s.competition=$1::text AND s.game_year=$2::int4`,
  // euro_fetch_seasons() in global_euro.R.
  euroSeasons: `SELECT DISTINCT game_year FROM euroleague.final_schedule_mv
 WHERE competition = $1::text ORDER BY game_year DESC`,
  // SCORELESS_GAMES_SQL in global.R, limited to this season's games: two
  // index probes per team-game instead of a GROUP BY over every row (same
  // answer, 2026-11-14; ~60 MB of pages per call before).
  scoreless: `SELECT k.game_id, k.team_id
 FROM (SELECT DISTINCT game_id, team_id FROM basketball_test.final_schedule_mv
       WHERE game_id = ANY($1::integer[])) k
 WHERE (SELECT 1 FROM basketball_test.df_pts_poss_lineups_longer_mv d
         WHERE d.game_id = k.game_id AND d.team_id = k.team_id LIMIT 1) IS NOT NULL
   AND (SELECT 1 FROM basketball_test.df_pts_poss_lineups_longer_mv d
         WHERE d.game_id = k.game_id AND d.team_id = k.team_id
           AND d.own_team_score IS NOT NULL LIMIT 1) IS NULL`,
  ilVersion: VERSION_SQL.il,
  euroVersion: VERSION_SQL.euro,
};
export type Season = SeasonInput & { version: string; seasons?: string[] };
export async function fetchSeason(q: Query, p: GameLogParams): Promise<Season> {
  const version = await readVersion(q, p.league);
  if (p.league !== "il") {
    const competition = p.league === "euroleague" ? "E" : "U";
    const rows = await q<Row>(QUERIES.euro, [competition, Number(p.season)]);
    const seasons = await q<{ game_year: unknown }>(QUERIES.euroSeasons, [
      competition,
    ]);
    return { rows, version, seasons: seasons.map((r) => String(r.game_year)) };
  }
  const schedule = await q<Row>(QUERIES.schedule, [Number(p.season)]);
  const rows = await q<Row>(
    p.view === "summary" ? QUERIES.summary : QUERIES.ff,
    [Number(p.season)],
  );
  // svc_game_logs.R gl_il_rows(): the scoring feed gates each Gameflow link.
  // Restrict the original scoreless reader to this season's games; the flag
  // still uses all feed rows for each game/team, independently of display filters.
  const gameIds = [...new Set(schedule.map((r) => Number(r.game_id)))].filter(
    (id) => Number.isInteger(id) && id > 0,
  );
  const scoreless = gameIds.length
    ? await q<Row>(QUERIES.scoreless, [gameIds])
    : [];
  return {
    rows,
    schedule,
    scoreless,
    ...(p.view === "four_factors" ? { ff: rows } : {}),
    version,
  };
}
/** "Game not loaded" (docs/shared_definitions.md): the season's games the
 * ETL rolled back, from the table etl_full() writes and clears. Not on the
 * data-version cache: a night whose only game fails leaves the version where
 * it was, so these are re-read every few minutes instead. A failed read
 * leaves the rows out and logs its SQLSTATE; Game Logs itself still answers. */
export const UNLOADED_SQL = `SELECT game_id, game_year, game_date, gn, game_type,
 home_team_id, away_team_id, reason
 FROM basketball_test.etl_unloaded_games WHERE game_year = $1::int4`;
const UNLOADED_TTL_MS = 5 * 60 * 1000;
const unloadedCache = new Map<number, { at: number; rows: Promise<Row[]> }>();
export function getUnloadedGames(season: number): Promise<Row[]> {
  const hit = unloadedCache.get(season);
  if (hit && Date.now() - hit.at < UNLOADED_TTL_MS) return hit.rows;
  const rows = withSnapshot(new Deadline(), (q) =>
    q<Row>(UNLOADED_SQL, [season]),
  ).catch((e: unknown) => {
    unloadedCache.delete(season);
    logEvent("unloaded_games_read_failed", {
      code: (e as { code?: string } | null)?.code ?? null,
    }, "warn");
    return [] as Row[];
  });
  unloadedCache.set(season, { at: Date.now(), rows });
  return rows;
}
// One entry per league x season x view the tab offers (8); a season frame
// serialises to a few MB, so the default 16 MB budget kept evicting them and
// every Game Logs date window re-read its whole season.
const cache = new VersionedCache<Season>(
  8,
  (value) => value.version,
  () => true,
  96 * 1024 * 1024,
);
/** Verify the publication version before reusing a warm-instance answer.
 * The season pull runs in ~20 ms of database time but moves ~40k rows
 * (4-5 MB), about 1 s uncontended; under load the transfer passed the 3 s
 * default and 504'd (load test 2026-11-02), so it takes the tabs' budget. */
export function getSeason(p: GameLogParams): Promise<Season> {
  const key = `${p.league}/${p.season}/${p.league === "il" ? p.view : "both"}`;
  return cache.get(p.league, key, () =>
    withSnapshot(new Deadline(25000, 20000), (q) => fetchSeason(q, p)),
  );
}
