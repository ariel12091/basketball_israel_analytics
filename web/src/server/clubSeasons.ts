import "server-only";
import type { Query } from "./db";
import type { League } from "../rules/gameLogs";

/** No team has this id: a season none of the asked clubs played in matches no
 * game. An empty list would mean no filter at all. */
const NO_TEAM = 0;

/** `teamIds` of one season as each other season's ids of the same clubs, for
 * a filter that applies to every season. Israeli ids name a club only within
 * a season (9 is Bnei Herzliya in 2024-25, Ness Ziona after), so they go
 * through `season_teams`; EuroLeague and EuroCup ids are the club's. */
export async function readClubSeasons(
  q: Query,
  league: League,
  season: number,
  teamIds: number[],
): Promise<(season: number) => number[]> {
  if (league !== "il" || !teamIds.length) return () => teamIds;
  const rows = await q<{ game_year: unknown; team_id: unknown }>(
    `SELECT t.game_year, t.team_id
     FROM basketball_test.season_teams o
     JOIN basketball_test.season_teams t
       ON COALESCE(t.club_id, t.team_id) = COALESCE(o.club_id, o.team_id)
     WHERE o.game_year = $1::int4 AND o.team_id = ANY($2::int4[])
     ORDER BY t.game_year, t.team_id`,
    [season, teamIds],
  );
  return (s) => {
    if (s === season) return teamIds;
    const own = rows
      .filter((r) => Number(r.game_year) === s)
      .map((r) => Number(r.team_id));
    return own.length ? own : [NO_TEAM];
  };
}
