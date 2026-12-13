import "server-only";
import { playerStatsAnswer } from "./playerStatsRepo";
import { VersionedCache } from "./versionedCache";
import type { League } from "../rules/gameLogs";
import type { SearchEntry } from "../rules/playerPerson";

export type PlayerSearchAnswer = {
  players: SearchEntry[];
  meta: { version: string };
};
const text = (v: unknown) => (v == null || String(v).trim() === "" ? null : String(v));
const cache = new VersionedCache<PlayerSearchAnswer>(
  16,
  (value) => value.meta.version,
);

/**
 * Who the search box offers for a season: one entry per person-team in the
 * Player Stats answer (so a name there is the display-name owner's, and a
 * link from it opens the same page). TOTAL rows and rows with no person key
 * are left out; a traded player appears once per team.
 */
export function playerSearchAnswer(
  league: League,
  season: number,
): Promise<PlayerSearchAnswer> {
  return cache.get(league, String(season), async () => {
    const answer = await playerStatsAnswer(
      league,
      new URLSearchParams({ season: String(season) }),
    );
    const seen = new Set<string>(),
      players: SearchEntry[] = [];
    for (const r of answer.rows) {
      const slug = text(r[".person_id"]),
        name = text(r.Player);
      if (r.is_multi_team_total === true || !slug || !name) continue;
      const id = `${slug}:${r.team_id}`;
      if (seen.has(id)) continue;
      seen.add(id);
      players.push({
        slug,
        name,
        nameHe: text(r.name_he),
        team: text(r.team_name) ?? "",
        logo: text(r.team_logo),
      });
    }
    players.sort((a, b) => a.name.localeCompare(b.name));
    return { players, meta: { version: answer.meta.version } };
  });
}
