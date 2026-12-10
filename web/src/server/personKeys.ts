import "server-only";
import type { Query } from "./db";
import type { League } from "../rules/gameLogs";
import type { PersonRef } from "../rules/playerPerson";

const comp = (league: League) => (league === "eurocup" ? "U" : "E");

/** identity_id -> person id for one season. Israeli: Basket's person key
 * (an identity mapped to two persons is unlinked); EuroLeague/EuroCup: the
 * provider player id, which is stable across seasons within a competition. */
export async function readPersonKeys(
  q: Query,
  league: League,
  season: number,
): Promise<Map<string, number>> {
  const out = new Map<string, number>();
  if (league === "il") {
    const rows = await q<{ identity_id: string; person: unknown; n: unknown }>(
      "SELECT identity_id::text AS identity_id, MIN(basket_person_id) AS person, COUNT(DISTINCT basket_person_id) AS n FROM basketball_test.basket_player_registration WHERE game_year=$1 AND identity_match_status='verified' AND basket_person_id IS NOT NULL GROUP BY identity_id",
      [season],
    );
    for (const r of rows)
      if (Number(r.n) === 1 && r.identity_id != null)
        out.set(String(r.identity_id), Number(r.person));
    return out;
  }
  const rows = await q<{ player_id: unknown }>(
    "SELECT DISTINCT fr.player_id FROM euroleague.full_rosters fr JOIN euroleague.players p ON p.player_id=fr.player_id JOIN euroleague.schedule s ON s.game_id=fr.game_id WHERE s.competition=$1::text AND s.season=$2::int4 AND lower(p.provider_player_id) NOT IN ('team','total')",
    [comp(league), season],
  );
  for (const r of rows) out.set(String(r.player_id), Number(r.player_id));
  return out;
}

/** The seasons a page's person played, newest first, with that season's
 * identities. A season-scoped ref has exactly its own season. */
export async function readPersonSeasons(
  q: Query,
  league: League,
  ref: PersonRef,
): Promise<{ season: number; identities: string[] }[]> {
  if (ref.kind === "season")
    return [{ season: ref.season, identities: [ref.identity] }];
  if (league === "il") {
    const rows = await q<{ season: unknown; identities: string[] }>(
      "SELECT game_year AS season, array_agg(DISTINCT identity_id::text) AS identities FROM basketball_test.basket_player_registration WHERE basket_person_id=$1 AND identity_match_status='verified' AND identity_id IS NOT NULL GROUP BY game_year ORDER BY game_year DESC",
      [ref.id],
    );
    return rows.map((r) => ({
      season: Number(r.season),
      identities: r.identities.map(String),
    }));
  }
  const rows = await q<{ season: unknown }>(
    "SELECT DISTINCT s.season FROM euroleague.full_rosters fr JOIN euroleague.schedule s ON s.game_id=fr.game_id WHERE fr.player_id=$1 AND s.competition=$2",
    [ref.id, comp(league)],
  );
  return rows
    .map((r) => Number(r.season))
    .sort((a, b) => b - a)
    .map((season) => ({ season, identities: [String(ref.id)] }));
}
