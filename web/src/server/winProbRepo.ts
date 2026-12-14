import "server-only";
import type { RawWinProb } from "../rules/gameflow";
import type { RawPlayerWpa } from "../rules/gameflowSummary";
import { DeadlineError, type Query } from "./db";
import { logEvent } from "../lib/logEvent";

/** The win-probability read's own statement timeout: a slow read gives up
 *  early and leaves the rest of the request's SQL budget to the page. */
export const WIN_PROB_TIMEOUT_MS = 3000;

/**
 * Win probability after every possession (shared_definitions.md, Win
 * probability), from the one owner; 'euro' covers EuroLeague and EuroCup.
 * Runs in a savepoint under a short timeout and is always rolled back to it
 * (the snapshot is read-only, so only the SET LOCAL is undone): an error or a
 * timeout costs only the win chances, never the page. An expired request
 * deadline still fails the request, as every other read does.
 */
export async function readWinProb(q: Query, league: "il" | "euro", game: number): Promise<RawWinProb[]> {
  await q("SAVEPOINT win_prob", []);
  try {
    await q(`SET LOCAL statement_timeout = '${WIN_PROB_TIMEOUT_MS}ms'`, []);
    return await q<RawWinProb>(
      "SELECT possession_no, is_final, period, seconds_left, home_team_id, away_team_id, home_score, away_score, home_win_probability FROM basketball_test.game_win_probability($1::text, $2::int4)",
      [league, game],
    );
  } catch (e) {
    if (e instanceof DeadlineError) throw e;
    logEvent("win_prob_unavailable", { league, code: (e as { code?: string }).code }, "warn");
    return [];
  } finally {
    await q("ROLLBACK TO SAVEPOINT win_prob", []);
  }
}

/**
 * Each player's win probability added in one game (shared_definitions.md,
 * Player WPA), summed per player and kind of play over the credits of their
 * owner, player_wpa_plays(); 'euro' covers EuroLeague and EuroCup. The same
 * sum as player_wpa(), which keeps only the two largest kinds. Read in a snapshot of its own (gameflowWpaAnswer) under the short
 * timeout, so a slow read cannot cost the chart. It fails, never returns an
 * empty list, on an error: no rows means the game has no WPA, and that answer
 * is cached for the data version.
 */
export async function readPlayerWpa(q: Query, league: "il" | "euro", game: number): Promise<RawPlayerWpa[]> {
  await q("SAVEPOINT player_wpa", []);
  try {
    await q(`SET LOCAL statement_timeout = '${WIN_PROB_TIMEOUT_MS}ms'`, []);
    return await q<RawPlayerWpa>(
      `WITH k AS (
         SELECT team_id, player_id, line, kind, sum(wpa) AS w
           FROM basketball_test.player_wpa_plays($1::text, $2::int4)
          GROUP BY team_id, player_id, line, kind
       )
       SELECT team_id, player_id, line, sum(w) AS wpa,
              json_agg(json_build_object('kind', kind, 'wpa', w) ORDER BY abs(w) DESC, kind) AS parts
         FROM k GROUP BY team_id, player_id, line ORDER BY wpa DESC`,
      [league, game],
    );
  } finally {
    await q("ROLLBACK TO SAVEPOINT player_wpa", []);
  }
}
