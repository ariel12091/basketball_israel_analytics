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
 * Player WPA), from its owner player_wpa(); 'euro' covers EuroLeague and
 * EuroCup. Read like readWinProb(): its own savepoint and short timeout, and
 * an error or a timeout costs only the WPA list, never the page.
 */
export async function readPlayerWpa(q: Query, league: "il" | "euro", game: number): Promise<RawPlayerWpa[]> {
  await q("SAVEPOINT player_wpa", []);
  try {
    await q(`SET LOCAL statement_timeout = '${WIN_PROB_TIMEOUT_MS}ms'`, []);
    return await q<RawPlayerWpa>(
      "SELECT team_id, player_id, line, wpa, kind1, wpa1, kind2, wpa2 FROM basketball_test.player_wpa($1::text, $2::int4)",
      [league, game],
    );
  } catch (e) {
    if (e instanceof DeadlineError) throw e;
    logEvent("player_wpa_unavailable", { league, code: (e as { code?: string }).code }, "warn");
    return [];
  } finally {
    await q("ROLLBACK TO SAVEPOINT player_wpa", []);
  }
}
