// What a Gameflow answer says about one game, computed once on the server so
// the page and the API/chat read the same values (rule 1): the runs with
// their explanation lines (gameflowRuns.ts) and each player's whole-game
// credited ratings (gameflowRatings.ts). Nothing here re-derives a count.
import type { RibbonModel, Side } from "./gameflow";
import { detectRuns, runExplanation, type Run } from "./gameflowRuns";
import { stintRatings } from "./gameflowRatings";

export type ExplainedRun = Run & { lines: string[] };
/** One row of player_wpa() (shared_definitions.md, Player WPA): a player's
 *  win probability added in the game, or a line no player owns (the clock,
 *  period starts, team plays), with its two largest kinds of play. */
export type RawPlayerWpa = {
  team_id: number;
  player_id: number | null;
  line: "player" | "clock" | "period_start" | "team";
  wpa: number;
  kind1: string | null;
  wpa1: number | null;
  kind2: string | null;
  wpa2: number | null;
};
export type WpaPart = { kind: string; wpa: number };
export type PlayerRating = {
  side: Side;
  team: string;
  player_key: string;
  player: string;
  /** Floor time and +/- as the lanes show them. */
  secs: number;
  pm: number | null;
  off_poss: number;
  off_pts: number;
  def_poss: number;
  def_pts: number;
  /** Unrounded; null with no possession or no events. */
  ortg: number | null;
  drtg: number | null;
  net: number | null;
  /** Win probability added (a fraction, from player_wpa()); null with no
   *  credited play. wpaTop: its two largest kinds of play. */
  wpa: number | null;
  wpaTop: WpaPart[];
};

export function gameflowSummary(
  model: RibbonModel,
  names: Record<Side, string>,
  wpa: RawPlayerWpa[] = [],
  ownTeamId?: number,
): {
  runs: ExplainedRun[];
  players: PlayerRating[];
  wpaUnassigned: { side: Side; line: string; wpa: number }[];
  topPlayer: { side: Side; player_key: string; player: string; wpa: number } | null;
} {
  const runs = detectRuns(model.steps, model.winProb).map((r) => ({
    ...r,
    lines: runExplanation(model, r, names),
  }));
  const players = model.totals.map((t) => {
    const label =
      model.lanes.find((l) => l.side === t.side && l.player_key === t.player_key)
        ?.player_label ?? t.player_key;
    const r = stintRatings(model.events, t.side, [t.player_key]),
      rated = model.events.length > 0;
    return {
      side: t.side,
      team: names[t.side],
      player_key: t.player_key,
      player: label,
      secs: t.secs,
      pm: t.pm,
      off_poss: r.offPoss,
      off_pts: r.offPts,
      def_poss: r.defPoss,
      def_pts: r.defPts,
      ortg: rated ? r.ortg : null,
      drtg: rated ? r.drtg : null,
      net: rated ? r.net : null,
      ...wpaOf(undefined),
    };
  });
  return { runs, ...applyWpa(players, wpa, ownTeamId) };
}

/** Put player_wpa()'s rows on a summary's players, replacing any WPA they
 *  carry, with the unassigned lines and the game's top player. The server
 *  calls it inside gameflowSummary(); the page calls it again when WPA
 *  arrives in its own request (GameflowPanel.tsx), so both read the same. */
export function applyWpa<P extends PlayerRating>(
  players: P[],
  wpa: RawPlayerWpa[],
  ownTeamId?: number,
): {
  players: P[];
  wpaUnassigned: { side: Side; line: string; wpa: number }[];
  topPlayer: { side: Side; player_key: string; player: string; wpa: number } | null;
} {
  const sideOf = (teamId: number): Side => (Number(teamId) === Number(ownTeamId) ? "own" : "opp");
  const credited = new Map(
    wpa.filter((w) => w.line === "player" && w.player_id != null).map((w) => [`${sideOf(w.team_id)}:${w.player_id}`, w]),
  );
  const out = players.map((p) => ({ ...p, ...wpaOf(credited.get(`${p.side}:${p.player_key}`)) }));
  const wpaUnassigned = wpa
    .filter((w) => w.line !== "player")
    .map((w) => ({ side: sideOf(w.team_id), line: w.line, wpa: w.wpa }));
  const top = out.reduce<P | null>(
    (best, p) => (p.wpa != null && (best?.wpa == null || p.wpa > best.wpa) ? p : best),
    null,
  );
  const topPlayer = top && top.wpa != null
    ? { side: top.side, player_key: top.player_key, player: top.player, wpa: top.wpa }
    : null;
  return { players: out, wpaUnassigned, topPlayer };
}

function wpaOf(w: RawPlayerWpa | undefined): { wpa: number | null; wpaTop: WpaPart[] } {
  if (!w) return { wpa: null, wpaTop: [] };
  const top: WpaPart[] = [];
  if (w.kind1 != null && w.wpa1 != null) top.push({ kind: w.kind1, wpa: w.wpa1 });
  if (w.kind2 != null && w.wpa2 != null) top.push({ kind: w.kind2, wpa: w.wpa2 });
  return { wpa: w.wpa, wpaTop: top };
}
