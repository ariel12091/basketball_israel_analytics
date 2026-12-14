// Player WPA in words (shared_definitions.md, Player WPA), shared by the
// Gameflow page and the Ask chat so both show a value the same way.

/** A fraction as signed percentage points: 0.47 -> "+47.0". */
export function wpaText(v: number): string {
  const s = Math.abs(v * 100).toFixed(1);
  return s === "0.0" ? "0.0" : `${v > 0 ? "+" : "−"}${s}`;
}

export type WpaPart = { kind: string; wpa: number };

/** The player's shares of the other team's plays no one opponent answered for. */
export const OPP_PLAYS = "on floor for opponent’s plays";

/** player_wpa_plays()'s kinds of play, in the groups shown (user 2026-12-14).
 *  Made and missed are netted where one without the other misleads: free
 *  throws, and the opponent's plays (a player down 8.7 on threes made while on
 *  the floor was up 5.7 on those missed). */
const GROUP: Record<string, string> = {
  "2pt made": "baskets made",
  "3pt made": "baskets made",
  "2pt missed": "shots missed",
  "3pt missed": "shots missed",
  "2pt blocked": "shots missed",
  "3pt blocked": "shots missed",
  "free throw made": "free throws",
  "free throw missed": "free throws",
  "offensive rebound": "rebounds",
  "defensive rebound": "rebounds",
  assist: "assists",
  steal: "steals, blocks, fouls drawn",
  block: "steals, blocks, fouls drawn",
  "foul drawn": "steals, blocks, fouls drawn",
  turnover: "turnovers",
  foul: "fouls committed",
};

/** A player's kinds of play summed into the groups shown, largest effect
 *  first. A kind with no group stands as itself, so the groups always sum to
 *  the player's value. */
export function wpaGroups(parts: WpaPart[]): WpaPart[] {
  const sums = new Map<string, number>();
  for (const p of parts) {
    const g = p.kind.startsWith("opponent ") ? OPP_PLAYS : (GROUP[p.kind] ?? p.kind);
    sums.set(g, (sums.get(g) ?? 0) + p.wpa);
  }
  return [...sums]
    .map(([kind, wpa]) => ({ kind, wpa }))
    .sort((a, b) => Math.abs(b.wpa) - Math.abs(a.wpa));
}

/** "baskets made +20.0 · turnovers −5.0": a value's two largest groups. */
export function wpaWhy(groups: WpaPart[]): string {
  return groups.slice(0, 2).map((t) => `${t.kind} ${wpaText(t.wpa)}`).join(" · ");
}
