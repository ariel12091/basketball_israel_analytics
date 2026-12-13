// Player WPA in words (shared_definitions.md, Player WPA), shared by the
// Gameflow page and the Ask chat so both show a value the same way.

/** A fraction as signed percentage points: 0.47 -> "+47.0". */
export function wpaText(v: number): string {
  const s = Math.abs(v * 100).toFixed(1);
  return s === "0.0" ? "0.0" : `${v > 0 ? "+" : "−"}${s}`;
}

const KIND: Record<string, string> = {
  "2pt made": "2s made",
  "3pt made": "3s made",
  "2pt missed": "2s missed",
  "3pt missed": "3s missed",
  "2pt blocked": "2s blocked",
  "3pt blocked": "3s blocked",
  "free throw made": "free throws made",
  "free throw missed": "free throws missed",
  "offensive rebound": "offensive rebounds",
  "defensive rebound": "defensive rebounds",
  turnover: "turnovers",
  foul: "fouls",
  steal: "steals",
  block: "blocks",
  "foul drawn": "fouls drawn",
  assist: "assists",
};
/** player_wpa()'s kind of play in words; "opponent X" is the player's share
 *  of the other team's play while on the floor. */
export function kindText(kind: string): string {
  if (kind.startsWith("opponent ")) {
    const k = kind.slice("opponent ".length);
    return `on floor for opp. ${KIND[k] ?? k}`;
  }
  return KIND[kind] ?? kind;
}

/** "3s made +20.0 · on floor for opp. turnovers +5.0": a value's largest parts. */
export function wpaWhy(top: { kind: string; wpa: number }[]): string {
  return top.map((t) => `${kindText(t.kind)} ${wpaText(t.wpa)}`).join(" · ");
}
