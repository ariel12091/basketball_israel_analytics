// A first tap on a column shows its best values first (user 2027-01-02):
// highest first, except where lower is better -- points and rates allowed on
// defence, a team's own turnovers, losses, a rank. Turnovers forced are good,
// and amounts (possessions, points, shots) have no good end, so both keep
// highest first. Reads the column ids every table uses ("def_efg_pct",
// "Def eFG% Diff"), so no table types its own list.
export function lowerIsBetter(id: string): boolean {
  const s = id.toLowerCase();
  if (/^(tov|losses|rank)$/.test(s) || /^off[ _]tov/.test(s)) return true;
  return /^def[ _]((on|off) )?(ppp|rtg|efg|oreb|ftr|on diff)/.test(s);
}

/** Shot Profile: every share is good for the offence and bad to allow, but
 * the 2PT jumper the other way round. */
export const shareLowerIsBetter = (side: "off" | "def", share: string) =>
  (side === "off") === (share === "mid_share");

// TanStack handles missing values separately so descending cannot reverse them.
export const orderKey = (v: unknown): number | string | undefined => {
  if (v == null || v === "" || (typeof v === "number" && Number.isNaN(v)))
    return undefined;
  if (typeof v === "number") return v;
  if (typeof v === "boolean") return Number(v);
  return String(v).toLowerCase();
};
