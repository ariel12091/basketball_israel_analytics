// Where the web's Home lineup card differs from Shiny's recorded one
// (homeLineups, homeLineupMinPoss): one qualifying lineup, or all of them
// tied, is no comparison, so no card (Shiny showed one lineup as both best
// and worst); and a lineup under the team's bar is out -- in missing_values
// the +5.8 lineup has 77 possessions (no offensive count), under that team's
// 100. Read by the unit test and the browser test, so the two cannot differ.
type Card = { best: { net_rtg: number }; worst: { net_rtg: number } } | null;
export const WEB_LINEUPS: Record<string, Card> = {
  "2027_5": null,
  one_lineup: null,
  ties: null,
  missing_values: { best: { net_rtg: 49.3 }, worst: { net_rtg: 13.9 } },
};
