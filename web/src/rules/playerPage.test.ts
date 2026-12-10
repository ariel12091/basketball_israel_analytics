import { describe, expect, it } from "vitest";
import type { Row } from "./gameLogs";
import {
  belowBaseline,
  goodPercentile,
  ONOFF_FF_LINES,
  ONOFF_NET_DIFF,
  onoffValue,
  profileGroups,
  scopedLabels,
  seasonOnOffRow,
  selectedSeason,
} from "./playerPage";
import { playerDisplay, playerPopulation, playerRk } from "./playerStatsTable";

const seasons = [{ season: 2027 }, { season: 2026 }, { season: 2025 }];

describe("selectedSeason", () => {
  it("season_sel, else from, else the newest; only a season he played", () => {
    expect(selectedSeason(seasons, { season_sel: "2025", from: "2026" })).toBe(2025);
    expect(selectedSeason(seasons, { from: "2026" })).toBe(2026);
    expect(selectedSeason(seasons, {})).toBe(2027);
    expect(selectedSeason(seasons, { season_sel: "1999", from: "2026" })).toBe(2026);
    expect(selectedSeason([], {})).toBeNull();
  });
});

// A real ranked population: ten regulars and one player with few possessions.
const raw = (player: number, poss: number, pts: number): Row => ({
  team_id: 1,
  player_id: player,
  team_name: "T1",
  Player: `P${player}`,
  gp: 10,
  minutes: 200,
  poss_on_floor: poss,
  pts,
  fgm: pts / 2.5,
  fga: pts / 1.2,
  "3pm": 4,
  "3pa": 12,
  ftm: 10,
  fta: 14,
  reb: 30,
  oreb: 10,
  dreb: 20,
  ast: 20,
  stl: 5,
  blk: 3,
  dfl: 4,
  tov: 12 + player,
});
const population = playerPopulation(
  [...Array.from({ length: 10 }, (_, i) => raw(i + 1, 500 + i, 100 + i)), raw(99, 20, 300)],
  [],
);
const display = playerDisplay(population, [], { mode: "Totals" });
const row = (id: number) => display.rows.find((r) => r.player_id === id)!;

describe("profileGroups", () => {
  it("reads values, percentiles and positions off the answer's row", () => {
    const groups = profileGroups(row(10), display.rankCounts, "il");
    const pts = groups[0].stats[0];
    expect(pts).toMatchObject({ key: "pts", label: "PTS", value: "109.0", rank: 1, pr: 1 });
    expect(pts.of).toBe(display.rankCounts.PTS);
    const tov = groups.flatMap((g) => g.stats).find((s) => s.key === "tov")!;
    expect(tov.reverse).toBe(true);
    expect(tov.rank).toBe(row(10)[playerRk("TOV")]);
  });
  it("every bar's length is the good-end percentile (TOV: 1 - pr)", () => {
    const stats = profileGroups(row(10), display.rankCounts, "il").flatMap((g) => g.stats);
    const tov = stats.find((s) => s.key === "tov")!;
    // Player 10 has the most turnovers: top percentile, shortest bar.
    expect(tov.pr).toBe(1);
    expect(tov.good).toBe(0);
    const pts = stats.find((s) => s.key === "pts")!;
    expect(pts.good).toBe(pts.pr);
  });
  it("DFL is Israeli only", () => {
    const keys = (l: "il" | "euroleague") =>
      profileGroups(row(1), display.rankCounts, l).flatMap((g) => g.stats.map((s) => s.key));
    expect(keys("il")).toContain("dfl");
    expect(keys("euroleague")).not.toContain("dfl");
  });
  it("below baseline: values, no positions", () => {
    expect(belowBaseline(row(99))).toBe(true);
    expect(belowBaseline(row(1))).toBe(false);
    const stats = profileGroups(row(99), display.rankCounts, "il").flatMap((g) => g.stats);
    expect(stats.find((s) => s.key === "pts")!.value).toBe("300.0");
    for (const s of stats) {
      expect(s.rank, s.key).toBeNull();
      expect(s.pr, s.key).toBeNull();
    }
  });
});

describe("scopedLabels", () => {
  const date = (iso: string) => `d${iso.slice(5)}`;
  it("one chip per season-scoped filter", () => {
    expect(scopedLabels({}, date)).toEqual([]);
    expect(
      scopedLabels({ start: "2026-01-01", end: "2026-02-01", last_n: "5", opponents: "3,4" }, date),
    ).toEqual(["Dates d01-01 - d02-01", "Last 5 games", "2 opponents"]);
    expect(scopedLabels({ min_gn: "3" }, date)).toEqual(["GN 3-…"]);
  });
});

describe("On/Off lines", () => {
  const r: Row = {
    "Net RTG Diff": 3.456,
    pr_net: 0.8,
    "Def eFG% Diff": -2.5,
    pr_diff_def_efg: 0.1,
    "ON Poss": 900,
  };
  it("values as the tab prints them, signed diffs", () => {
    expect(onoffValue(r, ONOFF_NET_DIFF)).toBe("+3.46");
    expect(onoffValue(null, ONOFF_NET_DIFF)).toBe("");
  });
  it("the answer's own percentile, read from the good end", () => {
    expect(goodPercentile(r, ONOFF_NET_DIFF)).toBe(80);
    const defEfg = ONOFF_FF_LINES[1].lines[0];
    expect(defEfg.key).toBe("Def eFG% Diff");
    expect(goodPercentile(r, defEfg)).toBe(90);
    expect(goodPercentile({}, ONOFF_NET_DIFF)).toBeNull();
  });
  it("the season's Net diff is his most-played team's", () => {
    const a = { ...r, "ON Poss": 200 },
      b = { ...r, "ON Poss": 700 };
    expect(
      seasonOnOffRow([
        { team_name: "A", summary: a },
        { team_name: "N", summary: null },
        { team_name: "B", summary: b },
      ]),
    ).toEqual({ row: b, team: "B" });
    // One On/Off team: no team name.
    expect(seasonOnOffRow([{ team_name: "A", summary: a }])).toEqual({ row: a, team: null });
    expect(seasonOnOffRow([{ team_name: "A", summary: null }])).toBeNull();
  });
});
