import { describe, it, expect } from "vitest";
import { byWpa, wpaRanking, unassignedLines } from "./GameflowWpa";
import { OPP_PLAYS, wpaGroups, wpaText, wpaWhy } from "../../rules/gameflowWpa";

describe("GameflowWpa formatting", () => {
  it("shows a fraction as signed percentage points to one decimal", () => {
    expect(wpaText(0.47)).toBe("+47.0");
    expect(wpaText(-0.2147)).toBe("−21.5");
    expect(wpaText(0.00004)).toBe("0.0");
  });
  it("groups every kind of play, largest effect first, and loses none of the value", () => {
    // Game 472 (2026-12-13), Lofton: the opponent's threes made alone (-8.7)
    // were his second largest kind; with those missed, all shares cost 3.7.
    const parts = [
      { kind: "offensive rebound", wpa: 0.1069 }, { kind: "opponent 3pt made", wpa: -0.0867 },
      { kind: "2pt made", wpa: 0.0713 }, { kind: "defensive rebound", wpa: 0.0628 },
      { kind: "opponent 3pt missed", wpa: 0.0569 }, { kind: "free throw missed", wpa: -0.0544 },
      { kind: "free throw made", wpa: 0.0206 }, { kind: "something new", wpa: 0.001 },
    ];
    const groups = wpaGroups(parts);
    expect(groups.map((g) => [g.kind, wpaText(g.wpa)])).toEqual([
      ["rebounds", "+17.0"], ["baskets made", "+7.1"], ["free throws", "−3.4"], [OPP_PLAYS, "−3.0"], ["something new", "+0.1"],
    ]);
    const sum = (x: { wpa: number }[]) => x.reduce((t, p) => t + p.wpa, 0);
    expect(sum(groups)).toBeCloseTo(sum(parts), 12);
  });
  it("orders lanes by win % added, highest first, players without it last in lane order", () => {
    const lane = (k: string, i: number) => ({ side: "own" as const, player_key: k, lane_index: i });
    const wpa = new Map([["own:a", -0.1], ["own:b", 0.3], ["own:d", 0.05]]);
    expect([lane("a", 0), lane("b", 1), lane("c", 2), lane("d", 3), lane("e", 4)].sort(byWpa(wpa)).map((l) => l.player_key))
      .toEqual(["b", "d", "a", "c", "e"]);
  });
  it("explains a value by its two largest groups", () => {
    expect(wpaWhy(wpaGroups([{ kind: "3pt made", wpa: 0.2 }, { kind: "steal", wpa: 0.01 }, { kind: "turnover", wpa: -0.05 }])))
      .toBe("baskets made +20.0 · turnovers −5.0");
    expect(wpaWhy([])).toBe("");
  });
  it("ranks both teams' players together, highest first, leaving out players with no credited play", () => {
    const p = (player_key: string, side: "own" | "opp", wpa: number | null) => ({ player_key, side, player: player_key, wpa, wpaParts: [] });
    expect(wpaRanking([p("a", "own", 0.1), p("b", "opp", 0.4), p("c", "own", null), p("d", "opp", -0.2)]).map((r) => r.player_key))
      .toEqual(["b", "a", "d"]);
  });
  it("says what no player owns, per team, in plain words", () => {
    expect(unassignedLines(
      [{ side: "own", line: "clock", wpa: 0.031 }, { side: "own", line: "team", wpa: -0.01 }, { side: "opp", line: "period_start", wpa: 0.002 }],
      { own: "Hapoel", opp: "Ness" },
    )).toEqual(["Hapoel: clock +3.1, team plays −1.0", "Ness: period starts +0.2"]);
  });
});
