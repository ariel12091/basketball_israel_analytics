import { describe, it, expect } from "vitest";
import { byWpa, wpaRanking, unassignedLines } from "./GameflowWpa";
import { wpaText, kindText, wpaWhy } from "../../rules/gameflowWpa";

describe("GameflowWpa formatting", () => {
  it("shows a fraction as signed percentage points to one decimal", () => {
    expect(wpaText(0.47)).toBe("+47.0");
    expect(wpaText(-0.2147)).toBe("−21.5");
    expect(wpaText(0.00004)).toBe("0.0");
  });
  it("names kinds of play, and a share of the opponent's play while on the floor", () => {
    expect(kindText("offensive rebound")).toBe("offensive rebounds");
    expect(kindText("opponent 3pt made")).toBe("on floor for opp. 3s made");
    expect(kindText("assist")).toBe("assists");
    expect(kindText("something new")).toBe("something new");
  });
  it("orders lanes by win % added, highest first, players without it last in lane order", () => {
    const lane = (k: string, i: number) => ({ side: "own" as const, player_key: k, lane_index: i });
    const wpa = new Map([["own:a", -0.1], ["own:b", 0.3], ["own:d", 0.05]]);
    expect([lane("a", 0), lane("b", 1), lane("c", 2), lane("d", 3), lane("e", 4)].sort(byWpa(wpa)).map((l) => l.player_key))
      .toEqual(["b", "d", "a", "c", "e"]);
  });
  it("explains a value by its two largest kinds of play", () => {
    expect(wpaWhy([{ kind: "3pt made", wpa: 0.2 }, { kind: "opponent turnover", wpa: 0.05 }]))
      .toBe("3s made +20.0 · on floor for opp. turnovers +5.0");
    expect(wpaWhy([])).toBe("");
  });
  it("ranks both teams' players together, highest first, leaving out players with no credited play", () => {
    const p = (player_key: string, side: "own" | "opp", wpa: number | null) => ({ player_key, side, player: player_key, wpa, wpaTop: [] });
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
