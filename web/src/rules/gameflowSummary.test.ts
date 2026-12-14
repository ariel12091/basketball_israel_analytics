import { describe, it, expect } from "vitest";
import { applyWpa, gameflowSummary, type RawPlayerWpa } from "./gameflowSummary";
import { ribbonModel, type RawRibbon } from "./gameflow";
import { detectRuns, runExplanation } from "./gameflowRuns";
import { stintRatings } from "./gameflowRatings";
import fixture673 from "./__fixtures__/gameflow-673.json";
import fixture440 from "./__fixtures__/gameflow-440.json";

const names = { own: "Maccabi Tel-Aviv", opp: "Hapoel Tel-Aviv" };
const model = ribbonModel(fixture673 as unknown as RawRibbon, 2, "il", 673);
const s = gameflowSummary(model, names);

describe("gameflowSummary", () => {
  it("carries the runs with their explanation, from the same rules", () => {
    const runs = detectRuns(model.steps, model.winProb);
    expect(s.runs).toHaveLength(runs.length);
    s.runs.forEach((r, i) => {
      expect(r).toMatchObject(runs[i]);
      expect(r.lines).toEqual(runExplanation(model, runs[i], names));
    });
    expect(s.runs.find((r) => r.defining)!.lines[0]).toMatch(/^Maccabi Tel-Aviv 37-5/);
  });
  it("rates every player over the whole game, both teams", () => {
    const dib = s.players.find((p) => p.player.includes("DIBARTOLOMEO"))!;
    expect(dib).toMatchObject({
      side: "own",
      team: "Maccabi Tel-Aviv",
      off_poss: 47,
      off_pts: 62,
      def_poss: 49,
      def_pts: 38,
    });
    expect(dib.net).toBeCloseTo(stintRatings(model.events, "own", [dib.player_key]).net!, 9);
    expect(new Set(s.players.map((p) => p.side))).toEqual(new Set(["own", "opp"]));
    expect(new Set(s.players.map((p) => p.player_key)).size).toBe(s.players.length);
  });
  it("has no runs and no ratings without the data for them", () => {
    // No score, no runs (game 440 has runs since an 11-2 counts, 2026-11-17).
    const noScore = ribbonModel({ ...(fixture440 as unknown as RawRibbon), margin: [] }, 2, "il", 440);
    expect(gameflowSummary(noScore, names).runs).toEqual([]);
    const bare = ribbonModel({ ...(fixture673 as unknown as RawRibbon), events: null }, 2, "il", 673);
    expect(gameflowSummary(bare, names).players.every((p) => p.net == null)).toBe(true);
  });
});

describe("gameflowSummary: player WPA", () => {
  // Game 673, own team 2: DiBartolomeo (own) and a player of team 3 (opp).
  const dibKey = s.players.find((p) => p.player.includes("DIBARTOLOMEO"))!.player_key;
  const oppKey = s.players.find((p) => p.side === "opp")!.player_key;
  const row = (team_id: number, player_id: number | null, line: RawPlayerWpa["line"], wpa: number,
    parts: RawPlayerWpa["parts"] = []): RawPlayerWpa => ({ team_id, player_id, line, wpa, parts });
  const raw: RawPlayerWpa[] = [
    row(3, Number(oppKey), "player", 0.31, [{ kind: "3pt made", wpa: 0.2 }, { kind: "steal", wpa: 0.11 }]),
    row(2, Number(dibKey), "player", 0.12, [{ kind: "2pt made", wpa: 0.1 }, { kind: "3pt made", wpa: 0.05 }, { kind: "turnover", wpa: -0.03 }]),
    row(2, null, "clock", 0.05),
    row(3, null, "clock", -0.05),
    row(2, null, "team", 0.01),
  ];
  const w = gameflowSummary(model, names, raw, 2);

  it("players carry their WPA and breakdown", () => {
    const dib = w.players.find((p) => p.player_key === dibKey)!;
    expect(dib.wpa).toBe(0.12);
    expect(dib.wpaParts.map((p) => p.kind)).toEqual(["baskets made", "turnovers"]);
    expect(dib.wpaParts[0].wpa).toBeCloseTo(0.15, 12);
  });
  it("top player is the largest WPA from either team", () => {
    // The opponent (team 3) leads even though the fixture's own team won.
    expect(w.topPlayer).toMatchObject({ side: "opp", player_key: oppKey, wpa: 0.31 });
  });
  it("a player with no credit row has wpa null", () => {
    const other = w.players.find((p) => p.player_key !== dibKey && p.player_key !== oppKey)!;
    expect(other.wpa).toBeNull();
    expect(other.wpaParts).toEqual([]);
  });
  it("unassigned lines are per side", () => {
    expect(w.wpaUnassigned).toEqual([
      { side: "own", line: "clock", wpa: 0.05 },
      { side: "opp", line: "clock", wpa: -0.05 },
      { side: "own", line: "team", wpa: 0.01 },
    ]);
  });
  it("applyWpa on a summary read without WPA gives the summary read with it", () => {
    // The page reads WPA in a second request and merges it in the browser.
    const none = gameflowSummary(model, names, [], 2);
    expect(applyWpa(none.players, raw, 2)).toEqual({
      players: w.players,
      wpaUnassigned: w.wpaUnassigned,
      topPlayer: w.topPlayer,
    });
  });
  it("applyWpa replaces WPA already on the players", () => {
    expect(applyWpa(w.players, [], 2)).toMatchObject({ topPlayer: null, wpaUnassigned: [] });
    expect(applyWpa(w.players, [], 2).players.every((p) => p.wpa === null && p.wpaParts.length === 0)).toBe(true);
  });
  it("no WPA rows: wpa null, no top player, no unassigned lines", () => {
    const none = gameflowSummary(model, names, [], 2);
    expect(none.players.every((p) => p.wpa === null)).toBe(true);
    expect(none.topPlayer).toBeNull();
    expect(none.wpaUnassigned).toEqual([]);
  });
});
