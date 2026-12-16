import { describe, it, expect } from "vitest";
import { notLoadedRows, type GameLogParams, type Row } from "./gameLogs";

// Game 474 as it was rolled back on 2026-12-15: home 12, away 5.
const unloaded: Row[] = [
  {
    game_id: 474,
    game_year: 2027,
    game_date: "2026-12-14",
    gn: 9,
    game_type: 5,
    home_team_id: 12,
    away_team_id: 5,
    reason: "Game 474 not loaded: Q2 09:58 foul by team 12 (id 4740225) has no lineup (5 plays)",
  },
];
const schedule: Row[] = [
  { game_id: 1, team_id: 12, team_name: "Ironi Kiryat Ata" },
  { game_id: 1, team_id: 5, team_name: "Hapoel Holon" },
];
const base: GameLogParams = { league: "il", season: 2027, view: "summary" };

describe("notLoadedRows (Game not loaded)", () => {
  it("gives one row per team with no numbers and no Gameflow link", () => {
    const rows = notLoadedRows(unloaded, schedule, base);
    expect(rows.map((r) => [r.team_name, r.opp_team_name, r.is_home])).toEqual([
      ["Ironi Kiryat Ata", "Hapoel Holon", true],
      ["Hapoel Holon", "Ironi Kiryat Ata", false],
    ]);
    for (const r of rows) {
      expect(r.score_display).toBe("Not loaded: PBP error (Q2 09:58)");
      expect(r.has_scores).toBe(false);
      expect(r.not_loaded).toBe(true);
      expect(r.off_ppp).toBeUndefined();
      expect(r.not_loaded_reason).toBe(unloaded[0].reason);
    }
  });
  it("follows the team, home/away, GN and date filters", () => {
    expect(notLoadedRows(unloaded, schedule, { ...base, team: "5" }).map((r) => r.team_id)).toEqual([5]);
    expect(notLoadedRows(unloaded, schedule, { ...base, home_away: "home" }).map((r) => r.team_id)).toEqual([12]);
    expect(notLoadedRows(unloaded, schedule, { ...base, gn: { min_gn: 10 } })).toEqual([]);
    expect(notLoadedRows(unloaded, schedule, { ...base, dates: ["2026-12-15", null] })).toEqual([]);
    expect(notLoadedRows(unloaded, schedule, { ...base, dates: ["2026-12-01", "2026-12-14"] })).toHaveLength(2);
  });
  it("shows nothing under filters that need the game's data, or outside the Israeli league", () => {
    expect(notLoadedRows(unloaded, schedule, { ...base, outcome: "win" })).toEqual([]);
    expect(notLoadedRows(unloaded, schedule, { ...base, gn: { last_n: 5 } })).toEqual([]);
    expect(
      notLoadedRows(unloaded, schedule, {
        ...base,
        stat_filters: [{ col: "off_ppp", op: "ge", value: 1 }],
      }),
    ).toEqual([]);
    expect(notLoadedRows(unloaded, schedule, { ...base, league: "euroleague" })).toEqual([]);
  });
  it("says PBP error, with the failing play's time when the sentence has one", () => {
    // The sentence app/tests/testthat/test-lineup-coverage-gate.R pins for
    // rolled_back_game_row(); overtime reads OT1.
    const ot = notLoadedRows(
      [{ ...unloaded[0], reason: "Game 474 not loaded: OT1 03:12 shot by team 5 (id 4740600) has no lineup" }],
      schedule,
      base,
    );
    expect(ot[0].score_display).toBe("Not loaded: PBP error (OT1 03:12)");
    const other = notLoadedRows(
      [{ ...unloaded[0], reason: "Game 474 not loaded: no usable schedule/PBP source row" }],
      schedule,
      base,
    );
    expect(other[0].score_display).toBe("Not loaded: PBP error");
  });
  it("names a team the season's schedule has not met yet by its id", () => {
    expect(notLoadedRows(unloaded, [], base)[0].team_name).toBe("Team 12");
  });
});
