import { describe, it, expect } from "vitest";
import { flatten } from "./flatten";
import { loadFixture } from "../../test/gameflowGoldens";

describe("flatten gameflow", () => {
  const { answer } = loadFixture(673);
  const { rows } = flatten("gameflow", "il", answer, new URLSearchParams());
  it("gives the chat one row per run, the defining one marked", () => {
    const runs = rows.filter((r) => r.section === "run");
    expect(runs.map((r) => `${r.team} ${r.run_score} ${r.window} ${r.defining}`)).toEqual([
      // Ranked by win-probability swing since 2026-11-24; with fit_id 6
      // (game opens at 53%) it picks the same runs as net did.
      "Maccabi Tel-Aviv 16-6 Q1 3:45 – Q1 0:48 no",
      "Hapoel Tel-Aviv 30-4 Q2 2:50 – Q3 4:18 no",
      "Maccabi Tel-Aviv 37-5 Q3 2:25 – Q4 2:31 yes",
    ]);
    // Each run's win-probability swing, from the run team's side.
    expect(runs.every((r) => /^(<1|\d+)% → (>99|\d+)%$/.test(String(r.win_chance)))).toBe(true);
    expect(String(runs[2].win_chance)).toMatch(/→ (>99|\d+)%$/);
    expect(String(runs[2].explanation)).toMatch(/Estimated cause: Hapoel Tel-Aviv's two-point shooting .* Hapoel Tel-Aviv brought in Blayzer at Q3 3:01, who played 2:25 of the run and lost that stretch 10-1/);
  });
  it("and one row per player with the card's ratings", () => {
    const dib = rows.find((r) => r.section === "player" && String(r.player).includes("DIBARTOLOMEO"))!;
    expect(dib).toMatchObject({ team: "Maccabi Tel-Aviv", off_poss: 47, def_poss: 49 });
    expect(Number(dib.net)).toBeCloseTo(54.4, 1);
  });
  it("carries each player's win % added, its largest parts and the game's top player", () => {
    const players = answer.players.map((p) =>
      p.player.includes("DIBARTOLOMEO")
        ? { ...p, wpa: 0.272, wpaParts: [{ kind: "assists", wpa: 0.161 }, { kind: "turnovers", wpa: -0.05 }, { kind: "rebounds", wpa: 0.01 }] }
        : p,
    );
    const top = players.find((p) => p.player.includes("DIBARTOLOMEO"))!;
    const got = flatten("gameflow", "il", { ...answer, players, topPlayer: { side: top.side, player_key: top.player_key, player: top.player, wpa: 0.272 } }, new URLSearchParams()).rows
      .filter((r) => r.section === "player");
    expect(got.filter((r) => r.top_player)).toHaveLength(1);
    expect(got.find((r) => r.top_player)).toMatchObject({ wpa: 0.272, top_player: "yes", wpa_why: "assists +16.1 · turnovers −5.0" });
    // A player with no credited play, or a game without WPA: no cell, not 0.
    expect(got.find((r) => !r.top_player)).not.toHaveProperty("wpa");
  });
  it("passes the answer's Hebrew team names to the run and player rows", () => {
    const he = {
      ...answer,
      meta: { ...answer.meta, ownTeamHe: "מכבי", oppTeamHe: "הפועל" },
      players: answer.players.map((p: { side: string }) => ({ ...p, team_name_he: p.side === "own" ? "מכבי" : "הפועל" })),
    };
    const got = flatten("gameflow", "il", he, new URLSearchParams()).rows;
    const runs = got.filter((r) => r.section === "run");
    expect(runs.map((r) => r.team_name_he)).toEqual(
      runs.map((r) => (r.team === answer.meta.ownTeam ? "מכבי" : "הפועל")),
    );
    expect(got.filter((r) => r.section === "player").every((r) => typeof r.team_name_he === "string")).toBe(true);
  });
});
