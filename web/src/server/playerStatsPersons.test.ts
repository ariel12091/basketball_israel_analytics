import { describe, expect, it, vi } from "vitest";

vi.mock("./db", async (original) => ({
  ...(await original<typeof import("./db")>()),
  withSnapshot: async (_d: unknown, fn: (q: unknown) => Promise<unknown>) =>
    fn(async (sql: string) => {
      if (/basket_player_registration/.test(sql))
        return [{ identity_id: "100", person: 5, n: 1 }];
      if (/resolved_player_identity_v/.test(sql))
        return [
          { team_id: 1, player_id: 7, identity_id: "100", display_name: "A" },
          { team_id: 2, player_id: 7, identity_id: "100", display_name: "A" },
          { team_id: 1, player_id: 8, identity_id: "200", display_name: "B" },
        ];
      if (/player_traditional/.test(sql))
        return [
          { team_id: 1, player_id: 7, team_name: "T1", Player: "A", gp: 1 },
          { team_id: 2, player_id: 7, team_name: "T2", Player: "A", gp: 1 },
          { team_id: 1, player_id: 8, team_name: "T1", Player: "B", gp: 1 },
          { team_id: 3, player_id: 9, team_name: "T3", Player: "C", gp: 1 },
        ];
      return [];
    }),
}));
vi.mock("./dataVersion", () => ({
  requestedVersion: () => null,
  currentDataVersion: async () => "v1",
}));
vi.mock("./onoffRepo", () => ({ readTabReferences: async () => ({}) }));
vi.mock("./gameLogsRepo", () => ({ readVersion: async () => "v1" }));
vi.mock("./teamNames", () => ({
  decorateTeams: async (_q: unknown, _l: string, _s: number, rows: unknown) =>
    rows,
}));
vi.mock("./playerNames", () => ({
  readPlayerNames: async () => new Map(),
  applyPlayerNames: (rows: unknown) => rows,
  namedPicker: () => [],
}));

describe("playerStatsAnswer person slugs", () => {
  it("links by person, falls back to the season slug, null without identity", async () => {
    const { playerStatsAnswer } = await import("./playerStatsRepo");
    const { rows } = await playerStatsAnswer(
      "il",
      new URLSearchParams("season=2026"),
    );
    const slug = (pred: (r: (typeof rows)[number]) => boolean) =>
      rows.filter(pred).map((r) => r[".person_id"]);
    expect(slug((r) => r.player_id === 7)).toEqual(["5", "5"]);
    expect(slug((r) => r.is_multi_team_total === true)).toEqual(["5"]);
    expect(slug((r) => r.player_id === 8)).toEqual(["s2026-200"]);
    expect(slug((r) => r.player_id === 9)).toEqual([null]);
  });
});
