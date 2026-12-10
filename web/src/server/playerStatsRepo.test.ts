import { describe, expect, it, vi } from "vitest";

const sqls: unknown[][] = [];
vi.mock("./db", async (original) => ({
  ...(await original<typeof import("./db")>()),
  withSnapshot: async (_d: unknown, fn: (q: unknown) => Promise<unknown>) =>
    fn(async (sql: string, params: unknown[]) => {
      sqls.push([sql, params]);
      return /player_traditional_stats_mv/.test(sql)
        ? [
            { team_id: 1, player_id: 7, team_name: "A", Player: "X", gp: 1 },
            { team_id: 2, player_id: 8, team_name: "B", Player: "Y", gp: 1 },
          ]
        : [];
    }),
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

describe("playerStatsAnswer", () => {
  it("returns the league population whatever teams says", async () => {
    const { playerStatsAnswer } = await import("./playerStatsRepo");
    const all = await playerStatsAnswer("il", new URLSearchParams("season=2026"));
    const one = await playerStatsAnswer(
      "il",
      new URLSearchParams("season=2026&teams=1"),
    );
    expect(one.rows).toEqual(all.rows);
    expect(one.rows.map((r) => r.team_id)).toEqual([1, 2]);
    expect(one.meta.population).toBe("league");
    // No SQL carries the team filter.
    expect(JSON.stringify(sqls)).not.toMatch(/"1"/);
  });
});
