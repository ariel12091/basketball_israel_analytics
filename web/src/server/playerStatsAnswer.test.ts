import { describe, expect, it, vi } from "vitest";

const sqls: unknown[][] = [];
vi.mock("./db", async (original) => ({
  ...(await original<typeof import("./db")>()),
  withSnapshot: async (_d: unknown, fn: (q: unknown) => Promise<unknown>) =>
    fn(async (sql: string, params: unknown[]) => {
      sqls.push([sql, params]);
      return /player_traditional/.test(sql)
        ? [
            { team_id: 1, player_id: 7, team_name: "A", Player: "X", gp: 1 },
            { team_id: 2, player_id: 8, team_name: "B", Player: "Y", gp: 1 },
          ]
        : [];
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

describe("playerStatsAnswer", () => {
  const reads = () =>
    sqls.filter(([sql]) => /player_traditional/.test(String(sql)));
  it("never sends teams to the readers, and shares one answer", async () => {
    const { playerStatsAnswer } = await import("./playerStatsRepo");
    // Mid-season dates force the filtered reader, which takes a team argument.
    const q = "season=2026&start=2025-12-01&end=2026-03-01";
    sqls.length = 0;
    const one = await playerStatsAnswer(
      "il",
      new URLSearchParams(`${q}&teams=1`),
    );
    expect(reads()).toHaveLength(1);
    const params = reads()[0][1] as unknown[];
    expect(String(reads()[0][0])).toMatch(/get_player_traditional_from_games/);
    // $4 is the team csv argument: null, with no team id in any form.
    expect(params[3]).toBeNull();
    expect(JSON.stringify(params)).not.toMatch(/\b1\b(?!\d)(?<!2026)/);
    const all = await playerStatsAnswer("il", new URLSearchParams(q));
    expect(reads()).toHaveLength(1); // same key: no new SQL
    expect(all).toBe(one);
    expect(one.rows.map((r) => r.team_id)).toEqual([1, 2]);
    expect(one.meta.population).toBe("league");
  });
});
