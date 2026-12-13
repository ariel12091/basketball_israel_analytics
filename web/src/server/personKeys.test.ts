import { describe, expect, it, vi } from "vitest";
vi.mock("server-only", () => ({}));
import { readPersonKeys, readPersonSeasons } from "./personKeys";
import type { Query } from "./db";
const stub = (rows: unknown[]) => (async () => rows) as unknown as Query;
describe("readPersonKeys", () => {
  it("ambiguous identity is unlinked", async () => {
    const m = await readPersonKeys(
      stub([
        { identity_id: "10", person: 5, n: 1 },
        { identity_id: "11", person: 6, n: 2 },
      ]),
      "il",
      2027,
    );
    expect(m.get("10")).toBe(5);
    expect(m.has("11")).toBe(false);
  });
  it("EuroLeague maps the player id to itself", async () => {
    const m = await readPersonKeys(
      stub([{ player_id: 77 }]),
      "euroleague",
      2025,
    );
    expect(m.get("77")).toBe(77);
  });
});
describe("readPersonSeasons", () => {
  it("euro: newest first", async () => {
    const r = await readPersonSeasons(
      stub([{ season: 2023 }, { season: 2025 }]),
      "euroleague",
      { kind: "person", id: 77 },
    );
    expect(r.map((x) => x.season)).toEqual([2025, 2023]);
  });
  it("season ref is its own season", async () => {
    expect(
      await readPersonSeasons(stub([]), "il", {
        kind: "season",
        season: 2027,
        identity: "9",
      }),
    ).toEqual([{ season: 2027, identities: ["9"] }]);
  });
});
