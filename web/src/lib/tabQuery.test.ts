import { describe, it, expect } from "vitest";
import {
  PLAYER_PAGE_CLIENT_DEFAULTS,
  PLAYER_QUERY_DEFAULTS,
  playerPageApiPath,
  playerStatsBackPath,
  playerStatsPath,
  queryDefaults,
} from "./tabQuery";
describe("playerStatsPath", () => {
  it("never sends the column view to the API", () => {
    const path = playerStatsPath("il", {
      ...PLAYER_QUERY_DEFAULTS,
      season: "2026",
      cols: "shooting",
    });
    expect(path).not.toContain("cols=");
    expect(path).toContain("/api/v1/il/player-stats?");
  });
  it("never sends the ranks switch to the API", () => {
    const path = playerStatsPath("il", {
      ...PLAYER_QUERY_DEFAULTS,
      season: "2026",
      ranks: "1",
    });
    expect(path).not.toContain("ranks=");
    expect(PLAYER_QUERY_DEFAULTS.ranks).toBe("");
  });
  it("never sends the team filter to the API (ranks are league-wide)", () => {
    const path = playerStatsPath("il", {
      ...PLAYER_QUERY_DEFAULTS,
      season: "2026",
      teams: "3,4",
    });
    expect(path).not.toContain("teams=");
    expect(path).toBe(
      playerStatsPath("il", { ...PLAYER_QUERY_DEFAULTS, season: "2026" }),
    );
  });
  it("defaults the column view to main", () => {
    expect(PLAYER_QUERY_DEFAULTS.cols).toBe("main");
  });
});
describe("player page paths", () => {
  const page = (extra: Record<string, string>) => ({
    ...queryDefaults("il", PLAYER_PAGE_CLIENT_DEFAULTS),
    ...extra,
  });
  it("the API path drops the page's own keys and defaults", () => {
    expect(
      playerPageApiPath(
        "il",
        "5",
        page({
          season: "2027",
          season_sel: "2026",
          cols: "all",
          ranks: "1",
          teams: "3",
          players: "3:7",
          min_gp: "5",
          show_ineligible: "true",
          stats: "[]",
          from: "2027",
          last_n: "5",
          view: "Totals",
        }),
      ),
    ).toBe("/api/v1/il/player/5?view=Totals&last_n=5&from=2027");
    expect(playerPageApiPath("euroleague", "s2027-12", page({}))).toBe(
      "/api/v1/euroleague/player/s2027-12?",
    );
  });
  it("switching the profile season or the columns keeps the API path", () => {
    const base = page({ from: "2027", clutch: "true" });
    const a = playerPageApiPath("il", "5", base);
    expect(playerPageApiPath("il", "5", { ...base, season_sel: "2025" })).toBe(a);
    expect(playerPageApiPath("il", "5", { ...base, cols: "shooting" })).toBe(a);
  });
  it("the back link is Player Stats with the same query on the given season", () => {
    expect(
      playerStatsBackPath(
        "il",
        page({ season_sel: "2026", from: "2027", last_n: "5", cols: "all", view: "Per Game" }),
        "2027",
      ),
    ).toBe("/il/player-stats?season=2027&last_n=5&cols=all");
  });
});

