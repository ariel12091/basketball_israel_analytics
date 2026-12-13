import { describe, expect, it } from "vitest";
import { cacheHeaders } from "./api";
import { withSettledWpa, type GameflowPayload, type GameflowWpaPayload } from "./gameflowRepo";

const base = {
  players: [{ side: "own", player_key: "7", player: "SEVEN", wpa: null, wpaTop: [] }],
  wpaUnassigned: [],
  topPlayer: null,
  meta: { version: "v1", league: "il", game: 1, team: 2 },
} as unknown as GameflowPayload;
const row = { team_id: 2, player_id: 7, line: "player", wpa: 0.2, kind1: "steal", wpa1: 0.2, kind2: null, wpa2: null };
const url = new URL("https://x.test/api/v1/il/gameflow?game_id=1&team_id=2&v=v1");

describe("the whole Gameflow answer (API, chat)", () => {
  it("merges player WPA and may be cached for its version", () => {
    const wpa = { rows: [row], meta: { version: "v1", league: "il", game: 1 } } as unknown as GameflowWpaPayload;
    const full = withSettledWpa(base, { status: "fulfilled", value: wpa }, 2);
    expect(full.topPlayer).toMatchObject({ player: "SEVEN", wpa: 0.2 });
    expect(cacheHeaders(full, url)["Vercel-CDN-Cache-Control"]).toContain("immutable");
  });
  it("still answers when only the WPA read failed, and is never cached without it", () => {
    const full = withSettledWpa(base, { status: "rejected", reason: new Error("timeout") }, 2);
    expect(full.players).toEqual(base.players);
    expect(cacheHeaders(full, url)["Cache-Control"]).toBe("no-store");
  });
});
