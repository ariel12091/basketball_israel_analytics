import { describe, it, expect, vi } from "vitest";
import { applyPlayerNames, readPlayerNames } from "./playerNames";
import type { Query } from "./db";

vi.mock("server-only", () => ({}));

const names = new Map([
  ["1:10", { en: "Owner Ten", he: "בעלים עשר" }],
  ["1:11", { en: "Owner Eleven", he: null }],
]);

describe("Player display name owner (D27)", () => {
  it("reads player_display_names_v for the Israeli league", async () => {
    const q = vi.fn(async (sql: string) => sql.includes("etl_full_last_success") ? [{ value: "v1" }] : [
      { team_id: 1, player_id: 10, name: "Owner Ten", name_he: "בעלים עשר", height_m: "2.03", position_en: "F" },
      { team_id: 1, player_id: 11, name: "Owner Eleven", name_he: " " },
      { team_id: 1, player_id: 12, name: null, name_he: null },
    ]) as unknown as Query & ReturnType<typeof vi.fn>;
    const m = await readPlayerNames(q as Query, "il", 2026);
    const nameCall = q.mock.calls.find((c) => String(c[0]).includes("player_display_names_v"))!;
    expect(nameCall[0]).toContain("basketball_test.player_display_names_v");
    expect(nameCall[1]).toEqual([2026]);
    expect([...m].map(([k, v]) => [k, { ...v, photo: undefined }])).toEqual([
      // basket.co.il's height and position ride along (lineup order).
      ["1:10", { en: "Owner Ten", he: "בעלים עשר", height: 2.03, position: "F", photo: undefined }],
      ["1:11", { en: "Owner Eleven", he: null, height: null, position: null, photo: undefined }],
    ]);
    // Cached per season: a second request does not re-read the view.
    await readPlayerNames(q as Query, "il", 2026);
    expect(q.mock.calls.filter((c) => String(c[0]).includes("player_display_names_v"))).toHaveLength(1);
  });

  it("reads EuroLeague profiles per competition, with no name to rename", async () => {
    const q = vi.fn(async (sql: string) => sql.includes("load_runs") ? [{ value: "e1" }] : [
      { team_id: 7, player_id: 70, height_m: "2.20", position_en: "C", headshot_url: "https://x/70.png" },
      { team_id: 7, player_id: 71, height_m: null, position_en: null, headshot_url: null },
    ]) as unknown as Query & ReturnType<typeof vi.fn>;
    const m = await readPlayerNames(q as Query, "eurocup", 2026);
    const call = q.mock.calls.find((c) => String(c[0]).includes("player_season_profiles"))!;
    expect(call[1]).toEqual([2026, "U"]);
    expect(m.get("7:70")).toEqual({ en: null, he: null, height: 2.2, position: "C", photo: "https://x/70.png" });
    const [row] = applyPlayerNames([{ team_id: 7, player_id: 70, player_name: "WALTER TAVARES" }], m);
    // The reader's spelling stays; the headshot rides along.
    expect(row).toMatchObject({ player_name: "WALTER TAVARES", player_photo: "https://x/70.png" });
    const [lineup] = applyPlayerNames(
      [{ team_id: 7, player_ids: "{70,71}", player_names_str: "WALTER TAVARES, A B" }],
      new Map([["7:70", { en: null, he: null, height: 2.2, position: "C" }], ["7:71", { en: null, he: null, height: 1.9, position: "G" }]]),
    );
    expect(lineup.player_names_str).toBe("A B, WALTER TAVARES");
  });

  it("lists a lineup's names shortest to tallest, the Hebrew list in the same order", () => {
    const sized = new Map([
      ["1:10", { en: "Tall", he: "גבוה", height: 2.1, position: "C", photo: "tall.jpg" }],
      ["1:11", { en: "Short", he: "נמוך", height: 1.85, position: "PG", photo: "short.jpg" }],
      ["1:12", { en: "Middle", he: "בינוני", height: 2.0, position: "F" }],
    ]);
    const [r] = applyPlayerNames(
      [
        {
          team_id: 1,
          player_ids: "{10,99,12,11}",
          player_names: ["a", "Roster Ninety", "c", "d"],
          player_names_str: "a, Roster Ninety, c, d",
          Players: "a, Roster Ninety, c, d",
          // eslint-disable-next-line @typescript-eslint/no-explicit-any
        } as any,
      ],
      sized,
    );
    expect(r.player_names).toEqual(["Short", "Middle", "Tall", "Roster Ninety"]);
    expect(r.player_names_str).toBe("Short, Middle, Tall, Roster Ninety");
    expect(r.Players).toBe("Short, Middle, Tall, Roster Ninety");
    // The headshots follow the names, with null where there is none.
    expect((r as Record<string, unknown>).player_photos).toEqual([
      "short.jpg",
      null,
      "tall.jpg",
      null,
    ]);
    // 99 has no owner name, so there is no full Hebrew list.
    expect(r.player_names_he_str).toBeUndefined();
    const [he] = applyPlayerNames(
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      [{ team_id: 1, player_ids: "{10,12,11}", player_names: [], player_names_str: "" } as any],
      sized,
    );
    expect(he.player_names_he_str).toBe("נמוך, בינוני, גבוה");
  });

  it("rebuilds lineup names in player_ids order, keeping unknown players", () => {
    const [r] = applyPlayerNames(
      [
        {
          team_id: 1,
          player_ids: "{11,99,10}",
          player_names: ["Roster Eleven", "Roster Ninety", "Roster Ten"],
          player_names_str: "Roster Eleven, Roster Ninety, Roster Ten",
          // eslint-disable-next-line @typescript-eslint/no-explicit-any
        } as any,
      ],
      names,
    );
    expect(r.player_names_str).toBe("Owner Eleven, Roster Ninety, Owner Ten");
    expect(r.player_names).toEqual([
      "Owner Eleven",
      "Roster Ninety",
      "Owner Ten",
    ]);
    // A Hebrew lineup name only when every player has one.
    expect(r.player_names_he_str).toBeUndefined();
  });

  it("gives a lineup its Hebrew names when all players have one", () => {
    const [r] = applyPlayerNames(
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      [{ team_id: 1, player_ids: "{10}", player_names: ["R"], player_names_str: "R", Players: "R" } as any],
      names,
    );
    expect(r.player_names_he_str).toBe("בעלים עשר");
    // The Lineups table's own column follows too.
    expect(r.Players).toBe("Owner Ten");
  });

  it("names On/Off, Compare and picker rows by (team, player)", () => {
    const rows = applyPlayerNames(
      [
        { team_id: 1, player_id: 10, "First Name": "R", "Last Name": "Ten" },
        { team_id: 1, player_id: 11, player_name: "Roster Eleven" },
        { team_id: 1, player_id: 10, name: "R Ten" },
        { team_id: 2, player_id: 10, name: "Other team" },
        { team_id: 1, player_id: 10, ppg: 3 },
      ],
      names,
    );
    expect(rows[0].Player).toBe("Owner Ten");
    expect(rows[0].name_he).toBe("בעלים עשר");
    expect(rows[1].player_name).toBe("Owner Eleven");
    expect(rows[1].name_he).toBeUndefined();
    expect(rows[2].name).toBe("Owner Ten");
    expect(rows[3]).toEqual({ team_id: 2, player_id: 10, name: "Other team" });
    expect(rows[4]).toEqual({ team_id: 1, player_id: 10, ppg: 3, name_he: "בעלים עשר" });
  });
});
