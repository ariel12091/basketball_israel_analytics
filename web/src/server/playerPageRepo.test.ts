import { describe, expect, it, vi } from "vitest";
import type { Row } from "../rules/gameLogs";
import type { Identity } from "../rules/playerStatsTable";

// One season's league population, built by the real playerPopulation() the
// way playerStatsAnswer builds it, with each row's person slug.
const SLUGS: Record<string, string> = {
  "100": "5",
  "300": "6",
  "200": "s2027-200",
  "400": "7",
};
const raw = (team: number, player: number, pts: number): Row => ({
  team_id: team,
  player_id: player,
  team_name: `T${team}`,
  Player: `P${player}`,
  gp: 10,
  minutes: 200,
  poss_on_floor: 400 + pts,
  pts,
  fgm: pts / 2.5,
  fga: pts / 1.2,
  "3pm": 4,
  "3pa": 12,
  ftm: 10,
  fta: 14,
  ts_att: pts / 1.1,
  usg_pct: 20,
  reb: 30,
  oreb: 10,
  dreb: 20,
  ast: pts / 4,
  stl: 5,
  blk: 3,
  dfl: 4,
  tov: 12,
});
const identity = (
  team_id: number,
  player_id: number,
  identity_id: string,
  display_name: string,
): Identity => ({ team_id, player_id, identity_id, display_name });
const SEASONS: Record<number, { raw: Row[]; identities: Identity[] }> = {
  2027: {
    raw: [
      raw(1, 7, 150),
      raw(1, 6, 90),
      raw(2, 6, 60),
      raw(2, 8, 120),
      raw(3, 9, 40),
    ],
    identities: [
      identity(1, 7, "100", "Alpha"),
      identity(1, 6, "300", "Traded"),
      identity(2, 6, "300", "Traded"),
      identity(2, 8, "200", "Beta"),
      identity(3, 9, "400", "Gamma"),
    ],
  },
  2026: {
    raw: [raw(2, 7, 80), raw(3, 9, 100)],
    identities: [identity(2, 7, "100", "Alpha"), identity(3, 9, "400", "Gamma")],
  },
};

const statsCalls: string[] = [];
const onoffCalls: string[] = [];
const onoffFails = { on: false };
// A whole On/Off population (summary view) for the tag test: twelve rows, so
// the tab's sample-size rule runs; (1, 7) has few off-court possessions and
// an extreme Net, (2, 8) a Net that rests on hot three-point shooting.
const onoffPopulation = { on: false };
const ooRow = (team: number, player: number, net: number, extra: Row = {}): Row => ({
  team_id: team,
  player_id: player,
  "ON Poss": 900,
  "OFF Poss": 900,
  "Net RTG Diff": net,
  pr_net: 0.5,
  off_on_fg3_made: 35,
  off_on_fg3_att: 100,
  off_off_fg3_made: 35,
  off_off_fg3_att: 100,
  def_on_fg3_made: 35,
  def_on_fg3_att: 100,
  def_off_fg3_made: 35,
  def_off_fg3_att: 100,
  ...extra,
});
const POPULATION: Row[] = [
  ooRow(1, 7, 30, { "OFF Poss": 20, off_off_fg3_att: 3, off_off_fg3_made: 1 }),
  ooRow(2, 8, 2, { off_on_fg3_made: 60 }),
  ...Array.from({ length: 10 }, (_, i) => ooRow(3, 20 + i, i - 5)),
];
vi.mock("./playerStatsRepo", async () => {
  const { playerPopulation } = await import("../rules/playerStatsTable");
  return {
    playerStatsAnswer: async (_league: string, s: URLSearchParams) => {
      statsCalls.push(s.toString());
      const season = SEASONS[Number(s.get("season"))];
      const rows = playerPopulation(season.raw, season.identities).map(
        (r): Row => ({
          ...r,
          ".person_id": SLUGS[String(r[".identity_id"])] ?? null,
        }),
      );
      return {
        rows,
        identities: season.identities,
        players: [],
        meta: { version: "v1", population: "league" },
      };
    },
  };
});
vi.mock("./onoffApi", async () => {
  const { ParamError } = await import("./paramError");
  return {
  onoffAnswer: async (_league: string, s: URLSearchParams) => {
    onoffCalls.push(s.toString());
    // A ParamError: the page must not turn it into "unavailable".
    if (onoffFails.on) throw new ParamError("view", "on/off read failed");
    const view = s.get("view") ?? "summary";
    if (onoffPopulation.on && view === "summary")
      return {
        rows: POPULATION,
        league3p: 0.35,
        meta: { version: "v1", view },
      };
    return {
      rows: [
        { team_id: 1, player_id: 7, off_on_poss: 300, view },
        { team_id: 2, player_id: 8, off_on_poss: 200, view },
        { team_id: 1, player_id: 6, off_on_poss: 250, view },
        { team_id: 2, player_id: 6, off_on_poss: 150, view },
      ],
      league3p: null,
      meta: { version: "v1" },
    };
  },
  };
});
vi.mock("./personKeys", () => ({
  readPersonKeys: async () => new Map(),
  readPersonSeasons: async (
    _q: unknown,
    _league: string,
    ref: { kind: string; id?: number; season?: number; identity?: string },
  ) =>
    ref.kind === "person" && ref.id === 5
      ? [
          { season: 2027, identities: ["100"] },
          { season: 2026, identities: ["100"] },
        ]
      : ref.kind === "person" && ref.id === 6
        ? [{ season: 2027, identities: ["300"] }]
        : ref.kind === "season"
          ? // As the real reader: the slug's own season and identity.
            [{ season: ref.season!, identities: [ref.identity!] }]
          : [],
}));
vi.mock("./db", async (original) => ({
  ...(await original<typeof import("./db")>()),
  // season_teams: 2027's 9 was 13 in 2026 (13 is another club by 2027's ids).
  withSnapshot: async (_d: unknown, fn: (q: unknown) => Promise<unknown>) =>
    fn(async (sql: string, params: unknown[] = []) =>
      sql.includes("season_teams o") && (params[1] as number[]).includes(9)
        ? [
            { game_year: 2026, team_id: 13 },
            { game_year: 2027, team_id: 9 },
          ]
        : [],
    ),
}));
vi.mock("./playerNames", async (original) => ({
  ...(await original<typeof import("./playerNames")>()),
  readPlayerNames: async () =>
    new Map([
      ["1:7", { en: "Alpha", he: "אלפא", height: 2.01, position: "F", photo: "a.png" }],
    ]),
}));
vi.mock("./dataVersion", async (original) => ({
  ...(await original<typeof import("./dataVersion")>()),
  requestedVersion: () => undefined,
  currentDataVersion: async () => "v1",
}));

const page = async (slug: string, q: string) =>
  (await import("./playerPageRepo")).playerPageAnswer(
    "il",
    slug,
    new URLSearchParams(q),
  );

describe("playerPageAnswer", () => {
  it("opponents reach every season as that season's ids of the same clubs", async () => {
    statsCalls.length = 0;
    onoffCalls.length = 0;
    const a = await page("5", "opponents=9,3&last_n=5&from=2027");
    const sent = (calls: string[], season: number) =>
      calls
        .map((c) => new URLSearchParams(c))
        .filter((c) => c.get("season") === String(season))
        .map((c) => c.get("opponents"));
    expect(sent(statsCalls, 2027)).toEqual(["9,3"]);
    expect(sent(statsCalls, 2026)).toEqual(["13"]);
    expect(sent(onoffCalls, 2026)).toEqual(["13", "13"]);
    expect(a.seasons.map((s) => s.scoped)).toEqual([{ last_n: "5" }, {}]);
  });
  it("a season none of the opponents played in matches no team, never all", async () => {
    statsCalls.length = 0;
    await page("5", "opponents=33&from=2027");
    expect(
      new URLSearchParams(
        statsCalls.find((c) => new URLSearchParams(c).get("season") === "2026"),
      ).get("opponents"),
    ).toBe("0");
  });
  it("season-scoped keys only on the origin season", async () => {
    statsCalls.length = 0;
    const a = await page("5", "last_n=5&from=2027&view=Per Game");
    const call = (season: number) =>
      statsCalls.find((c) => new URLSearchParams(c).get("season") === String(season))!;
    expect(new URLSearchParams(call(2027)).get("last_n")).toBe("5");
    expect(new URLSearchParams(call(2026)).get("last_n")).toBeNull();
    // `from` is the page's own key: it never reaches the table's cache key.
    for (const c of statsCalls) expect(new URLSearchParams(c).has("from")).toBe(false);
    expect(a.seasons.map((s) => s.season)).toEqual([2027, 2026]);
    expect(a.seasons[0].scoped).toEqual({ last_n: "5" });
    expect(a.seasons[1].scoped).toEqual({});
    expect(a.mode).toBe("Per Game");
    expect(a.person).toMatchObject({
      slug: "5",
      name: "Alpha",
      nameHe: "אלפא",
      photo: "a.png",
      heightM: 2.01,
      position: "F",
    });
    expect(a.seasons[0].onoff).toMatchObject({
      teams: [
        {
          team_id: 1,
          team_name: "T1",
          summary: { team_id: 1, player_id: 7, view: "summary" },
          fourFactors: { team_id: 1, player_id: 7, view: "four_factors" },
        },
      ],
    });
    // 2026: On/Off has no row for (2, 7): null, not an error.
    expect(a.seasons[1].onoff).toEqual({
      teams: [
        {
          team_id: 2,
          team_name: "T2",
          summary: null,
          fourFactors: null,
          tags: { luck3pt: null, smallSample: false },
        },
      ],
    });
    expect(typeof a.seasons[0].baseline).toBe("number");
    expect(a.seasons[0].rankCounts.PTS).toBeGreaterThan(0);
  });

  it("traded player: headline is TOTAL", async () => {
    const a = await page("6", "season=2027");
    const rows = a.seasons[0].rows;
    expect(rows).toHaveLength(3);
    expect(rows[0].is_multi_team_total).toBe(true);
    expect(rows.slice(1).map((r) => r.team_id).sort()).toEqual([1, 2]);
    // On/Off: one entry per team, in his team rows' order, none dropped.
    const onoff = a.seasons[0].onoff as { teams: { team_id: number; summary: Row | null; fourFactors: Row | null }[] };
    expect(onoff.teams.map((t) => t.team_id)).toEqual(rows.slice(1).map((r) => r.team_id));
    expect(onoff.teams).toHaveLength(2);
    for (const t of onoff.teams) {
      expect(t.summary).toMatchObject({ team_id: t.team_id, player_id: 6, view: "summary" });
      expect(t.fourFactors).toMatchObject({ team_id: t.team_id, player_id: 6, view: "four_factors" });
    }
  });

  it("starters never reach On/Off (Player Stats does not take them)", async () => {
    onoffCalls.length = 0;
    await page("5", "own_starters=gte:3&opp_starters=lte:2");
    expect(onoffCalls.length).toBeGreaterThan(0);
    for (const c of onoffCalls) {
      expect(new URLSearchParams(c).has("own_starters")).toBe(false);
      expect(new URLSearchParams(c).has("opp_starters")).toBe(false);
    }
  });

  it("an On/Off failure is an error, not an unavailable section", async () => {
    onoffFails.on = true;
    try {
      await expect(page("5", "home_away=home")).rejects.toThrow("on/off read failed");
    } finally {
      onoffFails.on = false;
    }
  });

  it("one cache entry per person, whatever the slug's spelling", async () => {
    statsCalls.length = 0;
    const a = await page("5", "outcome=win");
    const n = statsCalls.length;
    const b = await page("005", "outcome=win");
    expect(statsCalls.length).toBe(n);
    expect(b).toBe(a);
  });

  it("values equal the table", async () => {
    const { playerStatsPageAnswer } = await import("./pageAnswers");
    const a = await page("5", "from=2027&last_n=5");
    const table = await playerStatsPageAnswer(
      "il",
      new URLSearchParams("season=2027&last_n=5&players=1:7&show_ineligible=true"),
    );
    expect(table.rows).toHaveLength(1);
    expect(a.seasons[0].rows).toEqual(table.rows);
    expect(Object.keys(a.seasons[0].rows[0])).toEqual(
      expect.arrayContaining(["pr_PTS", "rk_PTS"]),
    );
  });

  it("On/Off tags equal the On/Off tab's own for his row in the whole table", async () => {
    const { onoffTable } = await import("../lib/pageState/onoff");
    onoffPopulation.on = true;
    try {
      const tab = onoffTable(
        { rows: POPULATION, league3p: 0.35, meta: { view: "summary" as const } },
        { view: "summary" },
      ).rows;
      const tabTags = (team: number, player: number) => {
        const r = tab.find((x) => x.team_id === team && x.player_id === player)!;
        return {
          luck3pt:
            r.luck_3pt_flag === true
              ? Number(r.luck_3pt_ours) + Number(r.luck_3pt_theirs)
              : null,
          smallSample: r.sample_flag === true,
        };
      };
      const seen: { luck3pt: number | null; smallSample: boolean }[] = [];
      for (const [slug, team, player] of [
        ["5", 1, 7],
        ["s2027-200", 2, 8],
      ] as const) {
        const a = await page(slug, "season=2027&home_away=away");
        const s0 = a.seasons.find((s) => s.season === 2027)!;
        const entry = (s0.onoff as { teams: { team_id: number; tags: unknown }[] }).teams.find(
          (t) => t.team_id === team,
        )!;
        expect(entry.tags, slug).toEqual(tabTags(team, player));
        seen.push(entry.tags as (typeof seen)[number]);
      }
      // The check can fail: one player carries each tag.
      expect(seen[0].smallSample).toBe(true);
      expect(seen[1].luck3pt).not.toBeNull();
    } finally {
      onoffPopulation.on = false;
    }
  });

  it("clutch: onoff unavailable", async () => {
    onoffCalls.length = 0;
    const a = await page("5", "clutch=true");
    for (const s of a.seasons) expect(s.onoff).toEqual({ unavailable: "clutch" });
    expect(onoffCalls).toEqual([]);
  });

  it("unknown slug", async () => {
    await expect(page("abc", "")).rejects.toMatchObject({ status: 404 });
    // A well-formed slug with no seasons is unknown too.
    await expect(page("999", "")).rejects.toMatchObject({ status: 404 });
  });

  it("a season slug whose identity has no row that season is unknown", async () => {
    // 200 played in 2027, not 2026; 999 never.
    await expect(page("s2026-200", "")).rejects.toMatchObject({ status: 404 });
    await expect(page("s2027-999", "")).rejects.toMatchObject({ status: 404 });
    expect((await page("s2027-200", "")).seasons).toHaveLength(1);
  });

  it("keys the page ignores do not split the cache", async () => {
    statsCalls.length = 0;
    const a = await page("5", "outcome=loss");
    const n = statsCalls.length;
    const b = await page(
      "5",
      "outcome=loss&teams=3&players=1:7&stats=%5B%5D&min_gp=5&show_ineligible=true&cols=all&ranks=1",
    );
    expect(statsCalls.length).toBe(n);
    expect(b).toBe(a);
  });

  it("a season with no rows under the filters stays, with no rows", async () => {
    const a = await page("6", "season=2027&from=2027&start=2026-06-01&end=2026-06-02");
    expect(a.seasons).toHaveLength(1);
    // The mock ignores dates; the season itself is kept whatever rows return.
    expect(a.seasons[0].scoped).toEqual({ start: "2026-06-01", end: "2026-06-02" });
  });
});

describe("playerPagePath", () => {
  it("carries the query and the origin season", async () => {
    const { playerPagePath } = await import("../lib/tabQuery");
    expect(
      playerPagePath(
        "il",
        "5",
        { season: "2027", last_n: "5", view: "Per Game", clutch: "false", teams: "" },
        "2027",
      ),
    ).toBe("/il/players/5?season=2027&last_n=5&from=2027");
  });
});
