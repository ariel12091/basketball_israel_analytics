import { describe, it, expect } from "vitest";
import {
  playerDisplay,
  playerPopulation,
  playerPr,
  playerRk,
  playerText,
  positionRank,
  playerRateThreshold,
  playerViewColumns,
  parsePlayerColumnView,
  playerColumnViewParam,
  PLAYER_COLUMN_VIEWS,
  playerKey,
  PLAYER_GROUPS,
  PLAYER_LABELS,
  PLAYER_TIPS,
  PLAYER_SOFT_HEAT,
  PLAYER_MODES,
  type Identity,
} from "./playerStatsTable";
import type { Row } from "./gameLogs";
const lookup: Identity[] = [
  {
    team_id: 1,
    player_id: 7,
    identity_id: "person",
    display_name: "Canonical Name",
  },
  {
    team_id: 2,
    player_id: 8,
    identity_id: "person",
    display_name: "Canonical Name",
  },
];
const row = (patch: Row): Row => ({
  team_id: 1,
  player_id: 7,
  team_name: "A",
  Player: "Provider Name",
  gp: 2,
  minutes: 40,
  poss_on_floor: 100,
  pts: 20,
  fgm: 8,
  fga: 16,
  "3pm": 2,
  "3pa": 6,
  ftm: 2,
  fta: 2,
  ts_att: 18,
  usg_pct: 20,
  reb: 8,
  oreb: 3,
  dreb: 5,
  ast: 4,
  stl: 2,
  blk: 1,
  dfl: 1,
  tov: 2,
  ...patch,
});
describe("Player Stats Tab 5 rules", () => {
  it("preserves R's floating cutoff at an integer possession boundary", () => {
    expect(
      playerRateThreshold(Array.from({ length: 321 }, (_, i) => i + 1)),
    ).toBeGreaterThan(49);
  });
  it("combines resolved identities with trip-based TS and possession-weighted USG", () => {
    const population = playerPopulation(
      [
        row({}),
        row({
          team_id: 2,
          player_id: 8,
          team_name: "B",
          poss_on_floor: 200,
          pts: 30,
          usg_pct: 35,
          ts_att: 20,
        }),
      ],
      lookup,
    );
    expect(population).toHaveLength(3);
    expect(population[0].Player).toBe("Canonical Name");
    expect(population[2]).toMatchObject({
      team_name: "TOTAL",
      gp: 4,
      pts: 50,
      poss_on_floor: 300,
      minutes: 80,
      usg_pct: 30,
      ts: 65.8,
      is_multi_team_total: true,
    });
    const shown = playerDisplay(population, lookup, {
      mode: "Per Game",
      players: ["1:7"],
    }).rows;
    expect(shown.map((r) => r.team_name)).toEqual(["A", "TOTAL"]);
    expect(shown[1].pts).toBe(12.5);
  });
  it("never joins unresolved players by name; team narrowing precedes TOTAL construction", () => {
    expect(
      playerPopulation([row({}), row({ team_id: 2, player_id: 8 })], []),
    ).toHaveLength(2);
    const pop = playerPopulation(
      [row({}), row({ team_id: 2, player_id: 8 })],
      lookup,
    );
    expect(
      playerDisplay(pop, lookup, { mode: "Totals", teams: [1] }).rows,
    ).toHaveLength(1);
  });
  it("AST/TOV, 3PA rate and FTR come from whole counts in every mode, TOTAL from summed counts", () => {
    const pop = playerPopulation(
      [
        row({ ast: 7, tov: 3, fga: 16, "3pa": 6, fta: 2 }),
        row({
          team_id: 2,
          player_id: 8,
          team_name: "B",
          ast: 1,
          tov: 3,
          fga: 4,
          "3pa": 4,
          fta: 8,
        }),
      ],
      lookup,
    );
    for (const mode of PLAYER_MODES) {
      const rows = playerDisplay(pop, lookup, {
        mode,
        showIneligible: true,
      }).rows;
      expect(rows.find((r) => r.team_name === "A")).toMatchObject({
        ast_tov: 2.33,
        tpa_rate: 37.5,
        ftr: 12.5,
      });
      expect(rows.find((r) => r.team_name === "TOTAL")).toMatchObject({
        ast_tov: 1.33,
        tpa_rate: 50,
        ftr: 50,
      });
    }
  });
  it("play counts: shares of whole counts, TOTAL from sums, game counts never scaled", () => {
    const part = {
      gp: 2,
      poss_on_floor: 100,
      fgm: 8,
      fga: 16,
      ast: 7,
      tov: 3,
      ts_att: 20,
      pts: 20,
      pf: 4,
      fd: 6,
      tov_live: 1,
      fgm_ast: 2,
      starts: 2,
      dbl_dbl: 1,
      dunks: 2,
      plus_minus: -4,
    };
    const pop = playerPopulation(
      [
        row(part),
        row({
          ...part,
          team_id: 2,
          player_id: 8,
          team_name: "B",
          ast: 1,
          ts_att: 10,
          tov: 9,
          plus_minus: 14,
        }),
      ],
      lookup,
    );
    for (const mode of PLAYER_MODES) {
      const rows = playerDisplay(pop, lookup, {
        mode,
        showIneligible: true,
      }).rows;
      expect(rows.find((r) => r.team_name === "A")).toMatchObject({
        ctov: 10,
        load: 30,
        fgm_ast_pct: 25,
        starts: 2,
        dbl_dbl: 1,
      });
      expect(rows.find((r) => r.team_name === "TOTAL")).toMatchObject({
        ctov: 24,
        load: 25,
        fgm_ast_pct: 25,
        starts: 4,
        dbl_dbl: 2,
      });
    }
    const game = playerDisplay(pop, lookup, { mode: "Per Game" }).rows;
    expect(game.find((r) => r.team_name === "TOTAL")).toMatchObject({
      tov_live: 0.5,
      tov_dead: 2.5,
      plus_minus: 2.5,
    });
  });
  it("whole-game counts are blank, not zero, inside a clutch window", () => {
    const pop = playerPopulation(
      [row({ starts: null, dbl_dbl: null, dunks: null, plus_minus: null })],
      [],
    );
    for (const mode of PLAYER_MODES) {
      const r = playerDisplay(pop, [], { mode, showIneligible: true }).rows[0];
      for (const id of ["starts", "dbl_dbl", "dunks", "plus_minus"])
        expect(r[id], `${mode} ${id}`).toBeNull();
    }
  });
  it("+/- is written with its sign", () => {
    expect(playerText("plus_minus", 12)).toBe("+12.0");
    expect(playerText("plus_minus", -3)).toBe("-3.0");
    expect(playerText("plus_minus", null)).toBe("");
    expect(playerText("starts", 4)).toBe("4");
  });
  it("a ratio with nothing to divide by is blank and unranked", () => {
    const pop = playerPopulation(
      [row({ tov: 0, fga: 0, fgm: 0, "3pa": 0, "3pm": 0 })],
      [],
    );
    const r = playerDisplay(pop, [], { mode: "Totals" }).rows[0];
    for (const id of ["ast_tov", "tpa_rate", "ftr"]) {
      expect(r[id]).toBeNull();
      expect(r[playerRk(PLAYER_LABELS[id])]).toBeNull();
    }
  });
  it("positionRank ties share the better position", () => {
    expect(positionRank([10, 20, 20, 5, null], false)).toEqual([
      3,
      1,
      1,
      4,
      null,
    ]);
    expect(positionRank([1, 3, 3], true)).toEqual([1, 2, 2]);
  });
  const league = () =>
    playerPopulation(
      [
        row({ pts: 10, tov: 5, poss_on_floor: 1000 }),
        row({ player_id: 9, pts: 30, tov: 1, poss_on_floor: 1000 }),
        row({
          team_id: 2,
          player_id: 10,
          pts: 20,
          tov: 3,
          poss_on_floor: 1000,
        }),
        row({
          team_id: 2,
          player_id: 11,
          pts: 25,
          tov: 2,
          poss_on_floor: 1000,
        }),
      ],
      [],
    );
  it("ranks are league-wide under a team filter", () => {
    const pop = league();
    const all = playerDisplay(pop, [], { mode: "Totals" }).rows;
    const t1 = playerDisplay(pop, [], { mode: "Totals", teams: [1] }).rows;
    expect(t1.map((r) => r.team_id)).toEqual([1, 1]);
    for (const r of t1) {
      const f = all.find((a) => a.player_id === r.player_id)!;
      expect(r[playerPr("PTS")]).toBe(f[playerPr("PTS")]);
      expect(r[playerRk("PTS")]).toBe(f[playerRk("PTS")]);
    }
  });
  it("positions agree with percentiles", () => {
    const rows = playerDisplay(league(), [], { mode: "Totals" }).rows;
    const byRk = [...rows].sort(
      (a, b) => Number(a[playerRk("PTS")]) - Number(b[playerRk("PTS")]),
    );
    const byPr = [...rows].sort(
      (a, b) => Number(b[playerPr("PTS")]) - Number(a[playerPr("PTS")]),
    );
    expect(byRk.map((r) => r.player_id)).toEqual(byPr.map((r) => r.player_id));
    const low = rows.find((r) => r.tov === 1)!;
    expect(low[playerRk("TOV")]).toBe(1);
  });
  it("rankCounts counts ranked rows", () => {
    const res = playerDisplay(league(), [], { mode: "Totals" });
    expect(res.rankCounts.PTS).toBe(
      res.rows.filter((r) => r[playerPr("PTS")] != null).length,
    );
  });
  it("below baseline: no position", () => {
    const pop = playerPopulation(
      [
        ...Array.from({ length: 30 }, (_, i) =>
          row({ player_id: i + 100, poss_on_floor: 1000 }),
        ),
        row({ player_id: 1, poss_on_floor: 1 }),
      ],
      [],
    );
    const r = playerDisplay(pop, [], { mode: "Totals" }).rows.find(
      (x) => x.player_id === 1,
    )!;
    expect(r[playerPr("PTS")]).toBeNull();
    expect(r[playerRk("PTS")]).toBeNull();
  });
  it("team filter after ranking keeps TOTAL only with two of its teams", () => {
    const pop = playerPopulation(
      [row({}), row({ team_id: 2, player_id: 8, team_name: "B" })],
      lookup,
    );
    const one = playerDisplay(pop, lookup, { mode: "Totals", teams: [1] }).rows;
    expect(one.map((r) => r.team_name)).toEqual(["A"]);
    const both = playerDisplay(pop, lookup, {
      mode: "Totals",
      teams: [1, 2],
    }).rows;
    expect(both.map((r) => r.team_name).sort()).toEqual(["A", "B", "TOTAL"]);
  });
  it("team filter: rate threshold and min_gp ceiling come from the team, ranks stay league-wide", () => {
    // 120 league rows (threshold > 0 league-wide), one team of 15 (< 120
    // rows: threshold 0, as before ranking went league-wide).
    const pop = playerPopulation(
      Array.from({ length: 120 }, (_, i) =>
        row({
          team_id: i < 15 ? 1 : 2 + (i % 7),
          player_id: i + 1,
          poss_on_floor: 10 + i * 10,
          gp: i < 15 ? 3 : 9,
          pts: i,
        }),
      ),
      [],
    );
    // showIneligible: the team's rows are below the league threshold.
    const all = playerDisplay(pop, [], {
      mode: "Per 60 Possessions",
      showIneligible: true,
    });
    expect(all.threshold).toBeGreaterThan(0);
    expect(all.maxGp).toBe(9);
    const t1 = playerDisplay(pop, [], {
      mode: "Per 60 Possessions",
      teams: [1],
    });
    expect(t1.threshold).toBe(0);
    expect(t1.maxGp).toBe(3);
    expect(t1.ineligible).toBe(0);
    expect(t1.rows).toHaveLength(15);
    for (const r of t1.rows) {
      const f = all.rows.find((a) => a.player_id === r.player_id)!;
      expect(r[playerPr("PTS")]).toBe(f[playerPr("PTS")]);
      expect(r[playerRk("PTS")]).toBe(f[playerRk("PTS")]);
    }
  });
  it("team filter keeps TOTAL only when every one of its teams is selected", () => {
    const lk: Identity[] = [1, 2, 3].map((t) => ({
      team_id: t,
      player_id: 7 + t,
      identity_id: "p3",
      display_name: "Three Teams",
    }));
    const pop = playerPopulation(
      [1, 2, 3].map((t) =>
        row({ team_id: t, player_id: 7 + t, team_name: `T${t}` }),
      ),
      lk,
    );
    const two = playerDisplay(pop, lk, { mode: "Totals", teams: [1, 2] }).rows;
    expect(two.map((r) => r.team_name).sort()).toEqual(["T1", "T2"]);
    const three = playerDisplay(pop, lk, {
      mode: "Totals",
      teams: [1, 2, 3],
    }).rows;
    expect(three.map((r) => r.team_name).sort()).toEqual([
      "T1",
      "T2",
      "T3",
      "TOTAL",
    ]);
  });
  it("rankedPlayers counts ranked players, not TOTAL rows", () => {
    const pop = playerPopulation(
      [row({}), row({ team_id: 2, player_id: 8, team_name: "B" })],
      lookup,
    );
    const res = playerDisplay(pop, lookup, { mode: "Totals" });
    expect(res.rows.some((r) => r.is_multi_team_total === true)).toBe(true);
    expect(res.rankedPlayers).toBe(
      res.rows.filter(
        (r) => r.is_multi_team_total !== true && r[playerPr("PTS")] != null,
      ).length,
    );
    expect(res.rankedPlayers).toBe(2);
  });
  it("keeps percentages and actual sample sizes when scaling rate modes", () => {
    const population = playerPopulation([row({ fg_pct: 50 })], []);
    expect(
      playerDisplay(population, [], { mode: "Per 60 Possessions" }).rows[0],
    ).toMatchObject({
      pts: 12,
      minutes: 24,
      poss_on_floor: 60,
      total_poss: 100,
      base_poss_pg: 50,
      fg_pct: 50,
    });
    expect(
      playerDisplay(population, [], { mode: "Per 30 Minutes" }).rows[0],
    ).toMatchObject({
      pts: 15,
      minutes: 30,
      poss_on_floor: 75,
      base_min_pg: 20,
    });
    expect(playerDisplay(population, [], { mode: "Totals" }).rows[0].pts).toBe(
      20,
    );
  });
  it("ranks the full population before player/GP/stat narrowing", () => {
    const population = playerPopulation(
      [
        row({ pts: 10, poss_on_floor: 1000 }),
        row({ player_id: 9, pts: 30, poss_on_floor: 1000 }),
        row({ player_id: 10, pts: 20, poss_on_floor: 1000 }),
      ],
      [],
    );
    const options = { mode: "Per Game" as const };
    const full = playerDisplay(population, [], options).rows;
    const narrowed = playerDisplay(population, [], {
      ...options,
      players: ["1:10"],
      filters: [{ col: "pts", op: "ge", value: 9 }],
    }).rows;
    expect(narrowed).toHaveLength(1);
    expect(narrowed[0][playerPr("PTS")]).toBe(0.5);
    expect(narrowed[0][playerPr("PTS")]).toBe(
      full.find((r) => r.player_id === 10)?.[playerPr("PTS")],
    );
  });
  it("hideUnranked: unranked rows are hidden in every mode, unless shown or asked for by name", () => {
    const population = Array.from({ length: 20 }, (_, i) =>
      row({
        player_id: i + 1,
        poss_on_floor: i < 5 ? 40 : 400 + i,
        pts: 50 - i,
      }),
    );
    for (const mode of PLAYER_MODES) {
      const o = { mode, hideUnranked: true };
      const d = playerDisplay(population, [], o);
      expect(d.threshold, mode).toBe(100);
      expect([d.ineligible, d.removed, d.rows.length], mode).toEqual([
        5, 5, 15,
      ]);
      for (const r of d.rows) expect(r[playerRk("PTS")], mode).not.toBeNull();
      expect(
        playerDisplay(population, [], { ...o, showIneligible: true }).rows,
      ).toHaveLength(20);
      expect(
        playerDisplay(population, [], {
          ...o,
          players: [playerKey(population[0])],
        }).rows,
      ).toHaveLength(1);
    }
    expect(playerDisplay(population, [], { mode: "Totals" }).rows).toHaveLength(
      20,
    );
  });
  it("trims the bottom 15% only for a rate population of at least 120, excluding totals", () => {
    const population = Array.from({ length: 120 }, (_, i) =>
      row({ player_id: i + 1, poss_on_floor: i + 1 }),
    );
    const hidden = playerDisplay(population, [], {
      mode: "Per 60 Possessions",
    });
    expect(hidden.threshold).toBeCloseTo(18.85);
    expect(hidden.ineligible).toBe(18);
    expect(hidden.rows).toHaveLength(102);
    expect(
      playerDisplay(population, [], {
        mode: "Per 60 Possessions",
        showIneligible: true,
      }).rows,
    ).toHaveLength(120);
    expect(
      playerDisplay(population.slice(1), [], { mode: "Per 60 Possessions" })
        .threshold,
    ).toBe(0);
  });
});
describe("player column views", () => {
  const MAIN = [
    "team_name",
    "Player",
    "gp",
    "minutes",
    "pts",
    "reb",
    "ast",
    "stl",
    "blk",
    "tov",
    "fg_pct",
    "tp_pct",
    "ft_pct",
    "ts",
    "usg_pct",
    "pir",
    "value",
    "lev_value",
  ];
  const SHOOTING = [
    "team_name",
    "Player",
    "gp",
    "minutes",
    "pts",
    "fgm",
    "fga",
    "fg_pct",
    "fgm_ast_pct",
    "2pm",
    "2pa",
    "two_pct",
    "3pm",
    "3pa",
    "tp_pct",
    "tpa_rate",
    "ftm",
    "fta",
    "ft_pct",
    "ftr",
    "fd",
    "efg",
    "ts",
  ];
  it("Main and Shooting list their columns in order", () => {
    expect(playerViewColumns("Main", "Per Game", "il")).toEqual(MAIN);
    expect(playerViewColumns("Shooting", "Per Game", "euroleague")).toEqual(
      SHOOTING,
    );
  });
  it("rate modes add the base column after Min", () => {
    expect(playerViewColumns("Main", "Per 60 Possessions", "il")[4]).toBe(
      "base_poss_pg",
    );
    expect(playerViewColumns("Shooting", "Per 30 Minutes", "il")[4]).toBe(
      "base_min_pg",
    );
    const totals = playerViewColumns("Main", "Totals", "il");
    expect(totals).not.toContain("base_poss_pg");
    expect(totals).not.toContain("base_min_pg");
  });
  it("All is every column, DFL Israeli only", () => {
    const il = playerViewColumns("All", "Per Game", "il");
    expect(il).toHaveLength(46);
    expect(il).toContain("dfl");
    expect(playerViewColumns("All", "Per Game", "euroleague")).not.toContain(
      "dfl",
    );
    expect(playerViewColumns("All", "Per 60 Possessions", "il")).toContain(
      "base_poss_pg",
    );
  });
  it("each view keeps All's order (the table draws views from it)", () => {
    for (const mode of PLAYER_MODES)
      for (const view of PLAYER_COLUMN_VIEWS) {
        const ids = playerViewColumns(view, mode, "il");
        expect(
          playerViewColumns("All", mode, "il").filter((id) => ids.includes(id)),
          `${view} ${mode}`,
        ).toEqual(ids);
      }
  });
  it("every stat has a theme tab, and a league never gets a column it lacks", () => {
    const themed = new Set(
      PLAYER_COLUMN_VIEWS.filter((v) => v !== "All").flatMap((v) =>
        playerViewColumns(v, "Totals", "il"),
      ),
    );
    expect(
      playerViewColumns("All", "Totals", "il").filter((id) => !themed.has(id)),
    ).toEqual(["poss_on_floor"]);
    for (const v of PLAYER_COLUMN_VIEWS)
      for (const id of ["dfl", "dunks"])
        expect(playerViewColumns(v, "Totals", "euroleague")).not.toContain(id);
  });
  it("parses cols, falling back to Main", () => {
    expect(parsePlayerColumnView("rebounds")).toBe("Rebounds & defense");
    expect(parsePlayerColumnView("foo")).toBe("Main");
    expect(parsePlayerColumnView(null)).toBe("Main");
    expect(parsePlayerColumnView("all")).toBe("All");
    for (const v of PLAYER_COLUMN_VIEWS)
      expect(parsePlayerColumnView(playerColumnViewParam(v))).toBe(v);
  });
  it("ratings scale like counts", () => {
    const population = playerPopulation(
      [
        row({
          gp: 2,
          poss_on_floor: 120,
          minutes: 60,
          pir: 20,
          value: 6,
          lev_value: 4,
        }),
      ],
      [],
    );
    for (const mode of [
      "Per Game",
      "Per 60 Possessions",
      "Per 30 Minutes",
    ] as const)
      expect(
        playerDisplay(population, [], { mode }).rows[0],
        mode,
      ).toMatchObject({ pir: 10, value: 3, lev_value: 2 });
    expect(
      playerDisplay(population, [], { mode: "Totals" }).rows[0],
    ).toMatchObject({ pir: 20, value: 6, lev_value: 4 });
  });
  it("a TOTAL row sums the ratings", () => {
    const rows = playerPopulation(
      [
        row({ pir: 12, value: 3, lev_value: 1.5 }),
        row({
          team_id: 2,
          player_id: 8,
          team_name: "B",
          pir: 5,
          value: -1,
          lev_value: 0.5,
        }),
      ],
      lookup,
    );
    expect(rows.find((r) => r.team_name === "TOTAL")).toMatchObject({
      pir: 17,
      value: 2,
      lev_value: 2,
    });
  });
  it("names the ratings PIR, True PIR and True PIR (weighted), each with a tooltip", () => {
    expect([
      PLAYER_LABELS.pir,
      PLAYER_LABELS.value,
      PLAYER_LABELS.lev_value,
    ]).toEqual(["PIR", "True PIR", "True PIR (weighted)"]);
    for (const id of ["pir", "value", "lev_value"])
      expect(PLAYER_TIPS[id]?.length, id).toBeGreaterThan(40);
  });
  it("soft heat covers counts, not rates", () => {
    expect(PLAYER_SOFT_HEAT.has("pts")).toBe(true);
    expect(PLAYER_SOFT_HEAT.has("ts")).toBe(false);
    expect(PLAYER_SOFT_HEAT.has("usg_pct")).toBe(false);
  });
});
describe("PLAYER_GROUPS", () => {
  it("are the page's five groups, every key a ranked label", () => {
    expect(PLAYER_GROUPS.map((g) => g.title)).toEqual([
      "Scoring",
      "Shooting",
      "Playmaking",
      "Rebounding",
      "Defense",
    ]);
    expect(PLAYER_GROUPS.flatMap((g) => g.stats)).toEqual([
      "pts",
      "usg_pct",
      "ts",
      "efg",
      "fg_pct",
      "two_pct",
      "tp_pct",
      "ft_pct",
      "3pa",
      "tpa_rate",
      "fta",
      "ftr",
      "ast",
      "tov",
      "ast_tov",
      "reb",
      "oreb",
      "dreb",
      "stl",
      "blk",
      "dfl",
    ]);
    for (const g of PLAYER_GROUPS)
      for (const k of g.stats) {
        expect(PLAYER_LABELS[k], k).toBeTruthy();
        expect(["gp", "minutes", "poss_on_floor"]).not.toContain(k);
      }
  });
});
