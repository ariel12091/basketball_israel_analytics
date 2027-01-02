// Faithful Tab 5 pipeline: app/R/server_tab5_traditional.R and helpers.R.
// Rank the full context population before narrowing the displayed players.
import { percentRank, type League, type Row } from "./gameLogs";
import { formatNumber } from "./format";
import { adaptiveBaseline } from "./onoff";
import {
  addUsagePct,
  cleanTsRows,
  normalizeTsRows,
  perGame,
  PLAYER_PLAY_COUNTS,
  tsAttempts,
} from "./playerStats";
import { rRound } from "./round";
import { applyStatFilters } from "./statFilters";
import type { StatFilter } from "../lib/tabQuery";
export type Identity = {
  team_id: number;
  player_id: number;
  identity_id: string;
  display_name: string;
};
export const PLAYER_MODES = [
  "Totals",
  "Per Game",
  "Per 60 Possessions",
  "Per 30 Minutes",
] as const;
export type PlayerMode = (typeof PLAYER_MODES)[number];
export const PLAYER_LABELS: Record<string, string> = {
  gp: "GP",
  poss_on_floor: "Poss On Floor",
  minutes: "Min",
  starts: "GS",
  pts: "PTS",
  dbl_dbl: "DD",
  reb: "REB",
  oreb: "OREB",
  dreb: "DREB",
  ast: "AST",
  stl: "STL",
  blk: "BLK",
  dfl: "DFL",
  tov: "TOV",
  tov_live: "Live TOV",
  tov_dead: "Dead TOV",
  ctov: "cTOV%",
  ast_tov: "AST/TOV",
  pf: "PF",
  fgm: "FGM",
  fga: "FGA",
  fg_pct: "FG%",
  fgm_ast_pct: "Assisted FG%",
  dunks: "Dunks",
  "2pm": "2PM",
  "2pa": "2PA",
  two_pct: "2P%",
  "3pm": "3PM",
  "3pa": "3PA",
  tp_pct: "3P%",
  tpa_rate: "3PA rate",
  ftm: "FTM",
  fta: "FTA",
  ft_pct: "FT%",
  ftr: "FTR",
  fd: "Fouls drawn",
  efg: "eFG%",
  ts: "TS%",
  usg_pct: "USG%",
  load: "Load",
  plus_minus: "+/-",
  // The player rating (docs/shared_definitions.md, "Player rating"; names by
  // the user 2026-12-25): the readers' pir, value and lev_value.
  pir: "PIR",
  value: "True PIR",
  lev_value: "True PIR (weighted)",
};
/** Header tooltips for the columns Shiny never had. */
export const PLAYER_TIPS: Record<string, string> = {
  starts: "Games started",
  dbl_dbl:
    "Double doubles: games with 10 or more in at least two of points, rebounds, assists, steals and blocks",
  tov_live: "Live-ball turnovers: the other team stole the ball",
  tov_dead:
    "Dead-ball turnovers: every turnover without a steal, such as a travel or a ball out of bounds",
  ctov: "Turnovers as a share of the player's true-shooting attempts, turnovers and assists",
  ast_tov: "Assists per turnover",
  pf: "Fouls committed",
  fd: "Fouls drawn",
  fgm_ast_pct: "Share of the player's made baskets that a teammate assisted",
  dunks: "Made dunks, alley-oops included",
  load: "Offensive load: true-shooting attempts, turnovers and assists per 100 possessions on the floor",
  plus_minus: "Points scored minus points allowed while on the floor",
  tpa_rate: "Share of field-goal attempts that are threes: 3PA / FGA",
  ftr: "Free-throw rate: free throws attempted per 100 field-goal attempts",
  pir: "Performance Index Rating, the box-score formula: points, rebounds, assists, steals, blocks and fouls drawn, minus missed shots, turnovers, shots blocked and fouls committed",
  value:
    "Points added above an average player in the same possessions: each play counts by how much it changed the expected score",
  lev_value:
    "True PIR with each play weighted by how much the game was on the line: close and late counts more, a blowout less",
};
/** Counts of games: whole in every display mode. */
const WHOLE: ReadonlySet<string> = new Set(["gp", "starts", "dbl_dbl"]);
/** Decimals a stat is shown with. */
export const playerDecimals = (id: string) =>
  WHOLE.has(id) ? 0 : id === "ast_tov" ? 2 : 1;
/** A stat as the table and the player page write it: +/- carries its sign. */
export function playerText(id: string, v: unknown): string {
  const s = formatNumber(v, playerDecimals(id));
  return id === "plus_minus" && Number(v) > 0 ? `+${s}` : s;
}
/** The Israeli feed alone records these. */
export const PLAYER_IL_ONLY: ReadonlySet<string> = new Set(["dfl", "dunks"]);
/** Stats where a low value is the good end. */
export const PLAYER_LOWER_IS_BETTER: ReadonlySet<string> = new Set([
  "tov",
  "tov_live",
  "tov_dead",
  "ctov",
  "pf",
]);
const COUNTS: string[] = [
  "pts",
  "reb",
  "oreb",
  "dreb",
  "ast",
  "stl",
  "blk",
  "dfl",
  "tov",
  "fgm",
  "fga",
  "2pm",
  "2pa",
  "3pm",
  "3pa",
  "ftm",
  "fta",
  ...PLAYER_PLAY_COUNTS,
  "pir",
  "value",
  "lev_value",
];
/** The table's column views: Main for leaders and rotations, one view per
 * theme (user 2027-01-02), All for everything. */
export const PLAYER_COLUMN_VIEWS = [
  "Main",
  "Shooting",
  "Playmaking",
  "Rebounds & defense",
  "Impact",
  "All",
] as const;
export type PlayerColumnView = (typeof PLAYER_COLUMN_VIEWS)[number];
const VIEW_STATS: Record<Exclude<PlayerColumnView, "All">, string[]> = {
  Main: [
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
  ],
  Shooting: [
    "pts",
    "fgm",
    "fga",
    "fg_pct",
    "fgm_ast_pct",
    "dunks",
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
  ],
  Playmaking: [
    "ast",
    "tov",
    "tov_live",
    "tov_dead",
    "ctov",
    "ast_tov",
    "usg_pct",
    "load",
  ],
  "Rebounds & defense": ["reb", "oreb", "dreb", "stl", "blk", "dfl", "pf"],
  Impact: ["starts", "dbl_dbl", "plus_minus", "pir", "value", "lev_value"],
};
/** `cols` URL value -> view; anything unknown is Main. */
export function parsePlayerColumnView(
  cols: string | null | undefined,
): PlayerColumnView {
  return (
    PLAYER_COLUMN_VIEWS.find((v) => playerColumnViewParam(v) === cols) ?? "Main"
  );
}
/** A view's `cols` URL value: its first word. */
export const playerColumnViewParam = (v: PlayerColumnView) =>
  v.split(" ")[0].toLowerCase();
/** The mode's base column (Poss/G, Min/G), shown right after Min. */
const baseColumn = (mode: PlayerMode) =>
  mode === "Per 60 Possessions"
    ? "base_poss_pg"
    : mode === "Per 30 Minutes"
      ? "base_min_pg"
      : null;
/** Ordered column ids of one view. All is the full table: every label in
 * PLAYER_LABELS order (DFL and dunks Israeli only), with the rate mode's Poss/G or
 * Min/G right after Min. */
export function playerViewColumns(
  view: PlayerColumnView,
  mode: PlayerMode,
  league: League,
): string[] {
  const base = baseColumn(mode);
  if (view !== "All")
    return [
      "team_name",
      "Player",
      "gp",
      "minutes",
      ...(base ? [base] : []),
      ...VIEW_STATS[view].filter(
        (id) => !PLAYER_IL_ONLY.has(id) || league === "il",
      ),
    ];
  const ids = ["team_name", "Player"];
  for (const id of Object.keys(PLAYER_LABELS)) {
    if (PLAYER_IL_ONLY.has(id) && league !== "il") continue;
    ids.push(id);
    // After Min in every view: the table draws Main and Shooting in All's
    // order, so the base column must sit where those views put it.
    if (id === "minutes" && base) ids.push(base);
  }
  return ids;
}
/** Counting columns get a lighter heat tint; the rates keep full strength. */
export const PLAYER_SOFT_HEAT: ReadonlySet<string> = new Set(COUNTS);
const SUMS = [
  "gp",
  "starts",
  "dbl_dbl",
  "fgm_ast",
  "poss_on_floor",
  "minutes",
  ...COUNTS.filter((c) => c !== "2pm" && c !== "2pa"),
];
const n = (v: unknown) => (v == null || v === "" ? NaN : Number(v));
const finite = (v: number) => (Number.isFinite(v) ? v : null);
const pct = (a: number, b: number) =>
  b > 0 ? finite(rRound((a / b) * 100, 1)) : null;
/** True-shooting attempts, turnovers and assists: the plays a player ended or
 * set up. */
const plays = (r: Row) => n(r.ts_att) + n(r.tov) + n(r.ast);
/** The ratios of docs/shared_definitions.md ("Player shot and ball ratios",
 * "Player counts from plays"): from a row's whole counts, before any mode
 * scales them. */
const ratios = (r: Row): Row => ({
  tov_dead: finite(n(r.tov) - n(r.tov_live)),
  ctov: pct(n(r.tov), plays(r)),
  load: pct(plays(r), n(r.poss_on_floor)),
  fgm_ast_pct: pct(n(r.fgm_ast), n(r.fgm)),
  ast_tov: n(r.tov) > 0 ? finite(rRound(n(r.ast) / n(r.tov), 2)) : null,
  tpa_rate: pct(n(r["3pa"]), n(r.fga)),
  ftr: pct(n(r.fta), n(r.fga)),
});
export const playerKey = (r: Row | Identity) => `${r.team_id}:${r.player_id}`;
export const playerPr = (label: string) =>
  `pr_${label.replace(/[^A-Za-z0-9]+/g, "_")}`;
/** ts_rate_threshold: keep R's 1-based type-7 interpolation and 1-keep_pct
 * arithmetic. Rounding this cutoff changes eligibility at an integer boundary. */
export function playerRateThreshold(possessions: number[]) {
  const s = possessions
    .filter((v) => Number.isFinite(v) && v > 0)
    .sort((a, b) => a - b);
  if (s.length < 120) return 0;
  const index = 1 + (s.length - 1) * (1 - 0.85),
    lo = Math.floor(index),
    hi = Math.ceil(index),
    h = index - lo;
  return (1 - h) * s[lo - 1] + h * s[hi - 1];
}
export const playerRk = (label: string) =>
  `rk_${label.replace(/[^A-Za-z0-9]+/g, "_")}`;
/** 1 + count of strictly better non-null values; ties share the better
 * position; null in, null out. */
export function positionRank(
  values: (number | null)[],
  lowerIsBetter: boolean,
): (number | null)[] {
  const present = values.filter((v): v is number => v != null);
  return values.map((v) =>
    v == null
      ? null
      : 1 + present.filter((o) => (lowerIsBetter ? o < v : o > v)).length,
  );
}
export function playerPopulation(raw: Row[], lookup: Identity[]): Row[] {
  let rows: Row[] = cleanTsRows(normalizeTsRows(raw)).map((r) => {
    const twoM = n(r.fgm) - n(r["3pm"]),
      twoA = n(r.fga) - n(r["3pa"]);
    return {
      ...r,
      "2pm": finite(twoM),
      "2pa": finite(twoA),
      two_pct: pct(twoM, twoA),
    };
  });
  rows = addUsagePct(rows);
  rows.sort(
    (a, b) =>
      n(b.pts) - n(a.pts) ||
      n(b.minutes) - n(a.minutes) ||
      String(a.team_name).localeCompare(String(b.team_name)) ||
      String(a.Player).localeCompare(String(b.Player)),
  );
  const byKey = new Map(lookup.map((r) => [playerKey(r), r]));
  // Every per-team row shows the lookup's name, which follows the display-name
  // owner. Twin: add_ts_multi_team_totals() in server_tab5_traditional.R.
  rows = rows.map((r) => ({
    ...r,
    Player: byKey.get(playerKey(r))?.display_name || r.Player,
    is_multi_team_total: false,
    ".identity_id": byKey.get(playerKey(r))?.identity_id ?? null,
  }));
  const groups = new Map<string, Row[]>();
  for (const r of rows)
    if (r[".identity_id"] != null) {
      const id = String(r[".identity_id"]);
      groups.set(id, [...(groups.get(id) ?? []), r]);
    }
  const totals: Row[] = [];
  for (const [id, parts] of groups) {
    if (new Set(parts.map((r) => r.team_id)).size < 2) continue;
    const name =
      byKey.get(playerKey(parts[0]))?.display_name || parts[0].Player;
    for (const r of parts) r.Player = name;
    const total: Row = {
      ...parts[0],
      team_id: null,
      player_id: null,
      team_name: "TOTAL",
      Player: name,
      is_multi_team_total: true,
      ".identity_id": id,
      // Row is scalar-typed; the team filter reads this list back.
      ".team_ids": [
        ...new Set(parts.map((r) => Number(r.team_id))),
      ] as unknown as number,
    };
    for (const c of SUMS) {
      const values = parts.map((r) => n(r[c])).filter(Number.isFinite);
      if (c in total)
        total[c] = values.length ? values.reduce((a, b) => a + b, 0) : null;
    }
    const m = n(total.fgm),
      a = n(total.fga),
      m3 = n(total["3pm"]),
      a3 = n(total["3pa"]);
    const attempts = parts.reduce((s, r) => s + tsAttempts(r), 0);
    const weighted = parts.filter(
      (r) => Number.isFinite(n(r.usg_pct)) && n(r.poss_on_floor) > 0,
    );
    Object.assign(total, {
      "2pm": finite(m - m3),
      "2pa": finite(a - a3),
      fg_pct: pct(m, a),
      two_pct: pct(m - m3, a - a3),
      tp_pct: pct(m3, a3),
      ft_pct: pct(n(total.ftm), n(total.fta)),
      efg: pct(m + 0.5 * m3, a),
      ts: pct(n(total.pts), 2 * attempts),
      ts_att: attempts,
      usg_pct: weighted.length
        ? rRound(
            weighted.reduce(
              (s, r) => s + n(r.usg_pct) * n(r.poss_on_floor),
              0,
            ) / weighted.reduce((s, r) => s + n(r.poss_on_floor), 0),
            1,
          )
        : null,
    });
    totals.push(total);
  }
  return [...rows, ...totals].map((r) => ({ ...r, ...ratios(r) }));
}
export function playerDisplay(
  population: Row[],
  lookup: Identity[],
  options: {
    mode: PlayerMode;
    players?: string[];
    minGp?: number;
    showIneligible?: boolean;
    /** The Player Stats page: rows too thin to be ranked count as ineligible
     * in every mode (user 2027-01-02), not only under the rate minimum. */
    hideUnranked?: boolean;
    filters?: StatFilter[];
    /** Narrows the shown rows after ranking; ranks stay league-wide. */
    teams?: number[];
  },
) {
  const teams = options.teams ?? [];
  // A TOTAL row stays under a team filter only when every one of its teams
  // is selected (then its sums are the selected teams' sums).
  const inTeams = (r: Row) =>
    !teams.length ||
    (r.is_multi_team_total === true
      ? (r[".team_ids"] as unknown as number[]).every((t) => teams.includes(t))
      : teams.includes(Number(r.team_id)));
  // Ranks (baseline, pr_*, rk_*) are league-wide; the rate threshold and the
  // min_gp ceiling follow the team-narrowed rows, as before ranking moved.
  const teamRows = population.filter(inTeams);
  const pop = teamRows.filter((r) => r.is_multi_team_total !== true);
  const poss = pop
    .map((r) => n(r.poss_on_floor))
    .filter((v) => Number.isFinite(v) && v > 0);
  const rate =
    options.mode === "Per 60 Possessions" || options.mode === "Per 30 Minutes";
  const baseline = adaptiveBaseline(
    population.map((r) => finite(n(r.poss_on_floor))),
  );
  const rateThreshold = playerRateThreshold(poss);
  const threshold = options.hideUnranked
    ? Math.max(baseline, rate ? rateThreshold : 0)
    : rateThreshold;
  const gated = rate || options.hideUnranked === true;
  let rows: Row[] = population.map((r) => ({
    ...r,
    total_poss: r.poss_on_floor,
    ".poss_rank_base": r.poss_on_floor,
    base_poss_pg: n(r.gp) > 0 ? finite(n(r.poss_on_floor) / n(r.gp)) : null,
    base_min_pg: n(r.gp) > 0 ? finite(n(r.minutes) / n(r.gp)) : null,
    rate_eligible: !gated || n(r.poss_on_floor) >= threshold,
  }));
  if (options.mode === "Per Game") rows = perGame(rows);
  else if (rate)
    rows = rows.map((r) => {
      const divisor = n(
          r[options.mode === "Per 30 Minutes" ? "minutes" : "poss_on_floor"],
        ),
        factor = options.mode === "Per 30 Minutes" ? 30 : 60;
      const out = { ...r };
      for (const c of [...COUNTS, "minutes", "poss_on_floor"])
        if (c in out)
          out[c] = divisor > 0 ? finite((n(r[c]) / divisor) * factor) : null;
      return out;
    });
  const rankCounts: Record<string, number> = {};
  let rankedPlayers = 0;
  for (const [c, label] of Object.entries(PLAYER_LABELS)) {
    if (["gp", "minutes", "poss_on_floor"].includes(c)) continue;
    const masked = rows.map((r) =>
      n(r[".poss_rank_base"]) >= baseline ? finite(n(r[c])) : null,
    );
    const pr = percentRank(masked);
    const rk = positionRank(masked, PLAYER_LOWER_IS_BETTER.has(c));
    rows.forEach((r, i) => {
      r[playerPr(label)] = pr[i];
      r[playerRk(label)] = rk[i];
    });
    rankCounts[label] = masked.filter((v) => v != null).length;
    if (c === "pts")
      rankedPlayers = masked.filter(
        (v, i) => v != null && rows[i].is_multi_team_total !== true,
      ).length;
  }
  const selected = options.players ?? [],
    identities = new Set(
      lookup
        .filter((r) => selected.includes(playerKey(r)))
        .map((r) => r.identity_id),
    );
  rows = rows.filter(
    (r) =>
      inTeams(r) &&
      (!selected.length ||
        (r.is_multi_team_total === true
          ? identities.has(String(r[".identity_id"]))
          : selected.includes(playerKey(r)))) &&
      (n(r.gp) || 0) >= (options.minGp ?? 1),
  );
  const ineligible = rows.filter((r) => !r.rate_eligible).length;
  // The page always shows players asked for by name.
  const showIneligible =
    options.showIneligible ||
    (options.hideUnranked === true && selected.length > 0);
  if (!showIneligible) rows = rows.filter((r) => r.rate_eligible);
  rows = applyStatFilters(rows, options.filters ?? []);
  const key = (r: Row, i: number) =>
    r[".identity_id"] == null ? `.row${i + 1}` : String(r[".identity_id"]);
  const scores = new Map<string, number>();
  rows.forEach((r, i) =>
    scores.set(
      key(r, i),
      Math.max(
        scores.get(key(r, i)) ?? -Infinity,
        Number.isNaN(n(r.pts)) ? -Infinity : n(r.pts),
      ),
    ),
  );
  rows = rows
    .map((r, i): Row => ({ ...r, ".group": key(r, i) }))
    .sort(
      (a, b) =>
        scores.get(String(b[".group"]))! - scores.get(String(a[".group"]))! ||
        String(a[".group"]).localeCompare(String(b[".group"])) ||
        Number(a.is_multi_team_total) - Number(b.is_multi_team_total) ||
        n(b.pts) - n(a.pts),
    );
  return {
    rows,
    threshold,
    /** The possession baseline below which a row gets no positions. */
    baseline,
    ineligible,
    rankCounts,
    /** Ranked players (non-TOTAL rows with a PTS position): the hint's N. */
    rankedPlayers,
    removed: showIneligible ? 0 : ineligible,
    maxGp: Math.max(1, ...teamRows.map((r) => n(r.gp)).filter(Number.isFinite)),
  };
}
/** The modes' short labels (the mode switch on Player Stats and the player
 * page). */
export const PLAYER_MODE_LABELS: Record<PlayerMode, string> = {
  Totals: "Totals",
  "Per Game": "Per game",
  "Per 60 Possessions": "Per 60 poss",
  "Per 30 Minutes": "Per 30 min",
};
/** The player page's stat groups, in order (design 2026-12-10); a new stat
 * group is one more entry. Keys are PLAYER_LABELS keys; DFL is Israeli only. */
export const PLAYER_GROUPS: { title: string; stats: string[] }[] = [
  { title: "Scoring", stats: ["pts", "usg_pct", "ts", "efg"] },
  {
    title: "Shooting",
    stats: [
      "fg_pct",
      "two_pct",
      "tp_pct",
      "ft_pct",
      "3pa",
      "tpa_rate",
      "fta",
      "ftr",
    ],
  },
  { title: "Playmaking", stats: ["ast", "tov", "ast_tov"] },
  { title: "Rebounding", stats: ["reb", "oreb", "dreb"] },
  { title: "Defense", stats: ["stl", "blk", "dfl"] },
];
