// Tab inputs as URL state, shared by the server pages (first render) and the
// client components, so both build the same API request from the same URL.
import type { League } from "@/rules/gameLogs";
import ui from "@/data/shinyUi.json";
import seasonStarts from "@/data/seasonStarts.json";

export const CONTEXT_KEYS = [
  "view",
  "team",
  "teams",
  "start",
  "end",
  "own_starters",
  "opp_starters",
  "game_type",
  "phase",
  "opponents",
  "home_away",
  "outcome",
  "opp_rank_side",
  "opp_rank_n",
  "opp_rank_metric",
  "min_gn",
  "max_gn",
  "last_n",
  "stats",
] as const;
export type Query = Record<string, string>;
export type Patch = Record<string, string | null>;
export type SearchParams = Record<string, string | string[] | undefined>;

export const defaultSeason = (league: League) =>
  league === "il" ? ui.defaultGameYear : ui.euroDefaultSeason;

/** Every key of the tab with its default: what nuqs reads from the URL. */
export function queryDefaults(
  league: League,
  extra: Record<string, string> = {},
): Query {
  const q: Query = { season: defaultSeason(league) };
  for (const k of CONTEXT_KEYS) q[k] = k === "view" ? "summary" : "";
  return { ...q, ...extra };
}
/** The same query on the server, from the page's searchParams. */
export function queryFromSearch(
  league: League,
  sp: SearchParams,
  extra: Record<string, string> = {},
): Query {
  const q = queryDefaults(league, extra);
  for (const k of Object.keys(q)) {
    const v = sp[k];
    if (typeof v === "string" && v !== "") q[k] = v;
  }
  return q;
}

const BOUNDS = ui.seasonDateBounds as Record<
  string,
  { start: string; end: string }
>;
/** The full season: every game of it, pre-season included
 * (season_date_bounds_for_year() / euro_season_date_bounds()). The date
 * picker's range; not what a page shows by default (defaultDates()). */
export function seasonBounds(league: League, season: string | number) {
  const y = Number(season);
  if (league === "il")
    return (
      BOUNDS[String(season)] ?? { start: `${y - 1}-09-01`, end: `${y}-07-01` }
    );
  return { start: `${y}-09-01`, end: `${y + 1}-07-01` };
}

/** The dates a page and the API use when none are given, and the window the
 * season tables answer (R10). An Israeli season starts at its first
 * regular-season game, so the pre-season Winner Cup stays out of the default
 * pages; every game after that counts (user 2026-12-23). The database owns the
 * date (basketball_test.season_starts) and the season tables are built from
 * it; the nightly catalogue sync copies it to seasonStarts.json. The
 * pre-season stays reachable through the dates (seasonBounds()) or the Game
 * type chips, on the filtered path. EuroLeague has no pre-season. */
export function defaultDates(league: League, season: string | number) {
  const b = seasonBounds(league, season);
  const start =
    league === "il"
      ? (seasonStarts as Record<string, string>)[String(season)]
      : undefined;
  return start ? { start, end: b.end } : b;
}

/** The API parameters for the game context: complete starter bounds only,
 * league-specific keys only, plus `keep`. */
export function contextParams(
  query: Query,
  league: League,
  keep: string[] = [],
): URLSearchParams {
  const euro = league !== "il";
  const q = new URLSearchParams();
  for (const [key, value] of Object.entries(query)) {
    if (!value) continue;
    if (
      (key === "own_starters" || key === "opp_starters") &&
      !/^(gte|lte):[0-5]$/.test(value)
    )
      continue;
    if (euro && (key === "team" || key === "game_type")) continue;
    if (!euro && key === "phase") continue;
    if (
      !(CONTEXT_KEYS as readonly string[]).includes(key) &&
      key !== "season" &&
      !keep.includes(key)
    )
      continue;
    q.set(key, value);
  }
  return q;
}

export type StatFilter = { col: string; op: "ge" | "le"; value: number };
export function parseStats(value: string): StatFilter[] {
  try {
    const data = JSON.parse(value || "[]");
    return Array.isArray(data)
      ? data.filter(
          (f) =>
            f &&
            typeof f.col === "string" &&
            ["ge", "le"].includes(f.op) &&
            typeof f.value === "number" &&
            Number.isFinite(f.value),
        )
      : [];
  } catch {
    return [];
  }
}

/** The Game Logs request for a query (no opponent rank; stat filters and the
 * team key by league). */
export function gameLogsPath(league: League, query: Query): string {
  const q = contextParams(query, league);
  for (const k of ["opp_rank_side", "opp_rank_n", "opp_rank_metric"])
    q.delete(k);
  if (league === "il") q.delete("teams");
  return `/api/v1/${league}/game-logs?${q}`;
}

/** The On/Off request: the game context and the view (inventory ON-02/ON-03).
 * Teams travel too: the filtered Summary path filters them in SQL. */
export function onoffPath(league: League, query: Query): string {
  const q = contextParams(query, league);
  q.delete("team");
  q.delete("stats");
  if (query.view && query.view !== "summary") q.set("view", query.view);
  else q.delete("view");
  return `/api/v1/${league}/onoff?${q}`;
}

export const LINEUP_QUERY_DEFAULTS = {
  size: "5",
  min_poss: "20",
  players_on: "",
  players_any: "",
  players_off: "",
  any_count: "1",
  any_exact: "false",
  clutch: "false",
  clutch_margin: "5",
  clutch_status: "all",
  clutch_minutes: "5",
  ot_margin: "false",
};
export const TEAM_QUERY_DEFAULTS = {
  clutch: "false",
  clutch_margin: "5",
  clutch_status: "all",
  clutch_minutes: "5",
  ot_margin: "false",
  side: "offense",
  display: "per_game",
};
export const PLAYER_QUERY_DEFAULTS = {
  ...TEAM_QUERY_DEFAULTS,
  view: "Per Game",
  cols: "main",
  ranks: "",
  players: "",
  min_gp: "1",
  show_ineligible: "false",
};
/** The keys whose values belong to one season: Player Stats' season switch
 * clears them, and the player page applies them only to the season the link
 * came from (`from`), except opponents, which it carries to every season by
 * club (server/clubSeasons.ts). */
export const SEASON_SCOPED_KEYS = [
  "start",
  "end",
  "teams",
  "players",
  "opponents",
  "phase",
  "min_gn",
  "max_gn",
  "last_n",
] as const;
/** The player page's query: Player Stats' keys plus `from`, the season the
 * link came from (page only; never sent to the Player Stats reader). */
export const PLAYER_PAGE_QUERY_DEFAULTS = { ...PLAYER_QUERY_DEFAULTS, from: "" };
/** A player's page for the table's query, opened from `originSeason`. Keys
 * left at the page's default are omitted. */
export function playerPagePath(
  league: League,
  slug: string,
  query: Query,
  originSeason: string,
): string {
  const defaults: Record<string, string> = PLAYER_QUERY_DEFAULTS;
  const q = new URLSearchParams();
  for (const [k, v] of Object.entries(query))
    if (v && k !== "from" && v !== defaults[k]) q.set(k, v);
  q.set("from", originSeason);
  return `/${league}/players/${encodeURIComponent(slug)}?${q}`;
}
/** The player page's URL state: the API's keys plus the page's own,
 * `season_sel` (the season the profile shows; never sent to the API). */
export const PLAYER_PAGE_CLIENT_DEFAULTS = {
  ...PLAYER_PAGE_QUERY_DEFAULTS,
  season_sel: "",
};
/** Keys the page keeps to itself: its profile season and column view, and
 * the table's own state, which the page answer never applies (ranks are
 * league-wide; the page always shows the person, every row). */
const PLAYER_PAGE_LOCAL = new Set([
  "season",
  "season_sel",
  "cols",
  "ranks",
  "teams",
  "players",
  "min_gp",
  "show_ineligible",
  "stats",
]);
/** The player page's API request for its URL state: keys at their default
 * and the page's own keys are left out, so switching the profile season or
 * the columns never refetches. */
export function playerPageApiPath(
  league: League,
  slug: string,
  query: Query,
): string {
  const defaults = queryDefaults(league, PLAYER_PAGE_QUERY_DEFAULTS);
  const q = new URLSearchParams();
  for (const [k, v] of Object.entries(query))
    if (v && k in defaults && !PLAYER_PAGE_LOCAL.has(k) && v !== defaults[k])
      q.set(k, v);
  return `/api/v1/${league}/player/${encodeURIComponent(slug)}?${q}`;
}
/** Player Stats with the page's query, on `season`. */
export function playerStatsBackPath(
  league: League,
  query: Query,
  season: string,
): string {
  const defaults = queryDefaults(league, PLAYER_QUERY_DEFAULTS);
  const q = new URLSearchParams({ season });
  for (const [k, v] of Object.entries(query))
    if (v && k !== "season" && k in defaults && v !== defaults[k]) q.set(k, v);
  return `/${league}/player-stats?${q}`;
}
export function playerStatsPath(league: League, query: Query): string {
  const q = contextParams(query, league);
  for (const k of [
    "view",
    "cols",
    "ranks",
    "team",
    // Ranks are league-wide: the team filter narrows the finished table only.
    "teams",
    "stats",
    "own_starters",
    "opp_starters",
  ])
    q.delete(k);
  for (const k of [
    "clutch",
    "clutch_margin",
    "clutch_status",
    "clutch_minutes",
    "ot_margin",
  ])
    if (query[k]) q.set(k, query[k]);
  return `/api/v1/${league}/player-stats?${q}`;
}
export function teamRatingsPath(league: League, query: Query): string {
  const q = contextParams(query, league);
  q.delete("stats");
  if (league === "il") {
    q.delete("teams");
    q.delete("team");
  } else if (query.teams) q.set("teams", query.teams);
  for (const k of Object.keys(TEAM_QUERY_DEFAULTS))
    if (query[k]) q.set(k, query[k]);
  return `/api/v1/${league}/team-ratings?${q}`;
}
/** Team/player/possession/stat filters stay local, after league-wide ranks. */
export function lineupsPath(league: League, query: Query): string {
  const q = contextParams(query, league);
  for (const k of ["team", "teams", "stats"]) q.delete(k);
  for (const k of [
    "size",
    "clutch",
    "clutch_margin",
    "clutch_status",
    "clutch_minutes",
    "ot_margin",
  ])
    if (query[k]) q.set(k, query[k]);
  return `/api/v1/${league}/lineups?${q}`;
}
/** A lineup's game log under the table's game-level filters. Clutch and
 * starters change numbers inside a game, which the log cannot follow, so they
 * stay out (server/lineupGamesRepo.ts `contextGames`). */
export function lineupGamesPath(
  league: League,
  query: Query,
  team: string,
  hash: string,
  view: string,
): string {
  const q = contextParams(query, league);
  for (const k of ["team", "teams", "stats", "own_starters", "opp_starters"])
    q.delete(k);
  q.set("team", team);
  q.set("hash", hash);
  q.set("view", view);
  return `/api/v1/${league}/lineup-games?${q}`;
}
/** True when a filter the game log cannot apply is set: its numbers are
 * then the lineup's whole games. */
export function lineupLogWholeGame(query: Query): boolean {
  return (
    query.clutch === "true" ||
    /^(gte|lte):[0-5]$/.test(query.own_starters ?? "") ||
    /^(gte|lte):[0-5]$/.test(query.opp_starters ?? "")
  );
}
/** The Lineups page's own state on top of the population address: the server
 * filters by team/players, applies the auto (`auto`) or slider minimum and
 * the stat filters, and returns only the table (server/lineupsApi.ts). */
export function lineupsPagePath(
  league: League,
  query: Query,
  auto: boolean,
): string {
  const q = new URLSearchParams(lineupsPath(league, query).split("?")[1]);
  for (const k of [
    "team",
    "players_on",
    "players_any",
    "players_off",
    "any_count",
    "any_exact",
    "stats",
  ])
    if (query[k]) q.set(k, query[k]);
  if (auto) q.set("auto", "true");
  else q.set("min_poss", query.min_poss);
  return `/api/v1/${league}/lineups?${q}`;
}
