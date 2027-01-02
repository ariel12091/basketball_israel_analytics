import "server-only";
// The player page's answer: one person's rows in every season he played in
// the league, each ranked by the Player Stats table's own rules
// (playerDisplay() on that season's league population, read through the
// table's cached playerStatsAnswer), plus that season's On/Off rows from the
// On/Off tab's own answer. No number is derived here.
import type { League, Row } from "../rules/gameLogs";
import { parsePersonSlug, personSlug } from "../rules/playerPerson";
import {
  playerDisplay,
  type Identity,
  type PlayerMode,
} from "../rules/playerStatsTable";
import { playerStatsPageOptions } from "../lib/pageState/playerStats";
import {
  onoffPath,
  PLAYER_PAGE_QUERY_DEFAULTS,
  playerStatsPath,
  SEASON_SCOPED_KEYS,
  type Query,
} from "../lib/tabQuery";
import { pageQuery, ParamError } from "./api";
import { Deadline, withSnapshot } from "./db";
import { onoffTable } from "../lib/pageState/onoff";
import { onoffAnswer } from "./onoffApi";
import { readClubSeasons } from "./clubSeasons";
import { ids } from "./contextParams";
import { readPersonSeasons } from "./personKeys";
import { readPlayerNames } from "./playerNames";
import { playerStatsAnswer } from "./playerStatsRepo";
import { VersionedCache } from "./versionedCache";

export type PlayerPageSeason = {
  season: number;
  /** Season-scoped keys applied (the origin season only). */
  scoped: Record<string, string>;
  /** The person's rows from playerDisplay(); TOTAL first when present. */
  rows: Row[];
  rankCounts: Record<string, number>;
  /** Rate-mode threshold, as the table. */
  threshold: number;
  /** adaptiveBaseline used for ranking. */
  baseline: number;
  /** One entry per team he played for that season, in his team rows'
   * order, each the On/Off tab's own rows for that (team, player). */
  onoff: { teams: PlayerPageOnOffTeam[] } | { unavailable: string };
  /** The season's filter choices (the Player Stats answer's references),
   * for the page's filter sheet. */
  refs: {
    teams: { id: number; name: string }[];
    rounds: number[];
    phases: string[];
    gameTypes: string[];
  };
};
export type PlayerPageOnOffTeam = {
  team_id: number;
  team_name: string;
  summary: Row | null;
  fourFactors: Row | null;
  /** The On/Off tab's tags on his row of its default table (onoffTable():
   * league-wide, auto bars), which need the whole population: `luck3pt` the
   * three-point luck when the "3PT luck" tag shows, else null; `smallSample`
   * the "small sample" tag. A row the default table hides has neither. */
  tags: PlayerPageOnOffTags;
};
export type PlayerPageOnOffTags = {
  luck3pt: number | null;
  smallSample: boolean;
};
export type PlayerPageAnswer = {
  person: {
    slug: string;
    name: string;
    nameHe: string | null;
    photo: string | null;
    heightM: number | null;
    position: string | null;
  };
  mode: PlayerMode;
  seasons: PlayerPageSeason[];
  meta: { league: League; version: string };
};

// Team and player choices (`teams`, `players`) are accepted but never apply
// on the page: ranks are league-wide and the page always shows the person.
// Without `from`, the season-scoped keys apply to no season.
const PAGE_IGNORED = new Set(["teams", "players"]);
const api = (path: string) => new URL(path, "http://page.local").searchParams;
const notFound = () => new ParamError("person", "Unknown player", 404);

/** The query one season is read with: the incoming query, season-scoped keys
 * only on the origin season (`from`), and the keys it applied. Opponents
 * apply to every season (user 2027-01-02), as that season's ids of the same
 * clubs (`opponents`); the page's filter chip names them once. */
export function seasonQuery(query: Query, season: number, opponents: number[]) {
  const origin = query.from === String(season);
  const out: Query = { ...query, season: String(season), from: "" };
  const scoped: Record<string, string> = {};
  for (const k of SEASON_SCOPED_KEYS) {
    if (k === "opponents") out[k] = opponents.join(",");
    else if (origin && query[k] && !PAGE_IGNORED.has(k)) scoped[k] = query[k];
    else out[k] = "";
  }
  return { query: out, scoped };
}

type Pair = { team_id: number; player_id: number; team_name: string };
const pairKey = (r: { team_id?: unknown; player_id?: unknown }) =>
  `${Number(r.team_id)}:${Number(r.player_id)}`;
/** On/Off's rows for the person: the On/Off tab's answer, one entry per team,
 * each picked by that team's (team, player). Clutch is a filter the On/Off
 * readers do not take; starters are one Player Stats does not take, so
 * neither box score nor On/Off applies them. */
async function onoffFor(
  league: League,
  query: Query,
  pairs: Pair[],
): Promise<PlayerPageSeason["onoff"]> {
  if (query.clutch === "true") return { unavailable: "clutch" };
  const q = {
    ...query,
    teams: "",
    stats: "",
    own_starters: "",
    opp_starters: "",
  };
  const [summary, ff] = await Promise.all(
    (["summary", "four_factors"] as const).map((view) =>
      onoffAnswer(league, api(onoffPath(league, { ...q, view }))),
    ),
  );
  const pick = (rows: Row[], p: Pair) =>
    rows.find((r) => pairKey(r) === pairKey(p)) ?? null;
  // The tags as the On/Off tab draws them: its default Summary table over
  // the whole league (the rule needs the league 3P% and the table's medians).
  const table = onoffTable(summary, { ...q, view: "summary" }).rows;
  const tags = (p: Pair): PlayerPageOnOffTags => {
    const r = pick(table, p);
    return {
      luck3pt:
        r?.luck_3pt_flag === true
          ? Number(r.luck_3pt_ours) + Number(r.luck_3pt_theirs)
          : null,
      smallSample: r?.sample_flag === true,
    };
  };
  return {
    teams: pairs.map((p) => {
      const s = pick(summary.rows, p);
      return {
        team_id: p.team_id,
        team_name: p.team_name || String(s?.team_name ?? ""),
        summary: s,
        fourFactors: pick(ff.rows, p),
        tags: tags(p),
      };
    }),
  };
}

async function build(
  league: League,
  slug: string,
  query: Query,
): Promise<PlayerPageAnswer> {
  const ref = parsePersonSlug(slug);
  if (!ref) throw notFound();
  const canonical = personSlug(ref);
  // Opponent ids are the origin season's; without `from` they name no season.
  const asked = query.from
    ? ids(new URLSearchParams({ opponents: query.opponents ?? "" }), "opponents")
    : [];
  const { seasons, opponents } = await withSnapshot(
    new Deadline(),
    async (q) => ({
      seasons: await readPersonSeasons(q, league, ref),
      opponents: await readClubSeasons(q, league, Number(query.from), asked),
    }),
  );
  if (!seasons.length) throw notFound();
  const out: PlayerPageSeason[] = [];
  const idents: Identity[][] = [];
  let mode: PlayerMode = "Per Game",
    version = "unknown";
  // One season at a time (its population, then its two On/Off views in
  // parallel): at most two reads in flight per page, whatever the career
  // length, so a long career queues behind no more than the pool size.
  for (const { season, identities } of seasons) {
    const { query: sq, scoped } = seasonQuery(
      query,
      season,
      opponents(season),
    );
    const mineIds = new Set(identities);
    const answer = await playerStatsAnswer(
      league,
      api(playerStatsPath(league, sq)),
    );
    const identityRows = answer.identities as Identity[];
    const options = playerStatsPageOptions(sq, answer.rows);
    const display = playerDisplay(answer.rows, identityRows, {
      ...options,
      players: [],
      minGp: 1,
      showIneligible: true,
      filters: [],
      teams: [],
    });
    mode = options.mode;
    if (version === "unknown") version = answer.meta.version;
    const rows = display.rows.filter((r) => r[".person_id"] === canonical);
    const mine = identityRows.filter((i) => mineIds.has(String(i.identity_id)));
    // A season slug names its season's identity; one that season never had
    // is an unknown player, not an empty page.
    if (ref.kind === "season" && !mine.length) throw notFound();
    // His teams in his team rows' order; teams no row survived the filters
    // for follow in the identities' order.
    const teamRows = rows.filter((r) => r.is_multi_team_total !== true);
    const pairs: Pair[] = [
      ...teamRows.map((r) => ({
        team_id: Number(r.team_id),
        player_id: Number(r.player_id),
        team_name: String(r.team_name ?? ""),
      })),
      ...mine
        .filter((i) => !teamRows.some((r) => pairKey(r) === pairKey(i)))
        .map((i) => ({
          team_id: Number(i.team_id),
          player_id: Number(i.player_id),
          team_name: "",
        })),
    ];
    const onoff = await onoffFor(league, sq, pairs);
    out.push({
      season,
      scoped,
      // The headline first: a traded player's TOTAL, then each team's row.
      rows: [
        ...rows.filter((r) => r.is_multi_team_total === true),
        ...rows.filter((r) => r.is_multi_team_total !== true),
      ],
      rankCounts: display.rankCounts,
      threshold: display.threshold,
      baseline: display.baseline,
      onoff,
      refs: {
        teams: answer.meta.teams ?? [],
        rounds: answer.meta.rounds ?? [],
        phases: answer.meta.phases ?? [],
        gameTypes: answer.meta.gameTypes ?? [],
      },
    });
    idents.push(mine);
  }
  // The header: the newest season he has an identity in.
  const at = idents.findIndex((i) => i.length > 0);
  const me = at >= 0 ? idents[at][0] : null;
  const names = me
    ? await withSnapshot(new Deadline(), (q) =>
        readPlayerNames(q, league, seasons[at].season),
      )
    : new Map();
  const owner = me
    ? names.get(`${Number(me.team_id)}:${Number(me.player_id)}`)
    : undefined;
  const firstRow = out.flatMap((s) => s.rows)[0];
  return {
    person: {
      slug: canonical,
      name: owner?.en ?? me?.display_name ?? String(firstRow?.Player ?? canonical),
      nameHe: owner?.he ?? null,
      photo: owner?.photo ?? null,
      heightM: owner?.height ?? null,
      position: owner?.position ?? null,
    },
    mode,
    seasons: out,
    meta: { league, version },
  };
}

const CACHE_IGNORED = [
  "teams",
  "players",
  "stats",
  "min_gp",
  "show_ineligible",
  "cols",
  "ranks",
  // Not an API key (pageQuery refuses it); listed for the page query.
  "season_sel",
];
const cache = new VersionedCache<PlayerPageAnswer>(
  32,
  (value) => value.meta.version,
);
/** The player page for a person slug and the page's query (Player Stats'
 * keys plus `from`). Unknown slug or no seasons: ParamError 404. */
export function playerPageAnswer(
  league: League,
  slug: string,
  search: URLSearchParams,
): Promise<PlayerPageAnswer> {
  const query = pageQuery(league, search, PLAYER_PAGE_QUERY_DEFAULTS);
  // Keys the page never reads: blank, so they neither split the cache nor
  // reach a reader.
  for (const k of CACHE_IGNORED) if (k in query) query[k] = "";
  const ref = parsePersonSlug(slug);
  if (!ref) return Promise.reject(notFound());
  // One entry per person whatever the slug's spelling ("007" is "7").
  return cache.get(league, JSON.stringify([personSlug(ref), query]), () =>
    build(league, slug, query),
  );
}
