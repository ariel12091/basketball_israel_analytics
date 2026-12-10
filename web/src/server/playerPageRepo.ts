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
import { onoffAnswer } from "./onoffApi";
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
  onoff:
    | { summary: Row | null; fourFactors: Row | null }
    | { unavailable: string };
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

// Team and player choices never apply on the page: ranks are league-wide
// and the page always shows the person.
const PAGE_IGNORED = new Set(["teams", "players"]);
const api = (path: string) => new URL(path, "http://page.local").searchParams;
const notFound = () => new ParamError("person", "Unknown player", 404);

/** The query one season is read with: the incoming query, season-scoped keys
 * only on the origin season (`from`), and the keys it applied. */
export function seasonQuery(query: Query, season: number) {
  const origin = query.from === String(season);
  const out: Query = { ...query, season: String(season), from: "" };
  const scoped: Record<string, string> = {};
  for (const k of SEASON_SCOPED_KEYS) {
    if (origin && query[k] && !PAGE_IGNORED.has(k)) scoped[k] = query[k];
    else out[k] = "";
  }
  return { query: out, scoped };
}

/** On/Off's rows for the person: the On/Off tab's answer, picked by his
 * (team, player) pairs; with two teams, the team he was on the floor for
 * most. Clutch is a filter the On/Off readers do not take. */
async function onoffFor(
  league: League,
  query: Query,
  pairs: Set<string>,
): Promise<PlayerPageSeason["onoff"]> {
  if (query.clutch === "true") return { unavailable: "clutch" };
  const q = { ...query, teams: "", stats: "" };
  try {
    const [summary, ff] = await Promise.all(
      (["summary", "four_factors"] as const).map((view) =>
        onoffAnswer(league, api(onoffPath(league, { ...q, view }))),
      ),
    );
    const key = (r: Row) => `${Number(r.team_id)}:${Number(r.player_id)}`;
    const mine = (rows: Row[]) => rows.filter((r) => pairs.has(key(r)));
    const s =
      mine(summary.rows).sort(
        (a, b) => Number(b.off_on_poss ?? 0) - Number(a.off_on_poss ?? 0),
      )[0] ?? null;
    const f = mine(ff.rows);
    return {
      summary: s,
      fourFactors: (s ? f.find((r) => key(r) === key(s)) : f[0]) ?? null,
    };
  } catch (e) {
    if (e instanceof ParamError) return { unavailable: e.param };
    throw e;
  }
}

async function build(
  league: League,
  slug: string,
  query: Query,
): Promise<PlayerPageAnswer> {
  const ref = parsePersonSlug(slug);
  if (!ref) throw notFound();
  const canonical = personSlug(ref);
  const seasons = await withSnapshot(new Deadline(), (q) =>
    readPersonSeasons(q, league, ref),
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
    const { query: sq, scoped } = seasonQuery(query, season);
    const mineIds = new Set(identities);
    const answer = await playerStatsAnswer(
      league,
      api(playerStatsPath(league, sq)),
    );
    const identityRows = answer.identities as Identity[];
    const onoff = await onoffFor(
      league,
      sq,
      new Set(
        identityRows
          .filter((i) => mineIds.has(String(i.identity_id)))
          .map((i) => `${Number(i.team_id)}:${Number(i.player_id)}`),
      ),
    );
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
    });
    idents.push(identityRows.filter((i) => mineIds.has(String(i.identity_id))));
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
  return cache.get(league, JSON.stringify([slug, query]), () =>
    build(league, slug, query),
  );
}
