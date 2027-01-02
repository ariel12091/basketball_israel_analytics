// The player page's reading of its answer (server/playerPageRepo.ts): which
// season the profile shows, the profile's stat lines, the On/Off lines. No
// number is computed here: values, percentiles and positions are the
// answer's own (playerDisplay() for the box score, the On/Off tab's answer
// for On/Off); this only picks and labels them.
import type { League, Row } from "./gameLogs";
import { formatNumber } from "./format";
import {
  PLAYER_GROUPS,
  PLAYER_LABELS,
  PLAYER_IL_ONLY,
  PLAYER_LOWER_IS_BETTER,
  playerText,
  playerPr,
  playerRk,
} from "./playerStatsTable";

const n = (v: unknown) => (v == null || v === "" ? NaN : Number(v));
const pr = (v: unknown) => (Number.isFinite(n(v)) ? n(v) : null);

/** The profile's season: `season_sel`, else the season the link came from
 * (`from`), else the newest; only a season the answer holds. */
export function selectedSeason(
  seasons: { season: number }[],
  query: { season_sel?: string; from?: string },
): number | null {
  const have = (v?: string) =>
    v ? seasons.find((s) => String(s.season) === v)?.season : undefined;
  return (
    have(query.season_sel) ?? have(query.from) ?? seasons[0]?.season ?? null
  );
}

/** Below the ranking baseline: playerDisplay() gave the row no position
 * (no numeric rk_* field), the ranking's own verdict. */
export function belowBaseline(row: Row): boolean {
  return !Object.values(PLAYER_LABELS).some(
    (label) => typeof row[playerRk(label)] === "number",
  );
}

export type ProfileStat = {
  key: string;
  label: string;
  value: string;
  /** The row's league percentile, 0-1 (null: unranked). */
  pr: number | null;
  /** League position, 1 = best (null: unranked). */
  rank: number | null;
  /** Ranked players for this stat. */
  of: number;
  /** Lower is better (turnovers): the colours run the other way. */
  reverse: boolean;
  /** The bar's length, 0-1: the percentile read from the good end
   * (1 - pr for turnovers). */
  good: number | null;
};
/** PLAYER_GROUPS filled from one row of the answer. */
export function profileGroups(
  row: Row,
  rankCounts: Record<string, number>,
  league: League,
): { title: string; stats: ProfileStat[] }[] {
  return PLAYER_GROUPS.map((g) => ({
    title: g.title,
    stats: g.stats
      .filter((k) => !PLAYER_IL_ONLY.has(k) || league === "il")
      .map((key) => {
        const label = PLAYER_LABELS[key];
        const p = pr(row[playerPr(label)]),
          reverse = PLAYER_LOWER_IS_BETTER.has(key);
        return {
          key,
          label,
          value: playerText(key, row[key]),
          pr: p,
          rank: pr(row[playerRk(label)]),
          of: rankCounts[label] ?? 0,
          reverse,
          good: p == null ? null : reverse ? 1 - p : p,
        };
      }),
  }));
}

/** One chip per season-scoped filter applied to the season the link came
 * from; `date` formats an ISO date as the filter chips do (chipDate). */
export function scopedLabels(
  scoped: Record<string, string>,
  date: (iso: string) => string,
): string[] {
  const out: string[] = [];
  if (scoped.start || scoped.end)
    out.push(
      `Dates ${scoped.start ? date(scoped.start) : "…"} - ${scoped.end ? date(scoped.end) : "…"}`,
    );
  if (scoped.last_n) out.push(`Last ${scoped.last_n} games`);
  if (scoped.min_gn || scoped.max_gn)
    out.push(`GN ${scoped.min_gn || "…"}-${scoped.max_gn || "…"}`);
  if (scoped.opponents)
    out.push(`${scoped.opponents.split(",").filter(Boolean).length} opponents`);
  if (scoped.phase) out.push(`Phase ${scoped.phase}`);
  return out;
}

/** The On/Off lines the page shows, by the On/Off answer's own columns and
 * percentile fields (OnOffTables.tsx summaryColumns / FF_HEAT); `reverse`:
 * a high percentile is the bad end. */
export type OnOffLine = {
  key: string;
  label: string;
  prKey: string;
  reverse: boolean;
  digits: number;
  signed?: boolean;
};
export const ONOFF_SUMMARY_LINES: { title: string; lines: OnOffLine[] }[] = [
  {
    title: "On court",
    lines: [
      {
        key: "Off ON PPP",
        label: "ORtg",
        prKey: "pr_off_on",
        reverse: false,
        digits: 1,
      },
      {
        key: "Def ON PPP",
        label: "DRtg",
        prKey: "pr_def_on_inv",
        reverse: false,
        digits: 1,
      },
      {
        key: "On Net RTG",
        label: "Net",
        prKey: "pr_on_net",
        reverse: false,
        digits: 2,
        signed: true,
      },
    ],
  },
  {
    title: "Off court",
    lines: [
      {
        key: "Off OFF PPP",
        label: "ORtg",
        prKey: "pr_off_off",
        reverse: false,
        digits: 1,
      },
      {
        key: "Def OFF PPP",
        label: "DRtg",
        prKey: "pr_def_off_inv",
        reverse: false,
        digits: 1,
      },
      {
        key: "Off Net RTG",
        label: "Net",
        prKey: "pr_off_net",
        reverse: false,
        digits: 2,
        signed: true,
      },
    ],
  },
];
export const ONOFF_NET_DIFF: OnOffLine = {
  key: "Net RTG Diff",
  label: "Net diff",
  prKey: "pr_net",
  reverse: false,
  digits: 2,
  signed: true,
};
export const ONOFF_FF_LINES: { title: string; lines: OnOffLine[] }[] = [
  {
    title: "Offense (on - off)",
    lines: [
      {
        key: "Off eFG% Diff",
        label: "eFG%",
        prKey: "pr_diff_off_efg",
        reverse: false,
        digits: 1,
        signed: true,
      },
      {
        key: "Off OREB% Diff",
        label: "OREB%",
        prKey: "pr_diff_off_oreb",
        reverse: false,
        digits: 1,
        signed: true,
      },
      {
        key: "Off TOV% Diff",
        label: "TOV%",
        prKey: "pr_diff_off_tov",
        reverse: true,
        digits: 1,
        signed: true,
      },
      {
        key: "Off FTR Diff",
        label: "FTR",
        prKey: "pr_diff_off_ftr",
        reverse: false,
        digits: 1,
        signed: true,
      },
    ],
  },
  {
    title: "Defense (on - off)",
    lines: [
      {
        key: "Def eFG% Diff",
        label: "eFG%",
        prKey: "pr_diff_def_efg",
        reverse: true,
        digits: 1,
        signed: true,
      },
      {
        key: "Def OREB% Diff",
        label: "OREB%",
        prKey: "pr_diff_def_oreb",
        reverse: true,
        digits: 1,
        signed: true,
      },
      {
        key: "Def TOV% Diff",
        label: "TOV%",
        prKey: "pr_diff_def_tov",
        reverse: false,
        digits: 1,
        signed: true,
      },
      {
        key: "Def FTR Diff",
        label: "FTR",
        prKey: "pr_diff_def_ftr",
        reverse: true,
        digits: 1,
        signed: true,
      },
    ],
  },
];
/** A line's value as text ("+2.31"; "" when missing). */
export function onoffValue(row: Row | null, line: OnOffLine): string {
  const v = n(row?.[line.key]);
  if (!Number.isFinite(v)) return "";
  const s = formatNumber(v, line.digits);
  return line.signed && v > 0 ? `+${s}` : s;
}
/** The answer's percentile read from the good end: 87 = better than 87% of
 * the ranked rows (for a `reverse` line, 1 - pr). Null when unranked. */
export function goodPercentile(
  row: Row | null,
  line: OnOffLine,
): number | null {
  const p = pr(row?.[line.prKey]);
  return p == null ? null : Math.round((line.reverse ? 1 - p : p) * 100);
}
/** The season table's On/Off Net diff: the team he played most on-court
 * possessions for; `team` names it when the season has more than one On/Off
 * team (a traded player), else null. */
export function seasonOnOffRow(
  teams: { team_name: string; summary: Row | null }[],
): { row: Row; team: string | null } | null {
  let best: { team_name: string; summary: Row | null } | null = null;
  for (const t of teams)
    if (
      t.summary &&
      (best == null || n(t.summary["ON Poss"]) > n(best.summary!["ON Poss"]))
    )
      best = t;
  return best
    ? { row: best.summary!, team: teams.length > 1 ? best.team_name : null }
    : null;
}
