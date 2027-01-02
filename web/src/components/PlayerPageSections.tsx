// The player page's sections (design 2026-12-10): profile bars, On/Off and
// the season table. Presentational only: every number, percentile and
// position is the answer's own (server/playerPageRepo.ts), picked and
// labelled by rules/playerPage.ts. PlayerPageClient owns the state.
import type { League, Row } from "@/rules/gameLogs";
import { luckTag } from "@/rules/luck";
import { ordinal } from "@/rules/playerPerson";
import {
  belowBaseline,
  goodPercentile,
  ONOFF_FF_LINES,
  ONOFF_NET_DIFF,
  ONOFF_SUMMARY_LINES,
  onoffValue,
  profileGroups,
  scopedLabels,
  seasonOnOffRow,
  type OnOffLine,
} from "@/rules/playerPage";
import {
  PLAYER_LABELS,
  PLAYER_LOWER_IS_BETTER,
  playerText,
  PLAYER_SOFT_HEAT,
  playerPr,
  playerRk,
  playerViewColumns,
  type PlayerColumnView,
  type PlayerMode,
} from "@/rules/playerStatsTable";
import type {
  PlayerPageOnOffTeam,
  PlayerPageSeason,
} from "@/server/playerPageRepo";
import layout from "@/data/layoutUi.json";
import { heat, heatStyle } from "./shiny/DataTable";
import PillSwitch from "./shiny/PillSwitch";

const BASE_LABELS: Record<string, string> = {
  base_poss_pg: "Poss/G",
  base_min_pg: "Min/G",
};
const UNRANKED = new Set([
  "gp",
  "minutes",
  "poss_on_floor",
  ...Object.keys(BASE_LABELS),
]);
const teamLabel = (r: Row) => String(r.team_name ?? "");

/** A row's team for a picker or a table cell: a traded player's TOTAL names
 * every team. */
export function rowTeams(rows: Row[], r: Row): string {
  return r.is_multi_team_total === true
    ? rows
        .filter((x) => x.is_multi_team_total !== true)
        .map(teamLabel)
        .join(" / ")
    : teamLabel(r);
}

/** Season profile: one bar per ranked stat, grouped (PLAYER_GROUPS). A
 * traded player's TOTAL is the headline; each team's row is a pill below. */
export function PlayerProfile({
  title,
  season,
  league,
  index,
  onIndex,
}: {
  title: string;
  season: PlayerPageSeason;
  league: League;
  index: number;
  onIndex: (i: number) => void;
}) {
  const row = season.rows[index];
  return (
    <section
      className="pp-section pp-profile"
      aria-labelledby="pp-profile-title"
    >
      <h3 className="pp-title" id="pp-profile-title">
        {title}
      </h3>
      {season.rows.length > 1 && (
        <PillSwitch
          label="Team"
          options={season.rows.map((r, i) => ({
            value: String(i),
            label: r.is_multi_team_total === true ? "TOTAL" : teamLabel(r),
            title: rowTeams(season.rows, r),
          }))}
          value={String(index)}
          onChange={(v) => onIndex(Number(v))}
        />
      )}
      {!row ? (
        <p className="pp-note">No games under these filters this season.</p>
      ) : (
        <ProfileBody season={season} row={row} league={league} />
      )}
    </section>
  );
}

function ProfileBody({
  season,
  row,
  league,
}: {
  season: PlayerPageSeason;
  row: Row;
  league: League;
}) {
  const below = belowBaseline(row);
  return (
    <>
      {below && (
        <p className="pp-note" role="note">
          Below the ranking baseline (
          {Math.round(season.baseline).toLocaleString("en-US")} possessions) —
          no ranks.
        </p>
      )}
      <div className="pp-groups">
        {profileGroups(row, season.rankCounts, league).map((g) => (
          <section key={g.title} className="pp-group">
            <h4 className="pp-group-title">{g.title}</h4>
            <ul className="pp-stats">
              {g.stats.map((s) => {
                const bg = below ? undefined : heat(s.pr, s.reverse);
                return (
                  <li key={s.key} className="pp-stat">
                    <span className="pp-stat-label">{s.label}</span>
                    <span className="pp-stat-value">{s.value}</span>
                    {!below && (
                      <>
                        <span className="pp-bar-track" aria-hidden="true">
                          {s.good != null && (
                            <span
                              className={`pp-bar${bg ? " ibpl-heat" : ""}`}
                              style={{
                                width: `${s.good * 100}%`,
                                ...(bg ? heatStyle(bg) : {}),
                              }}
                            />
                          )}
                        </span>
                        <span className="pp-stat-rank">
                          {s.rank != null
                            ? `${ordinal(s.rank)} of ${s.of}`
                            : ""}
                        </span>
                      </>
                    )}
                  </li>
                );
              })}
            </ul>
          </section>
        ))}
      </div>
    </>
  );
}

function OnOffLines({ row, lines }: { row: Row | null; lines: OnOffLine[] }) {
  return (
    <ul className="pp-oo-lines">
      {lines.map((l) => {
        const text = onoffValue(row, l),
          pct = goodPercentile(row, l),
          bg = heat(row?.[l.prKey], l.reverse);
        return (
          <li key={l.key} className="pp-oo-line">
            <span className="pp-stat-label">{l.label}</span>
            <span
              className={`pp-oo-value${bg ? " ibpl-heat" : ""}`}
              style={bg ? heatStyle(bg) : undefined}
            >
              {text || "–"}
            </span>
            <span className="pp-stat-rank">
              {pct != null ? `${ordinal(pct)} pct` : ""}
            </span>
          </li>
        );
      })}
    </ul>
  );
}

function OnOffTeam({
  team,
  many,
}: {
  team: PlayerPageOnOffTeam;
  many: boolean;
}) {
  const s = team.summary,
    ff = team.fourFactors;
  return (
    <div className="pp-oo-team">
      {many && <h4 className="pp-group-title">{team.team_name}</h4>}
      {!s && !ff ? (
        <p className="pp-note">Not in On/Off&apos;s table for this team.</p>
      ) : (
        <>
          <div className="pp-oo-net">
            <OnOffLines row={s} lines={[ONOFF_NET_DIFF]} />
            {(team.tags.luck3pt != null || team.tags.smallSample) && (
              <p className="pp-tags">
                {team.tags.luck3pt != null && (
                  <span className="pp-tag">
                    {layout.tags.luck.label} · {luckTag(team.tags.luck3pt)}
                  </span>
                )}
                {team.tags.smallSample && (
                  <span className="pp-tag">{layout.tags.sample.label}</span>
                )}
              </p>
            )}
          </div>
          <div className="pp-groups">
            {[...ONOFF_SUMMARY_LINES, ...ONOFF_FF_LINES].map((g, i) => (
              <section key={g.title} className="pp-group">
                <h5 className="pp-group-title">{g.title}</h5>
                <OnOffLines
                  row={i < ONOFF_SUMMARY_LINES.length ? s : ff}
                  lines={g.lines}
                />
              </section>
            ))}
          </div>
        </>
      )}
    </div>
  );
}

/** The selected season's On/Off: the On/Off tab's own values, percentiles
 * and tags, one block per team he played for. */
export function PlayerOnOff({ season }: { season: PlayerPageSeason }) {
  const o = season.onoff;
  return (
    <section className="pp-section pp-onoff" aria-labelledby="pp-onoff-title">
      <h3 className="pp-title" id="pp-onoff-title">
        On/Off
      </h3>
      {"unavailable" in o ? (
        <p className="pp-note" role="note">
          On/Off is not available with the clutch filter.
        </p>
      ) : (
        <>
          <p className="pp-sub">Ranked among On/Off&apos;s qualified players</p>
          {o.teams.map((t) => (
            <OnOffTeam key={t.team_id} team={t} many={o.teams.length > 1} />
          ))}
        </>
      )}
    </section>
  );
}

/** By season: one row per season, newest first, in Player Stats' column
 * views; a click selects the season. */
export function PlayerSeasons({
  seasons,
  selected,
  onSelect,
  league,
  mode,
  view,
  seasonLabel,
  date,
}: {
  seasons: PlayerPageSeason[];
  selected: number | null;
  onSelect: (season: number) => void;
  league: League;
  mode: PlayerMode;
  view: PlayerColumnView;
  seasonLabel: (season: number) => string;
  date: (iso: string) => string;
}) {
  const cols = playerViewColumns(view, mode, league).filter(
    (c) => c !== "team_name" && c !== "Player",
  );
  return (
    <div className="pp-seasons-scroll">
      <table className="pp-seasons">
        <thead>
          <tr>
            <th scope="col">Season</th>
            <th scope="col">Team</th>
            {cols.map((c) => (
              <th key={c} scope="col">
                {PLAYER_LABELS[c] ?? BASE_LABELS[c]}
              </th>
            ))}
            <th scope="col" className="pp-oo-col">
              On/Off Net diff
            </th>
          </tr>
        </thead>
        <tbody>
          {seasons.map((s) => {
            const r = s.rows[0],
              on = s.season === selected,
              chips = scopedLabels(s.scoped, date),
              best =
                "unavailable" in s.onoff ? null : seasonOnOffRow(s.onoff.teams),
              oo = best?.row ?? null,
              ooPct = goodPercentile(oo, ONOFF_NET_DIFF),
              ooBg = heat(oo?.[ONOFF_NET_DIFF.prKey], false);
            return (
              <tr
                key={s.season}
                className={on ? "is-selected" : undefined}
                onClick={() => onSelect(s.season)}
              >
                <th scope="row">
                  <button
                    type="button"
                    className="pp-season-btn"
                    aria-pressed={on}
                    onClick={(e) => {
                      e.stopPropagation();
                      onSelect(s.season);
                    }}
                  >
                    {seasonLabel(s.season)}
                  </button>
                  {chips.map((c) => (
                    <span
                      key={c}
                      className="filter-chip chip-game pp-scope-chip"
                    >
                      {c}
                    </span>
                  ))}
                </th>
                <td>{r ? rowTeams(s.rows, r) : "–"}</td>
                {cols.map((c) => {
                  const label = PLAYER_LABELS[c],
                    ranked = !!label && !UNRANKED.has(c),
                    rk = ranked && r ? r[playerRk(label)] : null,
                    bg =
                      ranked && r
                        ? heat(
                            r[playerPr(label)],
                            PLAYER_LOWER_IS_BETTER.has(c),
                          )
                        : undefined;
                  return (
                    <td
                      key={c}
                      className={
                        [
                          bg ? "ibpl-heat" : "",
                          bg && PLAYER_SOFT_HEAT.has(c) ? "ibpl-heat-soft" : "",
                        ]
                          .filter(Boolean)
                          .join(" ") || undefined
                      }
                      style={bg ? heatStyle(bg) : undefined}
                    >
                      {r ? playerText(c, r[c]) : ""}
                      {typeof rk === "number" && (
                        <span className="ps-rank">
                          <span className="visually-hidden">, rank </span>
                          {ordinal(rk)}
                        </span>
                      )}
                    </td>
                  );
                })}
                <td
                  className={`pp-oo-col${ooBg ? " ibpl-heat" : ""}`}
                  style={ooBg ? heatStyle(ooBg) : undefined}
                >
                  {oo
                    ? `${onoffValue(oo, ONOFF_NET_DIFF)}${best?.team ? ` (${best.team})` : ""}`
                    : "–"}
                  {ooPct != null && (
                    <span className="ps-rank">
                      <span className="visually-hidden">, </span>
                      {ordinal(ooPct)} pct
                    </span>
                  )}
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}
