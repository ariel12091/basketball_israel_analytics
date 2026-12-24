"use client";
// The On/Off Impact tab: ui_tab1_onoff.R / server_tab1.R (Israeli League) and
// ui_tab8_euro.R / server_tab8_euro.R (EuroLeague, EuroCup). The API returns
// the ranked population of one view; this page applies the team and
// possession filters (onoff_filter_*_rows), auto min-possessions
// (setup_onoff_auto_min), the Summary derivations (3PT luck, sample size),
// the stat filters, and renders the table.
import { useEffect, useMemo, useRef, useState } from "react";
import type { League, Row } from "@/rules/gameLogs";
import { autoBars, autoShare, type View } from "@/rules/onoff";
import { onoffPath } from "@/lib/tabQuery";
import {
  onoffAutoBase,
  onoffOtherViews,
  onoffPsPath,
  onoffQueryDefaults,
  onoffTable,
  onoffViewQuery,
} from "@/lib/pageState/onoff";
import { type PsRow } from "@/rules/playerStats";
import ui from "@/data/shinyUi.json";
import Selectize from "./shiny/Selectize";
import DateRangeInput from "./shiny/DateRangeInput";
import PossStepper from "./shiny/PossStepper";
import ViewTabs from "./shiny/ViewTabs";
import TableLegend, {
  keyFromBlocks,
  TableTags,
  ViewIntro,
} from "./shiny/TableKey";
import OnOffTable from "./shiny/OnOffTables";
import { type Block } from "./shiny/Blocks";
import layout from "@/data/layoutUi.json";
import {
  ChipsRow,
  activeChipCount,
  contextChips,
  GameFiltersAccordion,
  list,
  OutputArea,
  parseStats,
  seasonBounds,
  defaultDates,
  seasonChipLabel,
  StarterRows,
  StatFilters,
  otherViewGroups,
  TabFrame,
  teamChoices,
  tt,
  useTabData,
  useTabQuery,
  useVersion,
  ViewContent,
  type DrawerSection,
  type StatFilter,
} from "./shiny/TabKit";
import { LoadingOutline } from "./shiny/Loading";
import { usePhone } from "./shiny/useShinyBody";

type Payload = {
  rows: Row[];
  league3p: number | null;
  meta: {
    version: string;
    view: View;
    filtered: boolean;
    teams: { id: number; name: string }[];
    rounds: number[];
    phases: string[];
    gameTypes?: string[];
    seasons?: string[];
  };
};
const VIEW_LABEL: Record<View, string> = {
  summary: "Summary",
  four_factors: "Four Factors",
  shot_profile: "Shot Profile",
};
const LABEL_VIEW: Record<string, View> = {
  Summary: "summary",
  "Four Factors": "four_factors",
  "Shot Profile": "shot_profile",
};
const SAMPLE_COLS = ["minutes", "ON Poss", "OFF Poss"]; // ONOFF_SAMPLE_FILTER_COLS
const EMPTY: Row[] = [];

/** onoff_stat_filter_groups(): the column menu's three groups. */
function statGroups(cols: { col: string }[]) {
  const all = cols.map((c) => c.col);
  const ps = ui.onoffStatFilterCols.player_stats.map((c) => c.col);
  return [
    {
      label: "Impact and on/off results",
      cols: all.filter((c) => !SAMPLE_COLS.includes(c) && !ps.includes(c)),
    },
    { label: "Sample size", cols: SAMPLE_COLS.filter((c) => all.includes(c)) },
    { label: "Player Stats", cols: ps.filter((c) => all.includes(c)) },
  ];
}

/** Auto min-poss (D34) sets both bars using autoBars. A manual change turns
 * auto off until the game context, team selection, season or view changes. */
function useAutoMin(args: {
  enabled: boolean;
  base: Row[] | null;
  view: View;
  share: number;
  minAll: number;
  minOn: number;
  setMins: (patch: { min_all?: number; min_on?: number }) => void;
}) {
  const last = useRef({ on: NaN, all: NaN });
  const { enabled, base, view, share, minAll, minOn, setMins } = args;
  useEffect(() => {
    if (!enabled || !base) return;
    const bars = autoBars(base, view, share);
    if (!bars) return;
    last.current = { on: bars.minOn, all: bars.minAll };
    const patch: { min_all?: number; min_on?: number } = {};
    if (bars.minOn !== minOn) patch.min_on = bars.minOn;
    if (bars.minAll !== minAll) patch.min_all = bars.minAll;
    if (Object.keys(patch).length) setMins(patch);
  }, [enabled, base, view, share, minAll, minOn, setMins]);
  return {
    /** A hand move of a slider: off unless it is the value auto just wrote. */
    isOwn: (which: "on" | "all", v: number) => v === last.current[which],
    reset: () =>
      (last.current = {
        on: ui.onoffDefaults.israel.minOn,
        all: ui.onoffDefaults.israel.minAll,
      }),
  };
}

export default function OnOffClient({
  league,
  initial,
}: {
  league: League;
  initial?: { url: string; data: Payload | null };
}) {
  const euro = league !== "il";
  const p = euro ? "euro" : "on";
  const defaults = euro ? ui.onoffDefaults.euroleague : ui.onoffDefaults.israel;
  const { query, set } = useTabQuery(league, onoffQueryDefaults(league));
  const views: View[] = euro
    ? ["summary", "four_factors"]
    : ["summary", "four_factors", "shot_profile"];
  const view: View = views.includes(query.view as View)
    ? (query.view as View)
    : "summary";
  const minAll = Number(query.min_all) || 0,
    minOn = Number(query.min_on) || 0;
  const url = onoffPath(league, query);
  const { data, loading, error, draw, retry, version } = useTabData<Payload>(
    url,
    initial,
  );
  const updated = useVersion(league, version, retry);
  const teams = teamChoices(league, query.season, data?.meta.teams);
  const teamIds = list(query.teams).map(Number);
  const bounds = seasonBounds(league, query.season),
    dflt = defaultDates(league, query.season);
  const allStats = parseStats(query.stats);

  // The table's rows: ranked population -> teams and possession bars ->
  // Summary derivations -> stat filters (ps_* chips need the Player Stats frame).
  const dataView = data?.meta.view ?? view;
  const population = data?.rows ?? EMPTY;
  // The auto-min population: teams filtered, no possession bars (onoff_auto_min_base_df).
  const autoBase = useMemo(
    () => (data ? onoffAutoBase(data, dataView, teamIds) : null),
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [data, dataView, query.teams],
  );
  // A link that fixes its bars (auto=false) opens with auto off, as the API's
  // shape=table reads it; any later filter change re-arms auto.
  const [autoOn, setAutoOn] = useState(query.auto !== "false");
  const autoKey = `${url}|${query.teams}`;
  const [armedFor, setArmedFor] = useState(autoKey);
  if (armedFor !== autoKey) {
    // Any filter, season or view change re-arms auto (render-time state sync).
    setArmedFor(autoKey);
    setAutoOn(true);
  }
  const auto = useAutoMin({
    enabled: autoOn,
    base: autoBase,
    view: dataView,
    share: autoShare(teamIds),
    minAll,
    minOn,
    setMins: (patch) =>
      set(
        Object.fromEntries(
          Object.entries(patch).map(([k, v]) => [k, String(v)]),
        ),
      ),
  });

  // Player Stats chips (ps_*) read the Player Stats frame for the same game
  // context, and only while such a chip is active (ps_filter_frame()).
  const psFilters = allStats.filter((f) => f.col.startsWith("ps_"));
  const psActive = psFilters.length > 0;
  const psUrl = useMemo(
    () => (psActive ? onoffPsPath(league, query) : null),
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [psActive, url, league],
  );
  const ps = useTabData<{ rows: PsRow[]; meta: { version: string } }>(psUrl);
  const psError = psFilters.length > 0 && Boolean(ps.error);

  // Filters on another view's columns read that view for the same context
  // (at most two others; a fixed number of hooks).
  const otherViews = onoffOtherViews(league, query, view);
  const otherUrl = (i: number) =>
    otherViews[i]
      ? onoffPath(league, onoffViewQuery(query, otherViews[i]))
      : null;
  const o0 = useTabData<Payload>(otherUrl(0)),
    o1 = useTabData<Payload>(otherUrl(1));
  const others = [o0, o1].slice(0, otherViews.length);
  const othersLoading = others.some((o) => o.loading || !o.data);
  const othersError = others.find((o) => o.error)?.error ?? "";

  // The same table the API's shape=table serves; auto off here because
  // useAutoMin has already written its bars into the query.
  const rows = useMemo(
    () =>
      onoffTable(
        {
          rows: population,
          league3p: data?.league3p ?? null,
          meta: { view: dataView, filtered: data?.meta.filtered ?? false },
        },
        query,
        ps.data?.rows ?? [],
        false,
        others.flatMap((o) => (o.data ? [o.data] : [])),
      ).rows,
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [
      population,
      dataView,
      query.teams,
      minAll,
      minOn,
      query.stats,
      data?.league3p,
      ps.data,
      o0.data,
      o1.data,
    ],
  );

  const statCols = [
    ...ui.onoffStatFilterCols[view],
    ...ui.onoffStatFilterCols.player_stats,
  ];
  // A view change keeps the filters the new view still offers and says which
  // it dropped (showNotification in server_tab1.R).
  const [notice, setNotice] = useState<string | null>(null);
  useEffect(() => {
    if (!notice) return;
    const t = setTimeout(() => setNotice(null), 5000);
    return () => clearTimeout(t);
  }, [notice]);
  const changeView = (label: string) => {
    const next = LABEL_VIEW[label];
    // Every view's columns can be filtered from any view (user 2026-11-22),
    // so a switch keeps them all; the notice stays for any other column.
    const offered = new Set(
      [
        ...views.flatMap((v) => ui.onoffStatFilterCols[v]),
        ...ui.onoffStatFilterCols.player_stats,
      ].map((c) => c.col),
    );
    const kept = allStats.filter((f) => offered.has(f.col)),
      dropped = allStats.filter((f) => !offered.has(f.col));
    if (dropped.length) {
      const label = (c: string) =>
        statCols.find((x) => x.col === c)?.label ?? c;
      setNotice(
        `Removed filters not available in ${VIEW_LABEL[next]}: ${dropped.map((f) => label(f.col)).join(", ")}`,
      );
    }
    set({
      view: next === "summary" ? null : next,
      stats: kept.length ? JSON.stringify(kept) : null,
    });
  };
  // Clear all leaves the page as a fresh load does: auto on, whether or not a
  // filter was set (turning it off here stuck only when no filter changed).
  const reset = () => {
    auto.reset();
    setAutoOn(true);
    set({
      teams: null,
      start: null,
      end: null,
      own_starters: null,
      opp_starters: null,
      game_type: null,
      phase: null,
      opponents: null,
      home_away: null,
      outcome: null,
      opp_rank_side: null,
      opp_rank_n: null,
      opp_rank_metric: null,
      min_gn: null,
      max_gn: null,
      last_n: null,
      stats: null,
      min_all: String(defaults.minAll),
      min_on: String(defaults.minOn),
      auto: null,
    });
  };
  const chips = contextChips({
    p,
    league,
    query,
    set,
    teams,
    datesAlways: false,
    teamKey: "teams",
    teamFocus: euro ? "euro_teams" : "teams",
    seasonTypes: data?.meta.gameTypes,
    datesFocus: euro ? "euro_date_range" : "date_range",
  });
  const startersActive =
    /^(gte|lte):[0-5]$/.test(query.own_starters) ||
    /^(gte|lte):[0-5]$/.test(query.opp_starters);
  const psNote = `Player Stats use the selected games. Percentages use 0-100.${startersActive ? " Starter-count filters affect On/Off possessions, not Player Stats." : ""}`;
  const frag = euro ? ui.onoff.euro : ui.onoff.il;
  const [rangesOn, setRangesOn] = useState(true);
  const exporter = useRef<((name: string) => void) | null>(null);
  const seasons = euro
    ? (data?.meta.seasons ?? ui.euroStaticSeasons)
    : ui.ilSeasons;
  const start = query.start || dflt.start,
    end = query.end || dflt.end;

  // Phones keep the possession minimums in the Filters sheet, so the table
  // starts near the top (user 2026-12-23); wider screens show them inline.
  const phone = usePhone();
  const steppers = (
    <>
      <PossStepper
        id={euro ? "euro_min_all_poss" : "min_all_poss"}
        label={tt("Min Poss / side", "min_poss_side")}
        name="Min Poss / side"
        min={0}
        max={2000}
        step={10}
        value={minAll}
        onChange={(v) => {
          if (!auto.isOwn("all", v)) setAutoOn(false);
          set({ min_all: String(v) });
        }}
      />
      <PossStepper
        id={euro ? "euro_min_on_poss" : "min_on_poss"}
        label={tt("Min ON Poss", "min_on_poss")}
        name="Min ON Poss"
        min={0}
        max={3000}
        step={10}
        value={minOn}
        onChange={(v) => {
          if (!auto.isOwn("on", v)) setAutoOn(false);
          set({ min_on: String(v) });
        }}
      />
    </>
  );
  const statFilters = (
    <StatFilters
      p={p}
      cols={statCols}
      groups={statGroups(statCols)}
      more={otherViewGroups(
        Object.fromEntries(
          views.map((v) => [v, ui.onoffStatFilterCols[v]]),
        ) as Record<View, { label: string; col: string }[]>,
        view,
        VIEW_LABEL,
      )}
      filters={allStats}
      hint={psNote}
      onChange={(f: StatFilter[]) =>
        set({ stats: f.length ? JSON.stringify(f) : null })
      }
      extraNote={
        startersActive && allStats.some((f) => f.col.startsWith("ps_")) ? (
          <span className="filter-chip-note text-muted small">
            Player Stats ignore starter-count filters
          </span>
        ) : null
      }
    />
  );
  const drawerSections: DrawerSection[] = [
    ...(phone
      ? [
          {
            id: "minimums",
            title: "Possession minimums",
            body: <div className="drawer-steppers">{steppers}</div>,
          },
        ]
      : []),
    {
      id: "dates",
      // Team picker, then dates (user 2026-11-16).
      title: "Teams and dates",
      body: (
        <>
          <Selectize
            id={euro ? "euro_teams" : "teams"}
            label="Teams"
            multiple
            placeholder="All teams"
            choices={teams}
            value={list(query.teams)}
            onChange={(v) => set({ teams: v.join(",") })}
          />
          <DateRangeInput
            id={euro ? "euro_date_range" : "date_range"}
            label="Game Date Range"
            start={start}
            end={end}
            min={bounds.start}
            max={bounds.end}
            onChange={(s, e) => {
              const same = s === dflt.start && e === dflt.end;
              set({ start: same ? null : s, end: same ? null : e });
            }}
          />
        </>
      ),
    },
    {
      id: "starters",
      title: "Lineup starters",
      body: <StarterRows p={p} query={query} set={set} />,
    },
    {
      id: "game",
      title: "Game filters",
      body: (
        <GameFiltersAccordion
          p={p}
          league={league}
          query={query}
          set={set}
          teams={teams}
          rounds={data?.meta.rounds ?? []}
          phases={data?.meta.phases ?? []}
          oppRank
          bare
        />
      ),
    },
  ];
  const viewKey = keyFromBlocks(frag.views[view] as Block[]);

  return (
    <TabFrame
      league={league}
      tab="onoff"
      paneValue={euro ? "euro" : "onoff"}
      season={query.season}
      seasons={seasons}
      onSeason={(season) =>
        set({
          season,
          start: null,
          end: null,
          min_gn: null,
          max_gn: null,
          last_n: null,
        })
      }
      views={views.map((v) => VIEW_LABEL[v])}
      view={VIEW_LABEL[view]}
      onView={changeView}
      updated={updated}
      filtersId={`${p === "on" ? "onoff" : "euro"}-filters`}
      layout="drawer"
      sidebar={null}
      drawer={{
        sections: drawerSections,
        activeCount: activeChipCount(chips),
        // Shiny's always-visible Reset also restored hand-set minimums.
        resettable:
          allStats.length > 0 ||
          (!autoOn && (minAll !== defaults.minAll || minOn !== defaults.minOn)),
        onClearAll: reset,
        footer: (
          <span className="help-block">
            If rows disappear, reduce the possession minimums or widen the date
            range.
          </span>
        ),
      }}
      main={
        <>
          <ViewTabs
            views={views.map((v) => VIEW_LABEL[v])}
            view={VIEW_LABEL[view]}
            onView={changeView}
          />
          <ChipsRow
            p={p === "on" ? "on" : "euro"}
            seasonChip={seasonChipLabel(league, query.season)}
            chips={chips}
            activeCount={activeChipCount(chips)}
            extra={statFilters}
            active={activeChipCount(chips) > 0 || allStats.length > 0}
            onClearAll={reset}
            tools={
              <>
                <ViewIntro
                  blocks={frag.views[view] as Block[]}
                  summary={
                    layout.intro.onoff[view as keyof typeof layout.intro.onoff]
                  }
                />
                {!euro && (
                  <div className="table-tools">
                    {/* downloadButton("download_csv"): Shiny registers no
                        handler for it; here it exports the visible table. */}
                    <button
                      type="button"
                      className="btn btn-default shiny-download-link"
                      aria-label="Download CSV"
                      title="Download CSV"
                      onClick={() => exporter.current?.(`onoff_${view}`)}
                    >
                      <i className="bi bi-download" aria-hidden="true"></i> CSV
                    </button>
                  </div>
                )}
              </>
            }
            controls={
              (!phone || view === "four_factors") && (
                <>
                  {!phone && steppers}
                  {view === "four_factors" && (
                    <button
                      type="button"
                      className="chips-ranges-toggle js-ranges-toggle"
                      aria-pressed={rangesOn}
                      title="Adds three things to every Four Factors cell: where the player ranks across the league, his on-court and off-court rate, and the estimated points that gap is worth."
                      onClick={() => setRangesOn((o) => !o)}
                    >
                      <i
                        className="bi bi-bar-chart-line"
                        aria-hidden="true"
                      ></i>{" "}
                      <span className="js-ranges-toggle-label">
                        {rangesOn ? "Hide on/off detail" : "Show on/off detail"}
                      </span>
                    </button>
                  )}
                </>
              )
            }
          />
          <div className="table-top">
            <TableLegend
              shots={viewKey.shots}
              rank={viewKey.rank && (view !== "four_factors" || rangesOn)}
            />
            {view === "summary" && <TableTags league={league} />}
          </div>
          <OutputArea
            id={euro ? "euro_dt" : "onoff_dt"}
            loading={
              loading || (psFilters.length > 0 && ps.loading) || othersLoading
            }
            error={error || othersError}
            retry={() => {
              retry();
              others.forEach((o) => o.error && o.retry());
            }}
            onClear={reset}
          >
            {psError ? (
              // PLAYER_STAT_FILTER_ERROR_TEXT, as an Info table.
              <div className="dataTables_wrapper no-footer">
                <table
                  className="display dataTable no-footer"
                  style={{ width: "100%" }}
                >
                  <thead>
                    <tr>
                      <th className="sorting_disabled">Info</th>
                    </tr>
                  </thead>
                  <tbody>
                    <tr className="odd">
                      <td>
                        Player Stats filters could not be evaluated. Remove them
                        or try again.
                      </td>
                    </tr>
                  </tbody>
                </table>
              </div>
            ) : !data || (psFilters.length > 0 && !ps.data) ? (
              <LoadingOutline label="Loading On/Off…" />
            ) : (
              <OnOffTable
                key={`${draw}-${dataView}`}
                league={league}
                season={query.season}
                view={dataView}
                rows={rows}
                showImpact={defaults.showImpact}
                showRanges={rangesOn}
                exportRef={exporter}
                phone={phone}
              />
            )}
          </OutputArea>
          {(frag.after[view] as Block[]).length > 0 && (
            <ViewContent blocks={frag.after[view] as Block[]} />
          )}
          {notice && (
            <div id="shiny-notification-panel" role="status">
              <div className="shiny-notification shiny-notification-message">
                <button
                  type="button"
                  className="shiny-notification-close"
                  aria-label="Close"
                  onClick={() => setNotice(null)}
                >
                  ×
                </button>
                <div className="shiny-notification-content">
                  <div className="shiny-notification-content-text">
                    {notice}
                  </div>
                </div>
              </div>
            </div>
          )}
        </>
      }
    />
  );
}
