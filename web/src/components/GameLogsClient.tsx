"use client";
import EmptyState from "./shiny/EmptyState";
import { useEffect, useRef, useState } from "react";
import GameflowPanel from "./shiny/GameflowPanel";
// The Game Logs tab as Shiny draws it: ui_tab4_gamelogs.R (Israeli League) and
// ui_tab11_euro_gamelogs.R (EuroLeague, EuroCup), with build_filter_chips(),
// stat_filter_chips_ui() and setup_chip_clears(). The API computes the table
// (gameLogs()); the shared pieces live in shiny/TabKit.
import { gameLogFilterCols, type League, type Row } from "@/rules/gameLogs";
import { gameLogsPath } from "@/lib/tabQuery";
import ui from "@/data/shinyUi.json";
import Selectize from "./shiny/Selectize";
import DateRangeInput from "./shiny/DateRangeInput";
import GameLogsTable from "./shiny/GameLogsTable";
import {
  ChipsRow,
  activeChipCount,
  contextChips,
  FILTER_TIPS,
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
  useTabData,
  useTabQuery,
  useVersion,
  type DrawerSection,
} from "./shiny/TabKit";
import { type Block } from "./shiny/Blocks";
import ViewTabs from "./shiny/ViewTabs";
import TableLegend, { keyFromBlocks, ViewIntro } from "./shiny/TableKey";
import { ToolsSlot } from "./shiny/toolsSlot";
import layout from "@/data/layoutUi.json";
import { LoadingOutline } from "./shiny/Loading";

export { seasonBounds };
type Payload = {
  rows: Row[];
  meta: {
    version: string;
    view?: "summary" | "four_factors";
    teams: { id: number; name: string }[];
    rounds: number[];
    phases: string[];
    gameTypes?: string[];
    seasons?: string[];
    shot_averages: Record<string, Record<string, number>> | null;
  };
};
const VIEWS = ["Summary", "Four Factors"];
const EMPTY: Row[] = [];

export default function GameLogsClient({
  league,
  initial,
}: {
  league: League;
  initial?: { url: string; data: Payload | null };
}) {
  const euro = league !== "il";
  const [gameflow, setGameflow] = useState<Row | null>(null);
  // The "View" link that opened Gameflow, kept at click time: the table is
  // hidden in the same render that mounts the panel, so the panel cannot
  // read it from document.activeElement. Back returns focus to it.
  const opener = useRef<HTMLElement | null>(null);
  const openGameflow = (row: Row) => {
    opener.current = document.activeElement as HTMLElement | null;
    setGameflow(row);
  };
  useEffect(() => {
    if (gameflow || !opener.current) return;
    opener.current.focus({ preventScroll: true });
    opener.current = null;
  }, [gameflow]);
  const p = euro ? "eurogl" : "gl";
  const { query, set } = useTabQuery(league);
  const view = query.view === "four_factors" ? "four_factors" : "summary";
  const stats = parseStats(query.stats);
  const bounds = seasonBounds(league, query.season),
    dflt = defaultDates(league, query.season);
  const url = gameLogsPath(league, query);
  const { data, loading, error, draw, retry, version } = useTabData<Payload>(
    url,
    initial,
  );
  const updated = useVersion(league, version, retry);

  const teams = teamChoices(league, query.season, data?.meta.teams);
  const teamKey = euro ? "teams" : "team";
  const picked = list(query[teamKey]);
  const seasons = euro
    ? (data?.meta.seasons ?? ui.euroStaticSeasons)
    : ui.ilSeasons;
  const reset = () =>
    set({
      view: null,
      team: null,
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
      min_gn: null,
      max_gn: null,
      last_n: null,
      stats: null,
    });
  const changeView = (v: string) =>
    set({ view: v === "Four Factors" ? "four_factors" : null, stats: null });
  const chips = contextChips({
    p,
    league,
    query,
    set,
    teams,
    datesAlways: !euro,
    teamKey,
    teamFocus: euro ? `${p}_teams` : `${p}_team`,
    seasonTypes: data?.meta.gameTypes,
    datesFocus: `${p}_dates`,
  });
  const html = euro ? ui.euro : ui.il;
  const rows = data?.rows ?? EMPTY;

  const teamPicker = (
    <Selectize
      id={euro ? `${p}_teams` : `${p}_team`}
      label={euro ? "Teams" : "Team"}
      multiple={euro}
      placeholder={euro ? "All teams" : undefined}
      emptyLabel={euro ? undefined : "-- All teams --"}
      choices={teams}
      value={picked}
      onChange={(v) => set({ [teamKey]: v.join(",") })}
    />
  );
  const start = query.start || dflt.start,
    end = query.end || dflt.end;
  const dates = (
    <DateRangeInput
      id={`${p}_dates`}
      label={euro ? "Game Date Range" : "Date range"}
      start={start}
      end={end}
      min={bounds.start}
      max={bounds.end}
      onChange={(s, e) => {
        const same = s === dflt.start && e === dflt.end;
        set({ start: same ? null : s, end: same ? null : e });
      }}
    />
  );
  const viewBlocks = (
    view === "four_factors" ? html.views.four_factors : html.views.summary
  ) as Block[];
  const viewKey = keyFromBlocks(viewBlocks);
  // The Israeli tab always shows its date chip (Shiny); it is not a filter
  // until the dates move off the season's bounds.
  const activeCount =
    activeChipCount(chips) - (!euro && !query.start && !query.end ? 1 : 0);
  const drawerSections: DrawerSection[] = [
    {
      id: "teams",
      // Team picker, then dates, on every tab that has both (user 2026-11-16).
      title: euro ? "Teams and dates" : "Team and dates",
      body: (
        <>
          {teamPicker}
          {dates}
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
          oppRank={false}
          bare
        />
      ),
    },
  ];
  return (
    <TabFrame
      league={league}
      tab="game_logs"
      paneValue={euro ? "euro_game_logs" : "game_logs"}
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
          ...(euro ? {} : { team: null }),
        })
      }
      views={VIEWS}
      view={view === "four_factors" ? "Four Factors" : "Summary"}
      onView={changeView}
      updated={updated}
      filtersId={`${p}-filters`}
      layout="drawer"
      sidebar={null}
      drawer={{
        sections: drawerSections,
        activeCount,
        resettable: stats.length > 0,
        onClearAll: reset,
      }}
      main={
        <>
          {/* With Gameflow open, the view tabs and filters say nothing about it:
              hidden (kept mounted), so the chart gets their room too (user
              2026-11-18). */}
          <div hidden={!!gameflow} style={{ display: "contents" }}>
            <ViewTabs
              views={VIEWS}
              view={view === "four_factors" ? "Four Factors" : "Summary"}
              onView={changeView}
              tips={{
                Summary: FILTER_TIPS.view_summary,
                "Four Factors": FILTER_TIPS.view_ff,
              }}
            />
            <ChipsRow
              p={p}
              seasonChip={seasonChipLabel(league, query.season)}
              chips={chips}
              activeCount={activeCount}
              extra={
                <StatFilters
                  p={p}
                  cols={gameLogFilterCols(league, view)}
                  more={otherViewGroups(
                    {
                      summary: gameLogFilterCols(league, "summary"),
                      four_factors: gameLogFilterCols(league, "four_factors"),
                    },
                    view,
                    { summary: "Summary", four_factors: "Four Factors" },
                  )}
                  filters={stats}
                  onChange={(f) =>
                    set({ stats: f.length ? JSON.stringify(f) : null })
                  }
                />
              }
              active={activeCount > 0 || stats.length > 0}
              onClearAll={reset}
            />
          </div>
          {/* Gameflow takes over the table's area (user 2026-10-28: no modal
              windows); the table stays mounted beneath, so Back returns to
              the same sort, page and scroll. */}
          {gameflow && (
            <GameflowPanel
              league={league}
              game={Number(gameflow.game_id)}
              team={Number(gameflow.team_id)}
              backLabel="Back to games"
              onClose={() => setGameflow(null)}
            />
          )}
          <div hidden={!!gameflow}>
            <div className="table-top">
              <ViewIntro
                blocks={viewBlocks}
                summary={layout.intro.gameLogs[view]}
                shots={viewKey.shots}
              />
              <TableLegend shots={viewKey.shots} rank={viewKey.rank} />
              <ToolsSlot />
            </div>
            <OutputArea
              id={`${p}_table`}
              loading={loading}
              error={error}
              retry={retry}
              onClear={reset}
            >
              {!data ? (
                <LoadingOutline label="Loading Game Logs…" />
              ) : rows.length ? (
                <GameLogsTable
                  key={draw}
                  league={league}
                  view={data.meta.view ?? view}
                  rows={rows}
                  shotAverages={data.meta.shot_averages}
                  onGameflow={openGameflow}
                />
              ) : (
                // Both leagues (EuroLeague had empty_game_log()'s Info table;
                // the Israeli tab showed nothing): user 2026-11-16.
                <EmptyState text="No games match the current filters" />
              )}
            </OutputArea>
          </div>
        </>
      }
    />
  );
}
