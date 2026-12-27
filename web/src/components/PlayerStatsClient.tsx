"use client";
import { useMemo } from "react";
import type { League } from "@/rules/gameLogs";
import type { PlayerStatsPayload } from "@/server/playerStatsRepo";
import {
  PLAYER_COLUMN_VIEWS,
  PLAYER_MODE_LABELS,
  PLAYER_MODES,
  parsePlayerColumnView,
  playerColumnViewParam,
  playerDisplay,
  type PlayerColumnView,
} from "@/rules/playerStatsTable";
import {
  PLAYER_QUERY_DEFAULTS,
  playerStatsPath,
  queryDefaults,
  SEASON_SCOPED_KEYS,
} from "@/lib/tabQuery";
import ui from "@/data/shinyUi.json";
import { playerStatsPageOptions } from "@/lib/pageState/playerStats";
import { playerFilterSections } from "./playerFilters";
import PlayerSearch from "./shiny/PlayerSearch";
import PlayerStatsTable from "./shiny/PlayerStatsTable";
import Selectize from "./shiny/Selectize";
import { type Block } from "./shiny/Blocks";
import ViewTabs from "./shiny/ViewTabs";
import PillSwitch from "./shiny/PillSwitch";
import PossStepper from "./shiny/PossStepper";
import TableLegend, { keyFromBlocks, ViewIntro } from "./shiny/TableKey";
import { MenuSlot, ToolsSlot } from "./shiny/toolsSlot";
import { usePhone } from "./shiny/useShinyBody";
import layout from "@/data/layoutUi.json";
import {
  TabFrame,
  useTabQuery,
  useTabData,
  useVersion,
  teamChoices,
  ChipsRow,
  Chip,
  activeChipCount,
  contextChips,
  seasonChipLabel,
  StatFilters,
  OutputArea,
  list,
} from "./shiny/TabKit";
import { LoadingOutline } from "./shiny/Loading";
export default function PlayerStatsClient({
  league,
  initial,
}: {
  league: League;
  initial?: { url: string; data: PlayerStatsPayload | null };
}) {
  const { query, set } = useTabQuery(league, PLAYER_QUERY_DEFAULTS),
    euro = league !== "il";
  const { data, loading, error, retry, draw, version } =
    useTabData<PlayerStatsPayload>(playerStatsPath(league, query), initial);
  const updated = useVersion(league, version, retry);
  // The same page state the API's shape=table and the chat read.
  const options = useMemo(
    () => playerStatsPageOptions(query, data?.rows ?? []),
    [query, data],
  );
  const { mode, minGp, maxGp, filters } = options;
  const result = useMemo(
    () => playerDisplay(data?.rows ?? [], data?.identities ?? [], options),
    [data, options],
  );
  const teams = teamChoices(league, query.season, data?.meta.teams);
  const choices = (data?.players ?? [])
    .filter(
      (r) => !query.teams || list(query.teams).includes(String(r.team_id)),
    )
    .map((r) => {
      const id = `${r.team_id}:${r.player_id}`,
        identity = data?.identities.find(
          (i) => `${i.team_id}:${i.player_id}` === id,
        );
      return {
        value: id,
        label: `${identity?.display_name || r.player_name} (${teams.find((t) => t.value === String(r.team_id))?.label ?? r.team_name ?? r.team_id})`,
      };
    });
  const reset = () =>
    set({
      ...Object.fromEntries(
        Object.keys(queryDefaults(league, PLAYER_QUERY_DEFAULTS)).map((k) => [
          k,
          null,
        ]),
      ),
      season: query.season,
      // Clearing filters keeps the column view (user 2026-11-17); the mode
      // still resets, as Shiny's Reset Filters did.
      cols: query.cols,
      ranks: query.ranks,
    });
  const chips = contextChips({
    p: "ts",
    league,
    query,
    set,
    teams,
    teamKey: "teams",
    teamFocus: "ts_teams",
    seasonTypes: data?.meta.gameTypes,
    datesFocus: "ts_dates",
  });
  if (query.players)
    chips.push(
      <Chip
        key="players"
        label={
          list(query.players).length === 1
            ? `Player: ${choices.find((c) => c.value === query.players)?.label ?? query.players}`
            : `${list(query.players).length} players`
        }
        onClear={() => set({ players: null })}
      />,
    );
  if (query.clutch === "true")
    chips.push(
      <Chip
        key="clutch"
        label={`Clutch: ${query.clutch_margin} pts / ${query.clutch_minutes} min`}
        onClear={() => set({ clutch: null })}
      />,
    );
  const onMode = (view: string) => set({ view });
  const columnView = parsePlayerColumnView(query.cols),
    ranks = query.ranks === "1";
  const introBlocks = (ui.playerStats.blocks as Block[]).filter(
    (b) => !euro || b.kind !== "example",
  );
  const viewKey = keyFromBlocks(introBlocks);
  const activeCount = activeChipCount(chips);
  const teamPicker = (
    <Selectize
      id="ts_teams"
      label="Teams"
      multiple
      choices={teams}
      value={list(query.teams)}
      onChange={(v) =>
        set({
          teams: v.join(","),
          players: choices
            .filter(
              (c) =>
                list(query.players).includes(c.value) &&
                (!v.length || v.includes(c.value.split(":")[0])),
            )
            .map((c) => c.value)
            .join(","),
        })
      }
      placeholder="All teams"
    />
  );
  // Phones keep the minimum and the eligibility switch in the Filters sheet,
  // so the table starts near the top (user 2026-12-27), as on On/Off.
  const phone = usePhone();
  const minimums = (
    <>
      <PossStepper
        id="ts_min_gp"
        label="Min GP"
        name="Min GP"
        min={1}
        max={maxGp}
        step={1}
        value={minGp}
        onChange={(v) => set({ min_gp: String(v) })}
      />
      <label className="checkbox">
        <input
          type="checkbox"
          checked={query.show_ineligible === "true"}
          onChange={(e) => set({ show_ineligible: String(e.target.checked) })}
        />{" "}
        Show non-eligible players in rate modes
      </label>
    </>
  );
  const sections = playerFilterSections({
    league,
    query,
    set,
    teams,
    rounds: data?.meta.rounds ?? [],
    phases: data?.meta.phases ?? [],
    seasonScoped: true,
    teamPicker,
  });
  const drawerSections = phone
    ? [
        {
          id: "minimums",
          title: "Minimum games",
          body: <div className="drawer-steppers">{minimums}</div>,
        },
        ...sections,
      ]
    : sections;
  return (
    <TabFrame
      league={league}
      tab="traditional_stats"
      paneValue="traditional_stats"
      season={query.season}
      seasons={
        euro ? (data?.meta.seasons ?? ui.euroStaticSeasons) : ui.ilSeasons
      }
      onSeason={(season) =>
        set({
          season,
          ...Object.fromEntries(SEASON_SCOPED_KEYS.map((k) => [k, null])),
        })
      }
      views={[...PLAYER_MODES]}
      view={mode}
      onView={onMode}
      updated={updated}
      filtersId="ts-filters"
      layout="drawer"
      sidebar={null}
      drawer={{
        sections: drawerSections,
        activeCount,
        resettable: filters.length > 0,
        onClearAll: reset,
      }}
      main={
        <>
          {/* Player search sits above the table; the team filter moved into
              the filters sheet (user 2026-12-11). The Players dropdown was
              dropped for the search box (user 2026-12-10); a `players` link
              still narrows the table and shows its chip. */}
          <PlayerSearch
            key={`${league}/${query.season}`}
            league={league}
            season={query.season}
            query={query}
          />
          {/* Column views take the tabs; the mode is a pill switch beside
              them (design 2026-11-17). */}
          <div className="ps-views-row">
            <ViewTabs
              views={[...PLAYER_COLUMN_VIEWS]}
              view={columnView}
              onView={(v) =>
                set({ cols: playerColumnViewParam(v as PlayerColumnView) })
              }
            />
            <PillSwitch
              label="Mode"
              options={PLAYER_MODES.map((m) => ({
                value: m,
                label: PLAYER_MODE_LABELS[m],
                title: m,
              }))}
              value={mode}
              onChange={onMode}
            />
            <PillSwitch
              label="Ranks"
              options={[
                {
                  value: "1",
                  label: "Ranks",
                  title: "Show each value's league position",
                },
              ]}
              value={ranks ? "1" : ""}
              onChange={(v) => set({ ranks: v || null })}
              toggle
            />
          </div>
          <ChipsRow
            p="ts"
            seasonChip={seasonChipLabel(league, query.season)}
            chips={chips}
            activeCount={activeCount}
            active={activeCount > 0 || filters.length > 0}
            onClearAll={reset}
            extra={
              <StatFilters
                p="ts"
                labels={ui.playerStatFilterCols}
                cols={ui.playerStatFilterCols.filter(
                  (c) =>
                    (!euro || c.col !== "dfl") &&
                    (mode !== "Totals" || c.col !== "total_poss"),
                )}
                filters={filters}
                onChange={(f) =>
                  set({ stats: f.length ? JSON.stringify(f) : null })
                }
              />
            }
            tools={
              <>
                <ViewIntro
                  blocks={introBlocks}
                  summary={layout.intro.playerStats}
                />
                <ToolsSlot />
              </>
            }
            controls={!phone && minimums}
          />
          <div className="table-top">
            <MenuSlot />
            <TableLegend shots={viewKey.shots} rank={viewKey.rank} />
          </div>
          {result.ineligible > 0 && (
            <div
              className={`alert ${query.show_ineligible === "true" ? "alert-info" : "alert-warning"} py-2 mb-2`}
              role="status"
            >
              {query.show_ineligible === "true"
                ? `${result.ineligible} non-eligible players shown in gray in ${mode}`
                : `${result.removed} players hidden in ${mode}`}{" "}
              (below {Math.trunc(result.threshold).toLocaleString("en-US")}{" "}
              total possessions).
            </div>
          )}
          {ranks && data && (
            <p className="ps-rank-hint" role="note">
              Ranks: league position among{" "}
              {result.rankedPlayers.toLocaleString("en-US")} ranked players
            </p>
          )}
          <OutputArea
            id="ts_table"
            loading={loading}
            error={error}
            retry={retry}
            onClear={reset}
          >
            {data ? (
              <PlayerStatsTable
                key={JSON.stringify([
                  draw,
                  mode,
                  query.players,
                  minGp,
                  query.stats,
                  query.show_ineligible,
                ])}
                rows={result.rows}
                league={league}
                mode={mode}
                columnView={columnView}
                ranks={ranks}
                query={query}
              />
            ) : (
              <LoadingOutline label="Loading Player Stats…" />
            )}
          </OutputArea>
        </>
      }
    />
  );
}
