"use client";
// A player's page (design 2026-12-10): header, the Player Stats mode switch
// and filter sheet (the same components and URL keys), the selected season's
// profile and On/Off, and every season he played. Numbers come only from
// the page answer (server/playerPageRepo.ts).
import { useState, type ReactNode } from "react";
import Image from "next/image";
import Link from "next/link";
import type { League } from "@/rules/gameLogs";
import { formatNumber } from "@/rules/format";
import { selectedSeason } from "@/rules/playerPage";
import {
  PLAYER_COLUMN_VIEWS,
  PLAYER_MODE_LABELS,
  PLAYER_MODES,
  parsePlayerColumnView,
  playerColumnViewParam,
  type PlayerColumnView,
  type PlayerMode,
} from "@/rules/playerStatsTable";
import {
  PLAYER_PAGE_CLIENT_DEFAULTS,
  PLAYER_PAGE_QUERY_DEFAULTS,
  playerPageApiPath,
  playerStatsBackPath,
  queryDefaults,
  SEASON_SCOPED_KEYS,
  type Patch,
} from "@/lib/tabQuery";
import type { PlayerPageAnswer } from "@/server/playerPageRepo";
import { playerFilterSections } from "./playerFilters";
import {
  PlayerOnOff,
  PlayerProfile,
  PlayerSeasons,
} from "./PlayerPageSections";
import { NameImage } from "./shiny/NameImage";
import PlayerSearch from "./shiny/PlayerSearch";
import { seasonLabel } from "./shiny/Navbar";
import PillSwitch from "./shiny/PillSwitch";
import ViewTabs from "./shiny/ViewTabs";
import {
  activeChipCount,
  Chip,
  ChipsRow,
  chipDate,
  contextChips,
  OutputArea,
  seasonChipLabel,
  TabFrame,
  teamChoices,
  useTabData,
  useTabQuery,
  useVersion,
} from "./shiny/TabKit";
import { LoadingOutline } from "./shiny/Loading";

export default function PlayerPageClient({
  league,
  slug,
  initial,
  search,
}: {
  league: League;
  slug: string;
  initial?: { url: string; data: PlayerPageAnswer | null };
  /** Replaces the header's "Find a player" box (the default is PlayerSearch). */
  search?: ReactNode;
}) {
  const { query, set } = useTabQuery(league, PLAYER_PAGE_CLIENT_DEFAULTS),
    euro = league !== "il";
  const { data, loading, error, retry, version } = useTabData<PlayerPageAnswer>(
    playerPageApiPath(league, slug, query),
    initial,
  );
  const updated = useVersion(league, version, retry);
  const seasons = data?.seasons ?? [];
  const sel = selectedSeason(seasons, query);
  const current = seasons.find((s) => s.season === sel) ?? null;
  // The season the season-scoped filters belong to: the one the link came
  // from, else the one on show (a scoped filter set here makes it `from`).
  const filterSeason = query.from || String(sel ?? query.season);
  const refs = (
    seasons.find((s) => String(s.season) === filterSeason) ?? current
  )?.refs;
  const fq = { ...query, season: filterSeason, teams: "", players: "" };
  const setFilter = (patch: Patch) =>
    set(
      !query.from && SEASON_SCOPED_KEYS.some((k) => patch[k])
        ? { ...patch, from: filterSeason }
        : patch,
    );
  const mode: PlayerMode =
    data?.mode ??
    ((PLAYER_MODES as readonly string[]).includes(query.view)
      ? (query.view as PlayerMode)
      : "Per Game");
  const onMode = (view: string) => set({ view });
  const teams = teamChoices(league, filterSeason, refs?.teams);
  const reset = () =>
    set({
      ...Object.fromEntries(
        Object.keys(queryDefaults(league, PLAYER_PAGE_QUERY_DEFAULTS)).map(
          (k) => [k, null],
        ),
      ),
      season: query.season,
      season_sel: sel == null ? null : String(sel),
      cols: query.cols,
    });
  const chips = contextChips({
    p: "ts",
    league,
    query: fq,
    set: setFilter,
    teams,
    datesAlways: false,
    teamKey: "teams",
    teamFocus: "ts_teams",
    datesFocus: "ts_dates",
    seasonTypes: refs?.gameTypes,
  });
  if (query.clutch === "true")
    chips.push(
      <Chip
        key="clutch"
        label={`Clutch: ${query.clutch_margin} pts / ${query.clutch_minutes} min`}
        onClear={() => set({ clutch: null })}
      />,
    );
  const activeCount = activeChipCount(chips);
  const label = (s: number) => seasonLabel(s, !euro);
  // The team row the profile shows, per season: TOTAL (first) by default.
  const [picked, setPicked] = useState<{ season: number; index: number }>();
  const index =
    current &&
    picked?.season === current.season &&
    picked.index < current.rows.length
      ? picked.index
      : 0;
  // The header's GP and minutes: the season's headline row.
  const head = current?.rows[0];
  const person = data?.person;
  const teamRows = (current?.rows ?? []).filter(
    (r) => r.is_multi_team_total !== true,
  );
  const facts = [
    person?.heightM ? `${person.heightM.toFixed(2)} m` : "",
    person?.position ?? "",
    head ? `${formatNumber(head.gp, 0)} GP` : "",
    head
      ? `${formatNumber(head.minutes, 1)} min (${PLAYER_MODE_LABELS[mode].toLowerCase()})`
      : "",
  ].filter(Boolean);
  const columnView = parsePlayerColumnView(query.cols);
  return (
    <TabFrame
      league={league}
      tab="traditional_stats"
      page="players"
      paneValue="player_page"
      season={String(sel ?? query.season)}
      seasons={
        seasons.length ? seasons.map((s) => String(s.season)) : [query.season]
      }
      onSeason={(s) => set({ season_sel: s })}
      views={[...PLAYER_MODES]}
      view={mode}
      onView={onMode}
      updated={updated}
      filtersId="pp-filters"
      layout="drawer"
      sidebar={null}
      drawer={{
        sections: playerFilterSections({
          league,
          query: fq,
          set: setFilter,
          teams,
          rounds: refs?.rounds ?? [],
          phases: refs?.phases ?? [],
          seasonScoped: false,
        }),
        activeCount,
        onClearAll: reset,
      }}
      main={
        <div className="pp-page">
          <header className="pp-head">
            <div className="pp-photo">
              {person?.photo ? (
                <Image
                  src={person.photo}
                  alt=""
                  width={64}
                  height={64}
                  className="pp-photo-img"
                />
              ) : (
                <i className="bi bi-person" aria-hidden="true"></i>
              )}
            </div>
            <div className="pp-id">
              <h2 className="pp-name">{person?.name ?? "Player"}</h2>
              {!euro && person?.nameHe && (
                <p className="pp-name-he" lang="he" dir="rtl">
                  {person.nameHe}
                </p>
              )}
              {teamRows.length > 0 && (
                <ul className="pp-teams">
                  {teamRows.map((r) => (
                    <li key={String(r.team_id)}>
                      <NameImage
                        src={
                          typeof r.team_logo === "string" ? r.team_logo : null
                        }
                        kind="logo"
                      />
                      {String(r.team_name ?? "")}
                    </li>
                  ))}
                </ul>
              )}
              {facts.length > 0 && (
                <p className="pp-facts">{facts.join(" · ")}</p>
              )}
              <Link
                className="pp-back"
                href={playerStatsBackPath(league, query, filterSeason)}
                prefetch={false}
              >
                Back to Player Stats
              </Link>
            </div>
            <div className="pp-search" data-slot="player-search">
              {search ?? (
                <PlayerSearch
                  key={`${league}/${String(sel ?? query.season)}`}
                  league={league}
                  season={String(sel ?? query.season)}
                  query={{ season: String(sel ?? query.season) }}
                />
              )}
            </div>
          </header>
          <div className="ps-views-row pp-controls">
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
          </div>
          <ChipsRow
            p="ts"
            seasonChip={seasonChipLabel(league, String(sel ?? query.season))}
            chips={chips}
            activeCount={activeCount}
            active={activeCount > 0}
            onClearAll={reset}
          />
          <OutputArea
            id="pp_output"
            loading={loading}
            error={error}
            retry={retry}
            onClear={reset}
          >
            {!data || !current ? (
              <LoadingOutline shape="profile" label="Loading player…" />
            ) : (
              <>
                {data.person.slug.startsWith("s") && (
                  <p className="pp-note" role="note">
                    Other seasons can&apos;t be linked for this player.
                  </p>
                )}
                <PlayerProfile
                  key={current.season}
                  title={`${label(current.season)} profile`}
                  season={current}
                  league={league}
                  index={index}
                  onIndex={(i) =>
                    setPicked({ season: current.season, index: i })
                  }
                />
                <PlayerOnOff season={current} />
                <section
                  className="pp-section"
                  aria-labelledby="pp-seasons-title"
                >
                  <h3 className="pp-title" id="pp-seasons-title">
                    By season
                  </h3>
                  <ViewTabs
                    views={[...PLAYER_COLUMN_VIEWS]}
                    view={columnView}
                    onView={(v) =>
                      set({
                        cols: playerColumnViewParam(v as PlayerColumnView),
                      })
                    }
                  />
                  <PlayerSeasons
                    seasons={seasons}
                    selected={sel}
                    onSelect={(s) => set({ season_sel: String(s) })}
                    league={league}
                    mode={mode}
                    view={columnView}
                    seasonLabel={label}
                    date={chipDate}
                  />
                </section>
              </>
            )}
          </OutputArea>
        </div>
      }
    />
  );
}
