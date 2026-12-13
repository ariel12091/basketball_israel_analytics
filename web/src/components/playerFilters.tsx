import type { ReactNode } from "react";
import type { League } from "@/rules/gameLogs";
import DateRangeInput from "./shiny/DateRangeInput";
import ClutchFilters from "./shiny/ClutchFilters";
import type { Choice } from "./shiny/Selectize";
import {
  seasonBounds,
  defaultDates,
  GameFiltersAccordion,
  type DrawerSection,
  type Query,
  type Patch,
} from "./shiny/TabKit";

/** The Dates, Clutch and Game filters sections of the player filter sheet,
 * shared by Player Stats and the player page. `seasonScoped: false` (a page
 * that spans seasons) labels the Dates section as this season only. A
 * `teamPicker` (Player Stats; the page ignores teams) goes first, above the
 * dates, as on every tab with both (user 2026-11-16). */
export function playerFilterSections({
  league,
  query,
  set,
  teams,
  rounds,
  phases,
  seasonScoped = true,
  teamPicker,
}: {
  league: League;
  query: Query;
  set: (patch: Patch) => void;
  teams: Choice[];
  rounds: number[];
  phases: string[];
  seasonScoped?: boolean;
  teamPicker?: ReactNode;
}): DrawerSection[] {
  const bounds = seasonBounds(league, query.season);
  return [
    {
      id: "dates",
      title: teamPicker
        ? "Teams and dates"
        : seasonScoped
          ? "Dates"
          : "Dates (this season only)",
      body: (
        <>
          {teamPicker}
          <DateRangeInput
            id="ts_dates"
            label="Date range"
            start={query.start || defaultDates(league, query.season).start}
            end={query.end || defaultDates(league, query.season).end}
            min={bounds.start}
            max={bounds.end}
            onChange={(start, end) => set({ start, end })}
          />
        </>
      ),
    },
    {
      id: "clutch",
      title: "Clutch",
      body: <ClutchFilters p="ts" query={query} set={set} />,
    },
    {
      id: "game",
      title: "Game filters",
      body: (
        <GameFiltersAccordion
          p="ts"
          league={league}
          query={query}
          set={set}
          teams={teams}
          rounds={rounds}
          phases={phases}
          oppRank
          bare
        />
      ),
    },
  ];
}
