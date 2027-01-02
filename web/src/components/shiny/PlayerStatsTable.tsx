"use client";
import { useSyncExternalStore } from "react";
import type { Row, League } from "@/rules/gameLogs";
import {
  PLAYER_LABELS,
  PLAYER_TIPS,
  PLAYER_SOFT_HEAT,
  PLAYER_LOWER_IS_BETTER,
  playerText,
  playerPr,
  playerRk,
  playerViewColumns,
  type PlayerColumnView,
  type PlayerMode,
} from "@/rules/playerStatsTable";
import Link from "next/link";
import { ordinal } from "@/rules/playerPerson";
import { playerPagePath, type Query } from "@/lib/tabQuery";
import DataTable, { heat, type Column } from "./DataTable";
import ColumnsMenu from "./ColumnsMenu";
import { useStoredList } from "@/lib/storedList";
const EMPTY: string[] = [];
const snapshots = new Map<string, { raw: string | null; value: string[] }>();
function read(key: string) {
  try {
    const raw = localStorage.getItem(key),
      old = snapshots.get(key);
    if (old?.raw === raw) return old.value;
    const parsed = JSON.parse(raw ?? "[]"),
      value = Array.isArray(parsed)
        ? [...new Set(parsed.filter((x): x is string => typeof x === "string"))]
        : EMPTY;
    snapshots.set(key, { raw, value });
    return value;
  } catch {
    return EMPTY;
  }
}
function subscribe(notify: () => void) {
  window.addEventListener("storage", notify);
  window.addEventListener("ibpl-player-columns", notify);
  return () => {
    window.removeEventListener("storage", notify);
    window.removeEventListener("ibpl-player-columns", notify);
  };
}
/** The columns every view starts with. */
const SHARED = new Set([
  "team_name",
  "Player",
  "gp",
  "minutes",
  "base_poss_pg",
  "base_min_pg",
]);
export default function PlayerStatsTable({
  rows,
  league,
  mode,
  columnView = "All",
  ranks = false,
  query,
}: {
  rows: Row[];
  league: League;
  mode: PlayerMode;
  /** Which column set shows; the full table when omitted. */
  columnView?: PlayerColumnView;
  /** Show each ranked value's league position beneath it. */
  ranks?: boolean;
  /** The table's page query: with it, a Player cell opens the player's page
   * (season and filters carried, `from` = this season). */
  query?: Query;
}) {
  const key =
    league === "il"
      ? "onoff.ts.visible_col_order.v1"
      : "onoff.euro.ts.visible_col_order.v1";
  const saved = useSyncExternalStore(
      subscribe,
      () => read(key),
      () => EMPTY,
    ),
    [hidden, setHidden] = useStoredList(`${key}.hidden`);
  const columns: Column[] = [
    { id: "team_name", label: "Team" },
    { id: "Player", label: "Player" },
  ];
  const add = (id: string, label: string, ranked = false) =>
    columns.push({
      id,
      label,
      title: PLAYER_TIPS[id],
      // Best first, by the list that colours the column.
      descFirst: !PLAYER_LOWER_IS_BETTER.has(id),
      render: (r) => {
        const text = playerText(id, r[id]);
        const rk = ranked && ranks ? r[playerRk(label)] : null;
        return {
          node:
            typeof rk === "number" ? (
              <>
                {text}
                <span className="ps-rank">
                  <span className="visually-hidden">, rank </span>
                  {ordinal(rk)}
                </span>
              </>
            ) : (
              text
            ),
          text,
          className: PLAYER_SOFT_HEAT.has(id) ? "ibpl-heat-soft" : undefined,
          bg:
            r.is_multi_team_total === true &&
            ["team_name", "Player"].includes(id)
              ? "rgba(var(--ibpl-accent-rgb), 0.18)"
              : ranked
                ? heat(r[playerPr(label)], PLAYER_LOWER_IS_BETTER.has(id))
                : undefined,
        };
      },
    });
  const BASE_LABELS: Record<string, string> = {
    base_poss_pg: "Poss/G",
    base_min_pg: "Min/G",
  };
  for (const id of playerViewColumns("All", mode, league).slice(2))
    add(
      id,
      PLAYER_LABELS[id] ?? BASE_LABELS[id],
      !["gp", "minutes", "poss_on_floor", ...Object.keys(BASE_LABELS)].includes(
        id,
      ),
    );
  for (const c of columns.slice(0, 2))
    c.render = (r) => {
      const slug = r[".person_id"];
      return {
        node:
          c.id === "Player" && query && typeof slug === "string" && slug ? (
            <Link
              className="ibpl-player-link"
              href={playerPagePath(league, slug, query, query.season)}
              prefetch={false}
            >
              {String(r.Player ?? "")}
            </Link>
          ) : (
            String(r[c.id] ?? "")
          ),
        text: String(r[c.id] ?? ""),
        bg:
          r.is_multi_team_total === true
            ? "rgba(var(--ibpl-accent-rgb), 0.18)"
            : undefined,
      };
    };
  const ordered = [
    ...saved
      .map((id) => columns.find((c) => c.id === id))
      .filter((c): c is Column => !!c),
    ...columns.filter((c) => !saved.includes(c.id)),
  ];
  // The view picks which columns show; the stored order and hidden list are
  // shared by every view (a column hidden in Main stays hidden in All).
  const inView = new Set(playerViewColumns(columnView, mode, league)),
    visible = ordered.filter((c) => inView.has(c.id));
  // A theme opens on its own stats: on a phone the columns every view shares
  // fill the screen, so a switch would look like nothing happened.
  const startColumn =
    columnView === "Main" || columnView === "All"
      ? undefined
      : visible.find((c) => !SHARED.has(c.id) && !hidden.includes(c.id))?.id;
  const move = (from: string, to: string) => {
    const ids = ordered.map((c) => c.id),
      a = ids.indexOf(from),
      b = ids.indexOf(to);
    if (a < 0 || b < 0 || a === b) return;
    ids.splice(a, 1);
    ids.splice(b, 0, from);
    try {
      localStorage.setItem(key, JSON.stringify(ids));
    } catch {}
    window.dispatchEvent(new Event("ibpl-player-columns"));
  };
  return (
    <>
      <DataTable
        rows={rows}
        columns={visible.filter((c) => !hidden.includes(c.id))}
        defaultOrder={[]}
        onColumnMove={move}
        tools={
          <ColumnsMenu
            columns={visible}
            hidden={hidden}
            locked={["team_name", "Player"]}
            onMove={move}
            onHidden={setHidden}
            onReset={() => {
              try {
                localStorage.removeItem(key);
              } catch {}
              window.dispatchEvent(new Event("ibpl-player-columns"));
              setHidden([]);
            }}
          />
        }
        pageLength={50}
        csvName={`${league === "il" ? "israeli_league" : "euroleague"}_player_stats`}
        nameColumns={["Player", "team_name"]}
        startColumn={startColumn}
        moreInfo
        rowProps={(r) => ({
          className: `${r.is_multi_team_total === true ? "ibpl-player-total " : ""}${r.rate_eligible === false ? "ibpl-player-ineligible" : ""}`,
        })}
      />
    </>
  );
}
