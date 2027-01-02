"use client";
import layout from "@/data/layoutUi.json";
import { useMemo, useSyncExternalStore } from "react";
import DataTable, {
  formatNumber,
  heat,
  type Column,
  type Group,
} from "./DataTable";
import ColumnsMenu from "./ColumnsMenu";
import LuckNet from "./LuckNet";
import { useStoredList } from "@/lib/storedList";
import type { Row, League } from "@/rules/gameLogs";
import { rankRamp, type TeamView } from "@/rules/teamRatings";
import { SP_SUFFIX, SP_LABELS } from "@/rules/onoff";
import { shareLowerIsBetter } from "@/rules/order";
import { rRound } from "@/rules/round";
import ui from "@/data/shinyUi.json";
const TRAD_LABELS: Record<string, string> = {
  pts: "PTS",
  reb: "REB",
  oreb: "OREB",
  dreb: "DREB",
  ast: "AST",
  stl: "STL",
  blk: "BLK",
  dfl: "DFL",
  tov: "TOV",
  fgm: "FGM",
  fga: "FGA",
  fg_pct: "FG%",
  "2pm": "2PM",
  "2pa": "2PA",
  two_pct: "2P%",
  "3pm": "3PM",
  "3pa": "3PA",
  tp_pct: "3P%",
  ftm: "FTM",
  fta: "FTA",
  ft_pct: "FT%",
  efg: "eFG%",
  ts: "TS%",
};
const TRAD_ORDER = [
  "pts",
  "reb",
  "oreb",
  "dreb",
  "ast",
  "stl",
  "blk",
  "dfl",
  "tov",
  "fgm",
  "fga",
  "fg_pct",
  "2pm",
  "2pa",
  "two_pct",
  "3pm",
  "3pa",
  "tp_pct",
  "ftm",
  "fta",
  "ft_pct",
  "efg",
  "ts",
];
const ORDER_KEY = "onoff.traditional_team.visible_col_order.v1";
const EMPTY_ORDER: string[] = [];
let orderRaw: string | null = null,
  orderSnapshot = EMPTY_ORDER;
function readOrder() {
  try {
    const raw = localStorage.getItem(ORDER_KEY);
    if (raw !== orderRaw) {
      orderRaw = raw;
      const value = JSON.parse(raw ?? "[]");
      orderSnapshot = Array.isArray(value)
        ? [...new Set(value.filter((v): v is string => typeof v === "string"))]
        : EMPTY_ORDER;
    }
  } catch {}
  return orderSnapshot;
}
function subscribeOrder(notify: () => void) {
  window.addEventListener("storage", notify);
  window.addEventListener("ibpl-team-column-order", notify);
  return () => {
    window.removeEventListener("storage", notify);
    window.removeEventListener("ibpl-team-column-order", notify);
  };
}
function saveOrder(ids: string[]) {
  try {
    localStorage.setItem(ORDER_KEY, JSON.stringify(ids));
    orderRaw = localStorage.getItem(ORDER_KEY);
  } catch {}
  orderSnapshot = ids;
  window.dispatchEvent(new Event("ibpl-team-column-order"));
}
export default function TeamRatingsTable({
  rows,
  view,
  league,
  side,
  display,
}: {
  rows: Row[];
  view: TeamView;
  league: League;
  side: string;
  display: string;
}) {
  const saved = useSyncExternalStore(
    subscribeOrder,
    readOrder,
    () => EMPTY_ORDER,
  );
  const [hidden, setHidden] = useStoredList(`${ORDER_KEY}.hidden`);
  const columns = useMemo(() => {
    const cols: Column[] = [];
    const plain = (id: string, label: string, digits = 0) =>
      cols.push({
        id,
        label,
        render: (r) => ({
          node: formatNumber(r[id], digits),
          text: formatNumber(r[id], digits),
        }),
      });
    const metric = (id: string, label: string, asc = false, border = false) => {
      const maxRank = Math.max(
        2,
        ...rows.flatMap((r) =>
          ["off_ppp", "def_ppp", "net_rtg"].map((m) =>
            Number(r[`rank_${m}`] ?? 0),
          ),
        ),
      );
      const rankColors = rankRamp(maxRank);
      cols.push({
        id,
        label,
        descFirst: !asc,
        cls: border ? "section-left-border" : undefined,
        title:
          id === "off_oreb"
            ? ui.offOrebTooltip
            : id === "def_oreb"
              ? ui.defOrebTooltip
              : undefined,
        sortValue: (r) => (r[id] == null ? null : Number(r[id])),
        render: (r) => {
          const v = r[id],
            rk = r[`rank_${id}`],
            delta = r[`delta_${id}`],
            shot = view === "shot_profile";
          const value =
            v == null
              ? shot
                ? "--"
                : "NA"
              : rRound(Number(v), 1).toFixed(1) + (shot ? "%" : "");
          const arrow =
            delta == null
              ? "—"
              : Number(delta) > 0
                ? `▲${delta}`
                : Number(delta) < 0
                  ? `▼${Math.abs(Number(delta))}`
                  : "↔";
          const text =
            shot && v == null
              ? "--"
              : `${value}\n#${rk ?? "NA"}${shot ? "" : `\n${arrow}`}`;
          const bg =
            view === "summary"
              ? rk == null
                ? undefined
                : rankColors[Number(rk) - 1]
              : heat(r[`pr_${id === "net_rtg" ? "net" : id}`], false);
          return {
            node:
              shot && v == null ? (
                "--"
              ) : (
                <>
                  {value}
                  <br />#{rk ?? "NA"}
                  {!shot && (
                    <>
                      <br />
                      {arrow}
                    </>
                  )}
                </>
              ),
            text,
            bg,
          };
        },
      });
    };
    cols.push({ id: "team_name", label: "Team" });
    if (view === "traditional") {
      plain("gp", "GP", 1);
      plain("poss_on_floor", "Poss On Floor", 1);
      plain("minutes", "Min", 1);
      // EuroLeague records no deflections (dfl is NULL), as in Player Stats.
      for (const m of TRAD_ORDER.filter((m) => m !== "dfl" || league === "il"))
        metric(
          m,
          TRAD_LABELS[m],
          m === "tov" ? side !== "defense" : side === "defense",
        );
    } else if (view === "summary") {
      plain("games_played", "GP");
      plain("minutes", "Min", 1);
      plain("wins", "W");
      plain("losses", "L");
      metric("off_ppp", "Off PPP");
      metric("def_ppp", "Def PPP", true);
      metric("net_rtg", "Net Rtg");
      // The Shooting luck tag beside Net Rtg (rules/teamRatings teamShootingLuck).
      const net = cols[cols.length - 1],
        bare = net.render!;
      net.render = (r) => {
        const cell = bare(r);
        return r.luck_flag !== true
          ? cell
          : {
              ...cell,
              node: (
                <LuckNet
                  value={cell.node}
                  title={layout.tags.shooting.label}
                  parts={[
                    { label: "own 3PT", value: Number(r.luck_3pt_ours) },
                    {
                      label: "opponents' 3PT",
                      value: Number(r.luck_3pt_theirs),
                    },
                    {
                      label: "opponents' FT",
                      value: Number(r.luck_ft_theirs),
                    },
                  ]}
                  withoutLabel="Without luck"
                  without={Number(r.net_without_luck)}
                />
              ),
            };
      };
      plain("off_pace", "Off Pace", 1);
      plain("def_pace", "Def Pace", 1);
      plain("off_poss", "Off Poss");
      plain("def_poss", "Def Poss");
    } else {
      plain("minutes", "Min", 1);
      // How much data stands behind the row, right after the team.
      plain("off_poss", "Off Poss");
      plain("def_poss", "Def Poss");
      for (const s of ["off", "def"] as const) {
        if (view === "shot_profile")
          SP_SUFFIX.forEach((m, i) =>
            metric(
              `${s}_${m}`,
              // Every column but eFG% is a share of shots (user 2026-10-28).
              i === 0
                ? layout.shotProfile.efg
                : layout.shotProfile.labels[
                    SP_LABELS[i] as keyof typeof layout.shotProfile.labels
                  ],
              shareLowerIsBetter(s, m),
              i === 0,
            ),
          );
        else
          for (const [i, m] of ["ppp", "efg", "oreb", "tov", "ftr"].entries())
            metric(
              `${s}_${m}`,
              ["PPP", "eFG%", "OREB%", "TOV%", "FTR"][i],
              s === "off" ? m === "tov" : m !== "tov",
              i === 0,
            );
      }
      if (view === "four_factors") metric("net_rtg", "Net", false, true);
    }
    return cols;
  }, [rows, view, side, league]);
  const ordered =
    view === "traditional"
      ? [
          ...saved
            .map((id) => columns.find((c) => c.id === id))
            .filter((c): c is Column => !!c),
          ...columns.filter((c) => !saved.includes(c.id)),
        ]
      : columns;
  const moveTo = (from: string, to: string) => {
    const ids = ordered.map((c) => c.id),
      source = ids.indexOf(from),
      target = ids.indexOf(to);
    if (source < 0 || target < 0 || source === target) return;
    ids.splice(source, 1);
    ids.splice(target, 0, from);
    saveOrder(ids);
  };
  const groups: Group[] | undefined =
    view === "four_factors"
      ? [
          { label: "", span: 2 },
          { label: "Usage", span: 2 },
          { label: "Offense", span: 5 },
          { label: "Defense", span: 5 },
          { label: "", span: 1 },
        ]
      : view === "shot_profile"
        ? [
            { label: "", span: 2 },
            { label: "Usage", span: 2 },
            // A team's own shares, not an on-minus-off difference.
            { label: layout.shotProfile.teamGroupOff, span: 7 },
            { label: layout.shotProfile.teamGroupDef, span: 7 },
          ]
        : undefined;
  const csv =
    league !== "il" && view === "summary"
      ? "euroleague_team_ratings"
      : `${league === "il" ? "team_ratings" : "euroleague_team"}_${view}${view === "traditional" ? `_${side === "defense" ? "opponent" : "team"}_${display === "per75" ? "per_75_possessions" : display === "per40" ? "per_40_minutes" : "per_game"}` : ""}`;
  return (
    <>
      <DataTable
        rows={rows}
        columns={
          view === "traditional"
            ? ordered.filter((c) => !hidden.includes(c.id))
            : ordered
        }
        onColumnMove={view === "traditional" ? moveTo : undefined}
        tools={
          view === "traditional" ? (
            <ColumnsMenu
              columns={ordered}
              hidden={hidden}
              locked={["team_name"]}
              onMove={moveTo}
              onHidden={setHidden}
              onReset={() => {
                saveOrder([]);
                setHidden([]);
              }}
            />
          ) : undefined
        }
        groups={groups}
        defaultOrder={
          view === "four_factors"
            ? [{ id: "net_rtg", desc: true }]
            : view === "shot_profile"
              ? [{ id: "off_rim_share", desc: true }]
              : view === "traditional"
                ? [{ id: "team_name", desc: false }]
                : []
        }
        pageLength={50}
        csvName={csv}
        // The season is the same on every row: in the file, not the table
        // (user 2026-12-27).
        csvColumns={
          view === "summary"
            ? [{ id: "game_year", label: "Season" }, ...ordered]
            : undefined
        }
        csvLabel={
          view === "traditional"
            ? `Download ${side === "defense" ? "Opponent" : "Team"} CSV`
            : "Download CSV"
        }
        nameColumns={["team_name"]}
        moreInfo
      />
    </>
  );
}
