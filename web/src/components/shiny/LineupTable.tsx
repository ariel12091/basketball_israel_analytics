"use client";
import type { ReactNode } from "react";
import DataTable, {
  formatNumber,
  heat,
  shotCell,
  type Column,
} from "./DataTable";
import type { Row } from "@/rules/gameLogs";
import type { LineupView } from "@/rules/lineups";
import { rate, zero } from "@/rules/lineups";
import { rRound } from "@/rules/round";
import ui from "@/data/shinyUi.json";
import LuckNet from "./LuckNet";
import LineupFaces from "./LineupFaces";
import LineupNames, { lineupSurnames } from "./LineupNames";
export default function LineupTable({
  rows,
  view,
  onLineup,
  detail,
}: {
  rows: Row[];
  view: LineupView;
  onLineup: (r: Row) => void;
  /** The open lineup's game log, shown in place beneath its row. */
  detail?: (r: Row) => ReactNode;
}) {
  const ff = view === "four_factors";
  const cols: Column[] = [
    { id: "Team", label: "Team" },
    {
      id: "Players",
      label: "Players",
      render: (r) => ({
        node:
          r.is_total === 0 ? (
            <LineupNames value={r.Players} />
          ) : (
            <button
              type="button"
              className="ibpl-lineup-link"
              aria-label={String(r.Players)}
              onClick={() => onLineup(r)}
            >
              <LineupFaces names={r.Players} photos={r.player_photos} />
            </button>
          ),
        text: String(r.Players ?? ""),
      }),
      // The label floating over a scrolled row: surnames only (user
      // 2026-11-16); the TOTAL row keeps its own text.
      rowName: (r) =>
        r.is_total === 0 ? String(r.Players ?? "") : lineupSurnames(r.Players),
    },
  ];
  const number = (
    id: string,
    label: string,
    digits: number,
    pr?: string,
    border = false,
  ) =>
    cols.push({
      id,
      label,
      title:
        id === "off_oreb"
          ? ui.offOrebTooltip
          : id === "def_oreb"
            ? ui.defOrebTooltip
            : undefined,
      cls: border ? "section-left-border" : undefined,
      render: (r) => ({
        node: formatNumber(r[id], digits),
        text: formatNumber(r[id], digits),
        bg: r.is_total === 0 ? undefined : pr ? heat(r[pr], false) : undefined,
      }),
    });
  const shot = (side: string) => {
    const eligible = rows.filter(
      (r) => zero(r[side === "off" ? "Off Shot" : "Def Shot"]) >= 50,
    );
    const sum = (col: string) =>
      eligible.reduce((a, r) => a + zero(r[`${side}_${col}`]), 0);
    const avg2 = rRound(rate(sum("fg2_made"), sum("fg2_att")) ?? 53, 0),
      avg3 = rRound(rate(sum("fg3_made"), sum("fg3_att")) ?? 34, 0);
    cols.push({
      id: side === "off" ? "Off Shot" : "Def Shot",
      label: side === "off" ? "Off Shot" : "Def Shot",
      render: (r) =>
        shotCell(
          {
            fg2m: zero(r[`${side}_fg2_made`]),
            fg2a: zero(r[`${side}_fg2_att`]),
            fg3m: zero(r[`${side}_fg3_made`]),
            fg3a: zero(r[`${side}_fg3_att`]),
          },
          {
            defense: side === "def",
            minFga: 50,
            avg2,
            avg3,
            palette: "onoff",
            layout: true,
          },
        ),
    });
  };
  if (ff) {
    // How much data stands behind the row, right after the names.
    number("minutes", "Min", 1, undefined, true);
    number("total_poss", "Poss", 0);
    number("net_rtg", "Net", 1, "pr_net");
    for (const side of ["off", "def"]) {
      for (const [m, l] of [
        ["ppp", "PPP"],
        ["efg", "eFG%"],
        ["oreb", "OREB%"],
        ["tov", "TOV%"],
        ["ftr", "FTR"],
      ])
        number(`${side}_${m}`, l, 1, `pr_${side}_${m}`, m === "ppp");
      number(`${side}_poss`, "Poss", 0);
    }
  } else {
    number("minutes", "Min", 1);
    number("total_poss", "Total Poss", 0);
    number("off_ppp", "Off PPP", 1, "pr_ld_off_ppp");
    number("def_ppp", "Def PPP", 1, "pr_ld_def_ppp_i");
    number("net_rtg", "Net RTG", 1, "pr_ld_net");
    // helpers.R lineup_summary_datatable: the 3PT luck tag beside Net RTG.
    const net = cols[cols.length - 1],
      plain = net.render!;
    net.render = (r) => {
      const cell = plain(r);
      return r.is_total === 0 || r.luck_3pt_flag !== true
        ? cell
        : {
            ...cell,
            node: (
              <LuckNet
                value={cell.node}
                title="3PT luck"
                parts={[
                  { label: "lineup", value: Number(r.luck_3pt_ours) },
                  { label: "opponents", value: Number(r.luck_3pt_theirs) },
                ]}
                withoutLabel="Without 3PT luck"
                without={Number(r.net_without_3pt_luck)}
              />
            ),
          };
    };
    number("plus_minus", "+/-", 0);
    shot("off");
    shot("def");
    for (const [id, l] of [
      ["off_poss", "Off Poss"],
      ["off_pts", "Off Pts"],
      ["def_poss", "Def Poss"],
      ["def_pts", "Def Pts"],
      ["num_starters", "# Starters"],
    ])
      number(id, l, 0);
  }
  return (
    <DataTable
      columns={cols}
      rows={rows}
      defaultOrder={[]}
      pinTotals
      nameColumns={["Team", "Players"]}
      groups={
        ff
          ? [
              { label: "", span: 2 },
              { label: "Usage", span: 3, cls: "section-left-border" },
              { label: "Offense", span: 6, cls: "section-left-border" },
              { label: "Defense", span: 6, cls: "section-left-border" },
            ]
          : undefined
      }
      rowProps={(r) => ({
        className: r.is_total === 0 ? "ibpl-lineup-total" : "ibpl-row-opens",
      })}
      // A tap anywhere on the row opens its game log (user 2026-12-27); the
      // names' button is the keyboard's way in.
      onRowActivate={(r) => {
        if (r.is_total !== 0) onLineup(r);
      }}
      moreInfo
      detail={detail}
    />
  );
}
