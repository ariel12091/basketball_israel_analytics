"use client";
// The three On/Off tables (helpers.R onoff_summary_datatable(),
// onoff_four_factors_datatable(), server_tab1.R's Shot Profile branch) on the
// shared DataTable: their columns, grouped headers, cell renderers, heat
// polarity, default order and page sizes, plus the client behaviours app.js
// adds to them -- the Net cell's 3PT luck / sample-size tooltip and the row
// pivot menu (inventory ON-07..ON-11, ON-13, X-17).
import { useEffect, useMemo, useState, type ReactNode } from "react";
import { useRouter } from "next/navigation";
import ui from "@/data/shinyUi.json";
import type { League, Row } from "@/rules/gameLogs";
import { shareLowerIsBetter } from "@/rules/order";
import {
  FF_METRIC_MAP,
  FF_RTG_MAP,
  SP_LABELS,
  SP_SUFFIX,
  SUMMARY_SHOT_MAP,
  summaryShotAverages,
} from "@/rules/onoff";
import DataTable, {
  formatNumber,
  heat,
  shotCell,
  type Cell,
  type Column,
  type Group,
} from "./DataTable";
import MoreInfo from "./MoreInfo";
import layout from "@/data/layoutUi.json";
import { tagText, type TagKind } from "./tagText";
import { luckTag } from "@/rules/luck";
import { luckNote } from "./LuckNet";

/** A row tag's meaning and its worked example; a legend luck pill
 * (`luck` < 0 for "▲ Unlucky", > 0 for "▼ Lucky") says its direction first. */
export function TagWhy({
  league,
  kind,
  luck,
}: {
  league: League;
  kind: TagKind;
  /** A number: that side's note. "both": the Unlucky and Lucky notes, so
   * the legend's two luck tags open the same explanation (user 2026-12-24). */
  luck?: number | "both";
}) {
  const t = tagText(league, kind);
  return (
    <div className="onoff-tip-why">
      {luck === "both" ? (
        <>
          <p>{luckNote(-1)}</p>
          <p>{luckNote(1)}</p>
        </>
      ) : (
        luck != null && <p>{luckNote(luck)}</p>
      )}
      <p>{t.text}</p>
      {t.example && <p className="onoff-tip-example">{t.example}</p>}
    </div>
  );
}

const SEP = "section-left-border";
const num = (v: unknown) => (v == null || v === "" ? null : Number(v));
const signed = (v: unknown, digits: number) => {
  const n = num(v);
  if (n == null || Number.isNaN(n)) return v == null ? "" : String(v);
  return (n > 0 ? "+" : "") + n.toFixed(digits);
};

/** range_cell_js(): headline, the league-range track with the on and off
 * dots, the "on | off" pair beneath, and an optional extra line. */
function RangeCell({
  value,
  on,
  off,
  onPct,
  offPct,
  extra,
  details = true,
}: {
  value: string;
  on: string;
  off: string;
  onPct: number | null;
  offPct: number | null;
  extra?: ReactNode;
  details?: boolean;
}) {
  if (!details)
    return (
      <div className="diff-val" style={{ marginBottom: 0 }}>
        {value}
      </div>
    );
  if (onPct == null)
    return (
      <>
        <div className="diff-val unranked">{value}</div>
        <div className="rank-bar-container hidden"></div>
        <div className="sub-text" style={{ opacity: 0.5 }}>
          {on} | {off}
        </div>
        {extra}
      </>
    );
  const o = offPct ?? 0;
  return (
    <>
      <div className="diff-val">{value}</div>
      <div className="rank-bar-container">
        <div className="rank-track"></div>
        <div
          className="range-connect"
          style={{
            left: `${Math.min(onPct, o)}%`,
            width: `${Math.abs(onPct - o)}%`,
          }}
        ></div>
        <div
          className="dot-off"
          style={{ left: `${o}%` }}
          title={`Off: ${off}`}
        ></div>
        <div
          className="dot-on"
          style={{ left: `${onPct}%` }}
          title={`On: ${on}`}
        ></div>
      </div>
      <div className="sub-text">
        <span style={{ fontWeight: 700, color: "var(--ibpl-cell-text)" }}>
          {on}
        </span>{" "}
        <span style={{ opacity: 0.6 }}>|</span>{" "}
        <span
          style={{
            fontSize: "0.85em",
            opacity: 0.72,
            color: "var(--ibpl-cell-text-2)",
          }}
        >
          {off}
        </span>
      </div>
      {extra}
    </>
  );
}

// ---- Net cell tooltip (app.js "On/Off Net cell tooltip") ------------------
function TipVal({ v }: { v: number }) {
  return (
    <b className={`onoff-tip-val ${v > 0 ? "is-pos" : v < 0 ? "is-neg" : ""}`}>
      {(v > 0 ? "+" : "") + v.toFixed(1)}
    </b>
  );
}
export function TipBody({
  row,
  kind,
}: {
  row: Row;
  kind: "all" | "luck" | "sample";
}) {
  const net = Number(row["Net RTG Diff"]);
  const o = num(row.luck_3pt_ours),
    t = num(row.luck_3pt_theirs),
    p = num(row.net_padded);
  const on = num(row["ON Poss"]),
    off = num(row["OFF Poss"]);
  const flagged = row.sample_flag === true;
  return (
    <>
      {kind !== "sample" && o != null && t != null && (
        <div className="onoff-tip-section is-luck">
          <div className="onoff-tip-title">3PT luck</div>
          <div className="onoff-tip-row">
            <span>3PT shooting added</span>
            <TipVal v={o + t} />
          </div>
          <div className="onoff-tip-sub">
            team <TipVal v={o} /> · opponents <TipVal v={t} />
          </div>
          <div className="onoff-tip-row">
            <span>Without 3PT luck</span>
            <TipVal v={net - o - t} />
          </div>
          <div className="onoff-tip-note">{luckNote(o + t)}</div>
        </div>
      )}
      {kind !== "luck" && p != null && (
        <div className="onoff-tip-section is-sample">
          <div className="onoff-tip-title">
            {flagged ? "Small sample" : "Sample size"}
          </div>
          {on != null && off != null && (
            <div className="onoff-tip-row">
              <span>Possessions</span>
              <b className="onoff-tip-val">
                {Math.round(on)} on · {Math.round(off)} off
              </b>
            </div>
          )}
          <div className="onoff-tip-row">
            <span>Adjusted for sample size</span>
            <TipVal v={p} />
          </div>
          {flagged && (
            <div className="onoff-tip-note">
              {on != null && off != null
                ? `Only ${Math.round(Math.min(on, off))} possessions ${on < off ? "on" : "off"} court, far fewer than most rows in this table.`
                : "Rests on far fewer possessions than most rows in this table."}
            </div>
          )}
        </div>
      )}
    </>
  );
}
/** The Net RTG Diff cell: the number (+2 decimals) and tags for 3PT luck and
 * small sample, each a MoreInfo (design 2026-10-28 § 6): the number shows
 * every section, a tag its own section plus what the tag means. */
function NetCell({ row, league = "il" }: { row: Row; league?: League }) {
  const val = Number(row["Net RTG Diff"]);
  const txt = (val > 0 ? "+" : "") + val.toFixed(2);
  const hasLuck =
    num(row.luck_3pt_ours) != null && num(row.luck_3pt_theirs) != null;
  const hasPad = num(row.net_padded) != null;
  if (!hasLuck && !hasPad) return <>{txt}</>;
  const luckLabel = hasLuck
    ? luckTag(num(row.luck_3pt_ours)! + num(row.luck_3pt_theirs)!)
    : "";
  const pop = (kind: "all" | "luck" | "sample") => (
    <div className="onoff-tip-pop" data-kind={kind}>
      <TipBody row={row} kind={kind} />
      {kind !== "all" && <TagWhy league={league} kind={kind} />}
    </div>
  );
  return (
    <span className="onoff-net-tip" data-tip-kind="all">
      <MoreInfo label={txt} ariaLabel={`Net ${txt}: 3PT luck and sample size`}>
        {pop("all")}
      </MoreInfo>
      {hasLuck && row.luck_3pt_flag === true && (
        <MoreInfo
          label={luckLabel}
          ariaLabel={`${luckLabel}: ${layout.tags.luck.label}`}
          className="onoff-luck-tag"
        >
          {pop("luck")}
        </MoreInfo>
      )}
      {hasPad && row.sample_flag === true && (
        <MoreInfo label={layout.tags.sample.label} className="onoff-luck-tag">
          {pop("sample")}
        </MoreInfo>
      )}
    </span>
  );
}

// ---- Pivot menu (app.js "Pivot menu") ---------------------------------------
type Pivot = { row: Row; x: number; y: number; opener: HTMLElement };
function PivotMenu({
  pivot,
  league,
  season,
  onClose,
}: {
  pivot: Pivot;
  league: League;
  season: string;
  onClose: () => void;
}) {
  const router = useRouter();
  const team = String(pivot.row.team_id ?? ""),
    player = String(pivot.row.player_id ?? "");
  const teamKey = league === "il" ? "team" : "teams";
  // ACTIONS in app.js: each needs its entity and a destination tab.
  const items = [
    player && {
      label: "Lineups with this player",
      href: `/${league}/lineups?season=${season}&team=${team}&players_on=${player}`,
    },
    team && {
      label: "Lineups for this team",
      href: `/${league}/lineups?season=${season}&team=${team}`,
    },
    team && {
      label: "Game log for this team",
      href: `/${league}/game-logs?season=${season}&${teamKey}=${team}`,
    },
  ].filter(Boolean) as { label: string; href: string }[];
  useEffect(() => {
    const close = (e: Event) => {
      if (e.type === "keydown" && (e as KeyboardEvent).key !== "Escape") return;
      if (
        e.type === "click" &&
        (e.target as HTMLElement).closest(".ibpl-pivot-menu")
      )
        return;
      onClose();
      if (e.type === "keydown") pivot.opener.focus();
    };
    const timer = setTimeout(() => document.addEventListener("click", close));
    document.addEventListener("keydown", close);
    window.addEventListener("resize", onClose);
    window.addEventListener("scroll", onClose, true);
    return () => {
      clearTimeout(timer);
      document.removeEventListener("click", close);
      document.removeEventListener("keydown", close);
      window.removeEventListener("resize", onClose);
      window.removeEventListener("scroll", onClose, true);
    };
  }, [pivot, onClose]);
  return (
    <div
      className="ibpl-pivot-menu"
      role="group"
      aria-label="Go to"
      style={{
        position: "fixed",
        left: Math.min(pivot.x, innerWidth - 228),
        top: Math.min(pivot.y, innerHeight - 140),
      }}
    >
      {items.map((it, i) => (
        <button
          key={it.label}
          type="button"
          className="ibpl-pivot-item"
          autoFocus={i === 0}
          onClick={() => {
            onClose();
            router.push(it.href);
          }}
        >
          {it.label}
        </button>
      ))}
    </div>
  );
}

// ---- Column builders --------------------------------------------------------
type Ctx = {
  onPivot: (p: Pivot) => void;
  /** For the tags' worked examples; the Ask display omits it (Israeli). */
  league?: League;
  showImpact: boolean;
  showRanges: boolean;
};
const USAGE_IDS = ["minutes", "ON Poss", "OFF Poss"];
/** Phones (user 2026-12-23): the group the table is sorted by comes straight
 * after the names, so the order explains itself; Usage follows it. */
export function usageAfterFirstGroup(
  columns: Column[],
  groups: Group[],
): { columns: Column[]; groups: Group[] } {
  const at = columns.findIndex((c) => c.id === USAGE_IDS[0]);
  if (at < 0 || groups[1]?.label !== "Usage" || !groups[2])
    return { columns, groups };
  const usageCols = columns.slice(at, at + USAGE_IDS.length);
  const next = columns.slice(
    at + USAGE_IDS.length,
    at + USAGE_IDS.length + groups[2].span,
  );
  const rest = columns.slice(at + USAGE_IDS.length + groups[2].span);
  const sep = (c: Column): Column =>
    (c.cls ?? "").includes(SEP)
      ? c
      : { ...c, cls: `${SEP} ${c.cls ?? ""}`.trim() };
  return {
    columns: [
      ...columns.slice(0, at),
      ...next.map((c, i) => (i === 0 ? sep(c) : c)),
      ...usageCols,
      ...rest,
    ],
    groups: [
      groups[0],
      { ...groups[2], cls: groups[2].cls ?? SEP },
      groups[1],
      ...groups.slice(3),
    ],
  };
}
const plain =
  (
    id: string,
    digits: number | null,
    heatCol?: [string, boolean],
  ): Column["render"] =>
  (row) => {
    const text =
      digits == null
        ? row[id] == null
          ? ""
          : String(row[id])
        : formatNumber(row[id], digits);
    return {
      node: text,
      text,
      bg: heatCol ? heat(row[heatCol[0]], heatCol[1]) : undefined,
    };
  };
const diff2 =
  (id: string, heatCol?: [string, boolean]): Column["render"] =>
  (row) => {
    const text = signed(row[id], 2);
    return {
      node: text,
      text,
      bg: heatCol ? heat(row[heatCol[0]], heatCol[1]) : undefined,
    };
  };
/** The Summary cells' percentile column and polarity (true = lower is
 * better). The player page's On/Off lines read the same pairs (pinned). */
export const ONOFF_SUMMARY_HEAT: Record<string, [string, boolean]> = {
  "Net RTG Diff": ["pr_net", false],
  "Off ON PPP": ["pr_off_on", false],
  "Def ON PPP": ["pr_def_on_inv", false],
  "On Net RTG": ["pr_on_net", false],
  "Off OFF PPP": ["pr_off_off", false],
  "Def OFF PPP": ["pr_def_off_inv", false],
  "Off Net RTG": ["pr_off_net", false],
};
function nameCols(ctx: Ctx): Column[] {
  const pivot: Partial<Column> = {
    tdProps: () => ({
      "data-pivot-trigger": "",
    }),
    onActivate: (row, cell, at) =>
      ctx.onPivot({ row, x: at.x, y: at.y, opener: cell }),
  };
  return [
    { id: "Team", label: "Team", ...pivot },
    { id: "Player", label: "Player", ...pivot },
  ];
}
const USAGE = "onoff-usage-col";
const usage = (first = SEP): Column[] => [
  {
    id: "minutes",
    label: "Min",
    cls: `${first} ${USAGE}`,
    render: plain("minutes", 1),
  },
  {
    id: "ON Poss",
    label: "On-court Poss",
    title: ui.columnTooltips["ON Poss"],
    cls: USAGE,
    render: plain("ON Poss", 0),
  },
  {
    id: "OFF Poss",
    // Off-court, not offensive: Shiny's "Off Poss" tooltip says offensive.
    label: "Off-court Poss",
    title: ui.columnTooltips["OFF Poss"],
    cls: USAGE,
    render: plain("OFF Poss", 0),
  },
];

export function summaryColumns(rows: Row[], ctx: Ctx): Column[] {
  const avgs = summaryShotAverages(rows);
  const shot = (dn: string): Column => {
    const [m2, a2, m3, a3] = SUMMARY_SHOT_MAP[dn];
    return {
      id: dn,
      label: dn.startsWith("Off") ? "Off Shot" : "Def Shot",
      render: (row) =>
        shotCell(
          {
            fg2m: Number(row[m2] ?? 0) || 0,
            fg2a: Number(row[a2] ?? 0) || 0,
            fg3m: Number(row[m3] ?? 0) || 0,
            fg3a: Number(row[a3] ?? 0) || 0,
          },
          {
            defense: dn.startsWith("Def"),
            minFga: 50,
            avg2: avgs[dn].fg2,
            avg3: avgs[dn].fg3,
            palette: "onoff",
            layout: true,
          },
        ),
    };
  };
  return [
    ...nameCols(ctx),
    // How much data stands behind the row, right after the names.
    ...usage(),
    {
      id: "Net RTG Diff",
      label: "Net",
      cls: SEP,
      render: (row): Cell => ({
        node:
          row["Net RTG Diff"] == null ? (
            ""
          ) : (
            <NetCell row={row} league={ctx.league} />
          ),
        text: signed(row["Net RTG Diff"], 2),
        bg: heat(
          row[ONOFF_SUMMARY_HEAT["Net RTG Diff"][0]],
          ONOFF_SUMMARY_HEAT["Net RTG Diff"][1],
        ),
      }),
    },
    {
      id: "Off ON Diff",
      label: "Off",
      render: diff2("Off ON Diff", ["pr_off_on_d", false]),
    },
    {
      id: "Def ON Diff",
      label: "Def",
      render: diff2("Def ON Diff", ["pr_def_on_d", true]),
    },
    {
      id: "Off ON PPP",
      label: "Off PPP",
      cls: SEP,
      render: plain("Off ON PPP", 1, ONOFF_SUMMARY_HEAT["Off ON PPP"]),
    },
    {
      id: "Def ON PPP",
      label: "Def PPP",
      render: plain("Def ON PPP", 1, ONOFF_SUMMARY_HEAT["Def ON PPP"]),
    },
    {
      id: "On Net RTG",
      label: "Net Rtg",
      render: diff2("On Net RTG", ONOFF_SUMMARY_HEAT["On Net RTG"]),
    },
    shot("Off Shot ON"),
    shot("Def Shot ON"),
    {
      id: "Off OFF PPP",
      label: "Off PPP",
      cls: SEP,
      render: plain("Off OFF PPP", 1, ONOFF_SUMMARY_HEAT["Off OFF PPP"]),
    },
    {
      id: "Def OFF PPP",
      label: "Def PPP",
      render: plain("Def OFF PPP", 1, ONOFF_SUMMARY_HEAT["Def OFF PPP"]),
    },
    {
      id: "Off Net RTG",
      label: "Net Rtg",
      render: diff2("Off Net RTG", ONOFF_SUMMARY_HEAT["Off Net RTG"]),
    },
    shot("Off Shot OFF"),
    shot("Def Shot OFF"),
  ];
}
export const SUMMARY_GROUPS: Group[] = [
  { label: "", span: 2 },
  { label: "Usage", span: 3, cls: SEP },
  { label: "Net Impact", span: 3, cls: SEP },
  { label: "On Court Stats", span: 5, cls: SEP },
  { label: "Off Court Stats", span: 5, cls: SEP },
];

const FACTOR: Record<string, "efg" | "oreb" | "tov" | "ftr"> = {
  "Off eFG% Diff": "efg",
  "Off OREB% Diff": "oreb",
  "Off TOV% Diff": "tov",
  "Off FTR Diff": "ftr",
  "Def eFG% Diff": "efg",
  "Def OREB% Diff": "oreb",
  "Def TOV% Diff": "tov",
  "Def FTR Diff": "ftr",
};
/** The Four Factors cells' percentile column and polarity (true = lower is
 * better). The player page's On/Off lines read the same pairs (pinned). */
export const ONOFF_FF_HEAT: Record<string, [string, boolean]> = {
  "Net Diff": ["pr_net_diff", false],
  "Off Rtg Diff": ["pr_off_rtg", false],
  "Def Rtg Diff": ["pr_def_rtg", true],
  "Off eFG% Diff": ["pr_diff_off_efg", false],
  "Off OREB% Diff": ["pr_diff_off_oreb", false],
  "Off FTR Diff": ["pr_diff_off_ftr", false],
  "Off TOV% Diff": ["pr_diff_off_tov", true],
  "Def eFG% Diff": ["pr_diff_def_efg", true],
  "Def OREB% Diff": ["pr_diff_def_oreb", true],
  "Def FTR Diff": ["pr_diff_def_ftr", true],
  "Def TOV% Diff": ["pr_diff_def_tov", false],
};
/** ff_diff_cell_js(): values as JavaScript prints them, "-" for empty or 0
 * (`row[i] || '-'`), the unit, and the est. +/-X pts line when shown. */
function ffCell(
  id: string,
  on: string,
  off: string,
  unit: string,
  impact: boolean,
  showRanges: boolean,
): Column["render"] {
  const js = (v: unknown) =>
    v == null || v === "" || Number(v) === 0 ? "-" : String(Number(v));
  return (row) => {
    const d = row[id];
    let value =
      d == null ? "-" : Number(d) > 0 ? `+${Number(d)}` : String(Number(d));
    if (value !== "-") value += unit;
    const onV = js(row[on]),
      offV = js(row[off]);
    let est: ReactNode = null;
    if (impact && d != null && !Number.isNaN(Number(d))) {
      const e = Number(d) * ui.ffImpactWeights[FACTOR[id]];
      est = (
        <div className="ff-impact-est" title={ui.ffImpactEstTitle}>
          est. {(e >= 0 ? "+" : "−") + Math.abs(e).toFixed(1)}
          {id.startsWith("Def") ? " pts allowed" : " pts"}
        </div>
      );
    }
    return {
      node: (
        <RangeCell
          value={value}
          on={onV === "-" ? "-" : onV + unit}
          off={offV === "-" ? "-" : offV + unit}
          onPct={num(row[`${on}_rank`])}
          offPct={num(row[`${off}_rank`])}
          extra={est}
          details={showRanges}
        />
      ),
      text: value,
      bg: heat(row[ONOFF_FF_HEAT[id][0]], ONOFF_FF_HEAT[id][1]),
      className: unit ? "onoff-factor-cell" : "onoff-rtg-cell",
    };
  };
}
export function ffColumns(ctx: Ctx): Column[] {
  const factor = (
    id: string,
    label: string,
    cls?: string,
    title?: string,
  ): Column => ({
    id,
    label,
    cls,
    title,
    render: ffCell(
      id,
      FF_METRIC_MAP[id][0],
      FF_METRIC_MAP[id][1],
      "%",
      ctx.showImpact,
      ctx.showRanges,
    ),
  });
  const rating = (id: string): Column => ({
    id,
    label: "Diff",
    cls: SEP,
    render: ffCell(
      id,
      FF_RTG_MAP[id][0],
      FF_RTG_MAP[id][1],
      "",
      false,
      ctx.showRanges,
    ),
  });
  return [
    ...nameCols(ctx),
    // How much data stands behind the row, right after the names.
    ...usage(),
    {
      id: "Net Diff",
      label: "Diff",
      render: (row) => {
        const d = row["Net Diff"];
        const v =
          d != null && Number(d) > 0
            ? `+${Number(d)}`
            : d == null
              ? ""
              : String(Number(d));
        return {
          node: <div style={{ fontWeight: 800, fontSize: "1.05em" }}>{v}</div>,
          text: v,
          bg: heat(row.pr_net_diff, false),
        };
      },
    },
    rating("Off Rtg Diff"),
    factor("Off eFG% Diff", "eFG%"),
    factor("Off OREB% Diff", "OREB%", undefined, ui.offOrebTooltip),
    factor("Off TOV% Diff", "TOV%"),
    factor("Off FTR Diff", "FTR"),
    rating("Def Rtg Diff"),
    factor("Def eFG% Diff", "eFG%"),
    factor("Def OREB% Diff", "OREB%", undefined, ui.defOrebTooltip),
    factor("Def TOV% Diff", "TOV%"),
    factor("Def FTR Diff", "FTR"),
  ];
}
export const FF_GROUPS: Group[] = [
  { label: "", span: 2 },
  { label: "Usage", span: 3, cls: SEP },
  { label: "Total", span: 1 },
  { label: "Offense Impact (On-Off)", span: 5, cls: SEP },
  { label: "Defense Impact (On-Off)", span: 5, cls: SEP },
];

const C3_TITLE =
  "Corner 3s as % of 3PA with known court location; -- = location unknown";
export function spColumns(ctx: Ctx): Column[] {
  const side = (s: "off" | "def"): Column[] =>
    SP_SUFFIX.map((m, i) => {
      const id = `${s === "off" ? "Off" : "Def"} ${SP_LABELS[i]} Diff`;
      const reverse = shareLowerIsBetter(s, m);
      return {
        id,
        // Every column but eFG% is a share of shots (user 2026-10-28: make
        // the frequency obvious); labels and values say so.
        label:
          m === "efg"
            ? layout.shotProfile.efg
            : layout.shotProfile.labels[
                SP_LABELS[i] as keyof typeof layout.shotProfile.labels
              ],
        cls: i === 0 ? SEP : undefined,
        descFirst: !reverse,
        title:
          m === "efg"
            ? ui.columnTooltips["eFG%"]
            : SP_LABELS[i] === "C3"
              ? C3_TITLE
              : layout.shotProfile.shareTitle.replace(
                  "{kind}",
                  SP_LABELS[i].toLowerCase(),
                ),
        render: (row): Cell => {
          const d = num(row[id]),
            on = num(row[`${s}_on_${m}`]),
            off = num(row[`${s}_off_${m}`]);
          if (d == null || on == null || off == null)
            return {
              node: <div className="diff-val unranked">--</div>,
              text: "--",
            };
          const head = (d > 0 ? "+" : "") + d.toFixed(1);
          return {
            node: (
              <RangeCell
                value={`${head}%`}
                on={`${on.toFixed(1)}%`}
                off={`${off.toFixed(1)}%`}
                onPct={num(row[`${s}_on_${m}_rank`])}
                offPct={num(row[`${s}_off_${m}_rank`])}
              />
            ),
            text: head,
            bg: heat(row[`pr_sp_${s}_${m}`], reverse),
          };
        },
      };
    });
  return [...nameCols(ctx), ...usage(), ...side("off"), ...side("def")];
}
export const SP_GROUPS: Group[] = [
  { label: "", span: 2 },
  { label: "Usage", span: 3, cls: SEP },
  {
    label: layout.shotProfile.groupOff,
    span: 7,
    cls: SEP,
  },
  {
    label: layout.shotProfile.groupDef,
    span: 7,
    cls: SEP,
  },
];

/** The table for one view, with the tooltip and pivot menu it hosts. */
export default function OnOffTable({
  league,
  season,
  view,
  rows,
  showImpact,
  showRanges = true,
  exportRef,
  phone = false,
}: {
  league: League;
  season: string;
  view: "summary" | "four_factors" | "shot_profile";
  rows: Row[];
  showImpact: boolean;
  showRanges?: boolean;
  exportRef?: { current: ((name: string) => void) | null };
  /** Phone width: the sorted group before Usage (usageAfterFirstGroup). */
  phone?: boolean;
}) {
  const [pivot, setPivot] = useState<Pivot | null>(null);
  const ctx = useMemo<Ctx>(
    () => ({ onPivot: setPivot, league, showImpact, showRanges }),
    [league, showImpact, showRanges],
  );
  const columns = useMemo(
    () =>
      view === "four_factors"
        ? ffColumns(ctx)
        : view === "shot_profile"
          ? spColumns(ctx)
          : summaryColumns(rows, ctx),
    [view, ctx, rows],
  );
  const spec = {
    summary: {
      groups: SUMMARY_GROUPS,
      order: [{ id: "Net RTG Diff", desc: true }],
      pageLength: 30,
      controls: true,
    },
    four_factors: {
      groups: FF_GROUPS,
      order: [{ id: "Net Diff", desc: true }],
      pageLength: 50,
      controls: false,
    },
    shot_profile: {
      groups: SP_GROUPS,
      order: [{ id: "Off Lay+Dunk Diff", desc: true }],
      pageLength: 30,
      controls: true,
    },
  }[view];
  const placed = useMemo(
    () =>
      phone
        ? usageAfterFirstGroup(columns, spec.groups)
        : { columns, groups: spec.groups },
    [phone, columns, spec.groups],
  );
  return (
    <>
      <DataTable
        columns={placed.columns}
        rows={rows}
        groups={placed.groups}
        defaultOrder={spec.order}
        pageLength={spec.pageLength}
        controls={spec.controls}
        tableClass="ibpl-flip"
        nameColumns={["Player", "Team"]}
        moreInfo
        exportRef={exportRef}
        rowProps={(row) => ({
          ...(row.team_id != null
            ? { "data-pivot-team": String(row.team_id) }
            : {}),
          ...(row.player_id != null
            ? { "data-pivot-player": String(row.player_id) }
            : {}),
        })}
      />
      {pivot && (
        <PivotMenu
          pivot={pivot}
          league={league}
          season={season}
          onClose={() => setPivot(null)}
        />
      )}
    </>
  );
}
