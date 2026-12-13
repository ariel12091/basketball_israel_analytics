"use client";
import {
  Fragment,
  useId,
  useState,
  type PointerEvent,
  type ReactNode,
} from "react";
import type { GameflowPayload } from "@/server/gameflowRepo";
import {
  clock,
  laneKey,
  marginArea,
  marginPath,
  marginScale,
  pmLabel,
  RATING_WINDOW,
  ratingAt,
  ratingLabel,
  type RatingMode,
  type Side,
  shortLabels,
  scoreAt,
  windowDetail,
  windowSegments,
  type Bar,
  type GameflowLayout,
  type Window,
} from "@/rules/gameflow";
import geometry from "@/data/gameflowLayout.json";
import { byWpa } from "./GameflowWpa";
import { wpaText } from "../../rules/gameflowWpa";
import { winLabels } from "@/rules/gameflowWinProb";
import { claimSideways, tickerClass, tickerPlace, type TickerPlace } from "./gameflowTicker";
import type { BarWindow } from "@/rules/gameflowSelection";
import type { Run } from "@/rules/gameflowRuns";

/** Text with each team's name in its club colour (user 2026-11-18: every
 * team name in Gameflow, not only the chart's). */
export function withTeams(
  text: string,
  meta: { ownTeam: string; oppTeam: string },
): ReactNode {
  const names = (
    [
      [meta.ownTeam, "own"],
      [meta.oppTeam, "opp"],
    ] as const
  )
    .filter(([n]) => n)
    .sort((a, b) => b[0].length - a[0].length);
  if (!names.length) return text;
  const re = new RegExp(
    `(${names.map(([n]) => n.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")).join("|")})`,
  );
  return text.split(re).map((part, i) => {
    const hit = i % 2 ? names.find(([n]) => n === part) : undefined;
    return hit ? (
      <span key={i} className={`gf-team is-${hit[1]}`}>
        {part}
      </span>
    ) : (
      part
    );
  });
}
/** How a run's chip or band was reached: a pointer resting on it, or a tap. */
export type RunTrigger = "hover" | "tap";
const CHIP_FONT = 10,
  CHIP_H = 13,
  CHIP_GAP = 4;
export type { BarWindow };
/** Drawing units between two margin-scale labels (their font is 10 high). */
const MIN_TICK_GAP = 11;
export default function GameflowChart({
  data,
  compact = false,
  range,
  selected,
  highlight,
  onPlayer,
  onBar,
  onHover,
  onNameHover,
  onSegmentHover,
  active,
  stintBar,
  lineupIndex,
  previewing = false,
  crop,
  layout,
  ratingMode = "off",
  runs = [],
  openRun = null,
  onRun,
  selectedRun = null,
  onRunSelect,
  chips = true,
  wpaSort = false,
  onWpaSort,
}: {
  /** Each team's rows in win % added order (the WPA header toggles it). */
  wpaSort?: boolean;
  onWpaSort?: () => void;
  /** false: no run chips. */
  chips?: boolean;
  /** The run whose band was clicked, and how a band click selects one. */
  selectedRun?: Run | null;
  onRunSelect?: (run: Run) => void;
  /** Scoring runs (detectRuns()): a band each, and a chip where it starts. */
  runs?: Run[];
  openRun?: Run | null;
  onRun?: (run: Run | null, box: DOMRect | null, how: RunTrigger) => void;
  /** Each team's ORtg under its score in the margin tooltip, and which one. */
  ratingMode?: RatingMode | "off";
  /** Draw only the top team's lanes ("top") or the rest ("bottom"), so the
   * lineup details can sit between them (user 2026-10-28). */
  crop?: "top" | "bottom";
  /** The layout fitted to the screen; the plain layout when absent. */
  layout?: GameflowLayout;
  data: GameflowPayload;
  compact?: boolean;
  range?: Window;
  selected: string[];
  highlight: Window[];
  onPlayer: (bar: Bar) => void;
  onBar: (window: BarWindow) => void;
  onHover: (window: BarWindow | null, box: DOMRect | null) => void;
  /** A player's name under the pointer or focus (wide layout only). */
  onNameHover?: (bar: Bar | null) => void;
  /** A lineup segment of a selected stint under the pointer (wide only):
   * its dictionary index and window, or null on leaving it. */
  onSegmentHover?: (
    seg: { side: Side; dictIndex: number; start: number; end: number } | null,
  ) => void;
  active: BarWindow | null;
  /** Set when one stint was clicked: only that bar reads as selected. */
  stintBar?: Bar;
  lineupIndex?: number;
  /** A lineup row is under the pointer: `highlight` holds its windows. */
  previewing?: boolean;
}) {
  const id = useId().replace(/:/g, ""),
    L = compact ? geometry.compact : (layout ?? geometry.desktop),
    total = data.bounds[data.bounds.length - 1],
    start = range?.start ?? 0,
    end = range?.end ?? total,
    scale = (L.width - L.gutter) / total,
    width = L.gutter + (end - start) * scale;
  const bars = data.bars.filter(
      (b) => b.end_elapsed > start && b.start_elapsed < end,
    ),
    // The WPA column: wide layout, games with player WPA (a top player).
    showWpa = !compact && data.topPlayer != null,
    wpa = new Map(
      data.players.flatMap((p) => (p.wpa == null ? [] : [[laneKey(p), p.wpa] as const])),
    ),
    order = showWpa && wpaSort ? byWpa(wpa) : (a: Bar, b: Bar) => a.lane_index - b.lane_index,
    players = (["own", "opp"] as const).flatMap((side) => {
      const first = new Map<string, Bar>();
      for (const b of bars.filter((b) => b.side === side))
        if (!first.has(laneKey(b))) first.set(laneKey(b), b);
      return [...first.values()].sort(order);
    });
  const own = players.filter((p) => p.side === "own"),
    opp = players.filter((p) => p.side === "opp"),
    pitch = L.lane_height + L.lane_gap,
    ownH = Math.max(0, own.length * pitch - L.lane_gap),
    marginTop = geometry.padTop + geometry.header + ownH + geometry.bandGap,
    oppTop = marginTop + L.margin_height + geometry.bandGap,
    totalH = oppTop + Math.max(0, opp.length * pitch - L.lane_gap),
    fullH = totalH + 12 + geometry.padBottom,
    cut = marginTop - geometry.bandGap / 2,
    y0 = crop === "bottom" ? cut : 0,
    height = crop === "top" ? cut : crop === "bottom" ? fullH - cut : fullH;
  const y = (b: Bar) =>
    (b.side === "own" ? geometry.padTop + geometry.header : oppTop) +
    (b.side === "own" ? own : opp).findIndex(
      (p) => p.player_key === b.player_key,
    ) *
      pitch;
  const x = (time: number) => L.gutter + (time - start) * scale;
  const labels = shortLabels(
    players.map((p) => p.player_label),
    players.map((p) => p.side),
  );
  // Runs: bands wherever a run overlaps this chart; chips only where a run
  // starts, on the top row (a bottom crop has none), moved to a second row
  // when they would touch the one before.
  const runBands = runs.filter((r) => r.end >= start && r.start <= end),
    rowRight = [-Infinity, -Infinity],
    runChips =
      crop === "bottom" || !chips
        ? []
        : runs
            // A run that began before this chart's window (a phone's earlier
            // quarter) gets a "‹" chip at the left edge, so its band is never
            // unlabelled.
            .filter((r) => r.start < end && r.end >= start)
            .map((r) => {
              const cont = r.start < start,
                text = cont ? `‹ ${r.pts}-${r.oppPts}` : `${r.pts}-${r.oppPts} ›`,
                w = text.length * CHIP_FONT * geometry.numberAdvance + 10,
                left = Math.min(x(Math.max(r.start, start)), width - w - 1),
                row = left >= rowRight[0] + CHIP_GAP ? 0 : 1;
              rowRight[row] = left + w;
              return {
                run: r,
                cont,
                text,
                w,
                left,
                top: row ? geometry.padTop + geometry.header - CHIP_H - 1 : 1,
              };
            });
  const runLabel = (r: Run) =>
    `${r.side === "own" ? data.meta.ownTeam : data.meta.oppTeam} ${r.pts}-${r.oppPts} run${r.defining ? ", defining stretch" : ""}`;
  const same = (a: Run | null, b: Run) =>
    a != null && a.start === b.start && a.side === b.side;
  const scaleInfo = marginScale(data.margin),
    marginY = (v: number) =>
      marginTop +
      L.margin_height / 2 -
      ((v / scaleInfo.maxAbs) * L.margin_height) / 2;
  // A shrunken margin chart has room to label only its outermost lines.
  const tickGap =
      ((scaleInfo.interval / scaleInfo.maxAbs) * L.margin_height) / 2,
    outerTick = Math.max(0, ...scaleInfo.ticks.map(Math.abs)),
    labelledTicks =
      tickGap >= MIN_TICK_GAP
        ? scaleInfo.ticks
        : scaleInfo.ticks.filter((v) => Math.abs(v) === outerTick);
  let margin = data.margin.filter(
    (r) => r.elapsed >= start && r.elapsed <= end,
  );
  const previous = [...data.margin].reverse().find((r) => r.elapsed < start);
  if (previous && data.margin[data.margin.length - 1].elapsed >= start)
    margin = [{ elapsed: start, margin: previous.margin }, ...margin];
  const after = data.margin.find((r) => r.elapsed > end),
    last = margin[margin.length - 1];
  if (after && last && last.elapsed < end)
    margin = [...margin, { elapsed: end, margin: last.margin }];
  const path = marginPath(
    margin.map((r) => ({ ...r, elapsed: r.elapsed - start })),
    end - start,
    width,
    marginTop,
    L.margin_height,
    L.gutter,
    scaleInfo.maxAbs,
  );
  const [scoreTip, setScoreTip] = useState<{
    x: number;
    y: number;
    elapsed: number;
    /** A finger: the readout is a ticker placed clear of the hand
     *  (gameflowTicker.ts, user 2026-12-05). */
    ticker: TickerPlace | null;
  } | null>(null);
  const showScore = (event: PointerEvent<SVGRectElement>) => {
    const rect = event.currentTarget.getBoundingClientRect(),
      elapsed =
        start +
        Math.max(0, Math.min(1, (event.clientX - rect.left) / rect.width)) *
          (Math.min(end, data.margin[data.margin.length - 1]?.elapsed ?? end) -
            start),
      ticker = event.pointerType === "touch" ? tickerPlace(rect, event.clientX) : null;
    setScoreTip(
      ticker
        ? { ...ticker, elapsed, ticker }
        : {
            x: Math.min(innerWidth - 270, Math.max(8, event.clientX + 12)),
            y: Math.max(8, event.clientY - 70),
            elapsed,
            ticker,
          },
    );
  };
  const clipped = (windows: Window[]) =>
    windows.flatMap((w) =>
      w.end > start && w.start < end
        ? [{ start: Math.max(start, w.start), end: Math.min(end, w.end) }]
        : [],
    );
  // A clicked run counts too: its stretch (or a lineup's part of it) is
  // picked out of the score line (user 2026-11-11). So does a lineup picked
  // or previewed in the list, a top-five one included: with nothing else
  // selected the line was left unclipped and marked the whole game.
  const focused =
    selected.length > 0 ||
    active != null ||
    selectedRun != null ||
    lineupIndex != null ||
    previewing;
  const pinned = compact && !range;
  const gutter = (
    <>
      {players.map((b, i) => {
        const key = laneKey(b),
          stats = data.totals.find((r) => laneKey(r) === key),
          label = compact ? labels[i] : b.player_label,
          chosen = selected.includes(key);
        return (
          <g
            key={key}
            className={`ibpl-ribbon-row${chosen ? " is-pair-selected" : ""}`}
            onClick={() => onPlayer(b)}
            onPointerEnter={compact ? undefined : () => onNameHover?.(b)}
            onPointerLeave={compact ? undefined : () => onNameHover?.(null)}
          >
            <rect
              className={`ibpl-ribbon-row-btn${chosen ? " is-pair-selected" : ""}`}
              x={2}
              y={y(b)}
              width={L.gutter - 6}
              height={L.lane_height}
              rx={3}
            />
            <text
              className={`ibpl-ribbon-name${chosen ? " is-pair-selected" : ""}`}
              x={range ? L.gutter - 6 : L.name_x}
              y={y(b) + L.lane_height / 2 + 4}
              textAnchor="end"
              role="button"
              tabIndex={0}
              aria-pressed={chosen}
              aria-label={`${b.player_label}${b.is_starter ? ", starter" : ""}, ${clock(stats?.secs ?? 0)} on the floor, plus-minus ${pmLabel(stats?.pm ?? null)}${showWpa && wpa.has(key) ? `, win % added ${wpaText(wpa.get(key)!)}` : ""}`}
              onKeyDown={(e) => {
                if (e.key === "Enter" || e.key === " ") {
                  e.preventDefault();
                  onPlayer(b);
                }
              }}
              onFocus={compact ? undefined : () => onNameHover?.(b)}
              onBlur={compact ? undefined : () => onNameHover?.(null)}
            >
              {label}
            </text>
            {!compact && (
              <text
                className="ibpl-ribbon-min"
                x={geometry.desktop.min_x}
                y={y(b) + L.lane_height / 2 + 4}
                textAnchor="end"
              >
                {clock(stats?.secs ?? 0)}
              </text>
            )}
            {!range && (
              <text
                className="ibpl-ribbon-pm"
                x={L.pm_x}
                y={y(b) + L.lane_height / 2 + 4}
                textAnchor="end"
              >
                {pmLabel(stats?.pm ?? null)}
              </text>
            )}
            {showWpa && (
              <text
                className="ibpl-ribbon-pm ibpl-ribbon-wpa"
                x={geometry.desktop.wpa_x}
                y={y(b) + L.lane_height / 2 + 4}
                textAnchor="end"
              >
                {wpa.has(key) ? wpaText(wpa.get(key)!) : ""}
              </text>
            )}
          </g>
        );
      })}
      <text className="ibpl-ribbon-team is-own" x={0} y={geometry.padTop + 10}>
        {data.meta.ownTeam}
      </text>
      {!compact && (
        <>
          <text
            className="ibpl-ribbon-col-head"
            x={geometry.desktop.min_x}
            y={geometry.padTop + 10}
            textAnchor="end"
          >
            MIN
          </text>
          <text
            className="ibpl-ribbon-col-head"
            x={L.pm_x}
            y={geometry.padTop + 10}
            textAnchor="end"
          >
            +/-
          </text>
          {showWpa && (
            // Ranks each team's rows by win % added; again for the usual order.
            <text
              className={`ibpl-ribbon-col-head is-sort${wpaSort ? " is-on" : ""}`}
              x={geometry.desktop.wpa_x}
              y={geometry.padTop + 10}
              textAnchor="end"
              role="button"
              tabIndex={0}
              aria-pressed={wpaSort}
              aria-label={wpaSort ? "Win % added: sorted, select for the usual order" : "Win % added: select to rank each team by it"}
              onClick={onWpaSort}
              onKeyDown={(e) => {
                if (e.key === "Enter" || e.key === " ") {
                  e.preventDefault();
                  onWpaSort?.();
                }
              }}
            >
              <title>Win % added. Select to rank each team by it.</title>
              {wpaSort ? "WPA ▾" : "WPA ⇅"}
            </text>
          )}
        </>
      )}
      <text
        className="ibpl-ribbon-team is-opp"
        x={0}
        y={oppTop - geometry.header + 10}
      >
        {data.meta.oppTeam}
      </text>
      <text
        className="ibpl-ribbon-zero-label"
        x={L.gutter - 8}
        y={marginY(0) + 3}
        textAnchor="end"
      >
        tied
      </text>
      {labelledTicks.map((v) => (
        <Fragment key={v}>
          {" "}
          <text
            className="ibpl-ribbon-scale-label"
            x={L.gutter - 8}
            y={marginY(v) + 3}
            textAnchor="end"
          >
            {Math.abs(v)}
          </text>
        </Fragment>
      ))}
    </>
  );
  return (
    <>
      {pinned && (
        <svg
          className="ibpl-gameflow-gutter ibpl-ribbon is-compact"
          viewBox={`0 ${y0} ${L.gutter} ${height}`}
          // A cropped half must not paint (or take clicks) outside its box.
          overflow="hidden"
          width={L.gutter}
          height={height}
          aria-label="Players and margin scale"
        >
          <rect
            className="ibpl-ribbon-pin-bg"
            y={y0}
            width={L.gutter}
            height={height}
          />
          {gutter}
        </svg>
      )}
      <svg
        className={`ibpl-ribbon${compact ? " is-compact" : ""}${selected.length ? " is-pair-focused" : active ? " is-focused" : ""}${lineupIndex != null ? " is-lineup-focused" : ""}${selectedRun && !selected.length && !active ? " is-run-focused" : ""}`}
        viewBox={`0 ${y0} ${width} ${height}`}
        // A cropped half must not paint (or take clicks) outside its box.
        overflow="hidden"
        width={compact ? width : undefined}
        role="img"
        aria-label={`${data.meta.ownTeam} vs ${data.meta.oppTeam}${range ? `, ${start < 2400 ? "Q" + (Math.floor(start / 600) + 1) : "OT" + (Math.floor((start - 2400) / 300) + 1)}` : ""}`}
        data-base-height={height}
      >
        <defs>
          <clipPath id={`${id}-up`}>
            <rect x={L.gutter} y={marginTop} width={Math.max(0, width - L.gutter)} height={marginY(0) - marginTop} />
          </clipPath>
          <clipPath id={`${id}-down`}>
            <rect
              x={L.gutter}
              y={marginY(0)}
              width={Math.max(0, width - L.gutter)}
              height={marginTop + L.margin_height - marginY(0)}
            />
          </clipPath>
          <clipPath id={`${id}-focus`}>
            {clipped(highlight).map((w, i) => (
              <rect
                key={i}
                x={x(w.start)}
                y={marginTop}
                width={(w.end - w.start) * scale}
                height={L.margin_height}
              />
            ))}
          </clipPath>
        </defs>
        {active &&
          clipped([{ start: active.start, end: active.end }]).map((w, i) => (
            <rect
              key={i}
              className="ibpl-ribbon-hover-band"
              x={x(w.start)}
              y={geometry.padTop}
              width={(w.end - w.start) * scale}
              height={totalH - geometry.padTop}
            />
          ))}
        {runBands.map((r) => {
          const a = Math.max(start, r.start),
            b = Math.min(end, r.end);
          return (
            <rect
              key={`${r.side}:${r.start}`}
              className={`gf-run-band is-${r.side}${r.defining ? " is-defining" : ""}${same(openRun, r) || same(selectedRun, r) ? " is-open" : ""}`}
              data-start={r.start}
              data-end={r.end}
              x={x(a)}
              y={geometry.padTop}
              width={Math.max(1, (b - a) * scale)}
              height={totalH - geometry.padTop}
              // A pointer convenience over the empty lanes; the chip is the
              // keyboard path to the run.
              onClick={() => onRunSelect?.(r)}
            />
          );
        })}
        {!pinned && gutter}
        <line
          className="ibpl-ribbon-zero"
          x1={L.gutter}
          x2={width}
          y1={marginY(0)}
          y2={marginY(0)}
        />
        {scaleInfo.ticks.map((v) => (
          <g key={v}>
            <line
              className="ibpl-ribbon-scale"
              x1={L.gutter}
              x2={width}
              y1={marginY(v)}
              y2={marginY(v)}
            />
          </g>
        ))}
        {/* The lead, filled in the leading side's colour. */}
        <path className="gf-m-lead is-own" d={marginArea(path, marginY(0))} clipPath={`url(#${id}-up)`} />
        <path className="gf-m-lead is-opp" d={marginArea(path, marginY(0))} clipPath={`url(#${id}-down)`} />
        <path className="ibpl-ribbon-margin-base" d={path} />
        <path
          className="ibpl-ribbon-margin-focus"
          d={path}
          clipPath={focused ? `url(#${id}-focus)` : undefined}
        />
        {bars.map((b, i) => {
          const from = Math.max(start, b.start_elapsed),
            to = Math.min(end, b.end_elapsed),
            detail = windowDetail(
              data.lanes,
              data.steps,
              data.dict,
              b,
              from,
              to,
            ),
            w = Math.max(0.75, (to - from) * scale),
            key = laneKey(b),
            chosen = stintBar ? stintBar === b : selected.includes(key),
            window = { bar: b, start: from, end: to };
          // With a run open, a lineup is marked only inside the run.
          const segFrom = selectedRun ? Math.max(from, selectedRun.start) : from,
            segTo = selectedRun ? Math.min(to, selectedRun.end) : to;
          const segments =
            (chosen || active?.bar === b || lineupIndex != null) &&
            segTo > segFrom
              ? windowSegments(
                  data.lanes,
                  data.steps,
                  data.dict,
                  b.side,
                  b.player_key,
                  segFrom,
                  segTo,
                )
              : [];
          return (
            <g
              key={`${key}:${b.start_elapsed}:${i}`}
              className={`ibpl-ribbon-lane is-${b.side}${chosen ? " is-pair-selected" : ""}${active?.bar === b ? " is-active" : ""}`}
              data-player-key={key}
              data-start={from}
              data-end={to}
              tabIndex={0}
              role="button"
              aria-pressed={chosen}
              aria-label={detail.label}
              onClick={() => onBar(window)}
              onKeyDown={(e) => {
                if (e.key === "Enter" || e.key === " ") {
                  e.preventDefault();
                  onBar(window);
                }
              }}
              onPointerEnter={(e) =>
                onHover(window, e.currentTarget.getBoundingClientRect())
              }
              onPointerLeave={() => onHover(null, null)}
              onFocus={(e) =>
                onHover(window, e.currentTarget.getBoundingClientRect())
              }
              onBlur={() => onHover(null, null)}
            >
              <rect
                x={x(from)}
                y={y(b)}
                width={w}
                height={L.lane_height}
                rx={2}
              />
              {!segments.length &&
                detail.pm &&
                w >=
                  detail.pm.length *
                    geometry.numberAdvance *
                    geometry.numberFont +
                    geometry.numberPad && (
                  <text
                    className="ibpl-ribbon-num"
                    x={x(from) + w / 2}
                    y={y(b) + L.lane_height / 2 + 3}
                    textAnchor="middle"
                  >
                    {detail.pm}
                  </text>
                )}
              {segments.length > 0 && (
                <g className="ibpl-ribbon-selection-overlay">
                  {segments.map((s, j) => {
                    const sw = (s.end - s.start) * scale,
                      text = pmLabel(s.pm),
                      focus = lineupIndex === s.dictIndex;
                    return (
                      <Fragment key={j}>
                        {/* Its own hover, so the pointer finds this
                            lineup, not only the stint (user 2026-11-18). */}
                        {!compact && onSegmentHover && s.dictIndex >= 0 && (
                          <rect
                            className="gf-seg-hit"
                            x={x(s.start)}
                            y={y(b)}
                            width={sw}
                            height={L.lane_height}
                            onPointerEnter={() =>
                              onSegmentHover({
                                side: b.side,
                                dictIndex: s.dictIndex,
                                start: s.start,
                                end: s.end,
                              })
                            }
                            onPointerLeave={() => onSegmentHover(null)}
                          />
                        )}
                        {focus && (
                          <rect
                            className="ibpl-ribbon-lineup-mark is-primary"
                            x={x(s.start)}
                            y={y(b)}
                            width={sw}
                            height={L.lane_height}
                          />
                        )}
                        {j > 0 && (
                          <line
                            className="ibpl-ribbon-segment-divider"
                            x1={x(s.start)}
                            x2={x(s.start)}
                            y1={y(b)}
                            y2={y(b) + L.lane_height}
                          />
                        )}{" "}
                        {text &&
                          sw >=
                            text.length *
                              geometry.numberAdvance *
                              geometry.numberFont +
                              geometry.numberPad && (
                            <text
                              className="ibpl-ribbon-segment-num"
                              x={x(s.start) + sw / 2}
                              y={y(b) + L.lane_height / 2 + 3}
                              textAnchor="middle"
                            >
                              {text}
                            </text>
                          )}
                      </Fragment>
                    );
                  })}
                </g>
              )}
            </g>
          );
        })}
        {data.bounds.map((bound, i) => {
          const opening = i ? data.bounds[i - 1] : 0;
          if (bound <= start || opening >= end) return null;
          const label = i < 4 ? `Q${i + 1}` : `OT${i - 3}`;
          return (
            <g key={bound}>
              {opening > start && (
                <line
                  className="ibpl-ribbon-period"
                  x1={x(opening)}
                  x2={x(opening)}
                  y1={geometry.padTop}
                  y2={totalH}
                />
              )}{" "}
              {(!compact || !range) && (
                <text
                  className="ibpl-ribbon-period-label"
                  x={x(Math.max(opening, start)) + 4}
                  y={geometry.padTop + 10}
                >
                  {label}
                </text>
              )}
              <text
                className="ibpl-ribbon-period-label"
                x={x(Math.max(opening, start)) + 4}
                y={marginTop + 11}
              >
                {label}
              </text>
              <text
                className="ibpl-ribbon-period-label"
                x={x(Math.max(opening, start)) + 4}
                y={totalH + 12}
              >
                {label}
              </text>
            </g>
          );
        })}
        {path && data.steps.some((s) => s.own != null) && (
          <rect
            className="ibpl-ribbon-margin-hit"
            x={L.gutter}
            y={marginTop}
            width={Math.max(
              0,
              (Math.min(end, data.margin[data.margin.length - 1].elapsed) -
                start) *
                scale,
            )}
            height={L.margin_height}
            fill="transparent"
            pointerEvents="all"
            aria-label="Hover or tap to see the score"
            ref={claimSideways}
            onPointerMove={showScore}
            onPointerDown={(e) => {
              if (e.pointerType === "touch") {
                // The finger scrubs the score here, so it must not also
                // count as a swipe to the next quarter.
                e.stopPropagation();
                e.currentTarget.setPointerCapture(e.pointerId);
              }
              showScore(e);
            }}
            onPointerUp={(e) => e.pointerType === "touch" && setScoreTip(null)}
            onPointerCancel={() => setScoreTip(null)}
            onPointerLeave={() => setScoreTip(null)}
          />
        )}
        {scoreTip && scoreTip.elapsed >= start && scoreTip.elapsed <= end && (
          // The moment the readout describes: a line across the chart and a
          // dot on the margin line.
          <g className="gf-score-cursor" pointerEvents="none" aria-hidden="true">
            <line
              x1={x(scoreTip.elapsed)}
              x2={x(scoreTip.elapsed)}
              y1={geometry.padTop}
              y2={totalH}
            />
            <circle
              cx={x(scoreTip.elapsed)}
              cy={marginY(scoreAt(data.steps, scoreTip.elapsed))}
              r={scoreTip.ticker ? 5 : 4}
            />
          </g>
        )}
        {runBands.flatMap((r) =>
          [r.start, r.end]
            .filter((t) => t >= start && t <= end)
            .map((t) => (
              <line
                key={`${r.side}:${r.start}:${t}`}
                className={`gf-run-edge is-${r.side}${r.defining ? " is-defining" : ""}`}
                x1={x(t)}
                x2={x(t)}
                y1={geometry.padTop}
                y2={totalH}
              />
            )),
        )}
        {runChips.map((c) => (
          <g
            key={`${c.run.side}:${c.run.start}`}
            className={`gf-run-chip is-${c.run.side}${c.run.defining ? " is-defining" : ""}${c.cont ? " is-cont" : ""}${same(openRun, c.run) || same(selectedRun, c.run) ? " is-open" : ""}`}
            role="button"
            tabIndex={0}
            aria-label={`${runLabel(c.run)}${c.cont ? ", continued from the previous quarter" : ""}`}
            aria-expanded={same(openRun, c.run)}
            onClick={(e) =>
              onRun?.(c.run, e.currentTarget.getBoundingClientRect(), "tap")
            }
            onKeyDown={(e) => {
              if (e.key === "Enter" || e.key === " ") {
                e.preventDefault();
                onRun?.(c.run, e.currentTarget.getBoundingClientRect(), "tap");
              } else if (e.key === "Escape") onRun?.(null, null, "tap");
            }}
            onPointerEnter={(e) =>
              e.pointerType !== "touch" &&
              onRun?.(c.run, e.currentTarget.getBoundingClientRect(), "hover")
            }
            onPointerLeave={() => onRun?.(null, null, "hover")}
          >
            <rect x={c.left} y={c.top} width={c.w} height={CHIP_H} rx={CHIP_H / 2} />
            <text x={c.left + c.w / 2} y={c.top + CHIP_H - 3} textAnchor="middle">
              {c.text}
            </text>
          </g>
        ))}
      </svg>
      {scoreTip && (
        <div
          className={`ibpl-ribbon-score-tooltip${scoreTip.ticker ? tickerClass(scoreTip.ticker) : ""}`}
          role="tooltip"
          style={{ left: scoreTip.x, top: scoreTip.y }}
        >
          {(() => {
            // A period's last second reads "Q1 0:00", not "Q2 10:00".
            const p = data.bounds.findIndex((b) => b >= scoreTip.elapsed),
              period = p < 0 ? data.bounds.length - 1 : p,
              when = `${period < 4 ? `Q${period + 1}` : `OT${period - 3}`} ${clock(Math.ceil(data.bounds[period] - scoreTip.elapsed))}`,
              own = scoreAt(data.steps, scoreTip.elapsed, "own"),
              opp = own - scoreAt(data.steps, scoreTip.elapsed),
              r =
                ratingMode !== "off" && data.ratings
                  ? ratingAt(data.ratings[ratingMode], scoreTip.elapsed)
                  : null,
              // Each team's chance of winning at this moment (shared
              // definitions, Win probability), whatever the ORtg mode.
              w = winLabels(data.winProb ?? [], scoreTip.elapsed);
            if (!r && !w)
              return withTeams(
                `${when}\n${data.meta.ownTeam} ${own} – ${opp} ${data.meta.oppTeam}`,
                data.meta,
              );
            // Each team's ORtg under its own score: no team is "the" offense.
            return (
              <>
                {when}
                {r &&
                  ratingMode === "window" &&
                  ` · ORtg over the last ${RATING_WINDOW} possessions`}
                <span className="ibpl-gameflow-score-grid">
                  <span>
                    <span className="gf-team is-own">{data.meta.ownTeam}</span>{" "}
                    {own}
                  </span>
                  <span>–</span>
                  <span>
                    {opp}{" "}
                    <span className="gf-team is-opp">{data.meta.oppTeam}</span>
                  </span>
                  {r && (
                    <>
                      <span className="is-rtg">ORtg {ratingLabel(r.own)}</span>
                      <span />
                      <span className="is-rtg">ORtg {ratingLabel(r.opp)}</span>
                    </>
                  )}
                  {w && (
                    <>
                      <span className="is-rtg is-win">Win {w.own}</span>
                      <span />
                      <span className="is-rtg is-win">Win {w.opp}</span>
                    </>
                  )}
                </span>
              </>
            );
          })()}
        </div>
      )}
    </>
  );
}
