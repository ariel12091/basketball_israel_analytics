// Gameflow runs (docs/shared_definitions.md, "Gameflow run" and "Gameflow
// run standout"): stretches one team dominated, found from the score alone,
// with the lineup changes around them and the results that stand out against
// the rest of the same game. Counts come from the readers (score steps and
// credited events); this file only selects and compares.
import type {
  EventKind,
  GameflowEvent,
  RibbonModel,
  Score,
  Side,
} from "./gameflow";
import { rRound } from "./round";
import { aggregateSegments, clock, points, scoreAt, type Segment } from "./gameflow";
import { pctLabel, runSwing, type WinPoint } from "./gameflowWinProb";

/** Run rule: net >= RUN_MIN_NET while the other team scores <= RUN_MAX_OPP
 *  (8, not 10, since 2026-11-17: the user counts an 11-2 as a run). */
export const RUN_MIN_NET = 8;
export const RUN_MAX_OPP = 6;
export const RUN_MAX = 3;
/** A lineup change "lines up" with a run when it came at most this many
 *  seconds before the run's first point. */
export const CHANGE_WINDOW = 120;
/** ...and is named only when the players who came in played at least this
 *  many seconds of the run (user 2026-11-23). */
export const MIN_CHANGE_STINT = 60;

export type Run = {
  side: Side;
  /** Elapsed seconds of the run team's first and last scoring event. */
  start: number;
  end: number;
  pts: number;
  oppPts: number;
  net: number;
  /** The winner's run with the biggest win-probability swing (user
   *  2026-11-24); with no probabilities, the winner's run during which it
   *  went ahead for good, else its biggest run. Never the losing team's. */
  defining: boolean;
  /** The run team's chance of winning just before the run and at its end;
   *  null when the game has no win probabilities. */
  wpFrom: number | null;
  wpTo: number | null;
  /** Own team's margin just before the run and at its end. */
  fromMargin: number;
  toMargin: number;
};

/**
 * "Q3 2:25": the period and the clock left in it. A moment exactly on a
 * period line belongs to the period it ends, unless `opening` (a five that
 * came on there started the next period: "Q3 10:00", not "Q2 0:00").
 */
export function periodClock(elapsed: number, bounds: number[], opening = false) {
  let i = bounds.findIndex((b) => (opening ? elapsed < b : elapsed <= b));
  if (i < 0) i = bounds.length - 1;
  const left = Math.max(0, Math.round(bounds[i] - elapsed));
  return `${i < 4 ? `Q${i + 1}` : `OT${i - 3}`} ${Math.floor(left / 60)}:${String(left % 60).padStart(2, "0")}`;
}

/**
 * A stretch of the game as every Gameflow surface names it (user
 * 2026-11-12: one format, the runs' "Q1 3:45 – Q1 0:48"). A start on a
 * period line opens the next period.
 */
export const windowLabel = (w: { start: number; end: number }, bounds: number[]) =>
  `${periodClock(w.start, bounds, true)} – ${periodClock(w.end, bounds)}`;

type Scoring = { elapsed: number; side: Side; pts: number; before: number; after: number };

/** Every scoring event, in game order, from consecutive score steps. */
function scoringEvents(steps: Score[]): Scoring[] {
  const out: Scoring[] = [];
  let own = 0,
    opp = 0,
    margin = 0;
  for (const s of steps) {
    if (s.own == null) continue;
    const o = Number(s.own),
      p = Number(s.own) - Number(s.margin);
    // One step can carry both teams' increments; own's is taken first.
    if (o > own)
      out.push({ elapsed: s.elapsed, side: "own", pts: o - own, before: margin, after: o - opp });
    if (p > opp)
      out.push({ elapsed: s.elapsed, side: "opp", pts: p - opp, before: o - opp, after: o - p });
    own = Math.max(own, o);
    opp = Math.max(opp, p);
    margin = own - opp;
  }
  return out;
}

/** Runs ranked by win-probability swing when the game has a series (user
 *  2026-11-24), else by net. Ties: net, then shorter, then earlier. */
/** Every stretch that meets the run rule, overlapping, unranked. */
export function runCandidates(steps: Score[]): Omit<Run, "defining">[] {
  const ev = scoringEvents(steps),
    cand: Omit<Run, "defining">[] = [];
  for (let i = 0; i < ev.length; i++) {
    let a = 0,
      b = 0;
    for (let j = i; j < ev.length; j++) {
      if (ev[j].side === ev[i].side) a += ev[j].pts;
      else b += ev[j].pts;
      if (b > RUN_MAX_OPP) break;
      if (ev[j].side === ev[i].side && a - b >= RUN_MIN_NET)
        cand.push({
          side: ev[i].side,
          start: ev[i].elapsed,
          end: ev[j].elapsed,
          pts: a,
          oppPts: b,
          net: a - b,
          fromMargin: ev[i].before,
          toMargin: ev[j].after,
          wpFrom: null,
          wpTo: null,
        });
    }
  }
  return cand;
}

export function detectRuns(steps: Score[], series: WinPoint[] = []): Run[] {
  const cand = runCandidates(steps);
  for (const c of cand) {
    const sw = runSwing(series, c);
    if (sw) {
      c.wpFrom = sw.from;
      c.wpTo = sw.to;
    }
  }
  const gain = (c: Omit<Run, "defining">) =>
    c.wpFrom == null || c.wpTo == null ? 0 : c.wpTo - c.wpFrom;
  cand.sort(
    (x, y) =>
      gain(y) - gain(x) || y.net - x.net || x.end - x.start - (y.end - y.start) || x.start - y.start,
  );
  const best = series.length ? biggestSwing(steps, cand) : definingRun(steps, cand),
    taken: Run[] = best ? [{ ...best, defining: true }] : [];
  for (const c of cand) {
    if (taken.length === RUN_MAX) break;
    if (taken.some((t) => c.start <= t.end && c.end >= t.start)) continue;
    taken.push({ ...c, defining: false });
  }
  return taken.sort((x, y) => x.start - y.start);
}

/** The defining stretch with win probabilities: the winner's run with the
 *  biggest swing (`cand` is in swing order). None with no winner yet. */
function biggestSwing(steps: Score[], cand: Omit<Run, "defining">[]) {
  const final = Number(steps.filter((s) => s.own != null).at(-1)?.margin ?? 0);
  if (!final) return null;
  return cand.find((c) => c.side === (final > 0 ? "own" : "opp")) ?? null;
}

/** The defining stretch: the winner's run during which it went ahead for good
 *  (the first score after it last trailed or was level), else the winner's
 *  biggest run. None in a game with no winner yet. `cand` is in rank order. */
function definingRun(steps: Score[], cand: Omit<Run, "defining">[]) {
  const scored = steps.filter((s) => s.own != null),
    final = Number(scored.at(-1)?.margin ?? 0);
  if (!final) return null;
  const winner: Side = final > 0 ? "own" : "opp",
    ahead = (m: number) => (winner === "own" ? m > 0 : m < 0);
  let last = -1;
  scored.forEach((s, i) => {
    if (!ahead(Number(s.margin))) last = i;
  });
  const goAhead = scored[last + 1]?.elapsed;
  const own = cand.filter((c) => c.side === winner);
  return own.find((c) => goAhead != null && c.start <= goAhead && goAhead <= c.end) ?? own[0] ?? null;
}

export type RunLineup = {
  side: Side;
  /** When the last of the five on the floor at the run's first point came on. */
  onSince: number;
  cameIn: string[];
  wentOut: string[];
  /** Lineup changes after the run's first point, up to its last. */
  changesDuring: number;
  stayedOn: boolean;
  /** The players who came in (`cameIn`), from the run's first point while all
   *  of them stayed on, up to the run's end: seconds and the score, their
   *  team's points first (user 2026-11-23). */
  stint: { secs: number; pf: number; pa: number; whole: boolean };
};
export type RunLineups = RunLineup[];

/**
 * The score from the run's first point to `end`, `side`'s points first. It
 * counts from the run's own opening score, not from the clock: another point
 * can fall in the same second just before the run began.
 */
function runScore(steps: Score[], run: Run, side: Side, end: number) {
  const ownPts = run.side === "own" ? run.pts : run.oppPts,
    oppPts = run.side === "own" ? run.oppPts : run.pts;
  let own = ownPts,
    opp = oppPts;
  if (end < run.end) {
    const last = steps.findLast((s) => s.elapsed <= run.end && Number(s.margin) === run.toMargin),
      openingOwn = Number(last?.own ?? 0) - ownPts;
    own = scoreAt(steps, end, "own") - openingOwn;
    opp = own - (scoreAt(steps, end) - run.fromMargin);
  }
  return side === "own" ? { pf: own, pa: opp } : { pf: opp, pa: own };
}

export function runLineups(model: RibbonModel, run: Run): RunLineups {
  const sides: Side[] = run.side === "own" ? ["own", "opp"] : ["opp", "own"];
  return sides.map((side) => {
    const lanes = model.lanes.filter((l) => l.side === side);
    // The five on the floor at t: segments with start <= t < end.
    const fiveAt = (t: number) =>
      lanes.filter((l) => l.start_elapsed <= t && t < l.end_elapsed);
    const now = fiveAt(run.start);
    const bars = model.bars.filter((b) => b.side === side);
    const onSince = Math.max(
      ...now.map(
        (l) =>
          bars.find(
            (b) =>
              b.player_key === l.player_key &&
              b.start_elapsed <= run.start &&
              run.start < b.end_elapsed,
          )?.start_elapsed ?? l.start_elapsed,
      ),
    );
    const before = fiveAt(onSince - 0.5),
      keys = (ls: typeof lanes) => new Set(ls.map((l) => l.player_key)),
      nowKeys = keys(now),
      beforeKeys = keys(before);
    const label = (ls: typeof lanes, other: Set<string>) =>
      [...new Map(ls.filter((l) => !other.has(l.player_key)).map((l) => [l.player_key, l.player_label])).values()].sort();
    const starts = [
      ...new Set(
        lanes
          .filter((l) => l.start_elapsed > run.start && l.start_elapsed <= run.end)
          .map((l) => l.start_elapsed),
      ),
    ].sort((a, b) => a - b);
    let prev = [...nowKeys].sort().join(","),
      changes = 0;
    for (const t of starts) {
      const k = [...keys(fiveAt(t))].sort().join(",");
      if (k !== prev) changes++;
      prev = k;
    }
    // No five before it (tip-off, or a gap in the lanes): nobody came in.
    const known = before.length > 0;
    // The players who came in, while all of them stayed on (their bars).
    const inKeys = known ? [...nowKeys].filter((k) => !beforeKeys.has(k)) : [];
    const stintEnd = Math.min(
      run.end,
      ...inKeys.map(
        (k) =>
          bars.find(
            (b) =>
              b.player_key === k &&
              b.start_elapsed <= run.start &&
              run.start < b.end_elapsed,
          )?.end_elapsed ?? run.end,
      ),
    );
    const whole = stintEnd >= run.end;
    return {
      side,
      onSince: Number.isFinite(onSince) ? onSince : run.start,
      cameIn: known ? label(now, beforeKeys) : [],
      wentOut: known ? label(before, nowKeys) : [],
      changesDuring: changes,
      stayedOn: changes === 0,
      stint: {
        secs: stintEnd - run.start,
        ...runScore(model.steps, run, side, whole ? run.end : stintEnd),
        whole,
      },
    };
  });
}

/** Rates only: points per possession restates the run, so it is never a
 *  cause (user 2026-11-11). */
export type StandoutMetric = EventKind;
export type Standout = {
  side: Side;
  metric: StandoutMetric;
  /** made/att for shooting; turnovers/possessions; offensive rebounds/own
   *  missed shots. */
  inRun: { made: number; att: number };
  rest: { made: number; att: number };
  /** A three-point streak: shooting variance, never credited to a lineup. */
  variance: boolean;
};

const MIN_ATT: Record<StandoutMetric, number> = {
  fg2: 6,
  fg3: 6,
  ft: 6,
  oreb: 6,
  tov: 8,
};
/** Gap needed, in percentage points. */
const MIN_GAP: Record<StandoutMetric, number> = {
  fg2: 20,
  fg3: 20,
  ft: 20,
  oreb: 20,
  tov: 20,
};
const METRICS: StandoutMetric[] = ["fg3", "fg2", "ft", "tov", "oreb"];

function count(rows: GameflowEvent[], metric: StandoutMetric) {
  const poss = rows.filter((e) => e.poss_end).length;
  switch (metric) {
    case "tov":
      return { made: rows.filter((e) => e.kind === "tov").length, att: poss };
    case "oreb":
      return {
        made: rows.filter((e) => e.kind === "oreb").length,
        att: rows.filter((e) => (e.kind === "fg2" || e.kind === "fg3") && e.made === false).length,
      };
    default: {
      const shots = rows.filter((e) => e.kind === metric);
      return { made: shots.filter((e) => e.made).length, att: shots.length };
    }
  }
}

/**
 * At most two results that stand out against the rest of the same game, for
 * either team. At most one is a three-point line (shooting variance), so a
 * run's non-luck cause is not crowded out by both teams' threes.
 */
export function runStandouts(events: GameflowEvent[], run: Run): Standout[] {
  const found: (Standout & { score: number })[] = [];
  for (const side of ["own", "opp"] as Side[]) {
    const mine = events.filter((e) => e.side === side && e.off),
      inside = mine.filter((e) => e.elapsed >= run.start && e.elapsed <= run.end),
      outside = mine.filter((e) => e.elapsed < run.start || e.elapsed > run.end);
    for (const metric of METRICS) {
      const inRun = count(inside, metric),
        rest = count(outside, metric),
        min = MIN_ATT[metric];
      if (inRun.att < min || rest.att < min) continue;
      const gap = 100 * Math.abs(inRun.made / inRun.att - rest.made / rest.att);
      if (gap < MIN_GAP[metric]) continue;
      found.push({
        side,
        metric,
        inRun,
        rest,
        variance: metric === "fg3",
        score: gap / MIN_GAP[metric],
      });
    }
  }
  const out: Standout[] = [];
  for (const f of found.sort((a, b) => b.score - a.score)) {
    if (f.variance && out.some((o) => o.variance)) continue;
    const { side, metric, inRun, rest, variance } = f;
    out.push({ side, metric, inRun, rest, variance });
    if (out.length === 2) break;
  }
  return out;
}

const CAUSE_METRIC: Record<StandoutMetric, string> = {
  fg2: "two-point shooting",
  fg3: "three-point shooting",
  ft: "free-throw shooting",
  tov: "turnovers",
  oreb: "offensive rebounding",
};
const rate = (x: { made: number; att: number }) => x.made / x.att;
/**
 * The run's "Estimated cause" (docs/shared_definitions.md, Gameflow run
 * cause; user 2026-11-12). The strongest standout that is not from three
 * leads; a three-point standout is named as hot or cold shooting, after it
 * ("with ... on top") or alone; then the lineup changes that came within
 * CHANGE_WINDOW of the run's first point, each with what its newcomers did in
 * the run (`changeClause`). A timing match, never proof.
 */
type Change = { team: string; at: string; who: string; did: string };
/** The cause line's lineup-change clause: each change that came
 *  just before the run, with what the players who came in did in it (user
 *  2026-11-23: one team's newcomer can win the run while the other's loses
 *  it, so both changes are reported, neither dismissed). */
function changeClause(changes: Change[]) {
  const one = (c: Change) => `${c.team} brought in ${c.who} at ${c.at}, who ${c.did}`;
  return changes.length === 2
    ? `both teams changed lineups just before: ${one(changes[0])}, and ${one(changes[1])}`
    : `${changes[0].team} brought in ${changes[0].who} just before (${changes[0].at}), who ${changes[0].did}`;
}
/** The whole run needs no score (it is the run's); a part of it does. */
function stintDid(s: RunLineup["stint"]) {
  if (s.whole) return "played the whole run";
  const hi = Math.max(s.pf, s.pa),
    lo = Math.min(s.pf, s.pa),
    verb = s.pf > s.pa ? "won" : s.pf < s.pa ? "lost" : "drew";
  return `played ${clock(s.secs)} of the run and ${verb} that stretch ${hi}-${lo}`;
}
/** "Daniel Theis" -> "Theis"; "LAST, FIRST" (EuroLeague) -> "Last"; a
 *  Jr./II/III suffix is dropped. */
const SUFFIX = new Set(["jr", "sr", "ii", "iii", "iv"]);
export function surnameOf(label: string) {
  const words = (label.includes(",") ? label.split(",")[0] : label)
    .split(/\s+/)
    .filter((w) => w && !SUFFIX.has(w.toLowerCase().replace(/\.$/, "")));
  const last = (label.includes(",") ? words.join(" ") : words.at(-1)) ?? label;
  // A capital after a space, hyphen or apostrophe ("Williams-Goss"), and
  // after Mc ("McNeace").
  return last
    .toLowerCase()
    .replace(/(^|[ '’-])(\p{L})/gu, (_, sep, c) => sep + c.toUpperCase())
    .replace(/\bMc(\p{L})/gu, (_, c) => `Mc${c.toUpperCase()}`);
}
const andList = (xs: string[]) =>
  xs.length < 2 ? xs.join("") : `${xs.slice(0, -1).join(", ")} and ${xs.at(-1)}`;

function causeLine(
  standouts: Standout[],
  changes: Change[],
  names: Record<Side, string>,
  /** A change came just before but was left out (under MIN_CHANGE_STINT):
   *  "neither team changed lineups" would be false, so say nothing. */
  dropped = false,
) {
  const lead = standouts.find((s) => !s.variance),
    three = standouts.find((s) => s.variance);
  const result = (s: Standout) =>
    `${names[s.side]}'s ${CAUSE_METRIC[s.metric]} (${pct(s.inRun.made, s.inRun.att)} vs ${pct(s.rest.made, s.rest.att)} the rest of the game)`;
  const threes = (s: Standout) =>
    `${names[s.side]}'s ${rate(s.inRun) > rate(s.rest) ? "hot" : "cold"} three-point shooting`;
  const results = lead
    ? `${result(lead)}${three ? `, with ${threes(three)} on top` : ""}`
    : three
      ? threes(three)
      : null;
  const minutes = `${CHANGE_WINDOW / 60} minutes`;
  if (dropped && !changes.length)
    return `Estimated cause: ${results ?? "no result stood out against the rest of the game"}.`;
  if (!results && !changes.length)
    return `Estimated cause: neither team changed lineups in the ${minutes} before the run, and no result stood out against the rest of the game.`;
  if (!changes.length)
    return `Estimated cause: ${results}${three && !lead ? `; neither team changed lineups in the ${minutes} before the run` : ""}.`;
  const change = changeClause(changes);
  return `Estimated cause: ${results ? `${results}; ${change}` : change}. A timing match, not proof.`;
}
const swing = (m: number) => (m > 0 ? `up ${m}` : m < 0 ? `down ${-m}` : "level");
const pct = (made: number, att: number) => `${rRound((100 * made) / att, 0)}%`;
function standoutLine(team: string, s: Standout) {
  // The rate first, its counts after (user 2026-11-11: percentages, with the
  // counts that keep a small sample honest).
  const run = `${pct(s.inRun.made, s.inRun.att)}`,
    runN = `(${s.inRun.made}/${s.inRun.att})`,
    rest = `${pct(s.rest.made, s.rest.att)} the rest of the game (${s.rest.made}/${s.rest.att})`;
  switch (s.metric) {
    case "fg3":
      return `${team} ${run} from three ${runN}, ${rest} — shooting variance`;
    case "fg2":
      return `${team} ${run} inside the arc ${runN}, ${rest}`;
    case "ft":
      return `${team} ${run} from the line ${runN}, ${rest}`;
    case "tov":
      return `${team} turned it over on ${run} of possessions ${runN}, ${rest}`;
    case "oreb":
      return `${team} rebounded ${run} of its missed shots ${runN}, ${rest}`;
  }
}

/** " · win chance 41% → 78%" (with the given lead), or "" with no series. */
export const runWinChance = (run: Run, lead: string) =>
  run.wpFrom == null || run.wpTo == null ? "" : `${lead}${pctLabel(run.wpFrom)} → ${pctLabel(run.wpTo)}`;

/**
 * The run's tooltip, line by line (spec: window and swing, then both teams'
 * lineups with the run team first, then the standouts, then an "Estimated
 * cause" worded as a timing match). The margin reads from the run team's side.
 */
export function runExplanation(
  model: RibbonModel,
  run: Run,
  names: Record<Side, string>,
  standouts: Standout[] = runStandouts(model.events, run),
  lineups: RunLineups = runLineups(model, run),
): string[] {
  const at = (t: number) => periodClock(t, model.bounds),
    since = (t: number) => periodClock(t, model.bounds, true),
    sign = run.side === "own" ? 1 : -1;
  const lines = [
    `${names[run.side]} ${run.pts}-${run.oppPts} · ${at(run.start)} – ${at(run.end)} · from ${swing(sign * run.fromMargin)} to ${swing(sign * run.toMargin)}${runWinChance(run, " · win chance ")}`,
    ...lineups.map((l) => {
      const change = l.cameIn.length
        ? ` (${l.cameIn.join(", ")} in for ${l.wentOut.join(", ")})`
        : "";
      const during = l.changesDuring
        ? `; ${l.changesDuring} change${l.changesDuring === 1 ? "" : "s"} during the run`
        : "; stayed on throughout";
      const five =
        !l.cameIn.length && l.onSince <= 0
          ? "the starting five"
          : `this five had been on since ${since(l.onSince)}${change}`;
      return `${names[l.side]}: ${five}${during}`;
    }),
    ...standouts.map((s) => standoutLine(names[s.side], s)),
  ];
  // A change "lines up" only when it came shortly before the run's first
  // point; when both teams changed, neither is credited (spec anti-goal).
  const close = lineups.filter(
    (l) => l.cameIn.length && run.start - l.onSince <= CHANGE_WINDOW,
  );
  // A newcomer who played under a minute of the run (e.g. on for the last
  // seconds of a quarter) says nothing about it (user 2026-11-23).
  const named = close.filter(
    (l) => l.stint.whole || l.stint.secs >= MIN_CHANGE_STINT,
  );
  const changes = named.map((l) => ({
    team: names[l.side],
    at: since(l.onSince),
    who: andList(l.cameIn.map(surnameOf)),
    did: stintDid(l.stint),
  }));
  lines.push(
    causeLine(standouts, changes, names, close.length > named.length),
  );
  return lines;
}

/**
 * Both teams' lineups during a run (user 2026-11-11: a click on its band),
 * run team first, each with only its time inside the run's window and the
 * +/- over that time; each team's lineups longest first.
 */
export function runLineupGroups(model: RibbonModel, run: Run) {
  const order: Side[] = run.side === "own" ? ["own", "opp"] : ["opp", "own"];
  return order.flatMap((side) => {
    const seen = new Set<string>(),
      segments: Segment[] = [];
    for (const l of model.lanes) {
      if (l.side !== side || l.end_elapsed <= run.start || l.start_elapsed >= run.end)
        continue;
      // A lane row per player per segment: one segment per lineup stretch.
      const key = `${l.lineup_key}:${l.start_elapsed}`;
      if (seen.has(key)) continue;
      seen.add(key);
      const start = Math.max(run.start, l.start_elapsed),
        end = Math.min(run.end, l.end_elapsed);
      segments.push({
        side,
        start,
        end,
        dictIndex: model.dict.findIndex(
          (d) => d.side === side && d.lineup_key === l.lineup_key,
        ),
        pm: points(side, start, end, model.steps).pm,
      });
    }
    return aggregateSegments(segments).sort((a, b) => b.duration - a.duration);
  });
}
