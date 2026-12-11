"use client";
// Player WPA in Gameflow (shared_definitions.md, Player WPA): a column in the
// chart's player gutter that can rank each team's rows, the player's card, and
// the game's top player in the title (user 2026-12-10: no list box, the page
// is crowded). The numbers come from the server (gameflowSummary()); this file
// only formats and orders them.
import type { GameflowPayload } from "../../server/gameflowRepo";

/** A fraction as signed percentage points: 0.47 -> "+47.0". */
export function wpaText(v: number): string {
  const s = Math.abs(v * 100).toFixed(1);
  return s === "0.0" ? "0.0" : `${v > 0 ? "+" : "−"}${s}`;
}

const KIND: Record<string, string> = {
  "2pt made": "2s made",
  "3pt made": "3s made",
  "2pt missed": "2s missed",
  "3pt missed": "3s missed",
  "2pt blocked": "2s blocked",
  "3pt blocked": "3s blocked",
  "free throw made": "free throws made",
  "free throw missed": "free throws missed",
  "offensive rebound": "offensive rebounds",
  "defensive rebound": "defensive rebounds",
  turnover: "turnovers",
  foul: "fouls",
  steal: "steals",
  block: "blocks",
  "foul drawn": "fouls drawn",
  assist: "assists",
};
/** player_wpa()'s kind of play in words; "opponent X" is the player's share
 *  of the other team's play while on the floor. */
export function kindText(kind: string): string {
  if (kind.startsWith("opponent ")) {
    const k = kind.slice("opponent ".length);
    return `on floor for opp. ${KIND[k] ?? k}`;
  }
  return KIND[kind] ?? kind;
}


/** A lane comparator: win % added, highest first; lanes without it after, in
 *  their usual order. `wpa` is keyed by laneKey ("side:player_key"). */
export function byWpa(wpa: Map<string, number>) {
  return (
    a: { side: string; player_key: string; lane_index: number },
    b: { side: string; player_key: string; lane_index: number },
  ) => {
    const va = wpa.get(`${a.side}:${a.player_key}`),
      vb = wpa.get(`${b.side}:${b.player_key}`);
    if (va != null && vb != null && va !== vb) return vb - va;
    if ((va == null) !== (vb == null)) return va == null ? 1 : -1;
    return a.lane_index - b.lane_index;
  };
}

/** "3s made +20.0 · on floor for opp. turnovers +5.0": a value's largest parts. */
export function wpaWhy(top: { kind: string; wpa: number }[]): string {
  return top.map((t) => `${kindText(t.kind)} ${wpaText(t.wpa)}`).join(" · ");
}

type Ranked = { side: "own" | "opp"; player_key: string; player: string; wpa: number | null; wpaTop: { kind: string; wpa: number }[] };

/** Both teams' players by win % added, highest first; no credited play, no row. */
export function wpaRanking<P extends Ranked>(players: P[]): (P & { wpa: number })[] {
  return players
    .filter((p): p is P & { wpa: number } => p.wpa != null)
    .sort((a, b) => b.wpa - a.wpa);
}

const LINE: Record<string, string> = { clock: "clock", period_start: "period starts", team: "team plays" };

/** "Hapoel: clock +3.1, team plays −1.0": per team, what no player owns, so
 *  each team's total reconciles. */
export function unassignedLines(
  lines: { side: "own" | "opp"; line: string; wpa: number }[],
  team: { own: string; opp: string },
): string[] {
  return (["own", "opp"] as const).flatMap((side) => {
    const parts = lines.filter((u) => u.side === side).map((u) => `${LINE[u.line] ?? u.line} ${wpaText(u.wpa)}`);
    return parts.length ? [`${team[side]}: ${parts.join(", ")}`] : [];
  });
}

/** The Win % added tab: one ranking across both teams (user 2026-12-11). */
export function WpaRanking({ data }: { data: GameflowPayload }) {
  const team = { own: data.meta.ownTeam, opp: data.meta.oppTeam },
    note = unassignedLines(data.wpaUnassigned, team);
  return (
    <section className="gf-wpa" aria-label="Win % added">
      <p className="gf-wpa-lede">
        Each player's win % added: how much the plays credited to them moved their team's chance of winning.
      </p>
      <ol className="gf-wpa-list">
        {wpaRanking(data.players).map((p, i) => (
          <li key={`${p.side}:${p.player_key}`} className="gf-wpa-row">
            <span className="gf-wpa-rank">{i + 1}</span>
            <span className="gf-wpa-name">
              <span className={`gf-wpa-dot is-${p.side}`} aria-hidden="true" />
              {p.player}
              <span className="gf-wpa-team"> {team[p.side]}</span>
            </span>
            <b className="gf-wpa-val">{wpaText(p.wpa)}</b>
            {p.wpaTop.length > 0 && <span className="gf-wpa-why">{wpaWhy(p.wpaTop)}</span>}
          </li>
        ))}
      </ol>
      {note.length > 0 && (
        <p className="ibpl-ribbon-detail-meta gf-wpa-note">Not credited to a player · {note.join(" · ")}</p>
      )}
    </section>
  );
}

/** "Top player: NAME (TEAM) +47.0 win %", for the title. */
export function TopPlayerLine({ data }: { data: GameflowPayload }) {
  const t = data.topPlayer;
  if (!t) return null;
  return (
    <span className="gf-title-top">
      Top player: <b className={`gf-team is-${t.side}`}>{t.player}</b>{" "}
      ({t.side === "own" ? data.meta.ownTeam : data.meta.oppTeam}){" "}
      <span>{wpaText(t.wpa)} win %</span>
    </span>
  );
}
