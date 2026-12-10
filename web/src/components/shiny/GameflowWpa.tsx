"use client";
// Player WPA in Gameflow (shared_definitions.md, Player WPA): each player's
// win probability added, ranked across both teams, with the lines no player
// owns underneath so each team's total adds up. The numbers come from the
// server (gameflowSummary()); this file only formats them.
import { useState } from "react";
import type { GameflowPayload } from "../../server/gameflowRepo";

const SHORT = 6;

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

const LINE: Record<string, string> = { clock: "clock", period_start: "period starts", team: "team plays" };

export function GameflowWpa({ data }: { data: GameflowPayload }) {
  const [all, setAll] = useState(false);
  if (!data.topPlayer) return null;
  const ranked = data.players
    .filter((p) => p.wpa != null)
    .sort((a, b) => b.wpa! - a.wpa!);
  const shown = all ? ranked : ranked.slice(0, SHORT);
  const team = (side: "own" | "opp") => (side === "own" ? data.meta.ownTeam : data.meta.oppTeam);
  const unassigned = (["own", "opp"] as const)
    .map((side) => {
      const parts = data.wpaUnassigned
        .filter((u) => u.side === side)
        .map((u) => `${LINE[u.line] ?? u.line} ${wpaText(u.wpa)}`);
      return parts.length ? `${team(side)}: ${parts.join(", ")}` : null;
    })
    .filter(Boolean);
  return (
    <section className="ibpl-ribbon-detail gf-wpa" aria-label="Win % added">
      <div className="ibpl-ribbon-detail-head">Win % added · who moved the result</div>
      <ol className="gf-wpa-list">
        {shown.map((p) => (
          <li key={`${p.side}:${p.player_key}`} className="gf-wpa-row">
            <span className={`gf-wpa-dot is-${p.side}`} aria-hidden="true" />
            <span className="gf-wpa-name">
              {p.player}
              <span className="visually-hidden"> ({team(p.side)})</span>
            </span>
            <b className="gf-wpa-val">{wpaText(p.wpa!)}</b>
            {p.wpaTop.length > 0 && (
              <span className="gf-wpa-why">
                {p.wpaTop.map((t) => `${kindText(t.kind)} ${wpaText(t.wpa)}`).join(" · ")}
              </span>
            )}
          </li>
        ))}
      </ol>
      {ranked.length > SHORT && (
        <button type="button" className="btn btn-default btn-sm gf-lineups-more" onClick={() => setAll(!all)}>
          {all ? "Show fewer" : `Show all ${ranked.length} players`}
        </button>
      )}
      {unassigned.length > 0 && (
        <p className="ibpl-ribbon-detail-meta gf-wpa-note">
          Not credited to a player · {unassigned.join(" · ")}
        </p>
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
