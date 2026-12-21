// What stands in for content on its way (user 2026-12-21: no visible
// "Loading" text). LoadingOutline takes the shape of the page, table or chart
// it replaces; LoadingBall is the small mark for one piece of a page. The
// words are there for screen readers only.
import type { ComponentType, CSSProperties } from "react";

export type OutlineShape =
  | "table"
  | "gameflow"
  | "home"
  | "team"
  | "player"
  | "profile"
  | "lines";

function Block({
  w,
  h,
  className = "",
  style,
}: {
  w?: string;
  h?: number;
  className?: string;
  style?: CSSProperties;
}) {
  return (
    <span
      className={`ibpl-outline-block ${className}`}
      style={{ width: w, height: h, ...style }}
    ></span>
  );
}

const NAME_WIDTHS = ["72%", "56%", "84%", "63%", "77%", "50%", "68%", "88%", "60%", "74%"];

function Table() {
  return (
    <div className="ibpl-outline-table">
      <Block className="ibpl-outline-head" />
      {NAME_WIDTHS.map((w, i) => (
        <div key={i} className="ibpl-outline-row">
          <Block className="is-round" />
          <Block w={w} />
          {/* Phones show the first three cells (web.css). */}
          {Array.from({ length: 8 }, (_, c) => (
            <Block key={c} />
          ))}
        </div>
      ))}
    </div>
  );
}

// Each lane's stints: [start %, width %].
const STINTS = [
  [[0, 34], [48, 30]],
  [[8, 40], [62, 38]],
  [[0, 22], [32, 44]],
  [[24, 30], [70, 26]],
  [[4, 46], [64, 30]],
  [[14, 20], [42, 38]],
  [[0, 28], [55, 45]],
  [[36, 48]],
];

function Gameflow() {
  return (
    <div className="ibpl-outline-gameflow">
      <Block h={72} />
      {STINTS.map((lane, i) => (
        <div key={i} className="ibpl-outline-lane">
          <Block w={NAME_WIDTHS[i]} />
          <div className="ibpl-outline-track">
            {lane.map(([left, width]) => (
              <Block key={left} w={`${width}%`} style={{ insetInlineStart: `${left}%` }} />
            ))}
          </div>
        </div>
      ))}
    </div>
  );
}

function Team() {
  return (
    <div className="ibpl-outline-team">
      <Block w="55%" h={20} />
      <div className="ibpl-outline-three">
        <Block h={52} />
        <Block h={52} />
        <Block h={52} />
      </div>
      <Block h={34} />
      <Block h={34} />
    </div>
  );
}

function Lines({ n = 4 }: { n?: number }) {
  return (
    <div className="ibpl-outline-lines">
      {NAME_WIDTHS.slice(0, n).map((w, i) => (
        <Block key={i} w={w} />
      ))}
    </div>
  );
}

function Home() {
  return (
    <div className="home-compact">
      <Block h={44} className="ibpl-outline-pill" />
      <div className="home-boxes home-boxes-pair">
        <Team />
        <Lines n={6} />
      </div>
    </div>
  );
}

function Profile() {
  return (
    <div className="pp-groups">
      {[0, 1, 2].map((g) => (
        <Lines key={g} n={5} />
      ))}
    </div>
  );
}

function Player() {
  return (
    <>
      <div className="ibpl-outline-person">
        <Block className="is-photo" />
        <div className="ibpl-outline-lines">
          <Block w="180px" h={22} />
          <Block w="120px" />
        </div>
      </div>
      <Profile />
    </>
  );
}

const SHAPES: Record<OutlineShape, ComponentType> = {
  table: Table,
  gameflow: Gameflow,
  home: Home,
  team: Team,
  player: Player,
  profile: Profile,
  lines: Lines,
};

export function LoadingOutline({
  shape = "table",
  label = "Loading…",
}: {
  shape?: OutlineShape;
  label?: string;
}) {
  const Shape = SHAPES[shape];
  return (
    <div className="ibpl-outline" role="status">
      <span className="ibpl-sr-only">{label}</span>
      <div aria-hidden="true">
        <Shape />
      </div>
    </div>
  );
}

export function LoadingBall({ label = "Loading…" }: { label?: string }) {
  return (
    <div className="ibpl-ball" role="status">
      <span className="ibpl-sr-only">{label}</span>
      <svg width="24" height="24" viewBox="0 0 32 32" aria-hidden="true">
        <circle cx="16" cy="16" r="15" />
        <path d="M16 1v30M1 16h30M5.5 5.5c6 6 6 15 0 21M26.5 5.5c-6 6-6 15 0 21" />
      </svg>
      <span className="ibpl-ball-shadow" aria-hidden="true"></span>
    </div>
  );
}
