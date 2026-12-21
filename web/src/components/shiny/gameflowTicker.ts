// The touch ticker on Gameflow's margin charts (user 2026-12-05: following
// the score with a finger was hard). A finger dragged along a margin chart --
// a quarter's chart, or the phones' whole-game strip -- carries the score
// readout with it, placed where the hand does not cover it. web.css
// `.is-ticker` draws it; left/top are its anchor.

/** Its widest box (web.css), so it can be kept on screen. */
const TICKER_MAX = 360;
/** The room it needs above the chart (a wrapped club name included): else it goes below. */
const TICKER_ROOM = 120;

export type TickerPlace = { x: number; y: number; below: boolean };

/**
 * Where the ticker goes for a finger at clientX on a chart whose box is
 * `chart`: centred on the finger and clamped to the screen; above the chart
 * when there is room (the hand comes from below), else just under it (the
 * phones' strip sits at the top of the screen).
 */
export function tickerPlace(chart: DOMRect, clientX: number): TickerPlace {
  const half = Math.min(TICKER_MAX, innerWidth - 16) / 2 + 8,
    x = Math.min(innerWidth - half, Math.max(half, clientX)),
    below = chart.top - 10 < TICKER_ROOM;
  return { x, y: below ? chart.bottom + 10 : chart.top - 10, below };
}

/**
 * Lets a finger drag along an SVG margin chart. Chrome ignores `touch-action`
 * on an SVG shape, so the browser would take any drag as a scroll and cancel
 * the pointer. A drag that starts mostly sideways is claimed (its touchmoves
 * cancelled, so no scroll); one that starts mostly up or down scrolls the page
 * as before. React's touch listeners are passive, hence a native one: use as
 * a ref callback (it returns its cleanup, React 19).
 */
export function claimSideways(el: SVGElement | null) {
  if (!el) return;
  let from: { x: number; y: number } | null = null,
    claimed: boolean | null = null;
  const start = (e: TouchEvent) => {
      from = { x: e.touches[0].clientX, y: e.touches[0].clientY };
      claimed = null;
    },
    move = (e: TouchEvent) => {
      if (!from || e.touches.length !== 1) return;
      const t = e.touches[0];
      if (claimed == null) claimed = Math.abs(t.clientX - from.x) >= Math.abs(t.clientY - from.y);
      if (claimed && e.cancelable) e.preventDefault();
    };
  el.addEventListener("touchstart", start, { passive: true });
  el.addEventListener("touchmove", move, { passive: false });
  return () => {
    el.removeEventListener("touchstart", start);
    el.removeEventListener("touchmove", move);
  };
}

/** The ticker's class: above the chart or under it. */
export const tickerClass = (p: { below: boolean }) => ` is-ticker${p.below ? " is-below" : ""}`;
