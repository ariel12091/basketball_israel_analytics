// Keeps the site owner's own visits out of Vercel Web Analytics: a switch on
// /notrack, kept in this browser's localStorage. With storage blocked (some
// private windows) the visit is counted, as for everyone else.
const KEY = "ibpl_notrack";

export function ownVisitsOff(): boolean {
  try {
    return localStorage.getItem(KEY) === "1";
  } catch {
    return false;
  }
}
/** False when this browser would not keep the choice. */
export function setOwnVisitsOff(off: boolean): boolean {
  try {
    if (off) localStorage.setItem(KEY, "1");
    else localStorage.removeItem(KEY);
    return true;
  } catch {
    return false;
  }
}
/** <Analytics beforeSend>: null drops the event. */
export function countView<T extends { url: string }>(event: T): T | null {
  return ownVisitsOff() || new URL(event.url).pathname === "/notrack" ? null : event;
}
