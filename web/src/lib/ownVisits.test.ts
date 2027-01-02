import { afterEach, describe, expect, it, vi } from "vitest";
import { countView, ownVisitsOff, setOwnVisitsOff } from "./ownVisits";

const view = { type: "pageview" as const, url: "https://x.test/il/onoff" };
function storage() {
  const kept = new Map<string, string>();
  vi.stubGlobal("localStorage", {
    getItem: (k: string) => kept.get(k) ?? null,
    setItem: (k: string, v: string) => void kept.set(k, v),
    removeItem: (k: string) => void kept.delete(k),
  });
}
afterEach(() => vi.unstubAllGlobals());

describe("own visits", () => {
  it("counts every visitor who never used the switch", () => {
    storage();
    expect(ownVisitsOff()).toBe(false);
    expect(countView(view)).toBe(view);
  });
  it("drops this browser's page views once switched off, and counts them again", () => {
    storage();
    expect(setOwnVisitsOff(true)).toBe(true);
    expect(countView(view)).toBeNull();
    setOwnVisitsOff(false);
    expect(countView(view)).toBe(view);
  });
  it("never counts the switch's own page", () => {
    storage();
    expect(countView({ ...view, url: "https://x.test/notrack" })).toBeNull();
  });
  it("counts, and says it could not save, when storage is blocked", () => {
    const blocked = () => {
      throw new Error("blocked");
    };
    vi.stubGlobal("localStorage", { getItem: blocked, setItem: blocked, removeItem: blocked });
    expect(setOwnVisitsOff(true)).toBe(false);
    expect(countView(view)).toBe(view);
  });
});
