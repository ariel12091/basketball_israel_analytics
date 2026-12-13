import { afterEach, expect, it, vi } from "vitest";
import { NextRequest } from "next/server";
afterEach(() => vi.unstubAllEnvs());
const request = (path: string, cookie?: string, ip = "test-ip") => new NextRequest(`http://localhost${path}`, {
  headers: { "x-forwarded-for": ip, ...(cookie ? { cookie: `ibpl_session=${cookie}` } : {}) },
});
for (const league of ["il", "euroleague", "eurocup"]) {
  it(`${league}: SSR and API share the per-session reader allowance and return retry guidance`, async () => {
    vi.resetModules(); vi.stubEnv("DASHBOARD_SESSION_RATE_LIMIT", "1");
    const { proxy } = await import("./proxy");
    const first = proxy(request(`/${league}/onoff`));
    expect(first.status).toBe(200);
    const session = first.cookies.get("ibpl_session")!.value;
    const second = proxy(request(`/api/v1/${league}/onoff`, session));
    expect(second.status).toBe(429);
    expect(second.headers.get("Retry-After")).toBe("60");
    expect(second.headers.get("Cache-Control")).toBe("no-store");
    expect((await second.json()).error).toMatch(/Too many/);
    expect(proxy(request(`/${league}/lineups`, session)).status).toBe(200);
  });
}
it("rotating session cookies cannot bypass the per-IP reader allowance", async () => {
  vi.resetModules(); vi.stubEnv("DASHBOARD_IP_RATE_LIMIT", "2");
  const { proxy } = await import("./proxy");
  expect(proxy(request("/il/onoff")).status).toBe(200);
  expect(proxy(request("/il/onoff")).status).toBe(200);
  expect(proxy(request("/il/onoff")).status).toBe(429);
});
it("Production defaults to 300 per minute per IP and reader; Previews to 5000", async () => {
  vi.resetModules(); vi.stubEnv("VERCEL_ENV", "production");
  const { proxy } = await import("./proxy");
  const statuses = Array.from({ length: 301 }, () => proxy(request("/il/onoff", undefined, "prod-ip")).status);
  expect(statuses.slice(0, 300).every((s) => s === 200)).toBe(true);
  expect(statuses[300]).toBe(429);
  vi.stubEnv("VERCEL_ENV", "preview");
  const preview = Array.from({ length: 301 }, () => proxy(request("/il/onoff", undefined, "preview-ip")).status);
  expect(preview.every((s) => s === 200)).toBe(true);
});
it("invalid limiter configuration fails closed while assets and static guide remain unaffected", async () => {
  vi.resetModules(); vi.stubEnv("DASHBOARD_SESSION_RATE_LIMIT", "NaN");
  const { proxy } = await import("./proxy");
  expect(proxy(request("/il/game-logs")).status).toBe(503);
  expect(proxy(request("/_next/static/test.js")).status).toBe(200);
  expect(proxy(request("/api/v1/il/guide")).status).toBe(200);
  expect(proxy(request("/api/v1/ask")).status).toBe(200);
});
it("logs refusals once a minute per reader, with the count, and never the IP", async () => {
  vi.resetModules(); vi.stubEnv("DASHBOARD_IP_RATE_LIMIT", "1");
  const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
  const { proxy } = await import("./proxy");
  for (let i = 0; i < 4; i++) proxy(request("/il/lineups", undefined, "203.0.113.9"));
  expect(warn).toHaveBeenCalledTimes(1);
  const line = JSON.parse(String(warn.mock.calls[0][0]));
  expect(line).toEqual({ kind: "rate_limited", reader: "il:lineups", status: 429, since_last: 0 });
  expect(String(warn.mock.calls[0][0])).not.toContain("203.0.113.9");
  warn.mockRestore();
});
it("a player's page and its API answer share one throttled reader; other two-segment paths stay unthrottled", async () => {
  vi.resetModules(); vi.stubEnv("DASHBOARD_SESSION_RATE_LIMIT", "1"); vi.stubEnv("DASHBOARD_IP_RATE_LIMIT", "1");
  const { proxy } = await import("./proxy");
  for (const league of ["il", "euroleague", "eurocup"]) {
    const first = proxy(request(`/${league}/players/5`));
    expect(first.status).toBe(200);
    const session = first.cookies.get("ibpl_session")!.value;
    const second = proxy(request(`/api/v1/${league}/player/s2027-12`, session));
    expect(second.status).toBe(429);
    // Its own reader: the Player Stats allowance is untouched.
    expect(proxy(request(`/${league}/player-stats`, session)).status).toBe(200);
  }
  // Paths that are no player page or answer are not readers, as before.
  for (const path of ["/il/players", "/il/onoff/5", "/api/v1/il/players/5", "/il/player/5", "/api/v1/il/player/5/x"])
    for (let i = 0; i < 3; i++) expect(proxy(request(path, undefined, "other-ip")).status, path).toBe(200);
});
it("Gameflow's chart read counts as Gameflow and its WPA read as a reader of its own", async () => {
  vi.resetModules(); vi.stubEnv("DASHBOARD_SESSION_RATE_LIMIT", "1"); vi.stubEnv("DASHBOARD_IP_RATE_LIMIT", "1");
  const { proxy } = await import("./proxy");
  for (const league of ["il", "euroleague", "eurocup"]) {
    const first = proxy(request(`/${league}/gameflow`));
    expect(first.status).toBe(200);
    const session = first.cookies.get("ibpl_session")!.value;
    expect(proxy(request(`/api/v1/${league}/gameflow/base`, session)).status).toBe(429);
    // One page view reads both, so WPA does not use up the chart's allowance.
    expect(proxy(request(`/api/v1/${league}/gameflow/wpa`, session)).status).toBe(200);
    expect(proxy(request(`/api/v1/${league}/gameflow/wpa`, session)).status).toBe(429);
  }
});
it("the player search list is a throttled reader of its own", async () => {
  vi.resetModules(); vi.stubEnv("DASHBOARD_SESSION_RATE_LIMIT", "1"); vi.stubEnv("DASHBOARD_IP_RATE_LIMIT", "1");
  const { proxy } = await import("./proxy");
  const first = proxy(request("/api/v1/il/player-search"));
  expect(first.status).toBe(200);
  const session = first.cookies.get("ibpl_session")!.value;
  expect(proxy(request("/api/v1/il/player-search", session)).status).toBe(429);
  expect(proxy(request("/api/v1/il/player-stats", session)).status).toBe(200);
});
