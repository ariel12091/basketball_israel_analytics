import { NextRequest, NextResponse } from "next/server";
import { WindowLimiter } from "./lib/windowLimiter";
import { logEvent } from "./lib/logEvent";

// Best-effort admission per warm proxy instance, not a distributed quota.
// The database's own queue/deadlines remain independent safeguards.
const limiter = new WindowLimiter(60_000);
const readers = new Set([
  "home",
  "onoff",
  "lineups",
  "lineup-roster",
  "lineup-games",
  "team-ratings",
  "game-logs",
  "gameflow",
  "player-stats",
  "player-search",
  "player-stat-filters",
  "compare",
]);
const cookie = "ibpl_session";
// `rate_limited` lines: at most one a minute per reader and outcome, with the
// number of refusals since the last line, so a flood cannot flood the log.
// Names the reader only (never the IP or session).
const refused = new Map<string, { at: number; n: number }>();
function logRefusal(reader: string, status: number, now: number) {
  const key = `${reader}:${status}`,
    seen = refused.get(key);
  if (seen && now - seen.at < 60_000) {
    seen.n += 1;
    return;
  }
  if (refused.size > 200) refused.clear();
  refused.set(key, { at: now, n: 0 });
  logEvent("rate_limited", { reader, status, since_last: seen?.n ?? 0 }, "warn");
}
function limit(name: string, fallback: number) {
  const value = Number(process.env[name] ?? fallback);
  if (!Number.isInteger(value) || value < 1 || value > 10_000)
    throw new Error(`Invalid ${name}`);
  return value;
}
function rejection(
  request: NextRequest,
  status: number,
  retry: number,
  message: string,
) {
  const headers = { "Cache-Control": "no-store", "Retry-After": String(retry) };
  if (request.nextUrl.pathname.startsWith("/api/"))
    return NextResponse.json(
      { error: message, param: null },
      { status, headers },
    );
  return new NextResponse(
    `<!doctype html><html lang="en"><head><meta name="viewport" content="width=device-width,initial-scale=1"><title>IBPL Analytics</title></head><body style="font:18px system-ui;margin:2rem auto;padding:1rem;max-width:36rem"><main><h1>Please try again shortly</h1><p>${message}</p><p>Please wait about ${retry} seconds, then <a href="">try again</a>.</p></main></body></html>`,
    {
      status,
      headers: { ...headers, "Content-Type": "text/html; charset=utf-8" },
    },
  );
}
function dashboardReader(pathname: string): string | null {
  if (pathname === "/api/v1/version") return "version";
  const match =
    /^(?:\/api\/v1)?\/(il|euroleague|eurocup)\/([^/]+)(?:\/([^/]+))?\/?$/.exec(
      pathname,
    );
  if (!match) return null;
  const [, league, name, person] = match;
  // Gameflow's page reads its chart and its player WPA apart (gameflowRepo.ts):
  // the chart counts as Gameflow, WPA as its own reader.
  if (name === "gameflow" && pathname.startsWith("/api/")) {
    if (person === "base") return `${league}:gameflow`;
    if (person === "wpa") return `${league}:gameflow-wpa`;
  }
  // A player's page (/il/players/5) and its answer (/api/v1/il/player/5) are
  // one reader, as a tab page and its API are.
  if (person != null)
    return name === (pathname.startsWith("/api/") ? "player" : "players")
      ? `${league}:player`
      : null;
  return readers.has(name) ? `${league}:${name}` : null;
}
export function proxy(request: NextRequest) {
  const reader = dashboardReader(request.nextUrl.pathname);
  if (!reader || !["GET", "HEAD"].includes(request.method))
    return NextResponse.next();
  const saved = request.cookies.get(cookie)?.value;
  const session =
    saved && /^[a-f0-9-]{36}$/.test(saved) ? saved : crypto.randomUUID();
  const ip =
    (request.headers.get("x-forwarded-for") ?? "")
      .split(",")[0]
      .trim()
      .slice(0, 128) || "unknown";
  let result;
  try {
    result = limiter.check(
      [
        {
          key: `session:${session}:${reader}`,
          limit: limit("DASHBOARD_SESSION_RATE_LIMIT", 50),
        },
        {
          key: `ip:${ip}:${reader}`,
          // A script gets a new session cookie per request, so in Production
          // this is the limit that holds. Previews keep a high one: the load
          // test runs every simulated user from one GitHub runner IP.
          limit: limit(
            "DASHBOARD_IP_RATE_LIMIT",
            process.env.VERCEL_ENV === "production" ? 300 : 5000,
          ),
        },
      ],
      Date.now(),
    );
  } catch {
    logRefusal(reader, 503, Date.now());
    return rejection(
      request,
      503,
      2,
      "Data temporarily unavailable; try again shortly.",
    );
  }
  if (!result.ok) {
    logRefusal(reader, 429, Date.now());
    return rejection(
      request,
      429,
      result.retryAfterSec,
      "Too many requests; try again shortly",
    );
  }
  const response = NextResponse.next();
  if (session !== saved) {
    response.cookies.set(cookie, session, {
      httpOnly: true,
      sameSite: "lax",
      secure: request.nextUrl.protocol === "https:",
      path: "/",
      maxAge: 86400,
    });
    response.headers.set("Cache-Control", "no-store");
  }
  return response;
}
export const config = {
  matcher: [
    "/api/v1/:path*",
    "/il/:path*",
    "/euroleague/:path*",
    "/eurocup/:path*",
  ],
};
