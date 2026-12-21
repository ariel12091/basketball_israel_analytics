import { Suspense } from "react";
import type { Metadata } from "next";
import { headers } from "next/headers";
import { notFound } from "next/navigation";
import PlayerPageClient from "@/components/PlayerPageClient";
import TabSkeleton from "@/components/shiny/TabSkeleton";
import type { League } from "@/rules/gameLogs";
import { parsePersonSlug } from "@/rules/playerPerson";
import {
  PLAYER_PAGE_CLIENT_DEFAULTS,
  playerPageApiPath,
  queryFromSearch,
  type SearchParams,
} from "@/lib/tabQuery";
import { LEAGUE_VALUE, leagueName } from "@/lib/pageTitle";
import { ParamError } from "@/server/paramError";
import {
  playerPageAnswer,
  type PlayerPageAnswer,
} from "@/server/playerPageRepo";
import { pageFailed } from "@/server/requestLog";

type Props = {
  params: Promise<{ league: string; person: string }>;
  searchParams: Promise<SearchParams>;
};

/** The page's API request (the same one its client makes), or null for an
 * unknown league or a malformed person slug. */
async function request({ params, searchParams }: Props) {
  const { league, person } = await params;
  if (!(league in LEAGUE_VALUE) || !parsePersonSlug(person)) return null;
  const l = league as League;
  const query = queryFromSearch(
    l,
    await searchParams,
    PLAYER_PAGE_CLIENT_DEFAULTS,
  );
  return { league: l, person, path: playerPageApiPath(l, person, query) };
}

// Test pages (x-ibpl-client-data) substitute the answer in the browser, so
// the server reads nothing for them.
async function clientData() {
  return (await headers()).get("x-ibpl-client-data") === "1";
}

/** The first answer, read on the server. An unknown person is a 404; any
 * other failure is logged and the client reads (and retries) itself. */
async function read(league: League, person: string, path: string) {
  try {
    return await playerPageAnswer(
      league,
      person,
      new URL(path, "http://local").searchParams,
    );
  } catch (e) {
    if (e instanceof ParamError && e.status === 404) notFound();
    return pageFailed("players", league)(e);
  }
}

export async function generateMetadata(props: Props): Promise<Metadata> {
  const r = await request(props);
  if (!r) return {};
  const answer = (await clientData())
    ? null
    : await playerPageAnswer(
        r.league,
        r.person,
        new URL(r.path, "http://local").searchParams,
      ).catch(() => null);
  return {
    title: `${answer?.person.name ?? "Player"} | ${leagueName(r.league)}`,
  };
}

type Req = NonNullable<Awaited<ReturnType<typeof request>>>;

function Client({ r, data }: { r: Req; data: PlayerPageAnswer | null }) {
  return (
    <Suspense fallback={null}>
      <PlayerPageClient
        key={`${r.league}/${r.person}`}
        league={r.league}
        slug={r.person}
        initial={{ url: r.path, data }}
      />
    </Suspense>
  );
}

/** Waits for the read inside the skeleton's Suspense boundary; an unknown
 * person still reaches notFound() from read(). */
async function Deferred({ r }: { r: Req }) {
  return <Client r={r} data={await read(r.league, r.person, r.path)} />;
}

export default async function PlayerPage(props: Props) {
  const r = await request(props);
  if (!r) notFound();
  if (await clientData()) return <Client r={r} data={null} />;
  // A client navigation (Next's `rsc` header) gets the skeleton at once and
  // the page when the read finishes, as the table tabs do (streamedTab).
  // A full page load waits, so an unknown player answers a real 404.
  if ((await headers()).get("rsc") === "1")
    return (
      <Suspense fallback={<TabSkeleton message="Loading player…" shape="player" />}>
        <Deferred r={r} />
      </Suspense>
    );
  return <Client r={r} data={await read(r.league, r.person, r.path)} />;
}
