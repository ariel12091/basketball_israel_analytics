/** 1 -> "1st", 12 -> "12th", 101 -> "101st". */
export function ordinal(n: number): string {
  const t = n % 100,
    o = n % 10;
  const suffix =
    t >= 11 && t <= 13
      ? "th"
      : o === 1
        ? "st"
        : o === 2
          ? "nd"
          : o === 3
            ? "rd"
            : "th";
  return `${n}${suffix}`;
}

/** A player page is keyed by a person across seasons, or (no person key)
 * by one season's identity. */
export type PersonRef =
  | { kind: "person"; id: number }
  | { kind: "season"; season: number; identity: string };

export function personSlug(ref: PersonRef): string {
  return ref.kind === "person"
    ? String(ref.id)
    : `s${ref.season}-${ref.identity}`;
}

/** Ids are int4 in the database: at most nine digits, so a longer number
 * is unknown rather than a query error. */
export function parsePersonSlug(s: string): PersonRef | null {
  if (/^\d{1,9}$/.test(s)) return { kind: "person", id: Number(s) };
  const m = /^s(\d{4})-(\d{1,9})$/.exec(s);
  return m ? { kind: "season", season: Number(m[1]), identity: m[2] } : null;
}

/** One person-team in a season, as the search lists them. */
export type SearchEntry = {
  slug: string;
  name: string;
  nameHe: string | null;
  team: string;
  logo: string | null;
};

const fold = (s: string) =>
  s.normalize("NFD").replace(/\p{M}/gu, "").toLowerCase().trim();

/** Players whose English or Hebrew name contains `text` (case and accents
 * ignored): a word that starts with it first, then any other substring,
 * each group alphabetical. */
export function matchPlayers(
  list: SearchEntry[],
  text: string,
  limit = 8,
): SearchEntry[] {
  const t = fold(text);
  if (!t) return [];
  const hits: { e: SearchEntry; rank: number }[] = [];
  for (const e of list) {
    let rank = 2;
    for (const name of [e.name, e.nameHe]) {
      if (!name) continue;
      const f = fold(name);
      if (!f.includes(t)) continue;
      rank = Math.min(
        rank,
        f.split(/[^\p{L}\p{N}]+/u).some((w) => w.startsWith(t)) ? 0 : 1,
      );
    }
    if (rank < 2) hits.push({ e, rank });
  }
  return hits
    .sort((a, b) => a.rank - b.rank || a.e.name.localeCompare(b.e.name))
    .slice(0, limit)
    .map((h) => h.e);
}
