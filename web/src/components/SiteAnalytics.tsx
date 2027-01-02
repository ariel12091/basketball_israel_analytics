"use client";
import { Analytics } from "@vercel/analytics/next";
import { countView } from "@/lib/ownVisits";

/** Vercel Web Analytics (cookieless page views), without the views of a
 *  browser switched off on /notrack. */
export default function SiteAnalytics() {
  return <Analytics beforeSend={countView} />;
}
