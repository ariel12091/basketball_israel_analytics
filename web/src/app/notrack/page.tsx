import type { Metadata } from "next";
import Link from "next/link";
import OwnVisitsSwitch from "@/components/OwnVisitsSwitch";

// For the site's owner: not linked from anywhere, not indexed.
export const metadata: Metadata = {
  title: "Visit counting",
  robots: { index: false, follow: false },
};
export default function NoTrackPage() {
  return (
    <main style={{ maxWidth: "36rem", margin: "0 auto", padding: "2rem 1rem" }}>
      <h1>Visit counting</h1>
      <OwnVisitsSwitch />
      <p style={{ marginTop: "1.5rem" }}>
        Set this once in every browser you use, on each device.
      </p>
      <Link href="/">Back to the site</Link>
    </main>
  );
}
