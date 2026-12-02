import { currentTeamStats } from "@/lib/reports";
// Public: aggregate 30-day timing only (see teamStats in lib/pipeline.ts), read from a small Cron snapshot.
export const maxDuration = 300;
export async function GET() {
  try {
    return Response.json(await currentTeamStats(), {
      headers: { "Cache-Control": "public, s-maxage=60, stale-while-revalidate=300" },
    });
  } catch (error) {
    console.warn("Team stats unavailable:", error instanceof Error ? error.message : "Unknown integration error");
    return Response.json(
      { error: "stats_unavailable", detail: "Integration data is unavailable or refreshing." },
      { status: 503, headers: { "Cache-Control": "no-store" } },
    );
  }
}
