import { config } from "@/lib/config";
import { apiKeyError } from "@/lib/auth";
import { issuePayload } from "@/lib/reports";
export const maxDuration = 300;
export async function GET(
  request: Request,
  { params }: { params: Promise<{ identifier: string }> },
) {
  const headers = { "Cache-Control": "private, no-store" };
  const auth = apiKeyError(request);
  if (auth) {
    auth.headers.set("Cache-Control", "no-store");
    return auth;
  }
  const identifier = (await params).identifier.toUpperCase();
  if (!new RegExp(`^${config.linear_team_key}-\\d+$`).test(identifier))
    return Response.json({ error: "unknown_issue", identifier }, { status: 404, headers });
  try {
    const payload = await issuePayload(identifier);
    return payload
      ? Response.json(payload, { headers })
      : Response.json(
          { error: "unknown_issue", identifier, detail: "Not open, and not completed in the last 30 days." },
          { status: 404, headers },
        );
  } catch (error) {
    console.warn(
      "Issue forecast unavailable:",
      error instanceof Error ? error.message : "Unknown integration error",
    );
    return Response.json(
      { error: "metrics_unavailable", detail: "Integration data is unavailable or refreshing." },
      { status: 503, headers },
    );
  }
}
