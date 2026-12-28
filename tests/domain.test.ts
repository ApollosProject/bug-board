import { test } from "node:test";
import assert from "node:assert/strict";
import {
  emptyReviewsFilterQuery,
  reversedWindowQuery,
  timeWindow,
} from "../lib/window";
import {
  assignmentDays,
  blocked,
  comparison,
  csv,
  done,
  inactive,
  isCardBug,
  isPriorityBug,
  personMetrics,
  plannedWeeks,
  platformFor,
  projectScoringWeeks,
  slaText,
  supportSlugs,
  teamRows,
} from "../lib/metrics";
import { classify, linkIssues, reviewRows, ticketNumber } from "../lib/reviews";
import { creditedAuthors, reviewDecisionSeconds } from "../lib/github";
import { metricDisplay } from "../lib/metrics";
import { fleetStats, fleetSummary } from "../lib/fleet";
import { churchActivity, matchChurches, type Church } from "../lib/churches";
import {
  annotateApps,
  appIdentity,
  buildApps,
  deployTarget,
  revisionsMatch,
  selectMobile,
  selectObserved,
  latestRelease,
} from "../lib/apps";
import { publishedAndroid, publishedApple } from "../lib/stores";
import {
  deletedLines,
  mergeAttribution,
  regressionMetrics,
} from "../lib/regressions";
import { calendarURL, parseCalendar } from "../lib/pto";
import { projectMessage, scheduledNotifications } from "../lib/notifications";
import type { AppRow, Issue, Project, PullRequest } from "../lib/types";
const now = Date.parse("2026-09-07T12:00:00Z"),
  window = timeWindow({ days: "7" }, now);
const pageInfo = { hasNextPage: false, endCursor: null };
function issue(overrides: Partial<Issue> = {}): Issue {
  return {
    id: "i1",
    identifier: "APO-1",
    number: 1,
    title: "Fix bug",
    url: "https://linear.app/differential/issue/APO-1",
    priority: 2,
    createdAt: "2026-09-01T00:00:00Z",
    updatedAt: "2026-09-06T00:00:00Z",
    completedAt: "2026-09-06T00:00:00Z",
    assignee: { displayName: "brandon", name: "brandon" },
    project: null,
    state: { name: "Done", type: "completed" },
    labels: { nodes: [{ name: "Bug" }] },
    ...overrides,
  };
}
function project(overrides: Partial<Project> = {}): Project {
  return {
    id: "p1",
    name: "Project",
    url: "https://linear.app/p1",
    status: { name: "Completed", type: "completed" },
    lead: { displayName: "Brandon" },
    startDate: "2026-09-01",
    targetDate: "2026-09-07",
    completedAt: "2026-09-06T00:00:00Z",
    members: { nodes: [] },
    initiatives: { nodes: [] },
    ...overrides,
  };
}
function pr(overrides: Partial<PullRequest> = {}): PullRequest {
  return {
    id: "pr1",
    number: 1,
    title: "APO-1",
    url: "https://github.com/apollosproject/repo/pull/1",
    createdAt: "2026-09-01T00:00:00Z",
    author: { login: "bkraeling" },
    reviews: { nodes: [], pageInfo },
    baseRefName: "main",
    headRefName: "fix/APO-1",
    additions: 10,
    deletions: 5,
    mergeable: "MERGEABLE",
    reviewDecision: null,
    statusCheckRollup: { state: "SUCCESS" },
    repository: {
      nameWithOwner: "apollosproject/repo",
      defaultBranchRef: { name: "main" },
    },
    reviewRequests: { nodes: [] },
    ...overrides,
  };
}
const app: AppRow = {
  church: "demo",
  build_church: "preview",
  deploy_target_count: 1,
  apollos_platform: "ios",
  application_name: "Demo",
  bundle_id: "com.demo.app",
  apollos_version: "101",
  native_build: "20",
  native_version: "1.0",
  app_version: "1.0",
};
test("Slack project dates use UTC short weekdays nearby and retain older dates", async (t) => {
  const env = {
    UPSTASH_REDIS_REST_URL: "https://redis.example.test",
    UPSTASH_REDIS_REST_TOKEN: "fixture-redis",
    TZ: "America/Los_Angeles",
  };
  const previous = Object.fromEntries(Object.keys(env).map((key) => [key, process.env[key]]));
  Object.assign(process.env, env);
  t.mock.timers.enable({ apis: ["Date"], now: Date.parse("2026-10-11T18:00:00Z") });
  let projects: Project[] = [
    project({ name: "Ending", status: { name: "Started", type: "started" }, targetDate: "2026-10-14", lastUpdate: { createdAt: "2026-10-05T23:00:00Z" } }),
    project({ name: "Starting", status: { name: "Planned", type: "planned" }, startDate: "2026-10-12", targetDate: "2026-11-01" }),
    project({ name: "Today", status: { name: "Planned", type: "planned" }, targetDate: "2026-10-11" }),
    project({ name: "Older update", status: { name: "Started", type: "started" }, targetDate: "2026-11-01", lastUpdate: { createdAt: "2026-09-30T23:00:00Z" } }),
    project({ name: "Week-old update", status: { name: "Started", type: "started" }, targetDate: "2026-11-01", lastUpdate: { createdAt: "2026-10-04T23:00:00Z" } }),
    project({ name: "No updates", status: { name: "Started", type: "started" }, targetDate: "2026-11-01" }),
  ].map((p) => ({ ...p, completedAt: undefined }));
  t.mock.method(globalThis, "fetch", async (_url: unknown, init?: RequestInit) => {
    const body = JSON.parse(String(init?.body));
    const result = JSON.stringify({ at: Date.now(), data: projects });
    return Response.json(Array.isArray(body[0]) ? body.map(() => ({ result })) : { result });
  });
  try {
    const message = (await projectMessage())!;
    assert.match(message, /Ending[^\n]*\(Wed\)/);
    assert.match(message, /Starting[^\n]*\(Mon\)/);
    assert.match(message, /Today[^\n]*\(Today\)/);
    assert.match(message, /Ending[^\n]*\(Due Fri; last update Mon\)/);
    assert.match(message, /Older update[^\n]*\(Due Fri; last update 2026-09-30\)/);
    assert.match(message, /Week-old update[^\n]*\(Due Fri; last update 2026-10-04\)/);
    assert.match(message, /No updates[^\n]*\(Due Fri; no updates yet\)/);
    t.mock.timers.setTime(Date.parse("2026-10-16T18:00:00Z"));
    assert.match((await projectMessage())!, /Due 2026-10-09;/);
    t.mock.timers.setTime(Date.parse("2026-12-30T18:00:00Z"));
    projects = [project({ completedAt: undefined, status: { name: "Planned", type: "planned" }, startDate: "2026-12-31", targetDate: "2027-01-01" })];
    const yearBoundary = (await projectMessage())!;
    assert.match(yearBoundary, /Projects Ending Soon[^]*\(Fri\)/);
    assert.match(yearBoundary, /Projects Starting Soon[^]*\(Thu\)/);
  } finally {
    for (const [key, value] of Object.entries(previous))
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
  }
});
test("platformFor recognizes configured platform labels and ignores Bug", () => {
  for (const name of ["Admin", "Rock Plugin", "mobile"]) {
    assert.equal(platformFor(issue({ labels: { nodes: [{ name }] } })), name);
  }
  assert.equal(platformFor(issue()), undefined);
});
test("SLA countdowns retain hours below one day, including overdue and boundary cases", () => {
  for (const [hours, expected] of [
    [0, "0h"],
    [0.01, "1h"],
    [7.5, "8h"],
    [23.99, "24h"],
    [24, "1d"],
    [49, "2d"],
    [-0.01, "1h overdue"],
    [-7.5, "8h overdue"],
    [-23.99, "24h overdue"],
    [-24, "1d overdue"],
  ] as const)
    assert.equal(
      slaText(issue({ slaBreachesAt: new Date(now + hours * 3_600_000).toISOString() }), now),
      expected,
    );
  assert.equal(slaText(issue(), now), null);
  assert.equal(slaText(issue({ slaBreachesAt: "invalid" }), now), null);
});
test("app evidence sorts behind, unknown, then current before platform and church", async () => {
  const rows = ["ios", "android"].flatMap((platform) =>
    ["current", "gap", "behind"].map((status) => ({
      ...app,
      apollos_platform: platform,
      church: status === "current" ? "A current" : `Z ${status}`,
      bundle_id: `com.demo.${platform}.${status}`,
      apollos_version: status === "behind" ? "101" : "102",
    })),
  );
  const releases = new Map(
    rows.filter((r) => !r.bundle_id.endsWith("gap")).map((r) => [
      `${r.apollos_platform}:${r.bundle_id}`,
      { builds: [{ native_build: "20", native_version: "1.0" }] },
    ]),
  );
  const result = await buildApps(rows, { stable: "v2026.11.09.00", mobile: "102", tv_tag: null, tv: {}, roku: null, roku_tag: null, revisions: {} }, releases);
  assert.deepEqual(result.rows.map((r) => [r.version_status_label, r.apollos_platform, r.live_status_detail]), [
    ["Behind", "android", undefined],
    ["Behind", "ios", undefined],
    ["Unknown", "android", "Store release could not be verified"],
    ["Unknown", "ios", "Store release could not be verified"],
    ["Up to date", "android", undefined],
    ["Up to date", "ios", undefined],
  ]);
  assert.deepEqual([result.rows[0].comparison_display, result.rows[0].comparison_detail], ["v2026.11.09.00", "Runtime 102"]);
});
test("TV and Roku ship from their own release tags; TV used the weekly tag before its first", () => {
  const tags = ["v2026.11.09.00", "tv-v2026.11.13.00", "tv-v2026.11.12.00", "roku-v2026.11.10.00"];
  assert.equal(latestRelease(tags, "tvos"), "tv-v2026.11.13.00");
  assert.equal(latestRelease(tags, "amazon"), "tv-v2026.11.13.00");
  assert.equal(latestRelease(tags, "roku"), "roku-v2026.11.10.00");
  assert.equal(latestRelease(tags, "ios"), "v2026.11.09.00");
  assert.equal(latestRelease(["v2026.11.09.00", "roku-v2026.11.10.00"], "androidtv"), "v2026.11.09.00");
  assert.equal(latestRelease(["v2026.11.09.00"], "roku"), null);
});
test("TV and Roku apps match their release's last code change, named by tag", async (t) => {
  // base...head → GitHub's compare status of the build (head) against the release's last change (base).
  const statuses: Record<string, string> = {
    "eeeeeee5ffff...bbbbbbb2ffff": "behind",
    "fffffff6ffff...bbbbbbb2ffff": "ahead",
    "fffffff6ffff...ccccccc3": "diverged",
    "release1...aaaaaaa1": "behind",
    "release1...bbbbbbb2": "ahead",
    "release1...ccccccc3": "diverged",
  };
  t.mock.method(globalThis, "fetch", async (input: string) => {
    const compare = /\/compare\/(\w+\.\.\.\w+)$/.exec(new URL(input).pathname);
    if (compare && statuses[compare[1]]) return Response.json({ status: statuses[compare[1]] });
    throw new Error(`unexpected ${input}`);
  });
  const observed = (apollos_platform: string, church: string, extra: Partial<AppRow>) =>
    ({ ...app, apollos_platform, church, bundle_id: apollos_platform === "roku" ? "roku" : `com.${church}`, ...extra });
  const result = await buildApps(
    [
      observed("tvos", "daily", { source_version: "tv-v2026.11.13.00", source_revision: "eeeeeee5" }),
      observed("tvos", "weekly", { source_version: "v2026.11.09.00" }),
      observed("androidtv", "weekly", { source_version: "v2026.11.09.00" }),
      observed("amazon", "branch", { source_version: "deploy/v2026.08.31.00-rejected", source_revision: "ccccccc3" }),
      observed("tvos", "unbuilt", { source_version: "deploy/v2026.08.31.00-rejected" }),
      observed("roku", "old", { source_revision: "aaaaaaa1", source_version: "2.4.1" }),
      observed("roku", "master", { source_revision: "bbbbbbb2", source_version: "2.4.1" }),
      observed("roku", "hotfix", { source_revision: "ccccccc3", source_version: "2.4.1" }),
      observed("unknown", "legacy", { source_version: "v2026.11.09.00" }),
    ],
    {
      stable: "v2026.11.09.00", mobile: "102",
      tv_tag: "tv-v2026.11.13.00", tv: { tvos: "eeeeeee5ffff", androidtv: "fffffff6ffff" },
      roku: "release1", roku_tag: "roku-v2026.11.10.00",
      revisions: { "tv-v2026.11.13.00": "eeeeeee5ffff", "roku-v2026.11.10.00": "bbbbbbb2ffff", "v2026.11.09.00": "bbbbbbb2ffff", "v2026.11.02.00": "aaaaaaa1ffff" },
    },
    new Map(),
  );
  assert.deepEqual(
    result.rows.map((r) => [r.apollos_platform, r.church, r.version_status_label, r.freshness_display, r.comparison_display, r.live_status_detail]),
    [
      ["amazon", "branch", "Behind", "ccccccc", "tv-v2026.11.13.00", undefined],
      ["roku", "hotfix", "Behind", "ccccccc", "roku-v2026.11.10.00", undefined],
      ["roku", "old", "Behind", "v2026.11.02.00", "roku-v2026.11.10.00", undefined],
      ["tvos", "weekly", "Behind", "v2026.11.09.00", "tv-v2026.11.13.00", undefined],
      ["tvos", "unbuilt", "Unknown", "Unknown", "tv-v2026.11.13.00", "Not a release build"],
      // Android TV code is unchanged since the weekly tag, so those builds are current.
      ["androidtv", "weekly", "Up to date", "v2026.11.09.00", "tv-v2026.11.13.00", undefined],
      ["roku", "master", "Up to date", "roku-v2026.11.10.00", "roku-v2026.11.10.00", undefined],
      ["tvos", "daily", "Up to date", "tv-v2026.11.13.00", "tv-v2026.11.13.00", undefined],
    ],
  );
});
test("churches on the same TV or Roku revision share one GitHub compare", async (t) => {
  let compares = 0;
  t.mock.method(globalThis, "fetch", async (input: string) => {
    if (!/\/compare\/bbbbbbb2\.\.\.aaaaaaa1$/.test(new URL(input).pathname))
      throw new Error(`unexpected ${input}`);
    compares++;
    return Response.json({ status: "behind" });
  });
  const row = (church: string): AppRow => ({
    ...app,
    apollos_platform: "roku",
    church,
    bundle_id: "roku",
    source_revision: "aaaaaaa1",
    source_version: "2.4.1",
  });
  const result = await annotateApps(
    [row("alpha"), row("beta"), row("gamma")],
    {
      stable: null,
      mobile: null,
      tv_tag: null,
      tv: {},
      roku: "bbbbbbb2",
      roku_tag: "roku-v2026.11.10.00",
      revisions: { "roku-v2026.11.10.00": "bbbbbbb2ffff" },
    },
  );
  assert.equal(compares, 1);
  assert.deepEqual(
    result.map((item) => item.version_status_label),
    ["Behind", "Behind", "Behind"],
  );
});
test("Ready projects honor prerequisite projects and milestone dependencies", () => {
  const dependency = (prerequisite: NonNullable<Project["inverseRelations"]>["nodes"][number]["project"], milestone: string | null = null, type = "dependency") =>
    project({ inverseRelations: { nodes: [{ type, project: prerequisite, projectMilestone: milestone === null ? null : { status: milestone } }] } });
  const active = { status: { name: "In Progress", type: "started" } },
    completed = { status: { name: "Completed", type: "completed" } };
  assert.equal(blocked(project()), false);
  assert.equal(blocked(dependency(active)), true);
  assert.equal(blocked(dependency(null)), true);
  assert.equal(blocked(dependency(active, null, "related")), false);
  assert.equal(blocked(dependency(completed)), false);
  assert.equal(blocked(dependency({ status: { name: "Released", type: "started" } })), false);
  assert.equal(blocked(dependency({ status: { name: "Custom", type: "completed" } })), false);
  assert.equal(blocked(dependency({ status: { name: "Canceled", type: "canceled" }, completedAt: "2026-09-01" })), false);
  assert.equal(blocked(dependency({ status: { name: "Canceled", type: "canceled" } })), true);
  assert.equal(blocked(dependency(active, "done")), false);
  assert.equal(blocked(dependency(completed, "next")), true);
  const mixed = dependency(completed);
  mixed.inverseRelations!.nodes.push(...dependency(active).inverseRelations!.nodes);
  assert.equal(blocked(mixed), true);
});
test("windows use inclusive calendar days and UTC exclusive upper bounds", () => {
  const w = timeWindow({ start: "2026-09-07", end: "2026-09-01" }, now);
  assert.equal(w.days, 7);
  assert.equal(w.after, "2026-09-01T00:00:00.000Z");
  assert.equal(w.before, "2026-09-08T00:00:00.000Z");
  assert.equal(
    reversedWindowQuery(
      { start: "2026-09-07", end: "2026-09-01", sort: "-prs_reviewed" },
      w,
    ),
    "sort=-prs_reviewed&start=2026-09-01&end=2026-09-07",
  );
  assert.equal(
    reversedWindowQuery({ start: "2026-09-01", end: "2026-09-07" }, w),
    null,
  );
  assert.equal(
    reversedWindowQuery({ days: "30" }, timeWindow({ days: "30" }, now)),
    null,
  );
  assert.equal(
    timeWindow({ start: "2026-02-30", end: "2026-03-01" }, now).preset_days,
    30,
  );
  assert.equal(timeWindow({ days: "-1" }, now).days, 30);
  assert.throws(() =>
    timeWindow({ start: "2020-01-01", end: "2026-01-01" }, now),
  );
});
test("assignment time uses the latest matching assignment before completion", () => {
  const i = issue({
    history: {
      edges: [
        {
          node: {
            toAssignee: { displayName: "brandon" },
            updatedAt: "2026-09-01T00:00:00Z",
          },
        },
        {
          node: {
            toAssignee: { displayName: "brandon" },
            updatedAt: "2026-09-04T00:00:00Z",
          },
        },
        {
          node: {
            toAssignee: { displayName: "brandon" },
            updatedAt: "2026-09-08T00:00:00Z",
          },
        },
      ],
    },
  });
  assert.equal(assignmentDays(i), 2);
  assert.equal(assignmentDays(issue()), null);
  assert.equal(isPriorityBug(issue({ priority: 0 })), false);
});
test("assignment time starts at creation when the ticket was made with its assignee, and keeps the hours", () => {
  assert.equal(assignmentDays(issue({ history: { edges: [] } })), 5, "no assign step: the assignee had it from creation");
  assert.equal(assignmentDays(issue()), null, "no history fetched: unknown, not creation");
  assert.equal(assignmentDays(issue({ assignee: null, history: { edges: [] } })), null);
  assert.equal(assignmentDays(issue({ completedAt: undefined, history: { edges: [] } })), null);
  assert.equal(assignmentDays(issue({ createdAt: "2026-09-05T18:00:00Z", history: { edges: [] } })), 0.25);
  const handedOver = issue({ history: { edges: [{ node: { toAssignee: { displayName: "brandon" }, updatedAt: "2026-09-05T06:00:00Z" } }] } });
  assert.equal(assignmentDays(handedOver), 0.75, "a later hand-over still starts the clock");
  const handedOverAfterDone = issue({ history: { edges: [{ node: { toAssignee: { displayName: "brandon" }, updatedAt: "2026-09-20T00:00:00Z" } }] } });
  assert.equal(assignmentDays(handedOverAfterDone), null, "handed over after it was done: unknown, not creation");
  const fromSomeoneElse = issue({ history: { edges: [{ node: { toAssignee: { displayName: "casey" }, updatedAt: "2026-09-03T00:00:00Z" } }] } });
  assert.equal(assignmentDays(fromSomeoneElse), null, "it changed hands but never to the finisher before done: unknown");
  const metrics = personMetrics("brandon", [
    issue({ createdAt: "2026-09-05T18:00:00Z", history: { edges: [] } }),
    issue({ id: "i2", createdAt: "2026-09-04T22:48:00Z", history: { edges: [] } }),
  ], [], [], window);
  assert.equal(metrics.priority_bug_avg_time_to_fix, 0.65);
  assert.equal(metricDisplay("priority_bug_avg_time_to_fix", metrics.priority_bug_avg_time_to_fix), "0.7d");
  assert.equal(metricDisplay("avg_all_time_to_fix", metrics.avg_all_time_to_fix), "0.7d");
  assert.equal(metricDisplay("avg_all_time_to_fix", 0), "0.0d");
  assert.equal(metricDisplay("avg_all_time_to_fix", 12), "12.0d");
  assert.equal(metricDisplay("avg_all_time_to_fix", null), "n/a");
});
test("person bug cards leave out bugs that belong to a project", () => {
  const inProject = issue({ project: { id: "p1", name: "Big work" } });
  assert.equal(isCardBug(inProject), false);
  assert.equal(isCardBug(issue()), true);
  const metrics = personMetrics("brandon", [inProject, issue()], [], [], window);
  assert.equal(metrics.priority_bugs_fixed, 1);
});
test("person bug cards preserve unprioritized counts without widening alerts or regression candidates", () => {
  const unprioritized = issue({ priority: 0 });
  assert.equal(isCardBug(unprioritized), true);
  assert.equal(isPriorityBug(unprioritized), false);
  assert.equal(isCardBug(issue({ priority: 3 })), false);
  assert.equal(isCardBug(issue({ labels: { nodes: [] } })), false);
  assert.equal(
    personMetrics("brandon", [unprioritized, issue()], [], [], window)
      .priority_bugs_fixed,
    2,
  );
});
test("days early or late use the Eastern finish day", () => {
  const days = (completedAt: string, targetDate?: string) =>
    personMetrics("brandon", [], [], [project({ completedAt, targetDate })], timeWindow({ start: "2026-07-01", end: "2026-12-31" }))
      .lead_completed_projects_avg_early_late;
  assert.equal(days("2026-12-22T04:59:59Z", "2026-12-21"), 0);
  assert.equal(days("2026-07-22T04:00:00Z", "2026-07-21"), 1);
  assert.equal(days("2026-11-06T17:42:18Z", "2026-11-20"), -14);
  assert.equal(days("2026-11-06T17:42:18Z"), null);
});
test("completed projects, incomplete projects, and scheduled weeks remain distinct", () => {
  assert.equal(plannedWeeks(project()), 1);
  assert.equal(
    plannedWeeks(
      project({ startDate: "2026-09-15", targetDate: "2026-09-01" }),
    ),
    2,
  );
  assert.equal(
    done(project({ status: { name: "Incomplete", type: "canceled" } })),
    false,
  );
  assert.equal(
    inactive(project({ status: { name: "Incomplete", type: "canceled" } })),
    true,
  );
  assert.equal(projectScoringWeeks(project(), window), 1);
  assert.equal(
    projectScoringWeeks(project({ targetDate: "2026-08-01" }), window),
    0,
  );
});
test("support includes only engineers without started lead or member assignments, even overdue", () => {
  const active = project({
    completedAt: undefined,
    status: { name: "In Progress", type: "started" },
    startDate: "2026-08-01",
    targetDate: "2026-08-02",
    members: { nodes: [{ displayName: "michael.neeley" }] },
  });
  assert.equal(supportSlugs([active], now).includes("brandon"), false);
  assert.equal(supportSlugs([active], now).includes("michael"), false);
  assert.equal(supportSlugs([active], now).includes("andy"), false);
  assert.equal(
    supportSlugs(
      [
        project({
          completedAt: undefined,
          startDate: undefined,
          status: { name: "Ready", type: "planned" },
        }),
      ],
      now,
    ).includes("brandon"),
    true,
  );
});
test("z scores trim tails, reverse lower-is-better metrics, and reject zero spread", () => {
  const values = [1, 2, 3, 4, 1000];
  assert.equal(comparison(4, values)?.eng_avg, 3);
  assert.equal(comparison(4, values, true)?.tone, "low");
  assert.equal(comparison(1, [1, 1, 1]), null);
  assert.equal(comparison(null, [1, 2]), null);
});
test("CSV formats raw z scores once, without rounding through the API's two decimals", () => {
  const rows = teamRows([], [], [], new Map(), window).slice(0, 6);
  [0, 3, 0, 0, 0, 1].forEach((value, i) => { rows[i].urgent_issues = value; });
  assert.equal(comparison(3, [0, 3, 0, 0, 0, 1])?.z, 6.35);
  assert.ok(csv(rows).split("\n")[2].includes('"3","6.4"'));
});
test("person metrics count approval once per PR and never invent missing assignment time", () => {
  const metrics = personMetrics(
    "brandon",
    [issue()],
    [
      pr({
        reviews: {
          nodes: [
            { author: { login: "bkraeling" }, state: "APPROVED" },
            { author: { login: "bkraeling" }, state: "APPROVED" },
          ],
          pageInfo,
        },
      }),
    ],
    [project()],
    window,
  );
  assert.equal(metrics.prs_merged, 1);
  assert.equal(metrics.prs_reviewed, 1);
  assert.equal(metrics.priority_bug_avg_time_to_fix, null);
  assert.equal(metrics.lead_completed_projects, 1);
});
test("review decision averages use each reviewer's first decision per merged PR, not approval alone", () => {
  const review = (login: string, state: string, submittedAt: string, __typename = "User") =>
    ({ author: { login, __typename }, state, submittedAt });
  const work = pr({
    author: { login: "other-author" }, readiness: { nodes: [
      { __typename: "ReadyForReviewEvent", createdAt: "2026-09-02T00:00:00Z" },
    ] }, mergedAt: "2026-09-05T00:00:00Z", decisionReviewsComplete: true,
    reviews: { pageInfo, nodes: [
      review("BKRAELING", "APPROVED", "2026-09-04T00:00:00Z"),
      review("bkraeling", "CHANGES_REQUESTED", "2026-09-02T12:00:00Z"),
      review("bkraeling", "COMMENTED", "2026-09-02T01:00:00Z"),
      review("bkraeling", "DISMISSED", "2026-09-02T02:00:00Z"),
      review("bkraeling", "PENDING", "2026-09-02T03:00:00Z"),
      review("bkraeling", "APPROVED", "2026-09-01T01:00:00Z"),
      review("bkraeling", "APPROVED", "2026-09-06T00:00:00Z"),
      review("bkraeling", "APPROVED", "invalid"),
      review("bot", "APPROVED", "2026-09-02T00:30:00Z", "Bot"),
      review("mary-pr-poppins", "APPROVED", "2026-09-02T00:30:00Z"),
      review("other-author", "APPROVED", "2026-09-02T00:30:00Z"),
    ] },
  });
  const times = reviewDecisionSeconds([work], "Bkraeling");
  assert.deepEqual(times, [12 * 3600]);
  for (const login of ["bot", "mary-pr-poppins", "other-author", "absent"])
    assert.deepEqual(reviewDecisionSeconds([work], login), []);
  for (const overrides of [
    { decisionReviewsComplete: undefined }, { readiness: undefined }, { createdAt: "invalid" },
    { createdAt: "2026-09-03T00:00:00Z" }, { mergedAt: "invalid" },
    { mergedAt: "2026-09-01T00:00:00Z" },
  ]) assert.deepEqual(reviewDecisionSeconds([{ ...work, ...overrides }], "bkraeling"), []);
  const second = { ...work, readiness: { nodes: [] }, reviews: { pageInfo, nodes: work.reviews.nodes.slice(0, 2) } };
  const metrics = personMetrics("brandon", [], [work, second], [], window);
  assert.equal(metrics.avg_review_decision_time, 1);
  assert.equal(metricDisplay("avg_review_decision_time", metrics.avg_review_decision_time), "1.0d");
  assert.equal(metricDisplay("avg_review_decision_time", 0.5), "12.0h");
  assert.equal(metricDisplay("avg_review_decision_time", 0), "0.0h");
  assert.equal(metricDisplay("avg_review_decision_time", null), "n/a");
  assert.equal(personMetrics("brandon", [], [], [], window).avg_review_decision_time, null);
  assert.deepEqual(reviewDecisionSeconds([{ ...work, reviews: { pageInfo, nodes: [
    review("bkraeling", "CHANGES_REQUESTED", "2026-09-02T00:00:00Z"),
  ] } }], "bkraeling"), [0]);
});
test("project contributors come from completed issues and exclude leads", () => {
  const rows = teamRows(
    [issue()],
    [],
    [project()],
    new Map([["p1", new Set(["brandon", "michael.neeley"])]]),
    window,
  );
  assert.equal(rows.find((r) => r.slug === "brandon")?.project_lead_weeks, 1);
  assert.equal(
    rows.find((r) => r.slug === "brandon")?.project_contributor_weeks,
    0,
  );
  assert.equal(
    rows.find((r) => r.slug === "michael")?.project_contributor_weeks,
    1,
  );
  assert.ok(csv(rows).includes("prs_merged_z"));
  assert.ok(csv(rows).endsWith("\n"));
});
test("Cursor coauthor credit requires both the app and cursoragent primary commit author", () => {
  const cursor = pr({
    author: { login: "cursor" },
    commits: {
      nodes: [
        {
          commit: {
            author: { user: { login: "cursoragent" } },
            authors: {
              nodes: ["cursoragent", "RedReceipt", "redreceipt"].map(
                (login) => ({ user: { login } }),
              ),
            },
          },
        },
      ],
    },
  });
  assert.deepEqual(creditedAuthors(cursor), ["redreceipt"]);
  assert.deepEqual(creditedAuthors({ ...cursor, author: { login: "other" } }), [
    "other",
  ]);
});
for (const [name, input, expected] of [
  ["stack", { baseRefName: "parent" }, "Stacked"],
  ["conflicts", { mergeable: "CONFLICTING" }, "Conflicts"],
  ["failed checks", { statusCheckRollup: { state: "FAILURE" } }, "CI failing"],
] as const)
  test(`review queue blocks ${name}`, () =>
    assert.equal(classify(pr(input)).reason, expected));
test("review queue separates running and approved, with an approval fallback for unprotected repos", () => {
  assert.equal(
    classify(pr({ statusCheckRollup: { state: "PENDING" } })).section,
    "running",
  );
  assert.equal(
    classify(pr({ reviewDecision: "APPROVED", baseRefName: "parent" })).section,
    "approved",
  );
  assert.equal(
    classify(
      pr({
        reviews: {
          nodes: [{ author: { login: "redreceipt" }, state: "APPROVED" }],
          pageInfo,
        },
      }),
    ).section,
    "approved",
  );
  assert.equal(
    classify(
      pr({
        reviews: {
          nodes: [
            { author: { login: "redreceipt" }, state: "CHANGES_REQUESTED" },
          ],
          pageInfo,
        },
      }),
    ).reason,
    "Changes requested",
  );
});
test("review ticket parsing prefers branches and handles underscores without accepting embedded identifiers", () => {
  assert.equal(
    ticketNumber(pr({ headRefName: "feature/APO-123_fix", title: "APO-456" })),
    123,
  );
  assert.equal(
    ticketNumber(pr({ headRefName: "XAPO-123X", title: "No issue" })),
    null,
  );
});
test("review rows use Linear-linked issues and the most urgent link", () => {
  const url = (n: number) => `https://github.com/apollosproject/repo/pull/${n}`;
  const attached = (number: number, priority: number, ...urls: string[]) =>
    issue({ number, identifier: `APO-${number}`, priority, attachments: { nodes: urls.map((u) => ({ metadata: { url: u } })) } });
  const prs = [
    pr({ number: 1, url: url(1), title: "Body says closes APO-10", headRefName: "fix" }),
    pr({ number: 2, url: url(2), title: "APO-20", headRefName: "fix" }),
    pr({ number: 3, url: url(3), title: "APO-30", headRefName: "fix" }),
    pr({ number: 4, url: url(4), title: "No link", headRefName: "fix" }),
  ];
  const rows = reviewRows(prs, linkIssues(
    prs,
    new Map([[20, attached(20, 3)], [30, attached(30, 0)]]),
    [attached(10, 2, url(1)), attached(21, 1, url(2)), attached(31, 4, url(3))],
  ), now);
  assert.deepEqual(
    Object.fromEntries(rows.map((r) => [r.pr.number, r.issue?.identifier])),
    { 1: "APO-10", 2: "APO-21", 3: "APO-31", 4: undefined },
  );
});
test("mixed review sections preserve priority order and longest approved wait", () => {
  const priorities = [4, 1, 2, 4, 1];
  const prs = priorities.map((_, index) => {
    const number = index + 1;
    return pr({
      id: `pr${number}`,
      number,
      headRefName: `fix/APO-${number}`,
      createdAt: `2026-09-0${number}T00:00:00Z`,
      reviewDecision: [2, 4].includes(number) ? "APPROVED" : null,
    });
  });
  const rows = reviewRows(
    prs,
    new Map(priorities.map((priority, index) => [index + 1, issue({ priority })])),
    now,
  );
  assert.deepEqual(rows.filter((r) => r.section === "ready").map((r) => r.pr.number), [5, 3, 1]);
  assert.deepEqual(rows.filter((r) => r.section === "approved").map((r) => r.pr.number), [2, 4]);
});
test("human review requests reset wait time; bot requests do not", () => {
  const rows = reviewRows(
    [
      pr({
        timelineItems: {
          nodes: [
            {
              __typename: "ReviewRequestedEvent",
              createdAt: "2026-09-07T10:00:00Z",
              requestedReviewer: { login: "redreceipt" },
            },
            {
              __typename: "ReviewRequestedEvent",
              createdAt: "2026-09-07T11:00:00Z",
              requestedReviewer: { login: "bot" },
            },
          ],
        },
      }),
    ],
    new Map([[1, issue()]]),
    now,
  );
  assert.equal(rows[0].waiting, "2h");
  assert.equal(rows[0].size, "XS");
  assert.equal(rows[0].priority, 2);
});
test("fleet failure thresholds use terminal runs while inventory shows latest state", () => {
  const ids = Array.from({ length: 20 }, (_, i) => `dag-${i}`);
  const runs = ids.map((_, i) => ({
    latest: i < 2 ? "running" : "success",
    latestId: i < 2 ? "active" : "run",
    terminal: i < 2 ? "failed" : "success",
    id: "run",
    hasRuns: true,
  }));
  const stats = fleetStats(ids, runs, now);
  assert.equal(stats.status, "degraded");
  assert.equal(stats.failure_ratio, 0.1);
  assert.equal(stats.dags[0].state, "running");
  // A running DAG lists its running run, not "No run" or the older terminal one.
  assert.equal(stats.dags[0].dag_run_id, "active");
  assert.equal(
    fleetStats(ids.slice(0, 19), runs.slice(0, 19)).status,
    "healthy",
  );
  assert.equal(fleetStats(["a"], [null]).status, "unknown");
  // More than 10% unchecked cannot be called healthy; a known outage still wins.
  const many = Array.from({ length: 100 }, (_, i) => `dag-${i}`);
  const ok = { latest: "success", terminal: "success", id: "r", hasRuns: true };
  const partial = (missing: number) =>
    many.map((_, i) => (i < missing ? null : ok));
  assert.equal(fleetStats(many, partial(10)).status, "healthy");
  assert.equal(fleetStats(many, partial(11)).status, "unknown");
  assert.equal(fleetStats(many, partial(11)).failed_fetches, 11);
  const outage = partial(30).map((run, i) =>
    run && i < 45 ? { ...run, terminal: "failed" } : run,
  );
  assert.equal(fleetStats(many, outage).status, "degraded");
  const summary = fleetSummary(fleetStats(many, outage)).split("\n");
  assert.equal(
    summary[0],
    "degraded: 15 of 70 evaluated DAGs failed (21.4%), 30 of 100 not checked.",
  );
  assert.deepEqual(summary.slice(1, 16), many.slice(30, 45));
  const failed = { ...ok, terminal: "failed" };
  assert.equal(
    fleetSummary(fleetStats(many, many.map(() => failed))).split("\n")[51],
    "...and 50 more",
  );
});
test("mobile runtime requires every published build to have one consistent native-ID match", () => {
  assert.equal(
    selectMobile([app], {
      builds: [{ native_build: "20", native_version: "1.0" }],
    }).apollos_version,
    "101",
  );
  assert.equal(
    selectMobile([app], {
      builds: [{ native_build: "21", native_version: "1.0" }],
    }).apollos_version,
    null,
  );
  assert.equal(
    selectMobile([app, { ...app, apollos_version: "102" }], {
      builds: [{ native_build: "20", native_version: "1.0" }],
    }).apollos_version,
    null,
  );
  assert.equal(
    selectMobile([{ ...app, app_version: "0.9" }], {
      builds: [{ native_build: "20", native_version: "1.0" }],
    }).apollos_version,
    null,
  );
  assert.equal(selectMobile([app]).apollos_version, null);
  assert.equal(
    appIdentity({ ...app, apollos_platform: "android" }) ===
      appIdentity({ ...app, apollos_platform: "androidtv" }),
    false,
  );
});
test("multiple published runtimes are explicit and never claimed current", () => {
  const selected = selectMobile(
    [
      { ...app, apollos_platform: "android" },
      {
        ...app,
        apollos_platform: "android",
        native_build: "21",
        apollos_version: "102",
      },
    ],
    { builds: [{ native_build: "20" }, { native_build: "21" }] },
  );
  assert.equal(selected.apollos_version, null);
  assert.equal(selected.live_runtime_display, "101, 102");
});
test("store parsers accept published releases only and refuse partial Apple inventories", () => {
  assert.deepEqual(
    publishedAndroid(
      {
        releases: [
          {
            track: "production",
            releaseLifecycleState: "RELEASE_LIFECYCLE_STATE_PUBLISHED",
            activeArtifacts: [{ versionCode: 20 }],
          },
          {
            track: "production",
            releaseLifecycleState: "IN_REVIEW",
            activeArtifacts: [{ versionCode: 21 }],
          },
        ],
      },
      "production",
    ),
    [{ native_build: "20" }],
  );
  assert.throws(() => publishedApple({ data: [], links: { next: "next" } }));
  assert.deepEqual(publishedApple({ data: [] }), []);
});
test("deployment targets require a unique verified identity, never generic TV or ambiguous rows", () => {
  assert.ok(deployTarget([app], "ios", app.bundle_id, "preview"));
  assert.equal(deployTarget([app, app], "ios", app.bundle_id, "preview"), null);
  assert.equal(
    deployTarget(
      [{ ...app, deploy_target_count: 2 }],
      "ios",
      app.bundle_id,
      "preview",
    ),
    null,
  );
  assert.equal(
    deployTarget(
      [{ ...app, apollos_platform: "tv" }],
      "tv",
      app.bundle_id,
      "preview",
    ),
    null,
  );
});
test("observed release selection excludes internal, master, and unmatched alpha revisions", () => {
  const source = {
    revisions: { "v2026.09.01.01": "abcdef123456" },
    stable: null,
    mobile: null,
    tv_tag: null,
    tv: {},
    roku: null,
    roku_tag: null,
  };
  const rows = selectObserved(
    [
      {
        ...app,
        apollos_platform: "tvos",
        source_version: "v2026.09.01.01-alpha.1",
        source_revision: "abcdef1",
      },
      {
        ...app,
        apollos_platform: "tvos",
        source_version: "v2026.10.01.01",
        deployment_track: "beta",
      },
    ],
    source,
  );
  assert.equal(rows.length, 1);
  assert.equal(rows[0].apollos_version, "v2026.09.01.01");
  assert.equal(revisionsMatch("garbage", "garbage"), false);
});
test("a TV app's newest release build wins across weekly and daily TV tags", () => {
  const source = { revisions: {}, stable: null, mobile: null, tv_tag: null, tv: {}, roku: null, roku_tag: null };
  const build = (source_version: string) => ({ ...app, apollos_platform: "androidtv", source_version });
  for (const order of [["tv-v2026.11.13.00", "v2026.11.09.00"], ["v2026.11.09.00", "tv-v2026.11.13.00"]]) {
    assert.equal(selectObserved(order.map(build), source)[0].apollos_version, "tv-v2026.11.13.00");
  }
  assert.equal(selectObserved(["tv-v2026.11.13.00", "v2026.11.16.00"].map(build), source)[0].apollos_version, "v2026.11.16.00");
});
test("a same-version daily TV tag replaces the weekly tag", () => {
  const source = { revisions: {}, stable: null, mobile: null, tv_tag: null, tv: {}, roku: null, roku_tag: null };
  const build = (source_version: string, app_version: string, latest_seen_at: string) => ({
    ...app, apollos_platform: "tvos", source_version, app_version, latest_seen_at,
  });
  // Weekly row is more recently active and has a newer app build. SQL orders by last activity.
  const weekly = build("v2026.11.16.00", "9.0", "2026-11-16T18:00:00Z");
  const daily = build("tv-v2026.11.16.00", "1.0", "2026-11-16T01:00:00Z");
  for (const rows of [[weekly, daily], [daily, weekly]]) {
    assert.equal(selectObserved(rows, source)[0].apollos_version, "tv-v2026.11.16.00");
  }
});
test("regression analysis parses deleted old-file lines, merges scores, and excludes fixing PRs", () => {
  assert.deepEqual(
    deletedLines("@@ -10,3 +10,2 @@\n same\n-old\n+new\n-last"),
    [11, 12],
  );
  const candidate = {
    url: "https://github.com/org/repo/pull/1",
    merged_at: "2026-09-01T00:00:00Z",
    author: "bkraeling",
    reviewers: ["redreceipt"],
    line_count: 2,
    score: 1,
  };
  const record = mergeAttribution(
    issue(),
    ["https://github.com/org/repo/pull/2"],
    [
      { candidates: [candidate], complete: true },
      { candidates: [candidate], complete: false },
    ],
  );
  assert.equal(record.attribution?.score, 2);
  assert.equal(record.complete, false);
  const metrics = regressionMetrics(
    [record],
    { brandon: { prs_merged: 4, prs_reviewed: 0 } },
    window,
    false,
  );
  assert.equal(metrics.find((m) => m.slug === "brandon")?.rate, 25);
});
test("PTO calendar rejects SSRF and observes exclusive all-day end dates", () => {
  assert.throws(() =>
    calendarURL("https://evil.com/api/feed/calendar/pto/token"),
  );
  assert.throws(() =>
    calendarURL("https://app.rippling.com:444/api/feed/calendar/pto/token"),
  );
  assert.equal(
    calendarURL("webcal://app.rippling.com/api/feed/calendar/pto/token")
      .protocol,
    "https:",
  );
  const events = parseCalendar(
    "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:1\r\nSUMMARY:Brandon OOO\r\nDTSTART;VALUE=DATE:20260901\r\nDTEND;VALUE=DATE:20260903\r\nEND:VEVENT\r\nEND:VCALENDAR",
  );
  assert.equal(events[0].start, "2026-09-01");
  assert.equal(events[0].end, "2026-09-02");
});
test("notification schedule preserves New York time through DST", () => {
  assert.ok(
    scheduledNotifications(new Date("2026-07-01T14:00:00Z")).includes("stale"),
  );
  assert.ok(
    scheduledNotifications(new Date("2026-12-01T15:00:00Z")).includes("stale"),
  );
  assert.ok(
    scheduledNotifications(new Date("2026-09-04T13:00:00Z")).includes(
      "performance",
    ),
  );
});

test("church lookup matches names and slugs as whole words", () => {
  const church: Church = { slug: "cedar_creek", name: "Cedar Creek", altSlugs: ["cedarcreek"] };
  const other: Church = { slug: "creek", name: "The Creek", altSlugs: [] };
  assert.deepEqual(matchChurches([church, other], "cedar").map((c) => c.slug), ["cedar_creek"]);
  assert.deepEqual(matchChurches([church, other], "cedarcreek").map((c) => c.slug), ["cedar_creek"]);
  const activity = churchActivity(church, {
    apps: [{ ...app, church: "preview", build_church: "cedar_creek" }, { ...app, church: "creek" }],
    dags: [
      { dag_id: "cedar_creek_backfill_rock_people_dag", state: "failed", dag_run_id: "r" },
      { dag_id: "creek_backfill_dag", state: "success", dag_run_id: "r" },
    ],
    issues: [
      issue({ id: "a", title: "(Cedar Creek) Giving form errors" }),
      issue({ id: "b", title: "Creek Church login loop" }),
      issue({ id: "c", title: "cedarcreek deep link opens the wrong app" }),
    ],
  });
  assert.equal(activity.apps.length, 1);
  // A shared app (no single build church) still shows for each church that ships it.
  const shared = churchActivity(
    { ...church, androidPkgId: "com.shared.app" },
    { apps: [{ ...app, church: "other", build_church: null, bundle_id: "com.shared.app", apollos_platform: "android", deploy_target_count: 2 }], dags: [], issues: [] },
  );
  assert.equal(shared.apps.length, 1);
  // The same ID on the other platform belongs to someone else.
  const crossed = churchActivity(
    { ...church, appleBundleId: "com.shared.app", androidPkgId: null },
    { apps: [{ ...app, church: "other", build_church: null, bundle_id: "com.shared.app", apollos_platform: "android", deploy_target_count: 2 }], dags: [], issues: [] },
  );
  assert.equal(crossed.apps.length, 0);
  // Other platforms have no bundle fallback.
  const roku = churchActivity(
    { ...church, androidPkgId: "com.shared.app" },
    { apps: [{ ...app, church: "other", build_church: null, bundle_id: "com.shared.app", apollos_platform: "roku" }], dags: [], issues: [] },
  );
  assert.equal(roku.apps.length, 0);
  assert.deepEqual(activity.dags.map((d) => d.dag_id), ["cedar_creek_backfill_rock_people_dag"]);
  assert.deepEqual(activity.issues.map((i) => i.id), ["a", "c"]);
});

test("reviews URLs drop empty author and reviewer parameters", () => {
  // Clearing Reviewer submits author= and reviewer=.
  assert.equal(emptyReviewsFilterQuery({ author: "", reviewer: "" }), "");
  assert.equal(emptyReviewsFilterQuery({ author: "" }), "");
  // Active filters and other parameters are kept.
  assert.equal(
    emptyReviewsFilterQuery({ author: "avery", reviewer: "" }),
    "author=avery",
  );
  assert.equal(
    emptyReviewsFilterQuery({ author: "", reviewer: "blake", approved: "1" }),
    "reviewer=blake&approved=1",
  );
  assert.equal(
    emptyReviewsFilterQuery({ author: "", reviewer: "", approved: "1" }),
    "approved=1",
  );
  assert.equal(
    emptyReviewsFilterQuery({ author: "", tag: ["a", "b"] }),
    "tag=a&tag=b",
  );
  // Canonical URLs are left alone.
  assert.equal(emptyReviewsFilterQuery({}), null);
  assert.equal(emptyReviewsFilterQuery({ reviewer: "blake" }), null);
  assert.equal(
    emptyReviewsFilterQuery({ author: "avery", approved: "1" }),
    null,
  );
});
