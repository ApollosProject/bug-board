import { Suspense } from "react";
import { redirect } from "next/navigation";
import type { Issue, Search, Window } from "@/lib/types";
import { reversedWindowQuery, timeWindow } from "@/lib/window";
import { openWork, reportFor } from "@/lib/reports";
import { isPriorityBug, isWork, resolution } from "@/lib/metrics";
import { personName, priorityLabels, slugFor } from "@/lib/config";
import { Regressions } from "@/components/regressions";
import {
  GroupedIssues,
  Heading,
  IssueList,
  Loading,
  Unavailable,
  WindowControls,
  TableScroll,
} from "@/components/dashboard";
const assigneeName = (issue: Issue) => {
  const owner = issue.assignee || issue.delegate,
    slug = slugFor(owner?.name, owner?.displayName);
  return slug
    ? personName(slug)
    : owner?.displayName || owner?.name || "Unassigned";
};
async function OpenWork() {
  const data = await openWork().catch(() => null);
  if (!data) return <Unavailable name="Open work" />;
  const issues = data.filter((i) => !i.project);
  return (
    <>
      <section>
        <h2>Priority Bugs</h2>
        <article>
          <IssueList
            issues={issues
              .filter(isPriorityBug)
              .sort((a, b) => a.createdAt.localeCompare(b.createdAt))}
          />
        </article>
      </section>
      <section>
        <h2>Open Assigned Work</h2>
        {/* Grouped and collapsed by person: the flat list ran to thousands of pixels. */}
        <GroupedIssues
          issues={issues
            .filter((i) => (i.assignee || i.delegate) && i.priority > 2 && isWork(i))
            .sort(
              (a, b) =>
                assigneeName(a).localeCompare(assigneeName(b)) ||
                b.createdAt.localeCompare(a.createdAt),
            )}
          by={assigneeName}
        />
      </section>
    </>
  );
}
async function Resolution({ window }: { window: Window }) {
  const data = await reportFor(window).catch(() => null);
  if (!data) return <Unavailable name="Resolution metrics" />;
  const stats = resolution(data.completed);
  return (
    <section>
      <h2>Resolution by Priority</h2>
      <TableScroll label="Resolution by priority">
        <table className="numeric">
          <thead>
            <tr>
              <th>Priority</th>
              <th>Resolved</th>
              <th>Average</th>
              <th>p95</th>
            </tr>
          </thead>
          <tbody>
            {stats.map((row) => (
              <tr key={row.priority}>
                <td>{priorityLabels[row.priority]}</td>
                <td>{row.count}</td>
                <td>{row.avg_days}d</td>
                <td>{row.p95_days}d</td>
              </tr>
            ))}
          </tbody>
        </table>
        {!stats.length && <p>No resolved work in this window.</p>}
      </TableScroll>
    </section>
  );
}
export default async function Home({
  searchParams,
}: {
  searchParams: Promise<Search>;
}) {
  const search = await searchParams,
    window = timeWindow(search),
    canonical = reversedWindowQuery(search, window);
  if (canonical) redirect(`/?${canonical}`);
  return (
    <>
      <Heading
        title="Bug Board"
        path=""
        detail="A clear view of engineering health, work, and delivery."
      />
      <WindowControls window={window} />
      <Suspense fallback={<Loading />}>
        <Regressions />
      </Suspense>
      <Suspense fallback={<Loading window={window} />}>
        <Resolution window={window} />
      </Suspense>
      <Suspense fallback={<Loading />}>
        <OpenWork />
      </Suspense>
    </>
  );
}
