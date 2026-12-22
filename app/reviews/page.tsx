import { Suspense } from "react";
import { redirect } from "next/navigation";
import Link from "next/link";
import {
  Heading,
  Loading,
  Unavailable,
  TableScroll,
} from "@/components/dashboard";
import { session } from "@/lib/auth";
import { people, personName, priorityLabels } from "@/lib/config";
import { cachedReviewQueue } from "@/lib/reviews";
import { mergeBlocker } from "@/lib/pipeline";
import { emptyReviewsFilterQuery, param, queryString } from "@/lib/window";
import { UpstreamError } from "@/lib/http";
import type { Search } from "@/lib/types";
export const metadata = { title: "Reviews" };
export const maxDuration = 300;
const loginFor = (value: string) => people[value]?.github_username || value;
// Match GitHub usernames only: PR authors include people outside config whose
// logins may equal other aliases.
const slugForLogin = (login: string) =>
  Object.keys(people).find(
    (key) => people[key].github_username.toLowerCase() === login.toLowerCase(),
  );
// Show configured people by name, as the filters do.
const nameFor = (login = "") => {
  const slug = slugForLogin(login);
  return slug ? personName(slug) : login;
};
// Queue filters on any value in the URL, so the control must show it too.
// "For me" sends a GitHub login, which may belong to someone outside config.
function PersonFilter({
  name,
  value,
  everyone,
}: {
  name: string;
  value: string;
  everyone: string;
}) {
  const slugs = Object.keys(people).sort();
  const selected = slugs.includes(value) ? value : slugForLogin(value) || value;
  return (
    <select name={name} defaultValue={selected}>
      <option value="">{everyone}</option>
      {selected && !slugs.includes(selected) && (
        <option value={selected}>{selected}</option>
      )}
      {slugs.map((slug) => (
        <option key={slug} value={slug}>
          {personName(slug)}
        </option>
      ))}
    </select>
  );
}
const queueFailure = (error: unknown) =>
  error instanceof UpstreamError
    ? `${error.message}. Partial results are not presented as ready; reload to try again.`
    : /not configured/.test(String(error))
      ? "The complete review queue requires GitHub and Linear credentials."
      : "GitHub or Linear did not return the complete review queue. Partial results are not presented as ready; reload to try again.";
async function Queue({ search }: { search: Search }) {
  const approved = param(search, "approved") === "1",
    author = loginFor(param(search, "author")).toLowerCase(),
    reviewer = loginFor(param(search, "reviewer")).toLowerCase();
  let queue;
  try {
    queue = await cachedReviewQueue(approved);
  } catch (error) {
    return <Unavailable name="Review queue" detail={queueFailure(error)} />;
  }
  const rows = queue.filter(
    (row) =>
      (!author || row.pr.author?.login?.toLowerCase() === author) &&
      (!reviewer ||
        row.reviewers.some((name) => name.toLowerCase() === reviewer)),
  );
  return [
    "ready",
    "running",
    "not_ready",
    ...(approved ? ["approved"] : []),
  ].map((section) => {
    const items = rows.filter((row) => row.section === section);
    const title = (
      {
        ready: "Ready for Review",
        running: "CI Running",
        not_ready: "Not Ready",
        approved: "Approved",
      } as Record<string, string>
    )[section];
    return (
      <section key={section}>
        <h2>
          {title} <span className="badge">{items.length}</span>
        </h2>
        <TableScroll label={`${title} pull requests`}>
          {items.length ? (
            <table className="wide">
              <thead>
                <tr>
                  <th>PR</th>
                  <th>Priority</th>
                  <th>Waiting</th>
                  <th>CI / readiness</th>
                  <th>Size</th>
                  <th>Author</th>
                  <th>Reviewers</th>
                </tr>
              </thead>
              <tbody>
                {items.map((row) => (
                  <tr key={row.pr.id}>
                    <td>
                      <a href={row.pr.url}>{row.pr.title}</a>
                      <small>
                        {row.pr.repository.nameWithOwner.split("/")[1]}#
                        {row.pr.number}
                      </small>
                    </td>
                    <td>
                      {row.issue ? (
                        <a href={row.issue.url}>
                          {priorityLabels[row.priority]}
                        </a>
                      ) : (
                        "No priority"
                      )}
                    </td>
                    <td>{row.waiting}</td>
                    <td>
                      {row.section === "approved"
                        ? mergeBlocker(row.pr)
                        : row.reason || row.ci}
                    </td>
                    <td title={`+${row.pr.additions} −${row.pr.deletions}`}>
                      {row.size}
                    </td>
                    <td>{nameFor(row.pr.author?.login)}</td>
                    <td>{row.reviewers.map(nameFor).join(", ") || "—"}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          ) : (
            <p>No PRs in this section.</p>
          )}
        </TableScroll>
      </section>
    );
  });
}
export default async function Reviews({
  searchParams,
}: {
  searchParams: Promise<Search>;
}) {
  const search = await searchParams,
    canonical = emptyReviewsFilterQuery(search);
  if (canonical !== null)
    redirect(canonical ? `/reviews?${canonical}` : "/reviews");
  const approved = param(search, "approved") === "1",
    viewer = await session();
  const query = Object.fromEntries(
    ["author", "reviewer", "approved"]
      .map((key) => [key, param(search, key)])
      .filter(([, value]) => value),
  );
  return (
    <>
      <Heading
        title="Reviews"
        detail="Review priority first, then quick wins and longest waiting. Stacks, conflicts, and failing checks stay out of ready."
      />
      {/* Remount on URL change so Reset and Back don't keep stale selections;
          autoComplete off stops reload restoring them. */}
      <form
        key={queryString(query)}
        method="get"
        className="filter-form"
        autoComplete="off"
      >
        <label>
          Author
          <PersonFilter
            name="author"
            value={param(search, "author")}
            everyone="Everyone"
          />
        </label>
        <label>
          Reviewer
          <PersonFilter
            name="reviewer"
            value={param(search, "reviewer")}
            everyone="Anyone"
          />
        </label>
        <label className="checkbox">
          <input
            type="checkbox"
            name="approved"
            value="1"
            defaultChecked={approved}
          />
          Include approved
        </label>
        <button type="submit">Filter reviews</button>
        <span className="links">
          <Link href="/reviews">Reset</Link>
          {viewer && (
            <Link
              href={`?${queryString({ ...query, reviewer: String(viewer.login) })}`}
            >
              For me
            </Link>
          )}
        </span>
      </form>
      <Suspense fallback={<Loading />}>
        <Queue search={search} />
      </Suspense>
    </>
  );
}
