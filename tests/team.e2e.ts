import { test } from "@e2e-dev/web";
import { expect } from "e2e";
test("team metrics show fixture roster, sort, pipeline, person drill-down, and CSV", async ({
  app,
  screen,
  browser,
}) => {
  await app.open("/team");
  await expect(
    screen.getByRole("heading", "Team", { exact: true }),
  ).toBeVisible();
  await expect(
    screen.getByText(/Delivery metrics across engineering/),
  ).toBeVisible();
  const table = screen.getByRole("region", "Team metrics");
  await expect(table.getByRole("table")).toBeVisible();
  const rows = table.getByRole("row");
  await expect(rows.nth(1)).toContainText("Avery Example");
  await expect(rows.nth(4)).toContainText("Drew Placeholder");
  for (const name of [
    "Avery Example",
    "Blake Sample",
    "Casey Demo",
    "Drew Placeholder",
  ])
    await expect(
      table.getByRole("link", name, { exact: true }),
    ).toBeVisible();
  await expect(
    table.getByRole("link", "Emery Fixture", { exact: true }),
  ).toHaveCount(0);
  await expect(table).toContainText("PRs merged", { ignoreCase: true });
  await expect(table).toContainText("PRs approved", { ignoreCase: true });
  await expect(table).toContainText("Project contributor weeks", {
    ignoreCase: true,
  });
  const merged = async (row: number) =>
    Number(
      (await rows.nth(row).getByRole("cell").nth(0).textContent()) || "",
    );
  expect(await merged(1)).toBeGreaterThan(await merged(4));
  expect(await merged(4)).toBeGreaterThan(0);
  await app.screenshot("team-metrics");

  await table.getByRole("link", "PRs approved").tap();
  await expect(browser).toHaveURL(/sort=-prs_reviewed/);
  await expect(rows.nth(1)).toContainText("Drew Placeholder");
  await expect(rows.nth(1)).not.toContainText("Avery Example");
  const approvedCount = async (name: string) =>
    Number(
      (await rows
        .filter({ hasText: name })
        .getByRole("cell")
        .nth(1)
        .textContent()) || "",
    );
  expect(await approvedCount("Drew Placeholder")).toBeGreaterThan(
    await approvedCount("Avery Example"),
  );

  await screen.getByRole("link", "Show everyone").tap();
  await expect(browser).toHaveURL(/everyone=1/);
  await expect(
    screen.getByText(/Delivery metrics across everyone/),
  ).toBeVisible();
  await expect(
    table.getByRole("link", "Emery Fixture", { exact: true }),
  ).toBeVisible();
  await screen.getByRole("link", "Engineering only").tap();
  await expect(browser).not.toHaveURL(/everyone=1/);
  await expect(
    table.getByRole("link", "Emery Fixture", { exact: true }),
  ).toHaveCount(0);
  await expect(
    table.getByRole("link", "Avery Example", { exact: true }),
  ).toBeVisible();

  await expect(
    screen.getByRole("heading", "Shipping pipeline", { exact: true }),
  ).toBeVisible();
  const stages = screen.getByRole("region", "Linear stage timing");
  await expect(stages.getByRole("table")).toBeVisible();
  await expect(stages).toContainText("In Progress");
  await expect(stages).toContainText("In Review");
  await expect(stages).toContainText(/[1-9]/);
  await expect(
    screen.getByRole("heading", "First-review wait", { exact: true }),
  ).toBeVisible();
  const reviews = screen.getByRole("region", "First-review timing");
  await expect(reviews.getByRole("table")).toBeVisible();
  await expect(reviews).toContainText("First human review");
  await expect(reviews).toContainText(/[1-9]\d* \/ \d+/);
  const approved = screen.getByRole("region", "Approved PR aging");
  await expect(
    screen.getByRole("heading", /Approved but unmerged/),
  ).toBeVisible();
  await expect(
    approved.getByRole("link", "Feed query speedup", { exact: true }),
  ).toBeVisible();
  await expect(
    approved.getByRole("link", "Login link expiry", { exact: true }),
  ).toBeVisible();
  await expect(approved).toContainText("Conflicts");
  await app.screenshot("team-pipeline");

  await app.open("/team?days=7");
  await expect(table.getByRole("table")).toBeVisible();
  await table.getByRole("link", "Avery Example", { exact: true }).tap();
  await expect(browser).toHaveURL(/\/team\/avery\?days=7/);
  await expect(
    screen.getByRole("heading", "Avery Example", { exact: true }),
  ).toBeVisible();
  await expect(
    screen.getByRole("heading", "Current Project Work", { exact: true }),
  ).toBeVisible();
  await expect(screen.getByRole("heading", /Delivery · 7d/)).toBeVisible();
  await expect(screen.getByText("PRs Merged", { exact: true })).toBeVisible();
  await expect(screen.getByText("PRs Approved", { exact: true })).toBeVisible();
  await expect(browser.locator(".metric-value").first()).toBeVisible();
  await expect(
    screen.getByRole("heading", "Completed", { exact: true }),
  ).toBeVisible();
  await expect(screen.getByText("No work in this section.")).toHaveCount(0);
  await app.screenshot("team-avery");

  await screen.getByLabel("Start").fill("2026-12-25");
  await screen.getByLabel("End").fill("2026-12-20");
  await screen.getByRole("button", "Apply dates").tap();
  await expect(browser).toHaveURL(/\/team\/avery\?start=2026-12-20&end=2026-12-25/);
  await expect(screen.getByRole("heading", /Delivery · 2026-12-20 – 2026-12-25/)).toBeVisible();

  const csv = await fetch(new URL("/team.csv", app.baseUrl));
  expect(csv.status).toBe(200);
  expect(csv.headers.get("content-type")).toContain("text/csv");
  const body = await csv.text();
  expect(body).toContain("project_contributor_weeks");
  expect(body).toContain("Avery Example");
  expect(body).not.toContain("Emery Fixture");
  const everyone = await fetch(new URL("/team.csv?everyone=1", app.baseUrl));
  expect(everyone.status).toBe(200);
  expect(await everyone.text()).toContain("Emery Fixture");
});
