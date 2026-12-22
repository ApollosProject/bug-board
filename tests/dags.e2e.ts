import { test } from "@e2e-dev/web";
import { expect } from "e2e";
test("DAG fleet shows fixture failures, running, and empty runs", async ({
  app,
  screen,
  browser,
}) => {
  await app.open("/dags");
  await expect(
    screen.getByRole("heading", "DAGs", { exact: true }),
  ).toBeVisible();
  await expect(screen.getByText("Fleet health", { exact: true })).toBeVisible();
  await expect(screen.getByText("degraded", { exact: true })).toBeVisible();
  await expect(screen.getByText("Active DAGs", { exact: true })).toBeVisible();
  await expect(screen.getByText("30", { exact: true })).toBeVisible();
  await expect(
    screen.getByText("Failed terminal runs", { exact: true }),
  ).toBeVisible();
  await expect(screen.getByText("3", { exact: true })).toBeVisible();
  await expect(screen.getByText(/10\.3% of\s+29 evaluated/)).toBeVisible();
  await expect(
    screen.getByText(/0 fetch errors · 1 non-terminal · 1 without runs/),
  ).toBeVisible();

  const table = screen.getByRole("region", "DAGs");
  await expect(table).toContainText("30 DAGs");
  const rows = table.getByRole("row");
  for (const [index, id] of [
    "fixture_church_04_content_sync",
    "fixture_church_17_content_sync",
    "fixture_church_30_content_sync",
  ].entries()) {
    await expect(rows.nth(index + 1)).toContainText(id);
    await expect(rows.nth(index + 1)).toContainText("failed");
  }
  await expect(
    table.getByRole("link", "fixture_paused_dag", { exact: true }),
  ).toHaveCount(0);
  const running = rows.filter({ hasText: "fixture_church_07_content_sync" });
  await expect(running).toContainText("running");
  await expect(running).toContainText("scheduled__now");
  const idle = rows.filter({ hasText: "fixture_church_11_content_sync" });
  await expect(idle).toContainText("no_runs");
  await expect(idle).toContainText("No run");
  await app.screenshot("dags-fleet");

  await screen
    .getByLabel("Run state", { exact: true })
    .selectOption({ value: "failed" });
  await screen.getByRole("button", "Filter DAGs").tap();
  await expect(browser).toHaveURL(/state=failed/);
  await expect(table).toContainText("3 DAGs");
  await expect(
    table.getByRole("link", "fixture_church_04_content_sync", { exact: true }),
  ).toBeVisible();
  await expect(
    table.getByRole("link", "fixture_church_01_content_sync", { exact: true }),
  ).toHaveCount(0);

  await screen
    .getByLabel("Run state", { exact: true })
    .selectOption({ value: "running" });
  await screen.getByRole("button", "Filter DAGs").tap();
  await expect(browser).toHaveURL(/state=running/);
  await expect(table).toContainText("1 DAGs");
  await expect(
    table.getByRole("link", "fixture_church_07_content_sync", { exact: true }),
  ).toBeVisible();
  await expect(
    table.getByRole("link", "fixture_church_04_content_sync", { exact: true }),
  ).toHaveCount(0);

  await screen
    .getByLabel("Run state", { exact: true })
    .selectOption({ value: "no_runs" });
  await screen.getByRole("button", "Filter DAGs").tap();
  await expect(browser).toHaveURL(/state=no_runs/);
  await expect(table).toContainText("1 DAGs");
  await expect(
    table.getByRole("link", "fixture_church_11_content_sync", { exact: true }),
  ).toBeVisible();
  await expect(table).toContainText("No run");

  await app.open("/dags");
  await screen.getByLabel("Search DAGs", { exact: true }).fill("church_04");
  await screen.getByRole("button", "Filter DAGs").tap();
  await expect(browser).toHaveURL(/q=church_04/);
  await expect(table).toContainText("1 DAGs");
  await expect(
    table.getByRole("link", "fixture_church_04_content_sync", { exact: true }),
  ).toBeVisible();
  await expect(
    table.getByRole("link", "fixture_church_17_content_sync", { exact: true }),
  ).toHaveCount(0);

  await screen.getByLabel("Search DAGs", { exact: true }).fill("no-such-dag");
  await screen.getByRole("button", "Filter DAGs").tap();
  await expect(browser).toHaveURL(/q=no-such-dag/);
  await expect(table).toContainText("0 DAGs");
  await expect(
    screen.getByText("No matching DAGs.", { exact: true }),
  ).toBeVisible();
});
