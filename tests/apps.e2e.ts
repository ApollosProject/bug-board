import { test } from "@e2e-dev/web";
import { expect } from "e2e";
test("apps dashboard lists fixture releases, platform tabs, search, and disabled deploys", async ({
  app,
  screen,
  browser,
}) => {
  await app.open("/apps");
  await expect(
    screen.getByRole("heading", "Apps", { exact: true }),
  ).toBeVisible();
  const table = screen.getByRole("region", "Apps");
  await expect(table).toContainText("3 apps · 1 behind");
  const platforms = screen.getByRole("navigation", "Platform");
  for (const name of ["All platforms", "Android", "iOS", "Roku"])
    await expect(
      platforms.getByRole("link", name, { exact: true }),
    ).toBeVisible();
  await expect(
    table.getByRole("columnheader", "Platform", { exact: true }),
  ).toBeVisible();
  const ios = table.getByRole("row").filter({ hasText: "com.cedarcreek.app" });
  await expect(ios).toContainText("Cedar Creek");
  await expect(ios).toContainText("fixture_church_01 · com.cedarcreek.app");
  await expect(ios).toContainText("Up to date");
  await expect(ios).toContainText("iOS");
  const android = table
    .getByRole("row")
    .filter({ hasText: "com.harborchapel.app" });
  await expect(android).toContainText("Harbor Chapel");
  await expect(android).toContainText("harbor_chapel · com.harborchapel.app");
  await expect(android).toContainText("Behind");
  await expect(android).toContainText("Android");
  const roku = table
    .getByRole("row")
    .filter({ hasText: "fixture_church_01" })
    .filter({ hasText: "Roku" });
  await expect(roku).toContainText("Cedar Creek");
  await expect(roku).toContainText("fixture_church_01");
  await expect(roku).toContainText("Up to date");
  await expect(
    table.getByRole("button", "Deploy", { exact: true }),
  ).toHaveCount(0);
  await expect(table.getByRole("cell", "—", { exact: true })).toHaveCount(3);
  await app.screenshot("apps-dashboard");

  await platforms.getByRole("link", "iOS", { exact: true }).tap();
  await expect(browser).toHaveURL(/platform=ios/);
  await expect(table).toContainText("1 apps · 0 behind");
  await expect(
    table.getByRole("columnheader", "Platform", { exact: true }),
  ).toHaveCount(0);
  await expect(ios).toBeVisible();
  await expect(android).toHaveCount(0);
  await expect(roku).toHaveCount(0);

  await screen.getByLabel("Search apps", { exact: true }).fill("cedar");
  await screen.getByRole("button", "Filter apps", { exact: true }).tap();
  await expect(browser).toHaveURL(/platform=ios/);
  await expect(browser).toHaveURL(/q=cedar/);
  await expect(table).toContainText("1 apps · 0 behind");
  await expect(ios).toBeVisible();

  await screen.getByLabel("Search apps", { exact: true }).fill("no-such-app");
  await screen.getByRole("button", "Filter apps", { exact: true }).tap();
  await expect(browser).toHaveURL(/platform=ios/);
  await expect(browser).toHaveURL(/q=no-such-app/);
  await expect(table).toContainText("0 apps · 0 behind");
  await expect(
    screen.getByText("No matching apps.", { exact: true }),
  ).toBeVisible();
});
