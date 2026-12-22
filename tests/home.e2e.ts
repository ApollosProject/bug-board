import { test } from "@e2e-dev/web";
import { expect } from "e2e";
test("home dashboard shows fixture resolution, priority bugs, assigned work, and unavailable regressions", async ({
  app,
  screen,
  browser,
}) => {
  await app.open("/");
  await expect(
    screen.getByRole("heading", "Bug Board", { exact: true }),
  ).toBeVisible();
  await expect(
    screen.getByText("Introduced-bug metrics unavailable", { exact: true }),
  ).toBeVisible();
  await expect(
    screen.getByText(
      "Introduced-bug metrics require Linear, GitHub, and the scheduled attribution refresh.",
      { exact: true },
    ),
  ).toBeVisible();
  await expect(
    screen.getByRole("heading", "Introduced Bugs", { exact: true }),
  ).toHaveCount(0);
  await expect(
    screen.getByText("Bugs in Authored PRs", { exact: true }),
  ).toHaveCount(0);

  await expect(
    screen.getByRole("heading", "Resolution by Priority", { exact: true }),
  ).toBeVisible();
  const table = screen.getByRole("region", "Resolution by priority");
  await expect(table.getByRole("table")).toBeVisible();
  const rows = table.getByRole("row");
  const resolved = async (row: number) =>
    Number(
      (await rows.nth(row).getByRole("cell").nth(1).textContent()) || "",
    );
  const resolvedTotal = async () => {
    const count = await rows.count();
    let total = 0;
    for (let row = 1; row < count; row++) total += await resolved(row);
    return total;
  };
  await expect(rows.nth(1).getByRole("cell").nth(0)).toHaveText("Urgent");
  expect(await resolved(1)).toBeGreaterThan(0);
  await expect(rows.nth(1).getByRole("cell").nth(2)).toHaveText(/\d+d/);
  await expect(rows.nth(1).getByRole("cell").nth(3)).toHaveText(/\d+d/);
  await expect(table).toContainText("High");
  await expect(table).toContainText("Medium");
  await expect(table).toContainText("Low");
  await app.screenshot("home-dashboard");

  await screen.getByRole("link", "7d", { exact: true }).tap();
  await expect(browser).toHaveURL(/days=7/);
  await expect(rows.nth(1).getByRole("cell").nth(0)).toHaveText("High");
  await expect(rows.nth(1).getByRole("cell").nth(1)).toHaveText("1");
  const week = await resolvedTotal();
  expect(week).toBeGreaterThan(0);
  await screen.getByRole("link", "90d", { exact: true }).tap();
  await expect(browser).toHaveURL(/days=90/);
  await expect(rows.nth(1).getByRole("cell").nth(0)).toHaveText("Urgent");
  await expect(rows.nth(1).getByRole("cell").nth(1)).toHaveText("4");
  expect(await resolvedTotal()).toBeGreaterThan(week);

  await expect(
    screen.getByRole("heading", "Priority Bugs", { exact: true }),
  ).toBeVisible();
  const bugs = screen.getByRole("listitem");
  for (const [index, identifier] of [
    "FIX-150",
    "FIX-149",
    "FIX-148",
    "FIX-147",
    "FIX-146",
    "FIX-145",
  ].entries())
    await expect(bugs.nth(index)).toContainText(identifier);
  await expect(bugs.nth(0)).toContainText("Speed up the content feed query");
  await expect(bugs.nth(0)).toContainText("High");
  await expect(bugs.nth(0)).toContainText("Unassigned");
  await expect(bugs.nth(1)).toContainText(
    "Café menu shows ñ and emoji 🎉 incorrectly",
  );
  await expect(bugs.nth(1)).toContainText("Urgent");
  await expect(bugs.nth(5)).toContainText(
    "Giving page shows a blank state after refresh at Cedar Creek",
  );

  await expect(
    screen.getByRole("heading", "Open Assigned Work", { exact: true }),
  ).toBeVisible();
  for (const name of [
    "Avery Example",
    "Blake Sample",
    "Casey Demo",
    "Drew Placeholder",
  ])
    await expect(
      screen.getByRole("group").filter({ hasText: name }),
    ).toBeVisible();
  const avery = screen.getByRole("group").filter({ hasText: "Avery Example" });
  await expect(avery).not.toContainText("FIX-153");
  await avery.tap();
  await expect(
    avery.getByRole("link", "Crash when opening settings on older tablets", {
      exact: true,
    }),
  ).toBeVisible();
  await expect(avery).toContainText("FIX-153");
  await expect(avery).toContainText("FIX-161");
  await expect(avery).not.toContainText("FIX-157");
});
