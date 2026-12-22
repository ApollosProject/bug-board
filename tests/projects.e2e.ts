import { test } from "@e2e-dev/web";
import { expect } from "e2e";
test("project timeline shows fixture commitments, ready work, and ownership", async ({
  app,
  screen,
  browser,
}) => {
  await app.open("/projects");
  await expect(
    screen.getByRole("heading", "Projects", { exact: true }),
  ).toBeVisible();
  await expect(
    screen.getByRole("heading", "Timeline", { exact: true }),
  ).toBeVisible();
  await expect(screen.getByText(/Six-week view/)).toBeVisible();
  await expect(screen.getByText(/OOO from Rippling/)).toBeVisible();
  await expect(
    screen.getByRole("heading", "Ready · Unassigned projects", { exact: true }),
  ).toBeVisible();
  await expect(screen.getByRole("link", /Search relevance/)).toBeVisible();
  await expect(screen.getByRole("link", /Accessibility audit/)).toHaveCount(0);

  const timeline = screen.getByRole("region", "Developer project timeline");
  await expect(timeline).toBeVisible();
  for (const name of ["Avery", "Blake", "Casey", "Drew"])
    await expect(
      timeline.getByRole("link", name, { exact: true }),
    ).toBeVisible();
  await expect(timeline.getByRole("link", /Checkout redesign/)).toHaveCount(2);
  await expect(timeline.getByRole("link", /Offline sync/)).toHaveCount(2);
  await expect(
    timeline.getByRole("link", /A deliberately long project name/),
  ).toHaveCount(2);
  await expect(timeline.getByRole("link", /Follower clustering/)).toHaveCount(1);
  for (const name of [
    "Release tooling",
    "Legacy API sunset",
    "Retired widget",
  ])
    await expect(screen.getByText(name, { exact: true })).toHaveCount(0);
  await expect(timeline.getByText("OOO", { exact: true }).first()).toBeVisible();

  await timeline.getByRole("link", /Checkout redesign/).first().hover();
  const checkout = screen
    .getByRole("tooltip")
    .filter({ hasText: "Rebuild checkout so giving takes fewer taps." });
  await expect(checkout).toBeVisible();
  await expect(checkout).toContainText("In Progress · On track");
  await expect(checkout).toContainText("High");
  await expect(checkout).toContainText("42%");
  await expect(checkout).toContainText("avery.example");
  await expect(checkout).toContainText("blake.sample");

  await timeline.getByRole("link", /Offline sync/).first().hover();
  const offline = screen
    .getByRole("tooltip")
    .filter({ hasText: "In Progress · At risk · Overdue" });
  await expect(offline).toBeVisible();
  await expect(offline).toContainText("blake.sample");
  await expect(offline).toContainText("casey.demo");

  await timeline
    .getByRole("link", /A deliberately long project name/)
    .first()
    .hover();
  const overflow = screen
    .getByRole("tooltip")
    .filter({ hasText: "In Progress · Off track" });
  await expect(overflow).toBeVisible();
  await expect(overflow).toContainText("Urgent");
  await expect(overflow).toContainText("drew.placeholder");
  await expect(overflow).toContainText("avery.example");

  await timeline.getByRole("link", /Follower clustering/).hover();
  const backlog = screen.getByRole("tooltip").filter({ hasText: "Backlog" });
  await expect(backlog).toBeVisible();
  await expect(backlog).toContainText("Not set");
  await expect(backlog).toContainText("casey.demo");
  await app.screenshot("projects-timeline");

  await timeline.getByRole("link", "Avery", { exact: true }).tap();
  await expect(browser).toHaveURL(/\/team\/avery$/);
  await expect(
    screen.getByRole("heading", "Avery Example", { exact: true }),
  ).toBeVisible();
});
