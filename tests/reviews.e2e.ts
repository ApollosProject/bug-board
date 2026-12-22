import { test } from "@e2e-dev/web";
import { expect } from "e2e";
test("review queue keeps blocked pull requests out of ready", async ({
  app,
  screen,
  browser,
}) => {
  await app.open("/reviews");
  const ready = screen.getByRole("region", "Ready for Review pull requests");
  const running = screen.getByRole("region", "CI Running pull requests");
  const blocked = screen.getByRole("region", "Not Ready pull requests");
  for (const title of [
    "Fix settings crash",
    "Bump the lint toolchain",
    "Remove obsolete settings",
  ])
    await expect(ready.getByRole("link", title, { exact: true })).toBeVisible();
  await expect(
    running.getByRole("link", "Dark mode toggle", { exact: true }),
  ).toBeVisible();
  for (const title of [
    "Notification provider migration",
    "Event filter campuses",
    "Video SDK upgrade (stacked)",
    "Sermon notes formatting",
  ]) {
    await expect(
      blocked.getByRole("link", title, { exact: true }),
    ).toBeVisible();
    await expect(ready.getByRole("link", title, { exact: true })).toHaveCount(
      0,
    );
  }
  await expect(blocked).toContainText("CI failing");
  await expect(blocked).toContainText("Conflicts");
  await expect(blocked).toContainText("Stacked");
  await expect(blocked).toContainText("Changes requested");
  await expect(
    screen.getByRole("link", "Feed query speedup", { exact: true }),
  ).toHaveCount(0);
  await app.screenshot("review-queue");

  await screen.getByLabel("Include approved", { exact: true }).tap();
  await screen.getByRole("button", "Filter reviews").tap();
  await expect(browser).toHaveURL(/approved=1/);
  const approved = screen.getByRole("region", "Approved pull requests");
  await expect(
    approved.getByRole("link", "Feed query speedup", { exact: true }),
  ).toBeVisible();
  await expect(
    approved.getByRole("link", "Login link expiry", { exact: true }),
  ).toBeVisible();
  // Same readiness as Team's "Approved but unmerged" list.
  await expect(approved).toContainText("Conflicts");
  await expect(
    ready.getByRole("link", "Feed query speedup", { exact: true }),
  ).toHaveCount(0);

  await screen
    .getByLabel("Author", { exact: true })
    .selectOption({ value: "avery" });
  await screen.getByRole("button", "Filter reviews").tap();
  await expect(browser).toHaveURL(/author=avery/);
  await expect(
    ready.getByRole("link", "Fix settings crash", { exact: true }),
  ).toBeVisible();
  await expect(
    ready.getByRole("link", "Remove obsolete settings", { exact: true }),
  ).toHaveCount(0);
  await expect(
    blocked.getByRole("link", "Sermon notes formatting", { exact: true }),
  ).toBeVisible();
  await expect(
    approved.getByRole("link", "Feed query speedup", { exact: true }),
  ).toHaveCount(0);
});

test("clearing review filters returns the default /reviews URL", async ({
  app,
  screen,
  browser,
}) => {
  const author = screen.getByLabel("Author", { exact: true });
  const reviewer = screen.getByLabel("Reviewer", { exact: true });
  const filter = screen.getByRole("button", "Filter reviews");
  const ready = screen.getByRole("region", "Ready for Review pull requests");

  await app.open("/reviews");
  await reviewer.selectOption({ value: "blake" });
  await filter.tap();
  await expect(browser).toHaveURL(/reviewer=blake$/);
  await reviewer.selectOption({ value: "" });
  await filter.tap();
  await expect(browser).toHaveURL(/\/reviews$/);
  await expect(reviewer).toHaveValue("");
  await expect(
    ready.getByRole("link", "Bump the lint toolchain", { exact: true }),
  ).toBeVisible();

  // An author filter stays when only the reviewer is cleared.
  await author.selectOption({ value: "avery" });
  await reviewer.selectOption({ value: "blake" });
  await filter.tap();
  await expect(browser).toHaveURL(/author=avery&reviewer=blake$/);
  await reviewer.selectOption({ value: "" });
  await filter.tap();
  await expect(browser).toHaveURL(/\/reviews\?author=avery$/);
  await expect(author).toHaveValue("avery");

  await app.open("/reviews?approved=1&author=&reviewer=");
  await expect(browser).toHaveURL(/\/reviews\?approved=1$/);
  await expect(
    screen.getByRole("region", "Approved pull requests"),
  ).toBeVisible();
});

test("review filters show the person the rows are filtered by", async ({
  app,
  screen,
  browser,
}) => {
  const author = screen.getByLabel("Author", { exact: true });
  const reviewer = screen.getByLabel("Reviewer", { exact: true });
  const ready = screen.getByRole("region", "Ready for Review pull requests");
  const pr = (title: string) => ready.getByRole("link", title, { exact: true });

  // "For me" links with the GitHub login, not the config slug.
  await app.open("/reviews?reviewer=Avery-Example");
  await expect(reviewer).toHaveValue("avery");
  await expect(pr("Remove obsolete settings")).toBeVisible();
  await screen.getByRole("button", "Filter reviews").tap();
  await expect(browser).toHaveURL(/reviewer=avery$/);
  await expect(reviewer).toHaveValue("avery");
  await expect(pr("Remove obsolete settings")).toBeVisible();
  await expect(pr("Bump the lint toolchain")).toHaveCount(0);

  // A PR author outside config stays selected.
  await app.open("/reviews?author=dependabot[bot]");
  await expect(author).toHaveValue("dependabot[bot]");
  await expect(pr("Bump the lint toolchain")).toBeVisible();

  for (const value of ["ave", "constructor"]) {
    await app.open(`/reviews?author=${value}`);
    await expect(author).toHaveValue(value);
    await expect(ready).toContainText("No PRs in this section.");
  }

  await screen.getByRole("link", "Reset", { exact: true }).tap();
  await expect(author).toHaveValue("");
  await expect(pr("Remove obsolete settings")).toBeVisible();
});
