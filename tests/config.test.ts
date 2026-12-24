import { test } from "node:test";
import assert from "node:assert/strict";
import { people, slugFor, slugForLogin } from "../lib/config";

test("a login matches GitHub usernames only, in any case", () => {
  for (const [slug, person] of Object.entries(people))
    assert.equal(slugForLogin(person.github_username.toUpperCase()), slug);
  const [slug, person] = Object.entries(people).find(
    ([, { linear_username, github_username }]) =>
      linear_username !== github_username,
  )!;
  assert.equal(slugFor(person.linear_username), slug);
  assert.equal(slugForLogin(person.linear_username), undefined);
  assert.equal(slugForLogin("constructor"), undefined);
});
