import assert from "node:assert/strict";
import test from "node:test";

import { defaultAvatarURL, resolveAvatarURL } from "./avatar.js";

test("uses one shared default avatar when an account has no avatar URL", () => {
  assert.equal(resolveAvatarURL(""), defaultAvatarURL);
});

test("keeps an account avatar URL when it exists", () => {
  assert.equal(resolveAvatarURL("/uploads/avatar/user.png"), "/uploads/avatar/user.png");
});
