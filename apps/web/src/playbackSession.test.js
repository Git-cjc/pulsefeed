import assert from "node:assert/strict";
import test from "node:test";

import { createPlaybackSession } from "./playbackSession.js";

test("accumulates only active foreground playback across pause and resume", () => {
  const session = createPlaybackSession({ now: () => 0 });

  session.start(0);
  session.pause(4_000);
  session.start(10_000);
  session.pause(16_000);

  assert.equal(session.watchMs(20_000), 10_000);
});

test("closes a short forward swipe as skip", () => {
  const session = createPlaybackSession({ now: () => 0 });
  session.start(0);

  const result = session.close({ now: 1_500, reason: "next", positionMs: 1_500, durationMs: 30_000 });

  assert.equal(result.eventType, "skip");
  assert.equal(result.watchMs, 1_500);
});

test("closes ten seconds of normal playback as play", () => {
  const session = createPlaybackSession({ now: () => 0 });
  session.start(0);

  const result = session.close({ now: 10_000, reason: "next", positionMs: 10_000, durationMs: 30_000 });

  assert.equal(result.eventType, "play");
  assert.equal(result.watchMs, 10_000);
});

test("rounds final watch time to an integer millisecond for the V2 API", () => {
  const session = createPlaybackSession();
  session.start(0);

  const result = session.close({ now: 10_000.7, reason: "next", positionMs: 10_001, durationMs: 30_000 });

  assert.equal(result.watchMs, 10_001);
  assert.equal(Number.isInteger(result.watchMs), true);
});

test("does not classify a previous-video navigation as skip", () => {
  const session = createPlaybackSession({ now: () => 0 });
  session.start(0);

  const result = session.close({ now: 1_000, reason: "previous", positionMs: 1_000, durationMs: 30_000 });

  assert.equal(result.eventType, "play");
});

test("does not mark a seek to the end as complete without enough active watch time", () => {
  const session = createPlaybackSession({ now: () => 0 });
  session.start(0);

  const result = session.close({ now: 2_000, reason: "ended", positionMs: 30_000, durationMs: 30_000 });

  assert.equal(result.eventType, "play");
  assert.equal(result.completed, false);
});

test("emits complete only once for a looping playback session", () => {
  const session = createPlaybackSession({ now: () => 0 });
  session.start(0);

  const first = session.close({ now: 25_000, reason: "ended", positionMs: 29_000, durationMs: 30_000 });
  const second = session.close({ now: 30_000, reason: "ended", positionMs: 29_000, durationMs: 30_000 });

  assert.equal(first.eventType, "complete");
  assert.equal(second, null);
});

test("does not count hidden-page time as watch time", () => {
  const session = createPlaybackSession({ now: () => 0 });
  session.start(0);
  session.pause(3_000);
  session.start(20_000);

  assert.equal(session.watchMs(25_000), 8_000);
});
