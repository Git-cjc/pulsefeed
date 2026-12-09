import assert from "node:assert/strict";
import test from "node:test";

import { toggleVideoPlayback } from "./videoPlaybackControl.js";

test("pauses an active video", async () => {
  let pauseCalls = 0;
  const video = {
    paused: false,
    pause() {
      pauseCalls += 1;
      this.paused = true;
    }
  };

  const playing = await toggleVideoPlayback(video);

  assert.equal(playing, false);
  assert.equal(pauseCalls, 1);
});

test("keeps the control paused when play is rejected", async () => {
  const video = {
    paused: true,
    play: async () => {
      throw new Error("autoplay blocked");
    }
  };

  const playing = await toggleVideoPlayback(video);

  assert.equal(playing, false);
});
