const MIN_COMPLETE_WATCH_MS = 2_000;
const COMPLETE_POSITION_RATIO = 0.9;
const COMPLETE_WATCH_RATIO = 0.8;
const SKIP_WATCH_MS = 3_000;
const SKIP_WATCH_RATIO = 0.1;

export function createPlaybackSession() {
  let accumulatedMs = 0;
  let startedAt = null;
  let closed = false;

  function start(now) {
    if (closed || startedAt !== null) return;
    startedAt = normalizeNow(now);
  }

  function pause(now) {
    if (closed || startedAt === null) return;
    accumulatedMs += elapsedSinceStart(now);
    startedAt = null;
  }

  function watchMs(now) {
    if (closed || startedAt === null) return accumulatedMs;
    return accumulatedMs + elapsedSinceStart(now);
  }

  function close({ now, reason, positionMs, durationMs }) {
    if (closed) return null;
    const watched = watchMs(now);
    closed = true;
    startedAt = null;

    const completed = isCompleted(watched, positionMs, durationMs);
    return {
      eventType: completed ? "complete" : isQuickForwardSkip(watched, reason, durationMs) ? "skip" : "play",
      // performance.now() 返回小数；V2 API 的 watch_ms 使用整数毫秒。
      watchMs: Math.round(watched),
      completed
    };
  }

  function elapsedSinceStart(now) {
    return Math.max(0, normalizeNow(now) - startedAt);
  }

  return { start, pause, watchMs, close };
}

function isCompleted(watchMs, positionMs, durationMs) {
  const duration = positiveNumber(durationMs);
  if (duration === 0) return false;
  const position = Math.max(0, Number(positionMs) || 0);
  return position >= duration * COMPLETE_POSITION_RATIO && watchMs >= Math.max(MIN_COMPLETE_WATCH_MS, duration * COMPLETE_WATCH_RATIO);
}

function isQuickForwardSkip(watchMs, reason, durationMs) {
  if (reason !== "next") return false;
  const duration = positiveNumber(durationMs);
  const threshold = duration > 0 ? Math.min(SKIP_WATCH_MS, duration * SKIP_WATCH_RATIO) : SKIP_WATCH_MS;
  return watchMs < threshold;
}

function positiveNumber(value) {
  const number = Number(value);
  return Number.isFinite(number) && number > 0 ? number : 0;
}

function normalizeNow(value) {
  const number = Number(value);
  return Number.isFinite(number) && number >= 0 ? number : 0;
}
