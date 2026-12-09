// toggleVideoPlayback 把 HTMLVideoElement 的异步播放结果变成 UI 可用的播放状态。
export async function toggleVideoPlayback(video) {
  if (!video) return false;
  if (!video.paused) {
    video.pause();
    return false;
  }

  try {
    await video.play();
    return true;
  } catch {
    return false;
  }
}
