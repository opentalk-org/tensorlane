/* Adaptive Real-Time Poller for Active Jobs, Live Graph Counters & Fleet View */
window.FG_LIVE = (() => {
  const ACTIVE_MS = 1500;
  const IDLE_MS = 6000;

  let enabled = true;
  let timer = null;
  let inflight = false;
  let lastData = null;
  let updatedAt = 0;
  let getJobId = () => null;
  let onData = () => {};

  async function pollNow() {
    if (inflight) return lastData;
    inflight = true;
    try {
      const jid = getJobId();
      const qs = jid ? `?job_id=${encodeURIComponent(jid)}` : "";
      const r = await fetch(`/api/live${qs}`);
      if (r.ok) {
        lastData = await r.json();
        updatedAt = Date.now();
        onData(lastData, getState());
      }
    } catch {
      // keep last known snapshot; retry on next tick
    } finally {
      inflight = false;
      scheduleNext();
    }
    return lastData;
  }

  function scheduleNext() {
    clearTimeout(timer);
    if (!enabled || document.hidden) return;
    const active = Boolean(lastData && (lastData.active_job_ids || []).length > 0);
    timer = setTimeout(pollNow, active ? ACTIVE_MS : IDLE_MS);
  }

  function start(opts) {
    getJobId = opts.getJobId || (() => null);
    onData = opts.onData || (() => {});
    document.addEventListener("visibilitychange", () => {
      if (!document.hidden && enabled) pollNow();
    });
    pollNow();
  }

  function toggle() {
    enabled = !enabled;
    if (enabled) pollNow();
    else clearTimeout(timer);
    onData(lastData, getState());
    return enabled;
  }

  async function cancelJob(jobId) {
    const r = await fetch("/api/live/cancel", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ job_id: jobId }),
    });
    const d = await r.json();
    await pollNow();
    return { ok: r.ok, data: d };
  }

  function getState() {
    return { enabled, updatedAt, activeCount: (lastData?.active_job_ids || []).length };
  }

  return { start, pollNow, toggle, cancelJob, getState, getData: () => lastData };
})();
