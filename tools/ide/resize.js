/* Pointer-capture drag resizers with localStorage persistence for all IDE split panels */
window.FG_RESIZE = (() => {
  const KEY = "fg_ide_layout_v1";
  const load = () => { try { return JSON.parse(localStorage.getItem(KEY) || "{}"); } catch { return {}; } };
  const save = (k, v) => { try { const m = load(); m[k] = Math.round(v); localStorage.setItem(KEY, JSON.stringify(m)); } catch {} };
  const get = (k) => { const v = load()[k]; return typeof v === "number" && isFinite(v) ? v : null; };

  function attach(handle, opts) {
    if (!handle || handle.dataset.rBound) return;
    handle.dataset.rBound = "1";
    const { axis, storeKey, min = 80, max = () => 600, getVal, setVal } = opts;
    const saved = storeKey ? get(storeKey) : null;
    if (saved !== null) setVal(Math.max(min, Math.min(typeof max === "function" ? max() : max, saved)));

    handle.addEventListener("pointerdown", (e) => {
      e.preventDefault();
      handle.setPointerCapture(e.pointerId);
      handle.classList.add("dragging");
      document.body.classList.add(axis === "x" ? "resizing-x" : "resizing-y");
      const startPos = axis === "x" ? e.clientX : e.clientY;
      const startVal = getVal();
      const sign = opts.invert ? -1 : 1;
      const onMove = (ev) => {
        const cur = axis === "x" ? ev.clientX : ev.clientY;
        const hi = typeof max === "function" ? max() : max;
        const next = Math.max(min, Math.min(hi, startVal + (cur - startPos) * sign));
        setVal(next);
      };
      const onUp = () => {
        handle.classList.remove("dragging");
        document.body.classList.remove("resizing-x", "resizing-y");
        if (storeKey) save(storeKey, getVal());
        handle.removeEventListener("pointermove", onMove);
        handle.removeEventListener("pointerup", onUp);
        handle.removeEventListener("pointercancel", onUp);
      };
      handle.addEventListener("pointermove", onMove);
      handle.addEventListener("pointerup", onUp);
      handle.addEventListener("pointercancel", onUp);
    });
  }

  function initShell() {
    const wb = document.querySelector(".workbench");
    const sb = document.querySelector(".sidebar");
    const runs = document.querySelector(".runs-pane");
    const bp = document.getElementById("bottomPanel");
    const ctr = document.querySelector(".center");

    attach(document.getElementById("resSide"), {
      axis: "x", storeKey: "sideW", min: 180, max: () => Math.max(260, window.innerWidth - 360),
      getVal: () => sb.getBoundingClientRect().width,
      setVal: (v) => wb.style.setProperty("--side-w", `${v}px`),
    });
    attach(document.getElementById("resRuns"), {
      axis: "y", storeKey: "runsH", min: 100, max: () => Math.max(140, sb.getBoundingClientRect().height - 100),
      getVal: () => runs.getBoundingClientRect().height,
      setVal: (v) => { runs.style.flex = `0 0 ${v}px`; },
    });
    attach(document.getElementById("resBottom"), {
      axis: "y", invert: true, storeKey: "bottomH", min: 100, max: () => Math.max(160, ctr.getBoundingClientRect().height - 120),
      getVal: () => bp.getBoundingClientRect().height,
      setVal: (v) => { bp.style.height = `${v}px`; },
    });
  }

  return { attach, initShell };
})();
