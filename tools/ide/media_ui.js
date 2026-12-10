/* Custom dark-theme Audio (waveform + speed + scrub), Video, and Pan/Zoom Image viewers */
window.FG_MEDIA_UI = (() => {
  const { esc } = window.FG_EDITOR;
  const fmtT = (s) => {
    if (!isFinite(s) || s < 0) return "0:00";
    const m = Math.floor(s / 60), sec = Math.floor(s % 60);
    return `${m}:${String(sec).padStart(2, "0")}`;
  };

  function audioHtml(url, meta) {
    return `<div class="mu-audio" data-src="${esc(url)}">
      <div class="mu-wave-wrap"><canvas class="mu-wave" width="420" height="72"></canvas></div>
      <div class="mu-ctrl">
        <button class="mu-btn mu-play" title="Play / Pause">▶</button>
        <span class="mu-time">0:00 / 0:00</span>
        <div class="mu-bar"><div class="mu-bar-fill"></div></div>
        <select class="mu-spd" title="Speed"><option>0.5x</option><option selected>1x</option><option>1.25x</option><option>1.5x</option><option>2x</option></select>
        <button class="mu-btn mu-mute" title="Mute">🔊</button>
        <input class="mu-vol" type="range" min="0" max="1" step="0.05" value="1" />
      </div>
      <div class="mu-meta"><span>${esc(meta?.name || "audio")}</span><span>${esc(meta?.mime || "")}</span></div>
      <audio preload="metadata" src="${esc(url)}"></audio>
    </div>`;
  }

  function videoHtml(url, meta) {
    return `<div class="mu-video" data-src="${esc(url)}">
      <div class="mu-vstage"><video preload="metadata" playsinline src="${esc(url)}"></video><button class="mu-vbig" title="Play">▶</button></div>
      <div class="mu-ctrl">
        <button class="mu-btn mu-play" title="Play / Pause">▶</button>
        <span class="mu-time">0:00 / 0:00</span>
        <div class="mu-bar"><div class="mu-bar-fill"></div></div>
        <select class="mu-spd" title="Speed"><option>0.5x</option><option selected>1x</option><option>1.25x</option><option>1.5x</option><option>2x</option></select>
        <button class="mu-btn mu-mute" title="Mute">🔊</button>
        <button class="mu-btn mu-fs" title="Fullscreen">⛶</button>
      </div>
      <div class="mu-meta"><span>${esc(meta?.name || "video")}</span><span>${esc(meta?.mime || "")}</span></div>
    </div>`;
  }

  function imageHtml(url, meta) {
    return `<div class="mu-imgwrap">
      <div class="mu-imgbar">
        <span class="mu-dim">${esc(meta?.name || "image")}</span>
        <div class="mu-imgacts">
          <button class="mu-btn" data-iz="-">−</button><span class="mu-zoom">100%</span><button class="mu-btn" data-iz="+">+</button>
          <button class="mu-btn" data-iz="fit">Fit</button><button class="mu-btn" data-iz="bg" title="Toggle background">◐</button>
        </div>
      </div>
      <div class="mu-imgstage mu-bg-check"><img class="mu-img" src="${esc(url)}" alt="${esc(meta?.name || "image")}" draggable="false" /></div>
    </div>`;
  }

  function drawWave(canvas, peaks, ratio) {
    const ctx = canvas.getContext("2d"), w = canvas.width, h = canvas.height;
    ctx.clearRect(0, 0, w, h);
    const n = peaks.length, bw = w / n;
    for (let i = 0; i < n; i++) {
      const bh = Math.max(2, peaks[i] * (h - 10));
      ctx.fillStyle = (i / n) <= ratio ? "#60a5fa" : "#334155";
      ctx.fillRect(i * bw, (h - bh) / 2, Math.max(1, bw - 1), bh);
    }
  }

  function wireMedia(root, el, media) {
    const play = root.querySelector(".mu-play"), time = root.querySelector(".mu-time");
    const bar = root.querySelector(".mu-bar"), fill = root.querySelector(".mu-bar-fill");
    const spd = root.querySelector(".mu-spd"), mute = root.querySelector(".mu-mute");
    const vol = root.querySelector(".mu-vol"), wave = root.querySelector(".mu-wave");
    const vbig = root.querySelector(".mu-vbig"), fs = root.querySelector(".mu-fs");
    let peaks = null;
    const sync = () => {
      const d = media.duration || 0, c = media.currentTime || 0, r = d > 0 ? c / d : 0;
      time.textContent = `${fmtT(c)} / ${fmtT(d)}`;
      fill.style.width = `${(r * 100).toFixed(2)}%`;
      play.textContent = media.paused ? "▶" : "❚❚";
      if (vbig) vbig.style.display = media.paused ? "flex" : "none";
      if (wave && peaks) drawWave(wave, peaks, r);
    };
    const toggle = () => { if (media.paused) media.play().catch(() => {}); else media.pause(); };
    play.onclick = toggle;
    if (vbig) { vbig.onclick = toggle; media.onclick = toggle; }
    media.addEventListener("timeupdate", sync);
    media.addEventListener("loadedmetadata", sync);
    media.addEventListener("play", sync);
    media.addEventListener("pause", sync);
    media.addEventListener("ended", sync);
    const seek = (elTarget, ev) => {
      const r = elTarget.getBoundingClientRect();
      const frac = Math.max(0, Math.min(1, (ev.clientX - r.left) / r.width));
      if (isFinite(media.duration)) media.currentTime = frac * media.duration;
    };
    bar.onclick = (e) => seek(bar, e);
    if (wave) {
      wave.onclick = (e) => seek(wave, e);
      fetch(root.dataset.src).then((r) => r.arrayBuffer()).then((buf) => {
        const AC = window.AudioContext || window.webkitAudioContext;
        if (!AC) return;
        const ac = new AC();
        return ac.decodeAudioData(buf).then((ab) => {
          const ch = ab.getChannelData(0), bins = 120, step = Math.max(1, Math.floor(ch.length / bins));
          peaks = [];
          for (let i = 0; i < bins; i++) {
            let mx = 0;
            for (let j = 0; j < step; j++) { const v = Math.abs(ch[i * step + j] || 0); if (v > mx) mx = v; }
            peaks.push(mx);
          }
          ac.close().catch(() => {});
          sync();
        });
      }).catch(() => {});
    }
    spd.onchange = () => { media.playbackRate = parseFloat(spd.value) || 1; };
    mute.onclick = () => { media.muted = !media.muted; mute.textContent = media.muted ? "🔇" : "🔊"; };
    if (vol) vol.oninput = () => { media.volume = Number(vol.value); media.muted = media.volume === 0; mute.textContent = media.muted ? "🔇" : "🔊"; };
    if (fs) fs.onclick = () => { if (media.requestFullscreen) media.requestFullscreen(); };
  }

  function wireImage(wrap) {
    const stage = wrap.querySelector(".mu-imgstage"), img = wrap.querySelector(".mu-img");
    const dim = wrap.querySelector(".mu-dim"), zLbl = wrap.querySelector(".mu-zoom");
    let scale = 1, tx = 0, ty = 0, bgMode = 0;
    const bgs = ["mu-bg-check", "mu-bg-dark", "mu-bg-light"];
    const apply = () => { img.style.transform = `translate(${tx}px, ${ty}px) scale(${scale})`; zLbl.textContent = `${Math.round(scale * 100)}%`; };
    img.onload = () => { if (img.naturalWidth) dim.textContent = `${img.naturalWidth} × ${img.naturalHeight} px`; };
    stage.addEventListener("wheel", (e) => {
      e.preventDefault();
      scale = Math.max(0.1, Math.min(12, scale * Math.exp(-e.deltaY * 0.002)));
      apply();
    }, { passive: false });
    stage.onmousedown = (e) => {
      e.preventDefault();
      const x0 = e.clientX - tx, y0 = e.clientY - ty;
      const mv = (ev) => { tx = ev.clientX - x0; ty = ev.clientY - y0; apply(); };
      const up = () => { window.removeEventListener("mousemove", mv); window.removeEventListener("mouseup", up); };
      window.addEventListener("mousemove", mv); window.addEventListener("mouseup", up);
    };
    wrap.querySelectorAll("[data-iz]").forEach((b) => {
      b.onclick = () => {
        const a = b.dataset.iz;
        if (a === "+") scale = Math.min(12, scale * 1.25);
        else if (a === "-") scale = Math.max(0.1, scale / 1.25);
        else if (a === "fit") { scale = 1; tx = 0; ty = 0; }
        else if (a === "bg") { stage.classList.remove(bgs[bgMode]); bgMode = (bgMode + 1) % bgs.length; stage.classList.add(bgs[bgMode]); return; }
        apply();
      };
    });
  }

  function mount(container) {
    container.querySelectorAll(".mu-audio").forEach((el) => wireMedia(el, el, el.querySelector("audio")));
    container.querySelectorAll(".mu-video").forEach((el) => wireMedia(el, el, el.querySelector("video")));
    container.querySelectorAll(".mu-imgwrap").forEach(wireImage);
  }

  return { audioHtml, videoHtml, imageHtml, mount };
})();
