(() => {
  const players = new WeakMap();
  const instances = new Set();
  const AXIS = 24;
  const MAGMA = (() => {
    const stops = [
      [0, 0, 4],
      [29, 17, 71],
      [81, 18, 124],
      [131, 38, 129],
      [183, 55, 121],
      [231, 82, 99],
      [252, 137, 97],
      [254, 196, 136],
      [252, 253, 191],
    ];
    return Array.from({ length: 256 }, (_, i) => {
      const position = (i / 255) * (stops.length - 1),
        low = Math.min(stops.length - 2, Math.floor(position)),
        mix = position - low;
      return [
        ...stops[low].map((value, channel) =>
          Math.round(value + (stops[low + 1][channel] - value) * mix),
        ),
        255,
      ];
    });
  })();
  let activeSource = "audio";
  const cache = new Map();
  const queue = [];
  let context;
  let analyzing = false;
  let sequence = 0;
  const requests = new Map();

  const sourceUrl = (audio) =>
    audio.dataset.source || audio.getAttribute("src");

  function analysisWorker() {
    function fft(real, imag) {
      const n = real.length;
      for (let i = 1, j = 0; i < n; i++) {
        let bit = n >> 1;
        for (; j & bit; bit >>= 1) j ^= bit;
        j ^= bit;
        if (i < j) {
          [real[i], real[j]] = [real[j], real[i]];
          [imag[i], imag[j]] = [imag[j], imag[i]];
        }
      }
      for (let size = 2; size <= n; size <<= 1) {
        const angle = (-2 * Math.PI) / size;
        const stepReal = Math.cos(angle),
          stepImag = Math.sin(angle);
        for (let offset = 0; offset < n; offset += size) {
          let wr = 1,
            wi = 0;
          for (let j = 0; j < size / 2; j++) {
            const a = offset + j,
              b = a + size / 2;
            const tr = wr * real[b] - wi * imag[b];
            const ti = wr * imag[b] + wi * real[b];
            real[b] = real[a] - tr;
            imag[b] = imag[a] - ti;
            real[a] += tr;
            imag[a] += ti;
            const next = wr * stepReal - wi * stepImag;
            wi = wr * stepImag + wi * stepReal;
            wr = next;
          }
        }
      }
    }
    self.onmessage = ({ data }) => {
      try {
        const { id, samples, rate } = data;
        const span = Math.round(rate * 0.025),
          nfft = 2 ** Math.ceil(Math.log2(Math.max(2048, span))),
          bands = 96,
          buckets = 1024;
        const frames = Math.max(
          1,
          Math.min(
            4096,
            Math.max(1200, Math.ceil(samples.length / (rate * 0.01))),
            Math.ceil(samples.length / (rate * 0.002)),
          ),
        );
        const wave = new Float32Array(buckets * 2);
        let peak = 0;
        for (let b = 0; b < buckets; b++) {
          const lo = Math.floor((b * samples.length) / buckets);
          const hi = Math.min(
            samples.length,
            Math.max(lo + 1, Math.floor(((b + 1) * samples.length) / buckets)),
          );
          let min = 0,
            max = 0;
          for (let i = lo; i < hi; i++) {
            min = Math.min(min, samples[i]);
            max = Math.max(max, samples[i]);
          }
          wave[b * 2] = min;
          wave[b * 2 + 1] = max;
          peak = Math.max(peak, -min, max);
        }
        const mel = (hz) => 2595 * Math.log10(1 + hz / 700);
        const hz = (value) => 700 * (10 ** (value / 2595) - 1);
        const maximum = Math.min(8000, rate / 2);
        const edges = Array.from({ length: bands + 2 }, (_, i) =>
          hz((mel(maximum) * i) / (bands + 1)),
        );
        const filters = Array.from({ length: bands }, (_, b) => {
          const weights = [];
          for (
            let k = Math.max(0, Math.floor((edges[b] * nfft) / rate));
            k <= Math.min(nfft / 2, Math.ceil((edges[b + 2] * nfft) / rate));
            k++
          ) {
            const frequency = (k * rate) / nfft;
            const value = Math.max(
              0,
              Math.min(
                (frequency - edges[b]) / (edges[b + 1] - edges[b]),
                (edges[b + 2] - frequency) / (edges[b + 2] - edges[b + 1]),
              ),
            );
            if (value) weights.push([k, value]);
          }
          if (!weights.length)
            weights.push([Math.round((edges[b + 1] * nfft) / rate), 1]);
          const total = weights.reduce((sum, [, value]) => sum + value, 0);
          for (const weight of weights) weight[1] /= total;
          return weights;
        });
        const window = Float64Array.from(
          { length: span },
          (_, i) => 0.5 * (1 - Math.cos((2 * Math.PI * i) / (span - 1))),
        );
        const powers = new Float32Array(frames * bands);
        const real = new Float64Array(nfft),
          imag = new Float64Array(nfft);
        for (let frame = 0; frame < frames; frame++) {
          const center = Math.round(
            (frame * Math.max(0, samples.length - 1)) / Math.max(1, frames - 1),
          );
          real.fill(0);
          imag.fill(0);
          for (let i = 0; i < span; i++)
            real[i] = (samples[center + i - (span >> 1)] || 0) * window[i];
          fft(real, imag);
          for (let band = 0; band < bands; band++) {
            let power = 0;
            for (const [bin, weight] of filters[band])
              power += weight * (real[bin] ** 2 + imag[bin] ** 2);
            powers[frame * bands + band] =
              10 * Math.log10(Math.max(1e-12, power / span ** 2));
          }
        }
        // The loudest 0.1% of cells are clicks and plosives; scaling to them washes out the speech.
        const top =
          Float32Array.from(powers).sort()[
            Math.floor((powers.length - 1) * 0.999)
          ];
        const image = new Uint8Array(powers.length);
        if (top > -119)
          for (let i = 0; i < powers.length; i++)
            image[i] = Math.round(
              255 * Math.max(0, Math.min(1, (powers[i] - top + 70) / 70)),
            );
        self.postMessage(
          {
            id,
            wave,
            peak,
            image,
            frames,
            bands,
            maximum,
            duration: samples.length / rate,
          },
          [wave.buffer, image.buffer],
        );
      } catch (error) {
        self.postMessage({ id: data.id, error: error.message });
      }
    };
  }

  const workerURL = URL.createObjectURL(
    new Blob([`(${analysisWorker.toString()})()`], { type: "text/javascript" }),
  );
  const worker = new Worker(workerURL);
  worker.onmessage = ({ data }) => {
    const pending = requests.get(data.id);
    if (!pending) return;
    requests.delete(data.id);
    data.error ? pending.reject(new Error(data.error)) : pending.resolve(data);
  };
  worker.onerror = (error) => {
    for (const pending of requests.values())
      pending.reject(new Error(error.message));
    requests.clear();
  };
  async function pump() {
    if (analyzing) return;
    analyzing = true;
    while (queue.length) {
      const item = queue.shift();
      try {
        if (item.cancelled || ![...item.users].some((current) => current()))
          throw new DOMException("No longer visible", "AbortError");
        const response = await fetch(item.url);
        if (!response.ok) throw new Error(`Audio HTTP ${response.status}`);
        context ||= new (window.AudioContext || window.webkitAudioContext)();
        const bytes = await response.arrayBuffer();
        // A server without Range support leaves <audio> unseekable; a blob always seeks.
        const blob = URL.createObjectURL(
          new Blob([bytes], {
            type: response.headers.get("content-type") || "audio/wav",
          }),
        );
        const decoded = await context.decodeAudioData(bytes);
        if (item.cancelled || ![...item.users].some((current) => current()))
          throw new DOMException("No longer visible", "AbortError");
        const samples = new Float32Array(decoded.length);
        for (let channel = 0; channel < decoded.numberOfChannels; channel++) {
          const values = decoded.getChannelData(channel);
          for (let i = 0; i < samples.length; i++)
            samples[i] += values[i] / decoded.numberOfChannels;
        }
        const id = ++sequence;
        const result = await new Promise((resolve, reject) => {
          requests.set(id, { resolve, reject });
          worker.postMessage({ id, samples, rate: decoded.sampleRate }, [
            samples.buffer,
          ]);
        });
        result.blob = blob;
        item.ready = true;
        item.users.clear();
        item.resolve(result);
      } catch (error) {
        if (cache.get(item.url) === item) cache.delete(item.url);
        item.reject(error);
      }
    }
    analyzing = false;
  }
  function analyze(url, current) {
    let item = cache.get(url);
    if (item) {
      cache.delete(url);
      cache.set(url, item);
      if (!item.ready) item.users.add(current);
      return item.promise;
    }
    item = { url, users: new Set([current]), ready: false, cancelled: false };
    item.promise = new Promise((resolve, reject) => {
      item.resolve = resolve;
      item.reject = reject;
    });
    cache.set(url, item);
    queue.push(item);
    while (cache.size > 6) {
      const oldest = cache.keys().next().value;
      const evicted = cache.get(oldest);
      if (!evicted.ready && ![...evicted.users].some((valid) => valid()))
        evicted.cancelled = true;
      cache.delete(oldest);
    }
    pump();
    return item.promise;
  }
  const time = (value) =>
    `${Math.floor((value || 0) / 60)}:${((value || 0) % 60).toFixed(1).padStart(4, "0")}`;

  class Player {
    constructor(audio) {
      this.audio = audio;
      this.start = 0;
      this.end = 0;
      this.loop = false;
      this.token = 0;
      this.frame = 0;
      this.root = document.createElement("div");
      this.root.className = "benchmark-player";
      if (audio.id) this.root.dataset.audioId = audio.id;
      this.root.innerHTML = `<div class="player-plots"><canvas class="player-mel" aria-label="Mel spectrogram" role="img"></canvas><canvas class="player-wave" aria-label="Waveform" role="img"></canvas><div class="player-segment"><span class="segment-start" role="slider" tabindex="0" aria-label="Segment start"></span><span class="segment-end" role="slider" tabindex="0" aria-label="Segment end"></span></div><span class="player-cursor"></span></div><div class="player-controls"><div class="player-playback-group"><button type="button" class="player-play" aria-label="Play"></button><div class="player-clock"><span class="player-time">0:00</span><span class="player-clock-divider">/</span><span class="player-duration">0:00</span></div></div><input class="player-seek" type="range" min="0" max="0" step="0.01" value="0" aria-label="Playback position"><div class="player-action-group"><button type="button" class="player-loop" title="Loop" aria-label="Loop selected segment" aria-pressed="false"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" aria-hidden="true"><path d="M4 8h13l-3-3m6 11H7l3 3M20 8v4M4 16v-4"/></svg><span>Loop</span></button><a class="player-download active-download" download aria-label="Download recording" title="Download"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" aria-hidden="true"><path d="M12 3v12m-5-5 5 5 5-5M5 17v4h14v-4"/></svg><span>Download</span></a></div></div><div class="player-selection-info" hidden><span class="player-range"></span><button type="button" class="player-clear" aria-label="Clear selection" title="Clear selection">×</button></div>`;
      audio.classList.add("benchmark-native-audio");
      document.getElementById("player-workspace").append(this.root);
      instances.add(this);
      this.plots = this.root.querySelector(".player-plots");
      this.mel = this.root.querySelector(".player-mel");
      this.wave = this.root.querySelector(".player-wave");
      this.segment = this.root.querySelector(".player-segment");
      this.cursor = this.root.querySelector(".player-cursor");
      this.playButton = this.root.querySelector(".player-play");
      this.loopButton = this.root.querySelector(".player-loop");
      this.seek = this.root.querySelector(".player-seek");
      this.seek.addEventListener("input", () => {
        const target = Number(this.seek.value);
        if (target < this.start || target >= this.end) this.loop = false;
        audio.currentTime = target;
        this.update();
      });
      this.playButton.onclick = () => {
        if (!audio.paused) audio.pause();
        else {
          if (audio.currentTime >= this.duration() - 0.01)
            audio.currentTime = this.start;
          audio.play().catch((error) => this.showError(error));
        }
        this.update();
      };
      this.loopButton.onclick = () => {
        this.loop = !this.loop;
        if (
          this.loop &&
          !audio.paused &&
          (audio.currentTime < this.start || audio.currentTime >= this.end)
        )
          audio.currentTime = this.start;
        this.update();
      };
      this.root.querySelector(".player-clear").onclick = () =>
        this.clearSelection();
      this.plots.addEventListener("dblclick", () => this.clearSelection());
      audio.addEventListener("loadedmetadata", () => {
        if (Number.isFinite(audio.duration)) {
          this.end = audio.duration;
          this.update();
        }
      });
      audio.addEventListener("play", () => {
        activatePlayer(audio.id);
        if (
          this.loop &&
          (audio.currentTime < this.start - 0.03 ||
            audio.currentTime > this.end + 0.03)
        )
          this.loop = false;
        this.tick();
      });
      audio.addEventListener("pause", () => {
        cancelAnimationFrame(this.frame);
        this.frame = 0;
        this.update();
      });
      audio.addEventListener("timeupdate", () => this.update());
      audio.addEventListener("ended", () => {
        if (this.loop) {
          audio.currentTime = this.start;
          audio.play().catch((error) => this.showError(error));
        }
        this.update();
      });
      this.plots.addEventListener("pointerdown", (event) => this.drag(event));
      for (const handle of this.segment.children)
        handle.addEventListener("keydown", (event) => {
          if (
            ![
              "ArrowLeft",
              "ArrowRight",
              "ArrowUp",
              "ArrowDown",
              "Home",
              "End",
            ].includes(event.key)
          )
            return;
          event.preventDefault();
          const step =
            (event.shiftKey ? 0.5 : 0.05) *
            (["ArrowLeft", "ArrowDown"].includes(event.key) ? -1 : 1);
          const startHandle = handle.classList.contains("segment-start");
          const value =
            event.key === "Home"
              ? 0
              : event.key === "End"
                ? this.duration()
                : (startHandle ? this.start : this.end) + step;
          this.setSegment(
            startHandle ? Math.min(value, this.end - 0.02) : this.start,
            startHandle ? this.end : Math.max(value, this.start + 0.02),
          );
        });
      this.resize = new ResizeObserver(() => {
        this.draw();
        this.update();
      });
      this.resize.observe(this.root);
      this.sync();
    }
    clearSelection() {
      this.setSegment(0, this.duration());
      this.update();
    }
    duration() {
      return (
        this.analysis?.duration ||
        (Number.isFinite(this.audio.duration) ? this.audio.duration : 0)
      );
    }
    async sync() {
      const url = sourceUrl(this.audio);
      this.root.hidden =
        this.audio.hidden || !url || activeSource !== this.audio.id;
      if (this.url === url) return;
      this.url = url;
      const token = ++this.token;
      this.words = JSON.parse(this.audio.dataset.words || "[]").filter(
        (word) => Number.isFinite(word.start) && Number.isFinite(word.end),
      );
      this.wordIndex = null;
      this.analysis = null;
      this.spectrogram = null;
      this.start = 0;
      this.end = 0;
      this.loop = false;
      this.loopButton.setAttribute("aria-pressed", "false");
      this.root.dataset.ready = "loading";
      this.draw();
      this.update();
      updateSourceControls();
      if (!url) return;
      try {
        const result = await analyze(
          new URL(url, location.href).href,
          () =>
            this.token === token &&
            this.audio.isConnected &&
            !this.audio.hidden,
        );
        if (this.token !== token) return;
        if (this.audio.paused && !this.audio.currentTime) {
          this.audio.dataset.source = url;
          this.audio.src = result.blob;
        }
        this.analysis = result;
        this.end = result.duration;
        const canvas = document.createElement("canvas");
        canvas.width = result.frames;
        canvas.height = result.bands;
        const ctx = canvas.getContext("2d");
        const image = ctx.createImageData(result.frames, result.bands);
        for (let x = 0; x < result.frames; x++)
          for (let band = 0; band < result.bands; band++) {
            const offset = ((result.bands - 1 - band) * result.frames + x) * 4;
            image.data.set(
              MAGMA[result.image[x * result.bands + band]],
              offset,
            );
          }
        ctx.putImageData(image, 0, 0);
        this.spectrogram = canvas;
        this.root.dataset.ready = "true";
        this.root.dataset.melBands = result.bands;
        this.root.dataset.melFrames = result.frames;
        this.draw();
        this.update();
      } catch (error) {
        if (this.token === token && error.name !== "AbortError")
          this.showError(error);
      }
    }
    showError(error) {
      this.root.dataset.ready = "error";
      this.root.title = error.message;
      this.draw();
    }
    setSegment(start, end) {
      const duration = this.duration();
      if (!duration) return;
      this.start = Math.max(0, Math.min(start, duration - 0.02));
      this.end = Math.max(this.start + 0.02, Math.min(end, duration));
      if (
        this.loop &&
        (this.audio.currentTime < this.start ||
          this.audio.currentTime >= this.end)
      )
        this.audio.currentTime = this.start;
      this.update();
    }
    drag(event) {
      if (!this.duration() || event.button !== 0) return;
      event.preventDefault();
      const rect = this.plots.getBoundingClientRect(),
        width = Math.max(1, rect.width - AXIS);
      const position = (e) =>
        Math.max(0, Math.min(1, (e.clientX - rect.left - AXIS) / width)) *
        this.duration();
      const anchor = position(event);
      const mode = event.target.classList.contains("segment-start")
        ? "start"
        : event.target.classList.contains("segment-end")
          ? "end"
          : "new";
      const originalStart = this.start,
        originalEnd = this.end;
      let moved = false;
      this.plots.setPointerCapture(event.pointerId);
      const move = (e) => {
        if (mode === "new" && !moved && Math.abs(e.clientX - event.clientX) < 4)
          return;
        moved = true;
        const current = position(e);
        if (mode === "start")
          this.setSegment(Math.min(current, originalEnd - 0.02), originalEnd);
        else if (mode === "end")
          this.setSegment(
            originalStart,
            Math.max(current, originalStart + 0.02),
          );
        else
          this.setSegment(
            Math.min(anchor, current),
            Math.max(anchor, current) + 0.02,
          );
      };
      const up = (e) => {
        if (e.type !== "pointercancel") {
          move(e);
          if (mode === "new" && !moved) {
            const target = position(e);
            if (target < this.start || target >= this.end) this.loop = false;
            this.audio.currentTime = target;
          } else this.audio.currentTime = this.start;
          this.update();
        }
        this.plots.removeEventListener("pointermove", move);
        this.plots.removeEventListener("pointerup", up);
        this.plots.removeEventListener("pointercancel", up);
      };
      this.plots.addEventListener("pointermove", move);
      this.plots.addEventListener("pointerup", up);
      this.plots.addEventListener("pointercancel", up);
    }
    tick() {
      cancelAnimationFrame(this.frame);
      if (
        !this.audio.paused &&
        this.loop &&
        this.end &&
        this.audio.currentTime >= this.end - 0.012
      )
        this.audio.currentTime = this.start;
      this.update();
      if (!this.audio.paused)
        this.frame = requestAnimationFrame(() => this.tick());
    }
    update() {
      window.updateTranscriptPlayback?.(
        this.audio.id,
        this.audio.currentTime,
        !this.audio.paused,
      );
      const duration = this.duration();
      // update() runs every frame while playing. Replacing the icon between a press and
      // its release removes the pressed element, and the browser then drops the click.
      const label = this.audio.paused ? "Play" : "Pause";
      if (this.playButton.getAttribute("aria-label") !== label) {
        this.playButton.setAttribute("aria-label", label);
        this.playButton.innerHTML = this.audio.paused
          ? '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M8 5v14l11-7z"/></svg>'
          : '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M7 5h4v14H7zm6 0h4v14h-4z"/></svg>';
      }
      this.loopButton.setAttribute(
        "aria-label",
        this.loop ? "Stop loop" : "Loop selected segment",
      );
      this.loopButton.setAttribute("aria-pressed", String(this.loop));
      this.loopButton.title = this.loop ? "Stop loop" : "Loop selected segment";
      this.root.querySelector(".player-selection-info").hidden =
        !duration || (this.start < 0.01 && this.end >= duration - 0.01);
      this.root.querySelector(".player-time").textContent = time(
        this.audio.currentTime,
      ).split(".")[0];
      this.root.querySelector(".player-duration").textContent =
        time(duration).split(".")[0];
      this.seek.max = String(duration || 0);
      this.seek.value = String(this.audio.currentTime || 0);
      this.seek.disabled = !duration;
      this.seek.style.setProperty(
        "--progress",
        `${duration ? (this.audio.currentTime / duration) * 100 : 0}%`,
      );
      this.seek.setAttribute(
        "aria-valuetext",
        `${time(this.audio.currentTime)} of ${time(duration)}`,
      );
      this.root.querySelector(".player-range").textContent = duration
        ? `${time(this.start)}–${time(this.end)}`
        : "—";
      const plotWidth = Math.max(0, this.plots.clientWidth - AXIS);
      this.segment.style.left = `${AXIS + plotWidth * (duration ? this.start / duration : 0)}px`;
      this.segment.style.width = `${plotWidth * (duration ? (this.end - this.start) / duration : 1)}px`;
      this.cursor.style.left = `${AXIS + Math.min(Math.max(0, plotWidth - 1), plotWidth * (duration ? this.audio.currentTime / duration : 0))}px`;
      this.root.dataset.segmentStart = this.start.toFixed(5);
      this.root.dataset.segmentEnd = this.end.toFixed(5);
      this.root.dataset.loop = String(this.loop);
      for (const handle of this.segment.children) {
        const isStart = handle.classList.contains("segment-start");
        handle.setAttribute(
          "aria-valuemin",
          (isStart ? 0 : this.start + 0.02).toFixed(2),
        );
        handle.setAttribute(
          "aria-valuemax",
          (isStart ? Math.max(0, this.end - 0.02) : duration).toFixed(2),
        );
        handle.setAttribute(
          "aria-valuenow",
          (isStart ? this.start : this.end).toFixed(2),
        );
        handle.setAttribute(
          "aria-valuetext",
          `${(isStart ? this.start : this.end).toFixed(2)} seconds`,
        );
      }
    }
    draw() {
      if (this.root.hidden) return;
      for (const canvas of [this.mel, this.wave]) {
        const bounds = canvas.getBoundingClientRect(),
          scale = devicePixelRatio || 1;
        if (!bounds.width || !bounds.height) continue;
        canvas.width = Math.max(1, Math.round(bounds.width * scale));
        canvas.height = Math.max(1, Math.round(bounds.height * scale));
        const ctx = canvas.getContext("2d");
        ctx.scale(scale, scale);
        const width = bounds.width,
          height = bounds.height;
        ctx.fillStyle = "#f7f7f8";
        ctx.fillRect(0, 0, width, height);
        if (!this.analysis) {
          ctx.fillStyle = "#71717a";
          ctx.font = "11px system-ui";
          if (canvas === this.mel)
            ctx.fillText(
              this.root.dataset.ready === "error"
                ? "Visualization unavailable"
                : "Loading…",
              AXIS + 6,
              Math.max(10, height / 2),
            );
          continue;
        }
        if (canvas === this.mel) {
          ctx.imageSmoothingQuality = "high";
          ctx.drawImage(
            this.spectrogram,
            AXIS,
            0,
            Math.max(1, width - AXIS),
            height,
          );
          ctx.fillStyle = "#71717a";
          ctx.font = "10px system-ui";
          const mel = (hz) => 2595 * Math.log10(1 + hz / 700);
          for (const frequency of [this.analysis.maximum, 4000, 1000, 0]) {
            if (
              frequency > this.analysis.maximum ||
              (height < 55 && frequency === 1000)
            )
              continue;
            const y =
              (1 - mel(frequency) / mel(this.analysis.maximum)) * height;
            ctx.fillText(
              frequency ? `${frequency / 1000}k` : "0",
              2,
              Math.max(10, Math.min(height - 2, y + 3)),
            );
          }
        } else {
          ctx.strokeStyle = "#52525b";
          ctx.lineWidth = 1;
          ctx.beginPath();
          const buckets = this.analysis.wave.length / 2;
          for (let i = 0; i < Math.max(1, width - AXIS); i++) {
            const b = Math.min(
              buckets - 1,
              Math.floor((i * buckets) / Math.max(1, width - AXIS)),
            );
            const multiplier = (height - 8) / 2;
            const center = height / 2;
            const top = center - this.analysis.wave[b * 2 + 1] * multiplier;
            const bottom = center - this.analysis.wave[b * 2] * multiplier;
            ctx.moveTo(i + AXIS, top);
            ctx.lineTo(i + AXIS, Math.max(top + 1, bottom));
          }
          ctx.stroke();
          ctx.fillStyle = "#71717a";
          ctx.font = "10px system-ui";
          ctx.fillText("+1", 2, 10);
          ctx.fillText("0", 8, height / 2 + 3);
          ctx.fillText("−1", 2, height - 2);
        }
      }
    }
  }

  function updateSourceControls() {
    for (const button of document.querySelectorAll("[data-player-source]")) {
      const audio = document.getElementById(button.dataset.playerSource);
      const available =
        audio instanceof HTMLAudioElement &&
        audio.getAttribute("src") &&
        !audio.hidden;
      button.disabled = !available;
      const selected = available && audio.id === activeSource;
      button.setAttribute("aria-pressed", String(Boolean(selected)));
      button.classList.toggle("recording-selected", Boolean(selected));
      button.classList.toggle("active", Boolean(selected));
    }
    for (const link of document.querySelectorAll("[data-download-audio]")) {
      const audio = document.getElementById(link.dataset.downloadAudio);
      const url = audio?.getAttribute("src");
      const available =
        audio instanceof HTMLAudioElement && url && !audio.hidden;
      link.hidden = !available;
      if (!available) {
        link.removeAttribute("href");
        continue;
      }
      link.href = audio.src;
      const extension =
        new URL(sourceUrl(audio), location.href).pathname.match(
          /\.(wav|mp3|flac|ogg|m4a)$/i,
        )?.[1] || "wav";
      link.download =
        ({
          audio: "take-1",
          "other-audio": "take-2",
          "reference-audio": "reference",
        }[audio.id] || "audio") +
        "." +
        extension;
    }
  }
  function activatePlayer(id) {
    const audio = document.getElementById(id);
    if (
      !(audio instanceof HTMLAudioElement) ||
      !audio.getAttribute("src") ||
      audio.hidden
    )
      return;
    activeSource = id;
    for (const player of instances) {
      const selected = player.audio === audio;
      player.root.hidden =
        !selected || player.audio.hidden || !player.audio.getAttribute("src");
      if (!selected) player.audio.pause();
      else {
        player.draw();
        player.update();
      }
    }
    const host = document.getElementById("player-workspace");
    if (host) host.dataset.audioId = id;
    const activeDownload = players
      .get(audio)
      ?.root.querySelector(".active-download");
    if (activeDownload) {
      activeDownload.href = audio.src;
      activeDownload.download =
        ({
          audio: "take-1",
          "other-audio": "take-2",
          "reference-audio": "reference",
        }[id] || "audio") + ".wav";
    }
    updateSourceControls();
  }
  function initializeBenchmarkPlayers() {
    const host = document.getElementById("player-workspace");
    if (!host) return;
    for (const player of instances)
      if (!player.audio.isConnected) {
        ++player.token;
        cancelAnimationFrame(player.frame);
        player.resize.disconnect();
        player.root.remove();
        instances.delete(player);
      }
    for (const audio of document.querySelectorAll("#review audio")) {
      if (!audio.id && audio.closest("#references"))
        audio.id = "reference-audio";
      if (!players.has(audio)) players.set(audio, new Player(audio));
      else players.get(audio).sync();
    }
    const current = document.getElementById(activeSource);
    const candidate =
      current instanceof HTMLAudioElement &&
      current.getAttribute("src") &&
      !current.hidden
        ? current
        : [...document.querySelectorAll("#review audio")].find(
            (audio) => audio.getAttribute("src") && !audio.hidden,
          );
    if (candidate) activatePlayer(candidate.id);
    else updateSourceControls();
  }
  window.initializeBenchmarkPlayers = initializeBenchmarkPlayers;
  window.selectBenchmarkAudio = activatePlayer;
  document.addEventListener("click", (event) => {
    const button = event.target.closest("[data-player-source]");
    if (button && !event.target.closest("a,button,input,select"))
      activatePlayer(button.dataset.playerSource);
  });
  document.addEventListener("keydown", (event) => {
    if (
      (event.key === "Enter" || event.key === " ") &&
      event.target.matches("[data-player-source]")
    ) {
      event.preventDefault();
      activatePlayer(event.target.dataset.playerSource);
    } else if (
      event.code === "Space" &&
      !event.target.closest("input,textarea,select,button,a,[role=button]")
    ) {
      event.preventDefault();
      players.get(document.getElementById(activeSource))?.playButton.click();
    }
  });
  document.addEventListener("keydown", (event) => {
    if (
      event.key === "Escape" &&
      !event.target.closest("input,textarea,select")
    )
      players.get(document.getElementById(activeSource))?.clearSelection();
  });
  initializeBenchmarkPlayers();
  new MutationObserver((mutations) => {
    const changed = mutations.some(
      (mutation) =>
        mutation.target instanceof HTMLAudioElement ||
        (mutation.type === "childList" &&
          [...mutation.addedNodes, ...mutation.removedNodes].some(
            (node) =>
              node.nodeType === 1 &&
              (node.matches?.(
                "audio,[data-player-source],[data-download-audio]",
              ) ||
                node.querySelector?.(
                  "audio,[data-player-source],[data-download-audio]",
                )),
          )),
    );
    if (changed) initializeBenchmarkPlayers();
  }).observe(document.getElementById("review"), {
    subtree: true,
    childList: true,
    attributes: true,
    attributeFilter: ["src", "hidden"],
  });
})();
