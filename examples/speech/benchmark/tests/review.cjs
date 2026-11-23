const assert = require("node:assert/strict");
const fs = require("node:fs/promises");
const path = require("node:path");
const { chromium } = require(process.env.PLAYWRIGHT_MODULE || "playwright");

async function settled(page) {
  await page.waitForFunction(() =>
    document
      .getAnimations()
      .every((animation) => animation.playState !== "running"),
  );
}
async function noScroll(page, label) {
  await settled(page);
  const overflow = await page.evaluate(() => {
    const found = [];
    for (const element of document.querySelectorAll(
      "html, body, main, section, div, article, fieldset, p, pre, aside, .value b",
    )) {
      const box = element.getBoundingClientRect(),
        style = getComputedStyle(element);
      if (
        box.width < 2 ||
        box.height < 2 ||
        style.visibility === "hidden" ||
        element.closest(".sr-only")
      )
        continue;
      const x =
        element.scrollWidth > element.clientWidth + 2 &&
        (style.overflowX !== "visible" || element.matches(".value b"));
      const y =
        element.scrollHeight > element.clientHeight + 2 &&
        style.overflowY !== "visible";
      if (x || y)
        found.push({
          element: element.id || element.className || element.tagName,
          x,
          y,
          client: [element.clientWidth, element.clientHeight],
          content: [element.scrollWidth, element.scrollHeight],
          overflow: [style.overflowX, style.overflowY],
        });
    }
    for (const element of document.querySelectorAll(
      "#text,#asr-transcript,#other-asr-transcript,#reference-asr-transcript",
    )) {
      const box = element.getBoundingClientRect(),
        style = getComputedStyle(element);
      if (element.closest("section[hidden]") || !element.textContent.trim())
        continue;
      if (element.clientHeight + 1 < parseFloat(style.lineHeight))
        found.push({
          element: element.id,
          problem: "Text has no complete visible line",
          height: element.clientHeight,
          lineHeight: style.lineHeight,
        });
    }
    for (const element of document.querySelectorAll(
      ".take-panel .audio-metrics b,.reference-metrics b,.benchmark-player",
    )) {
      const box = element.getBoundingClientRect();
      if (box.width < 2 || box.height < 2 || element.closest("section[hidden]"))
        continue;
      const panel = element.closest(".panel");
      if (!panel) continue;
      const boundary = panel.getBoundingClientRect();
      if (
        box.bottom > boundary.bottom + 2 ||
        box.right > boundary.right + 2 ||
        box.left < boundary.left - 2
      )
        found.push({
          element: element.id || element.className || element.tagName,
          problem: "Content escapes its panel",
          bounds: [box.x, box.y, box.right, box.bottom],
          panel: [boundary.x, boundary.y, boundary.right, boundary.bottom],
        });
    }
    return found;
  });
  assert.deepEqual(
    overflow,
    [],
    `${label}: scrolling or clipped content: ${JSON.stringify(overflow)}`,
  );
  assert.ok(
    await page.evaluate(
      () =>
        document.documentElement.scrollWidth <= innerWidth + 2 &&
        document.documentElement.scrollHeight <= innerHeight + 2,
    ),
    label,
  );
}
async function available(page, id) {
  const button = page.locator(`#${id}`);
  return (
    (await button.count()) > 0 &&
    (await button.isVisible()) &&
    (await button.isEnabled())
  );
}
async function firstPage(page, prefix) {
  for (let i = 0; i < 100 && (await available(page, `${prefix}-prev`)); i++)
    await page.locator(`#${prefix}-prev`).click();
}
async function pages(page, prefix, visit) {
  await firstPage(page, prefix);
  for (let i = 0; i < 100; i++) {
    await visit(i);
    if (!(await available(page, `${prefix}-next`))) return;
    await page.locator(`#${prefix}-next`).click();
  }
  assert.fail(`${prefix} pager did not terminate`);
}
async function screenshot(page, filename, suffix) {
  if (!filename) return;
  await settled(page);
  const ext = path.extname(filename) || ".png";
  await page.screenshot({
    path:
      filename.slice(0, filename.length - path.extname(filename).length) +
      suffix +
      ext,
    fullPage: false,
  });
}
async function textPages(page) {
  assert.equal(
    await page.locator("#text").textContent(),
    await page.evaluate(() => sample().text),
    "the expected text is shown whole",
  );
  const ids = [
    "asr-transcript",
    "other-asr-transcript",
    "reference-asr-transcript",
  ];
  const expected = await page.evaluate(() => ({
    "reference-asr-transcript": referenceTake()?.asr_transcript ?? "Unavailable",
    "asr-transcript": sample().asr_transcript ?? "Unavailable",
    "other-asr-transcript":
      entryTakes(sample())[1]?.asr_transcript ?? "Unavailable",
  }));
  const chunks = Object.fromEntries(ids.map((id) => [id, new Map()]));
  await pages(page, "text", async () => {
    await page.waitForFunction(
      (ids) => ids.every((id) => document.getElementById(id)?.dataset.pages),
      ids,
    );
    const values = await page.evaluate(
      (ids) =>
        ids.map((id) => ({
          id,
          index: document.getElementById(id).dataset.page,
          text: document.getElementById(id).textContent,
        })),
      ids,
    );
    for (const value of values)
      chunks[value.id].set(Number(value.index), value.text);
    await noScroll(page, "Review text page");
  });
  const clean = (value) => String(value).replace(/\s+/g, " ").trim();
  for (const id of ids) {
    const actual = [...chunks[id]]
      .sort((a, b) => a[0] - b[0])
      .map(([, text]) => text)
      .join(" ");
    assert.equal(
      clean(actual),
      clean(expected[id] || "Empty transcript"),
      `${id}: text inaccessible through pagination`,
    );
  }
}
async function recordingColumns(page, label) {
  const boxes = await page
    .locator("#sample-panel > .take-panel")
    .evaluateAll((panels) =>
      panels.map((panel) => {
        const b = panel.getBoundingClientRect();
        return { x: b.x, y: b.y, width: b.width, height: b.height };
      }),
    );
  assert.equal(boxes.length, 2);
  assert.ok(
    Math.abs(boxes[0].y - boxes[1].y) < 2,
    `${label}: take columns misaligned`,
  );
  assert.ok(
    boxes[1].x >= boxes[0].x + boxes[0].width,
    `${label}: take columns overlap`,
  );
  const reference = await page.locator(".expected-panel").boundingBox();
  assert.ok(
    reference.x >= boxes[1].x + boxes[1].width - 1,
    `${label}: reference must be third column`,
  );
  const expected = await page
      .locator("#player-workspace > .expected-text")
      .boundingBox(),
    mel = await page.locator("#player-workspace .player-mel:visible").boundingBox();
  assert.ok(
    expected.y + expected.height <= mel.y + 1,
    `${label}: expected text must be above the spectrogram, in its box`,
  );
  const questions = await page.locator(".questions-column").boundingBox();
  assert.ok(
    questions.y >= reference.y + reference.height - 1,
    `${label}: questions must be below recordings`,
  );
  const asrRows = await page
    .locator("#sample-panel > .take-panel")
    .evaluateAll((panels) =>
      panels.map((panel) => {
        const metrics = panel
            .querySelector(".audio-metrics")
            .getBoundingClientRect(),
          label = panel.querySelector(".asr-label").getBoundingClientRect(),
          text = panel.querySelector(".asr-transcript").getBoundingClientRect(),
          body = panel.querySelector(".panel-body").getBoundingClientRect();
        return {
          metricsBottom: metrics.bottom,
          labelTop: label.top,
          labelBottom: label.bottom,
          textTop: text.top,
          textWidth: text.width,
          bodyWidth: body.width,
        };
      }),
    );
  for (const row of asrRows) {
    assert.ok(
      row.labelTop >= row.metricsBottom - 1 &&
        row.textTop >= row.labelBottom - 1,
      `${label}: ASR label/transcript not below metrics ${JSON.stringify(row)}`,
    );
    assert.ok(
      row.textWidth >= row.bodyWidth - 24,
      `${label}: ASR not fullwidth ${JSON.stringify(row)}`,
    );
  }
}
async function playerChecks(page) {
  const workspace = page.locator("#player-workspace");
  await workspace.waitFor();
  const player = workspace.locator(
    '.benchmark-player[data-audio-id="audio"]:visible',
  );
  await player.waitFor();
  await page.waitForFunction(
    () =>
      document.querySelector('.benchmark-player[data-audio-id="audio"]')
        ?.dataset.ready === "true",
    null,
    { timeout: 30000 },
  );
  assert.equal(await workspace.locator(".benchmark-player:visible").count(), 1);
  assert.equal(await workspace.locator(".player-play:visible").count(), 1);
  const playShape = await workspace
    .locator(".player-play:visible")
    .evaluate((button) => {
      const b = button.getBoundingClientRect();
      return {
        width: b.width,
        height: b.height,
        radius: getComputedStyle(button).borderRadius,
      };
    });
  assert.ok(
    Math.abs(playShape.width - playShape.height) < 2 &&
      parseFloat(playShape.radius) >= playShape.width / 2,
    `Play/Pause is not circular: ${JSON.stringify(playShape)}`,
  );

  assert.equal(
    await workspace.locator(".player-stop,.player-reset").count(),
    0,
  );
  assert.equal(
    await workspace.getByRole("button", { name: "Stop", exact: true }).count(),
    0,
  );
  const mel = await player.locator(".player-mel").boundingBox(),
    wave = await player.locator(".player-wave").boundingBox();
  assert.ok(
    mel && wave && mel.y + mel.height <= wave.y + 2,
    "Mel must be above waveform",
  );
  assert.ok(
    mel.height >= 60 && wave.height >= 40,
    `Shared visualization is too small: ${JSON.stringify({ mel, wave })}`,
  );
  assert.ok(
    await player.locator(".player-mel").evaluate((canvas) => {
      const pixels = canvas
        .getContext("2d")
        .getImageData(0, 0, canvas.width, canvas.height).data;
      const values = new Set();
      for (let i = 0; i < pixels.length; i += 92) values.add(pixels[i]);
      return values.size > 3;
    }),
    "Mel visualization is empty",
  );
  await page.mouse.move(wave.x + wave.width * 0.2, wave.y + wave.height / 2);
  await page.mouse.down();
  await page.mouse.move(wave.x + wave.width * 0.6, wave.y + wave.height / 2, {
    steps: 8,
  });
  await page.mouse.up();
  const segment = await player.evaluate((el) => ({
    start: Number(el.dataset.segmentStart),
    end: Number(el.dataset.segmentEnd),
  }));
  const duration = await page
    .locator("#audio")
    .evaluate((audio) => audio.duration);
  assert.ok(
    segment.start > 0 && segment.end > segment.start && segment.end < duration,
    JSON.stringify({ segment, duration }),
  );
  const loop = player.locator(".player-loop");
  await loop.click();
  await player.getByRole("button", { name: "Play", exact: true }).click();
  assert.equal(await loop.getAttribute("aria-pressed"), "true");
  await page.waitForFunction(() => !document.getElementById("audio").paused);
  await page.locator("#audio").evaluate((audio, end) => {
    audio.currentTime = end - 0.01;
  }, segment.end);
  await page.waitForFunction(
    (start) => document.getElementById("audio").currentTime < start + 0.09,
    segment.start,
    { timeout: 5000 },
  );
  await loop.click();
  assert.equal(await loop.getAttribute("aria-pressed"), "false");
  // A press held across animation frames, as a hand does it.
  await player.getByRole("button", { name: "Pause", exact: true }).hover();
  await page.mouse.down();
  await page.evaluate(
    () =>
      new Promise((done) =>
        requestAnimationFrame(() => requestAnimationFrame(done)),
      ),
  );
  await page.mouse.up();
  assert.equal(
    await page.locator("#audio").evaluate((audio) => audio.paused),
    true,
    "Pause pressed during playback must stop it",
  );
  await page.mouse.click(wave.x + wave.width * 0.1, wave.y + wave.height / 2);
  const sought = await player.evaluate((el) => ({
    start: Number(el.dataset.segmentStart),
    end: Number(el.dataset.segmentEnd),
    time: document.getElementById("audio").currentTime,
  }));
  assert.equal(sought.start, segment.start);
  assert.equal(sought.end, segment.end);
  assert.ok(
    sought.time < segment.start,
    "A waveform click should seek without replacing the selection",
  );
  await player.getByRole("button", { name: "Play", exact: true }).click();
  await player.getByRole("button", { name: "Pause", exact: true }).waitFor();
  await player.getByRole("button", { name: "Pause", exact: true }).click();
  assert.equal(
    await page.locator("#audio").evaluate((audio) => audio.paused),
    true,
  );
  await player.getByRole("button", { name: "Play", exact: true }).click();
  let previousSource = "audio";
  // A built-in voice has no reference recording: its card says so and holds no player.
  const builtIn = await page.locator("#references .built-in-voice").count();
  if (builtIn) {
    assert.equal(await page.locator("#references").innerText(), "Built-in voice");
    assert.equal(await page.locator("#reference-audio").count(), 0);
  }
  for (const id of builtIn
    ? ["other-audio", "audio"]
    : ["other-audio", "reference-audio", "audio"]) {
    await page.locator(`[data-player-source="${id}"]`).click();
    await page.waitForFunction((id) => {
      const selected = [
        ...document.querySelectorAll("#player-workspace .benchmark-player"),
      ].filter((el) => !el.hidden && getComputedStyle(el).display !== "none");
      return selected.length === 1 && selected[0].dataset.audioId === id;
    }, id);
    assert.equal(
      await workspace.locator(".benchmark-player:visible").count(),
      1,
    );
    assert.equal(
      await page
        .locator(`#${previousSource}`)
        .evaluate((audio) => audio.paused),
      true,
      "Switching source must pause the previous recording",
    );
    previousSource = id;

    const source = await page
      .locator(`#${id}`)
      .evaluate((audio) => audio.currentSrc || audio.src);
    const link = page.locator(
      `#player-workspace .benchmark-player:visible .active-download`,
    );
    assert.equal(
      await link
        .getAttribute("href")
        .then((value) => new URL(value, page.url()).href),
      source,
    );
    const downloadPromise = page.waitForEvent("download");
    await link.click();
    const download = await downloadPromise;
    const contents = await fs.readFile(await download.path());
    assert.ok(contents.length > 44, `Empty audio download: ${id}`);
  }
}

(async () => {
  const browser = await chromium.launch({
    headless: true,
    executablePath: process.env.CHROMIUM_EXECUTABLE,
    args: ["--no-sandbox"],
  });
  try {
    const page = await browser.newPage({
        viewport: { width: 1280, height: 800 },
      }),
      errors = [];
    page.on("pageerror", (error) => errors.push(error.message));
    await page.goto(process.argv[2]);
    const data = await page.locator("#benchmark-data").evaluate((el) => {
      const d = JSON.parse(el.textContent);
      return {
        voices: d.voice_ranking.map((v) => v.voice),
        labels: Object.keys(d.labels),
        comparisons: d.model_comparison?.length || 0,
      };
    });
    assert.equal(
      await page.locator("[data-rank],.rank-label,#no-remaining").count(),
      0,
    );
    assert.equal(await page.locator("#quality,[data-rating]").count(), 0);
    assert.equal(
      await page
        .locator(
          "#run-counts,#overall-progress,#answer-progress,#results-progress",
        )
        .count(),
      0,
    );
    assert.equal(
      await page.locator("#review-title,#review-progress,#progress").count(),
      0,
    );
    await page.locator("[data-review]").first().click();
    assert.equal(await page.locator("#review audio").count(), 3);
    assert.equal(
      await page.evaluate(() => Object.keys(saved.reviewed || {}).length),
      0,
    );
    const no = page.locator(
      '[data-entry-check="bad_speed"][data-value="true"]',
    );
    assert.equal(await no.textContent(), "No");
    const automatic = await page.evaluate(() =>
      entryTakes(sample())
        .filter((take) => take.status === "ok")
        .every((take) => take.criteria.bad_speed.failed === true),
    );
    assert.equal(await no.getAttribute("aria-pressed"), String(automatic));
    assert.ok(
      await page.evaluate(() =>
        Object.values(saved.reviews).every(
          (review) => !Object.keys(review).length,
        ),
      ),
      "Automatic answers must not be stored as the reviewer's",
    );
    if (!automatic) await no.click();
    const red = await no.evaluate((el) =>
      getComputedStyle(el)
        .backgroundColor.match(/\d+/g)
        .slice(0, 3)
        .map(Number),
    );
    assert.ok(
      red[0] > red[1] * 1.3 && red[0] > red[2] * 1.3,
      `No must be red: ${red}`,
    );
    await no.click();
    assert.equal(await no.getAttribute("aria-pressed"), "false");
    await no.click();
    assert.equal(await no.getAttribute("aria-pressed"), "true");
    const yes = page.locator(
      '[data-entry-check="bad_speed"][data-value="false"]',
    );
    assert.equal(await yes.textContent(), "Yes");
    await yes.click();
    await settled(page);
    const green = await yes.evaluate((el) =>
      getComputedStyle(el)
        .backgroundColor.match(/\d+/g)
        .slice(0, 3)
        .map(Number),
    );
    assert.ok(
      green[1] > green[0] * 1.2 && green[1] > green[2] * 1.1,
      `Yes must be green: ${green}`,
    );
    const takes = await page.evaluate(() =>
      entryTakes(sample()).map((t) => t.id),
    );
    assert.ok(
      await page.evaluate(
        (ids) =>
          ids.every(
            (id) =>
              saved.reviews[id].bad_speed === false && !saved.reviewed[id],
          ),
        takes,
      ),
    );
    await recordingColumns(page, "Initial review");
    await playerChecks(page);
    await page.locator("#next").click();
    assert.ok(
      await page.evaluate(
        (ids) => ids.every((id) => saved.reviewed[id] === true),
        takes,
      ),
    );
    const caseBefore = await page.evaluate(() =>
      sample().case_id.split(":").slice(1).join(":"),
    );
    const voices = await page
      .locator("#voice option")
      .evaluateAll((options) => options.map((o) => o.value));
    const currentVoice = await page.locator("#voice").inputValue();
    if (voices.length > 1)
      await page
        .locator("#voice")
        .selectOption(voices.find((id) => id !== currentVoice));
    assert.equal(
      await page.evaluate(() => sample().case_id.split(":").slice(1).join(":")),
      caseBefore,
    );
    await page.reload();
    assert.equal(
      await page.evaluate(() => sample().case_id.split(":").slice(1).join(":")),
      caseBefore,
    );
    assert.ok(
      await page.evaluate(
        (ids) => ids.every((id) => saved.reviewed[id] === true),
        takes,
      ),
    );
    const downloadPromise = page.waitForEvent("download");
    await page.locator("#export").click();
    const download = await downloadPromise,
      exported = JSON.parse(await fs.readFile(await download.path(), "utf8"));
    // The file holds the marked takes only, each with its answers, and misses no stored mark.
    assert.ok(!Object.hasOwn(exported, "samples"));
    assert.ok(!Object.hasOwn(exported, "manual_voice_ranking"));
    const exportedTakes = new Map(exported.takes.map((take) => [take.id, take]));
    assert.ok(takes.every((id) => exportedTakes.get(id)?.confirmed === true));
    const stored = await page.evaluate(() => saved.reviews);
    for (const [id, review] of Object.entries(stored))
      for (const [check, value] of Object.entries(review))
        if (typeof value === "boolean")
          assert.equal(
            (exportedTakes.get(id)?.answers ?? exported.unmatched[id]?.review)[check],
            value,
            `${id} ${check} is not in the export`,
          );
    assert.deepEqual(exported.summary.missing, []);
    assert.equal(exported.summary.takes_exported, exported.takes.length);
    assert.equal(
      exported.review_answer_convention,
      "true = problem; false = passes",
    );

    for (const viewport of [
      { width: 1280, height: 800 },
      { width: 1280, height: 650 },
      { width: 390, height: 844 },
      { width: 390, height: 650 },
    ]) {
      await page.setViewportSize(viewport);
      const size = `${viewport.width}x${viewport.height}`;
      await page.locator('[data-screen="ranking"]').click();
      // The Voices view scrolls: every voice has a card, and its end comes into view.
      const voices = await page.evaluate(() => {
        const view = document.querySelector("#ranking");
        const cards = [...view.querySelectorAll("[data-select-voice]")];
        view.scrollTop = view.scrollHeight;
        const last = view.lastElementChild.getBoundingClientRect(),
          box = view.getBoundingClientRect();
        return {
          ids: cards.map((c) => c.dataset.selectVoice),
          reached: last.bottom <= box.bottom + 1,
          cardsFirst:
            cards[0].getBoundingClientRect().top <
            view.querySelector("#summary-models").getBoundingClientRect().top,
          fixed:
            document.documentElement.scrollHeight <= innerHeight + 2 &&
            document.documentElement.scrollWidth <= innerWidth + 2,
        };
      });
      assert.deepEqual(
        [...voices.ids].sort(),
        [...data.voices].sort(),
        `Unreachable voices ${size}`,
      );
      // A column heading sorts the comparison; a second click reverses it. The narrow
      // layout shows each row as a card, without headings.
      if (viewport.width > 390) {
        const sorted = async () =>
          page
            .locator("#summary-models tbody tr")
            .evaluateAll((rows) => rows.map((r) => parseFloat(r.children[3].textContent)));
        await page.locator('#summary-models [data-sort="3"]').click();
        let wer = await sorted();
        assert.deepEqual(wer, [...wer].sort((a, b) => a - b), `WER ascending ${size}`);
        await page.locator('#summary-models [data-sort="3"]').click();
        wer = await sorted();
        assert.deepEqual(wer, [...wer].sort((a, b) => b - a), `WER descending ${size}`);
      }
      assert.ok(voices.reached, `Voices ${size}: the end of the view is out of reach`);
      assert.ok(voices.cardsFirst, `Voices ${size}: the cards are not above the comparison`);
      assert.ok(voices.fixed, `Voices ${size}: the document scrolls`);
      await screenshot(page, process.argv[3], `-voices-${size}`);
      await page.locator('[data-screen="results"]').click();
      assert.equal(
        await page
          .locator("#results audio,#results select,#results [data-entry-check]")
          .count(),
        0,
      );
      for (const selection of [null, "__all__"]) {
        if (selection) await page.selectOption("#voice", selection);
        const rows = await page
          .locator("#results .summary-row[data-check-id]")
          .evaluateAll((rows) =>
            rows.map((row) => {
              const box = row.getBoundingClientRect(),
                inner = [...row.querySelectorAll("span, button")].map((e) =>
                  e.getBoundingClientRect(),
                );
              return {
                id: row.dataset.checkId,
                top: box.top,
                bottom: box.bottom,
                contained: inner.every(
                  (e) =>
                    e.top >= box.top - 1 &&
                    e.bottom <= box.bottom + 1 &&
                    e.left >= box.left - 1 &&
                    e.right <= box.right + 1,
                ),
              };
            }),
          );
        assert.deepEqual(
          rows.map((row) => row.id).sort(),
          [...data.labels].sort(),
          `Missing criteria ${size}`,
        );
        for (const [i, row] of rows.entries()) {
          assert.ok(row.contained, `Summary ${size}: ${row.id} overflows`);
          if (i)
            assert.ok(
              row.top >= rows[i - 1].bottom - 1,
              `Summary ${size}: ${row.id} overlaps`,
            );
        }
        assert.ok(
          await page.evaluate(
            () => document.documentElement.scrollWidth <= innerWidth + 2,
          ),
          `Summary ${size}: horizontal scroll`,
        );
      }
      await page.locator("[data-open-voice]").first().click();
      assert.notEqual(await page.locator("#voice").inputValue(), "__all__");
      await screenshot(page, process.argv[3], `-summary-${size}`);
      const long = await page.evaluate(() => {
        const clip = data.samples.find(
          (s) =>
            s.status === "ok" &&
            s.case_id.includes("length_500") &&
            entryTakes(s).every((t) => t.status === "ok"),
        );
        return clip
          ? { voice: clip.speaker, case_id: clip.case_id, seed: clip.seed }
          : null;
      });
      if (long) {
        const url = new URL(page.url());
        url.search = "";
        url.searchParams.set("screen", "review");
        for (const [k, v] of Object.entries(long)) url.searchParams.set(k, v);
        await page.goto(url.toString());
      } else await page.locator('[data-screen="review"]').click();
      await settled(page);
      await recordingColumns(page, size);
      const visibleQuestions = new Set();
      await pages(page, "checks", async () => {
        for (const id of await page
          .locator("#checks .check:visible")
          .evaluateAll((checks) => checks.map((c) => c.dataset.checkId)))
          visibleQuestions.add(id);
        await noScroll(page, `Review checks ${size}`);
      });
      assert.deepEqual(
        [...visibleQuestions].sort(),
        [...data.labels].sort(),
        `Unreachable questions ${size}`,
      );
      await textPages(page);
      await screenshot(page, process.argv[3], `-review-${size}`);
    }

    await page.setViewportSize({ width: 1280, height: 800 });
    await page.locator('[data-screen="ranking"]').click();
    await page.locator('[data-language="all"]').click();
    if (data.comparisons) {
      // Merged languages: one row per model and mode, counts summed, means and the score
      // weighted by their takes.
      const expected = await page.evaluate(() => {
        const first = data.model_comparison[0],
          rows = data.model_comparison.filter(
            (r) => r.model === first.model && r.mode === first.mode,
          ),
          sum = (k) => rows.reduce((n, r) => n + r[k], 0),
          wer = rows.reduce((n, r) => n + r.wer * r.takes, 0) / sum("takes"),
          score = rows.reduce((n, r) => n + r.score * r.takes, 0) / sum("takes");
        return {
          models: new Set(data.model_comparison.map((r) => r.model + " " + r.mode)).size,
          cloning: data.model_comparison.filter((r) => r.mode === "clone").length,
          model: rows[0].model,
          mode: { clone: "Cloning", "built-in": "Built-in voices" }[first.mode],
          score: `${(score * 100).toFixed(1)}%`,
          broken: `(${sum("broken")}/${sum("takes")})`,
          language: [...new Set(rows.map((r) => r.language.toUpperCase()))]
            .sort()
            .join("+"),
          wer: `${(wer * 100).toFixed(1)}%`,
          passed: `(${sum("passed")}/${sum("evaluated")})`,
        };
      });
      await page.locator('#summary-models [data-merged="true"]').focus();
      await page.keyboard.press("Enter");
      const merged = await page
        .locator("#summary-models tbody tr")
        .evaluateAll((rows) =>
          rows.map((r) => [...r.children].map((c) => c.textContent)),
        );
      assert.equal(merged.length, expected.models, "Merged rows");
      const row = merged.find((r) => r[0] === expected.model && r[2] === expected.mode);
      assert.deepEqual(
        [row[1], row[3], row[8], row[9].split(" ")[1], row[10].split(" ")[1]],
        [expected.language, expected.wer, expected.score, expected.broken, expected.passed],
        "Merged cells",
      );
      await page.locator('[data-language="en"]').click();
      assert.equal(
        await page.locator("#summary-models [data-merged]:disabled").count(),
        2,
        "A language filter leaves nothing to merge",
      );
      await page.locator('[data-language="all"]').click();
      await page.locator('#summary-models [data-merged="false"]').click();
      assert.equal(
        await page.locator("#summary-models tbody tr").count(),
        data.comparisons,
      );
      // The voices switch filters both tables; a built-in voice's row has no similarity.
      await page.locator('#summary-models [data-mode="clone"]').click();
      assert.equal(
        await page.locator("#summary-models tbody tr").count(),
        expected.cloning,
        "Cloning rows",
      );
      await page.locator('#summary-models [data-mode="built-in"]').click();
      for (const table of ["#summary-models", "#summary-voices"]) {
        const cells = await page
          .locator(`${table} tbody tr`)
          .evaluateAll((rows) =>
            rows.map((r) =>
              [...r.children]
                .filter((c) => ["Mode", "Sim"].includes(c.dataset.label))
                .map((c) => c.textContent),
            ),
          );
        assert.ok(
          cells.every(([mode, sim]) => mode === "Built-in voices" && sim === ""),
          `Built-in rows of ${table}`,
        );
      }
      await page.locator('#summary-models [data-mode="both"]').click();
      assert.equal(
        await page.locator("#summary-models tbody tr").count(),
        data.comparisons,
      );
    }
    // A voice's row of this page's model opens Review at that voice's first entry,
    // whatever the order of the table; the model's own row stays on the page.
    const ownRows = page.locator("#summary-voices tbody a[data-open-here]");
    if (await ownRows.count()) {
      await page.locator('#summary-voices [data-sort="1"]').click();
      await page.locator('#summary-voices [data-sort="1"]').click();
      const opened = await ownRows.last().getAttribute("data-open-here");
      await page.evaluate(() => (index = 1));
      await ownRows.last().focus();
      await page.keyboard.press("Enter");
      await page.locator("#review:visible").waitFor();
      assert.deepEqual(
        await page.evaluate(() => [voice, index, $("voice").value]),
        [opened, 0, opened],
        "A voice's row opens its first entry",
      );
      await page.locator('[data-screen="ranking"]').click();
      await page.locator("#summary-models tbody a[data-open-here]").first().click();
      assert.ok(await page.locator("#ranking").isVisible());
    }
    const otherRow = page.locator(
      "#summary-voices tbody a:not([data-open-here])",
    );
    if (process.env.CHECK_MODEL_SWITCH && (await otherRow.count())) {
      const here = page.url(),
        href = new URL(await otherRow.first().getAttribute("href"), here);
      await Promise.all([page.waitForEvent("load"), otherRow.first().click()]);
      await page.locator("#review:visible").waitFor();
      assert.equal(new URL(page.url()).pathname, href.pathname);
      assert.deepEqual(
        await page.evaluate(() => [voice, index, $("model-switch").value === currentModel]),
        [href.searchParams.get("voice"), 0, true],
        "Another model's voice row opens its first entry",
      );
      await page.goto(here);
      const otherModel = page.locator(
        "#summary-models tbody a:not([data-open-here])",
      );
      await Promise.all([page.waitForEvent("load"), otherModel.first().click()]);
      await page.locator("#ranking:visible").waitFor();
      assert.notEqual(new URL(page.url()).pathname, new URL(here).pathname);
      await page.goto(here);
    }
    await page.setViewportSize({ width: 390, height: 650 });
    await page.locator('[data-screen="review"]').click();
    if (
      process.env.CHECK_MODEL_SWITCH &&
      (await page.locator("#model-switch option:not(:disabled)").count()) > 1
    ) {
      const before = await page.evaluate(() =>
        sample().case_id.split(":").slice(1).join(":"),
      );
      const current = await page.locator("#model-switch").inputValue();
      const next = await page
        .locator("#model-switch option:not(:disabled)")
        .evaluateAll(
          (options, current) => options.find((o) => o.value !== current).value,
          current,
        );
      await Promise.all([
        page.waitForEvent("load"),
        page.locator("#model-switch").selectOption(next),
      ]);
      await page.locator("#review:visible").waitFor();
      assert.equal(
        await page.evaluate(() =>
          sample().case_id.split(":").slice(1).join(":"),
        ),
        before,
      );
      await noScroll(page, "Model switch");
    }
    const migration = await page.evaluate(() => {
      const clip = data.samples.find(
        (s) =>
          s.status === "ok" && entryTakes(s).every((t) => t.status === "ok"),
      );
      const takes = entryTakes(clip);
      const reviews = Object.fromEntries(
        takes.map((t) => [
          t.id,
          {
            ...Object.fromEntries(Object.keys(labels).map((k) => [k, false])),
            bad_speed: true,
            notes: "Existing review",
          },
        ]),
      );
      const url = new URL(location.href);
      url.search = "";
      url.searchParams.set("screen", "review");
      url.searchParams.set("voice", clip.speaker);
      url.searchParams.set("case_id", clip.case_id);
      url.searchParams.set("seed", clip.seed);
      return {
        key,
        url: url.toString(),
        ids: takes.map((t) => t.id),
        state: { voice: clip.speaker, reviews, ranks: { [clip.speaker]: 1 } },
      };
    });
    const legacyContext = await browser.newContext({
      viewport: { width: 1280, height: 800 },
    });
    await legacyContext.addInitScript(
      ({ key, state }) => localStorage.setItem(key, JSON.stringify(state)),
      migration,
    );
    const legacyPage = await legacyContext.newPage();
    legacyPage.on("pageerror", (error) => errors.push(error.message));
    await legacyPage.goto(migration.url);
    await legacyPage.locator("#checks .check").first().waitFor();
    assert.ok(
      await legacyPage.evaluate(
        (ids) =>
          ids.every(
            (id) =>
              saved.reviewed[id] === true &&
              saved.reviews[id].wrong_speaker === false &&
              saved.reviews[id].bad_speed === true &&
              saved.reviews[id].notes === "Existing review",
          ),
        migration.ids,
      ),
      "Existing review meaning or completion changed",
    );
    assert.equal(
      await legacyPage
        .locator('[data-entry-check="bad_speed"][data-value="true"]')
        .getAttribute("aria-pressed"),
      "true",
    );
    assert.equal(
      await legacyPage
        .locator('[data-entry-check="wrong_speaker"][data-value="false"]')
        .getAttribute("aria-pressed"),
      "true",
    );
    await legacyPage
      .locator('[data-entry-check="wrong_speaker"][data-value="true"]')
      .click();
    assert.ok(
      await legacyPage.evaluate(
        (ids) => ids.every((id) => !saved.reviewed[id]),
        migration.ids,
      ),
      "Editing a confirmed review must require confirmation again",
    );
    await noScroll(legacyPage, "Existing review migration");
    await legacyContext.close();
    assert.deepEqual(errors, []);
    console.log(
      "No-scroll pagination, reversed reviews, confirmations, persistence, export and segment-player checks passed",
    );
    await page.close();
  } finally {
    await browser.close();
  }
})().catch((error) => {
  console.error(error);
  process.exit(1);
});
