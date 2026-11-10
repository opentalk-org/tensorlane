const assert = require("node:assert/strict");
const { chromium } = require(process.env.PLAYWRIGHT_MODULE || "playwright");

(async () => {
  const browser = await chromium.launch({
    headless: true,
    executablePath: process.env.CHROMIUM_EXECUTABLE,
    args: ["--no-sandbox"],
  });
  const page = await browser.newPage({
    viewport: { width: 1280, height: 800 },
  });
  const errors = [];
  page.on("pageerror", (error) => errors.push(error.message));
  await page.goto(process.argv[2]);
  await page.locator(".voice-card").first().waitFor();
  assert.equal(await page.locator("nav [data-screen]").count(), 3);
  assert.equal(await page.locator("#model-switch").count(), 1);
  assert.equal(await page.locator("#voice").count(), 1);
  await page.locator("[data-rank]").first().selectOption("1");
  await page.reload();
  assert.equal(await page.locator("[data-rank]").first().inputValue(), "1");
  await page.locator("[data-review]").first().click();
  assert.equal(await page.locator("#review audio").count(), 3);
  const count = await page.locator("#sample-timeline button").count();
  assert.ok(count > 1);
  const yes = page.locator('[data-entry-check="bad_speed"][data-value="true"]');
  await yes.click();
  assert.equal(await yes.getAttribute("aria-pressed"), "true");
  await yes.click();
  assert.equal(await yes.getAttribute("aria-pressed"), "false");
  await page
    .locator("#sample-timeline button")
    .nth(Math.min(7, count - 1))
    .click();
  const category = await page.locator("#review-title").textContent();
  const voices = await page
    .locator("#voice option")
    .evaluateAll((options) => options.map((option) => option.value));
  if (voices.length > 1) await page.locator("#voice").selectOption(voices[1]);
  assert.equal(await page.locator("#review-title").textContent(), category);
  await page.locator("#no-remaining").click();
  await page.reload();
  assert.equal(await page.locator("#review-title").textContent(), category);
  assert.equal(
    await page
      .locator('[data-entry-check="bad_speed"][data-value="false"]')
      .getAttribute("aria-pressed"),
    "true",
  );
  const bounds = await page.evaluate(() => ({
    height: innerHeight,
    body: document.documentElement.scrollHeight,
    width: innerWidth,
    scrollWidth: document.documentElement.scrollWidth,
    next: document.getElementById("next").getBoundingClientRect().bottom,
  }));
  assert.ok(bounds.body <= bounds.height + 1, JSON.stringify(bounds));
  assert.ok(bounds.scrollWidth <= bounds.width, JSON.stringify(bounds));
  assert.ok(bounds.next <= bounds.height, JSON.stringify(bounds));
  const downloadPromise = page.waitForEvent("download");
  await page.locator("#export").click();
  const download = await downloadPromise;
  const exported = JSON.parse(
    await require("node:fs/promises").readFile(await download.path(), "utf8"),
  );
  assert.ok(Object.keys(exported.human_reviews).length > 0);
  assert.ok(Object.values(exported.manual_voice_ranking).includes(1));
  await page.locator("#audio").evaluate(async (player) => {
    await player.play();
  });
  await page.locator('[data-screen="results"]').click();
  assert.equal(await page.locator("#results audio").count(), 0);
  assert.equal(await page.locator("#results select").count(), 0);
  assert.equal(await page.locator("#results [data-entry-check]").count(), 0);
  assert.equal(
    await page.locator("#audio").evaluate((player) => player.paused),
    true,
  );
  const flagged = page.locator("[data-open-entry]");
  if (await flagged.count()) {
    await flagged.first().click();
    assert.equal(await page.locator("#review").isVisible(), true);
  } else await page.locator('[data-screen="review"]').click();
  const modelChoices = await page
    .locator("#model-switch option:not(:disabled)")
    .count();
  if (modelChoices > 1 && process.env.CHECK_MODEL_SWITCH) {
    const before = await page.evaluate(() =>
      new URL(location.href).searchParams
        .get("case_id")
        .split(":")
        .slice(1)
        .join(":"),
    );
    const currentModel = await page.locator("#model-switch").inputValue();
    const nextModel = await page
      .locator("#model-switch option:not(:disabled)")
      .evaluateAll(
        (options, current) =>
          options.find((option) => option.value !== current).value,
        currentModel,
      );
    await Promise.all([
      page.waitForEvent("load"),
      page.locator("#model-switch").selectOption(nextModel),
    ]);
    await page.locator("#review:visible").waitFor();
    const after = await page.evaluate(() =>
      new URL(location.href).searchParams
        .get("case_id")
        .split(":")
        .slice(1)
        .join(":"),
    );
    assert.equal(after, before);
  }
  await page.waitForFunction(() =>
    document
      .getAnimations()
      .every((animation) => animation.playState !== "running"),
  );
  if (process.argv[3])
    await page.screenshot({ path: process.argv[3], fullPage: true });
  await page.setViewportSize({ width: 1280, height: 650 });
  assert.ok(
    await page.evaluate(
      () =>
        document.getElementById("next").getBoundingClientRect().bottom <=
        innerHeight,
    ),
  );
  await page.setViewportSize({ width: 390, height: 844 });
  assert.ok(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth,
    ),
  );
  if (process.argv[4]) {
    await page.goto(process.argv[4]);
    await page.locator("[data-review]").first().click();
    assert.equal(await page.locator("#failure-message").isVisible(), true);
    assert.equal(await page.locator("#next").isEnabled(), true);
  }
  assert.deepEqual(errors, []);
  await browser.close();
  console.log(
    "Review navigation, voting, persistence, audio, summary and viewport checks passed",
  );
})().catch((error) => {
  console.error(error);
  process.exit(1);
});
