const assert = require("node:assert/strict");
const fs = require("node:fs/promises");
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
  page.on("pageerror", (e) => errors.push(e.message));
  await page.goto(process.argv[2]);
  assert.equal(await page.locator("#ranks .voice-card").count(), 2);
  assert.equal(await page.locator("#ranks").isVisible(), true);
  await page.locator("[data-rank]").nth(0).selectOption("1");
  await page.reload();
  assert.equal(await page.locator("[data-rank]").nth(0).inputValue(), "1");
  assert.equal(await page.locator("table:visible").count(), 0);
  await page.locator("[data-review]").first().click();
  assert.equal(await page.locator("#references audio").count(), 2);
  assert.equal(await page.locator(".check").count(), 14);
  assert.equal(await page.locator("table:visible").count(), 0);
  await page.evaluate(async () => {
    window.activePlayer = document.getElementById("audio");
    window.activePlayer.loop = true;
    await window.activePlayer.play();
  });
  assert.equal(
    await page.locator("#sample-timeline .timeline-clip").count(),
    4,
  );
  const initial = await page.locator("#sample-label").textContent();
  await page.locator("#next").click();
  assert.notEqual(await page.locator("#sample-label").textContent(), initial);
  assert.equal(await page.locator(".hard").count(), 0);
  await page.locator('[data-sample-index="0"]').click();
  assert.equal(await page.locator("#sample-label").textContent(), initial);
  assert.equal(
    await page.locator('[data-sample-index="0"]').getAttribute("data-status"),
    "pending",
  );
  await page.evaluate(async () => {
    window.activePlayer = document.getElementById("audio");
    await window.activePlayer.play();
  });
  await page.locator('[data-check="wrong_speaker"][data-value="true"]').click();
  assert.equal(
    await page.evaluate(
      () =>
        window.activePlayer === document.getElementById("audio") &&
        !window.activePlayer.paused,
    ),
    true,
  );
  await page.locator("#no-remaining").click();
  await page.locator("#notes").fill("Keep this note after refresh");
  await page.locator("#other-audio").evaluate((audio) => audio.play());
  assert.equal(await page.locator("#other-audio").isVisible(), true);
  await page.reload();
  await page.locator("[data-review]").first().click();
  assert.notEqual(await page.locator("#sample-label").textContent(), initial);
  await page.locator("#previous").click();
  assert.equal(
    await page.locator("#notes").inputValue(),
    "Keep this note after refresh",
  );
  assert.match(
    await page
      .locator('[data-check="wrong_speaker"][data-value="true"]')
      .getAttribute("class"),
    /active/,
  );
  for (let voice = 0; voice < 2; voice++) {
    for (let sample = 0; sample < 4; sample++) {
      await page.locator("#no-remaining").click();
      await page.locator(sample === 3 ? "#finish" : "#next").click();
    }
    assert.equal(await page.locator("table").count(), 0);
    if (voice === 0) await page.locator("#next-voice").click();
  }
  await page.locator("#result-sample").selectOption({ index: 1 });
  assert.equal(await page.locator("#result-checks .result-card").count(), 14);
  assert.equal(await page.locator("table:visible").count(), 0);
  const firstCheck = page.locator(".result-card").first();
  await firstCheck.hover();
  assert.equal(await firstCheck.locator(".score-tooltip").isVisible(), true);
  assert.match(
    await firstCheck.locator(".score-tooltip").textContent(),
    /Score.*Metric.*Target range.*Automatic.*Your review.*Agreement/s,
  );
  const auto = await firstCheck
    .locator(".score-tooltip dd")
    .nth(3)
    .textContent();
  assert.match(auto, /^(Yes|No|Pending|N\/A)$/);
  assert.equal(await page.locator("#result-references audio").count(), 2);
  assert.equal(await page.locator("#result-other-audio").isVisible(), true);
  const event = page.waitForEvent("download");
  await page.locator("#export-results").click();
  const download = await event;
  const exported = JSON.parse(await fs.readFile(await download.path(), "utf8"));
  assert.equal(Object.keys(exported.human_reviews).length, 8);
  assert.equal(
    Object.values(exported.human_reviews).filter(
      (r) => r.notes === "Keep this note after refresh",
    ).length,
    1,
  );
  assert.equal(exported.human_status, "disqualified");
  assert.equal(exported.human_voice_results.length, 2);
  await page.locator("#result-voice").selectOption("all");
  assert.equal(await page.locator("table").count(), 0);
  assert.equal(
    await page
      .locator("#result-summary .value")
      .filter({ hasText: "Your decision" })
      .locator("b")
      .textContent(),
    "Not approved",
  );
  assert.deepEqual(errors, []);
  await page.locator(".flagged-clips button").first().click();
  assert.equal(await page.locator(".score-popover").count(), 14);
  assert.equal(await page.locator("#result-clip").isVisible(), true);
  await page.locator(".result-card").first().hover();
  await page.screenshot({ path: process.argv[3], fullPage: true });
  const mobile = await browser.newPage({
    viewport: { width: 390, height: 844 },
  });
  await mobile.goto(process.argv[2]);
  assert.equal(
    await mobile.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth,
    ),
    true,
  );
  await mobile.locator("[data-review]").first().click();
  assert.equal(await mobile.locator(".check").count(), 14);
  assert.equal(
    await mobile.locator("#original-panel").evaluate((el) => el.open),
    false,
  );
  assert.equal(
    await mobile.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth,
    ),
    true,
  );
  await mobile.screenshot({
    path: process.argv[3].replace(".png", "-mobile.png"),
    fullPage: true,
  });
  await mobile.locator('nav [data-screen="results"]').click();
  await mobile.locator("#result-sample").selectOption({ index: 1 });
  const mobileInfo = mobile.locator(".score-trigger").first();
  await mobileInfo.click();
  assert.equal(await mobileInfo.getAttribute("aria-expanded"), "true");
  assert.equal(
    await mobile.locator(".score-tooltip").first().isVisible(),
    true,
  );
  assert.equal(await mobile.locator("#result-references audio").count(), 2);
  assert.equal(await mobile.locator("#result-other-audio").isVisible(), true);
  await mobile.keyboard.press("Escape");
  assert.equal(await mobileInfo.getAttribute("aria-expanded"), "false");
  await mobile.close();
  if (process.argv[4]) {
    await page.goto(process.argv[4]);
    await page.locator("[data-review]").first().click();
    assert.equal(await page.locator("#audio").isVisible(), false);
    assert.equal(await page.locator("#no-remaining").isDisabled(), true);
    await page.locator("#skip-failed").click();
    await page.locator('nav [data-screen="results"]').click();
    const event = page.waitForEvent("download");
    await page.locator("#export-results").click();
    const downloaded = await event;
    const failed = JSON.parse(
      await fs.readFile(await downloaded.path(), "utf8"),
    );
    assert.equal(failed.human_status, "pending");
    assert.equal(
      Object.values(failed.human_reviews).filter((r) => r.unavailable).length,
      1,
    );
  }
  await browser.close();
  console.log(
    "PASS guided review, both references, all eight samples, resume, ranking, comparison, export, failed sample skip",
  );
})().catch((e) => {
  console.error(e);
  process.exit(1);
});
