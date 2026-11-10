const data = JSON.parse(document.getElementById("benchmark-data").textContent),
  $ = (id) => document.getElementById(id),
  esc = (s) =>
    String(s ?? "").replace(
      /[&<>"']/g,
      (c) =>
        ({
          "&": "&amp;",
          "<": "&lt;",
          ">": "&gt;",
          '"': "&quot;",
          "'": "&#39;",
        })[c],
    );
const comparisonRows = data.model_comparison || [];
const questionLabels = {
  wrong_speaker: "Correct speaker?",
  tempo_changes: "Steady pace?",
  skipped_words: "Matches the expected text?",
  punctuation_ignored: "Correct pauses?",
  intonation_ignored: "Natural intonation?",
  hallucinated_vocalizations: "Only intended vocal sounds?",
  acoustic_artifact: "Free of clicks and glitches?",
  inconsistent_generations:
    "Consistent voice, speed and intonation across takes?",
  bad_speed: "Appropriate speaking speed?",
  mispronunciation: "Correct pronunciation?",
  bad_quality: "Clear audio?",
  question_exclamation_ignored: "Correct questions and exclamations?",
  not_stopping: "Stops correctly?",
};
const categoryNames = {
  one_word: "One word",
  two_words: "Two words",
  three_words: "Short phrase",
  one_sentence: "One sentence",
  two_sentences: "Two sentences",
  three_sentences: "Three sentences",
  numbers: "Numbers",
  dates: "Dates",
  currency: "Amounts",
  numbers_edge: "Complex numbers",
  dates_edge: "Complex dates",
  currency_edge: "Complex amounts",
  punctuation: "Mixed punctuation",
  period: "Full stops",
  ellipsis: "Ellipsis",
  comma: "Comma pauses",
  quotes: "Quoted speech",
  uppercase: "Capital letters",
  question_one: "A question",
  question_two: "A question",
  exclamation_one: "An exclamation",
  exclamation_two: "An exclamation",
  tongue_twister: "Tricky pronunciation",
  expressive_joy: "A happy message",
  expressive_sadness: "A serious message",
  expressive_anger: "An upset customer",
};
function categoryName(s) {
  return (
    categoryNames[s.category] ||
    (s.length_target
      ? `${s.length_target}-character message`
      : s.category.replaceAll("_", " "))
  );
}
function badge(text, tone = "neutral") {
  return `<span class="badge ${tone}">${esc(text)}</span>`;
}
function moveIn(element) {
  if (element && !matchMedia("(prefers-reduced-motion: reduce)").matches)
    element.animate(
      [
        {
          opacity: 0.4,
          transform: element.id === "review" ? "none" : "translateY(6px)",
        },
        { opacity: 1, transform: "translateY(0)" },
      ],
      { duration: 170, easing: "cubic-bezier(.2,.8,.2,1)" },
    );
}
let languageFilter = "all",
  referenceSignature = "";
function reviewKey(value) {
  let hash = 14695981039346656037n;
  for (const char of value)
    hash = BigInt.asUintN(
      64,
      (hash ^ BigInt(char.codePointAt(0))) * 1099511628211n,
    );
  return "voice-review:" + hash.toString(16);
}
const key =
  data.run.review_id ||
  reviewKey(
    JSON.stringify([
      data.run.models,
      data.run.model_specs,
      data.run.corpus?.sha256,
      (data.run.speakers || []).map((v) => [
        v.id,
        (v.references || []).map((r) => r.sha256),
      ]),
      data.samples.map((s) => [s.id, s.audio]),
    ]),
  );
let saved;
try {
  saved = JSON.parse(localStorage.getItem(key) || "{}");
} catch {
  saved = {};
}
saved.reviews ||= {};
saved.reviewed ||= {};
if (saved.answerDefaultsVersion !== 1) {
  for (const take of data.samples) {
    const previous = saved.reviews[take.id];
    if (
      previous &&
      Object.keys(data.labels).every((k) => typeof previous[k] === "boolean")
    )
      saved.reviewed[take.id] = true;
    if (take.status !== "ok") continue;
    saved.reviews[take.id] ||= {};
    for (const k of Object.keys(data.labels))
      if (typeof saved.reviews[take.id][k] !== "boolean")
        saved.reviews[take.id][k] = true;
  }
  saved.answerDefaultsVersion = 1;
}
let voicesPage = 0,
  checksPage = 0,
  textPage = 0;
let currentEntryId = null;
const textPagination = new Map();
let voice =
    (data.voice_ranking?.some((r) => r.voice === saved.voice)
      ? saved.voice
      : null) ||
    data.voice_ranking?.[0]?.voice ||
    data.samples[0]?.speaker,
  index = 0,
  screen = "ranking";
const entryGroups = new Map();
for (const row of data.samples) {
  const id = row.speaker + ":" + row.case_id;
  if (!entryGroups.has(id)) entryGroups.set(id, []);
  entryGroups.get(id).push(row);
}
function entryTakes(s) {
  return entryGroups.get(s.speaker + ":" + s.case_id) || [s];
}
function reviewSamples(id) {
  return [...entryGroups.values()]
    .filter((rows) => rows[0].speaker === id)
    .map((rows) => rows[0]);
}
function matchingEntry(rows, caseId) {
  const exact = rows.findIndex((s) => s.case_id === caseId);
  if (exact >= 0) return exact;
  const category = caseId?.split(":").slice(1).join(":");
  return rows.findIndex(
    (s) => s.case_id.split(":").slice(1).join(":") === category,
  );
}
function takeButtons(k, take, i) {
  const answer = saved.reviews[take.id]?.[k];
  return `<div class="take-answer"><span>Take ${i + 1}</span><div class="answer-buttons">${[false, true].map((v) => `<button data-take-check="${esc(k)}" data-sample-id="${esc(take.id)}" data-value="${v}" aria-label="Take ${i + 1}: ${v ? "No" : "Yes"}, ${esc(labels[k])}" aria-pressed="${answer === v}" class="${answer === v ? "active" : ""}" ${take.status !== "ok" ? "disabled" : ""}>${v ? "No" : "Yes"}</button>`).join("")}</div></div>`;
}
function entryAnswer(k, takes) {
  const values = takes
    .filter((s) => s.status === "ok")
    .map((s) => saved.reviews[s.id]?.[k]);
  if (k === "inconsistent_generations" && values.some((v) => v === true))
    return true;
  if (values.length && values.every((v) => v === true)) return true;
  if (values.length && values.every((v) => v === false)) return false;
  return null;
}
function answerControl(k, takes) {
  const value = entryAnswer(k, takes);
  const mixed =
    value == null &&
    takes.every((s) => typeof saved.reviews[s.id]?.[k] === "boolean");
  const disabled = takes.every((s) => s.status !== "ok") ? "disabled" : "";
  return `<div class="entry-answer-control"><div class="answer-buttons">${[false, true].map((v) => `<button data-entry-check="${esc(k)}" data-entry-id="${esc(takes[0].id)}" data-value="${v}" aria-label="${v ? "No" : "Yes"}: ${esc(labels[k])}" aria-pressed="${value === v}" class="${value === v ? "active" : ""}" ${disabled}>${v ? "No" : "Yes"}</button>`).join("")}</div><span class="mixed-answer" ${mixed ? "" : "hidden"}>Mixed</span>${k !== "inconsistent_generations" ? `<details class="take-override"><summary aria-label="Per-take review: ${esc(labels[k])}" title="Per-take review">⋯</summary><div class="take-override-panel">${takes.map((take, i) => takeButtons(k, take, i)).join("")}</div></details>` : ""}</div>`;
}
const speakers = new Map((data.run.speakers || []).map((s) => [s.id, s])),
  samples = () => reviewSamples(voice),
  sample = () => samples()[index],
  labels = Object.fromEntries(
    Object.keys(data.labels).map((k) => [
      k,
      questionLabels[k] || data.labels[k],
    ]),
  ),
  hard = new Set(data.hard_gates),
  fmt = (v) => (v == null ? "—" : Number(v).toFixed(3)),
  voiceName = (id) =>
    (speakers.get(id)?.name || id || "").replace(/ · [a-f0-9]{5}$/i, "");
const modelPages = data.run.model_pages || [],
  currentModel = Object.keys(data.models || {})[0] ?? data.run.models[0];
function selectedContext() {
  return { screen, voice, clip: sample() };
}
function contextUrl(target) {
  const url = new URL(target, location.href),
    context = selectedContext();
  url.searchParams.set("screen", context.screen);
  url.searchParams.set("voice", context.voice);
  url.searchParams.delete("filter_voice");
  for (const field of ["case_id", "reference_id", "seed"])
    if (context.clip && context.screen === "review")
      url.searchParams.set(field, context.clip[field]);
    else url.searchParams.delete(field);
  return url;
}
function rememberContext() {
  history.replaceState(null, "", contextUrl(location.href));
}
function persist() {
  saved.voice = voice;
  let failed = false;
  try {
    localStorage.setItem(key, JSON.stringify(saved));
  } catch {
    failed = true;
  }
  $("save-status").hidden = !failed;
}
let summaryAllVoices = false;
function show(name) {
  let allOption = $("voice").querySelector('option[value="__all__"]');
  if (name === "results" && !allOption) {
    allOption = new Option("All voices", "__all__");
    $("voice").prepend(allOption);
  }
  if (name !== "results") allOption?.remove();
  $("voice").value = name === "results" && summaryAllVoices ? "__all__" : voice;
  const previousScreen = screen;
  screen = name;
  document.body.dataset.screen = name;
  $("voice-control").hidden = name === "ranking";
  for (const id of ["ranking", "review", "results"]) $(id).hidden = id !== name;
  for (const b of document.querySelectorAll("button[data-screen]")) {
    b.classList.toggle("active", b.dataset.screen === name);
    if (b.dataset.screen === name) b.setAttribute("aria-current", "step");
    else b.removeAttribute("aria-current");
  }
  for (const audio of document.querySelectorAll("audio"))
    if (!$(name).contains(audio)) audio.pause();
  if (name === "review") openSample();
  if (name === "results") results();
  if (name === "ranking") ranking();
  if (previousScreen !== name) moveIn($(name));
  rememberContext();
}
function pager(prefix, current, count, label) {
  const previous = $(prefix + "-prev"),
    next = $(prefix + "-next"),
    text = $(prefix + "-page");
  if (!previous || !next || !text) return;
  previous.disabled = current <= 0;
  next.disabled = current >= count - 1;
  text.textContent = label;
  const wrapper = $(prefix + "-pager") || previous.parentElement;
  wrapper.hidden = false;
  wrapper.style.visibility = count > 1 ? "visible" : "hidden";
}
function ranking() {
  renderModelComparison(comparisonRows);
  const list = (data.voice_ranking || []).filter(
    (r) => languageFilter === "all" || r.language === languageFilter,
  );
  const grid = $("ranks"),
    width = grid.clientWidth,
    height = grid.clientHeight;
  const columns = Math.max(
    1,
    Math.floor((width + 8) / ((innerWidth <= 740 ? 160 : 245) + 8)),
  );
  const maxRows = Math.max(1, Math.floor((height + 8) / 142));
  const capacity = columns * maxRows,
    pages = Math.max(1, Math.ceil(list.length / capacity));
  voicesPage = Math.min(voicesPage, pages - 1);
  const base = Math.floor(list.length / pages),
    extra = list.length % pages;
  const start = voicesPage * base + Math.min(voicesPage, extra);
  const count = base + (voicesPage < extra ? 1 : 0);
  const shown = list.slice(start, start + count);
  grid.style.gridTemplateColumns = `repeat(${columns}, minmax(0, 1fr))`;
  grid.style.gridTemplateRows = `repeat(${maxRows}, minmax(0, 1fr))`;
  for (const audio of grid.querySelectorAll("audio")) audio.pause();
  grid.innerHTML = shown
    .map((r) => {
      const rows = reviewSamples(r.voice);
      const preview =
        rows.find((s) => s.audio && s.category === "two_sentences")?.audio ||
        rows.find((s) => s.audio)?.audio;
      const ref = (speakers.get(r.voice)?.references || [])[0],
        previewAudio = preview || ref?.audio;
      const passed = r.passed || 0,
        total = passed + (r.failed || 0) + (r.pending || 0);
      return `<article class="voice-card" data-select-voice="${esc(r.voice)}"><div class="voice-card-top"><h2 class="voice-name"><button data-review="${esc(r.voice)}">${esc(voiceName(r.voice))}</button></h2>${badge(r.language.toUpperCase())}</div><div class="voice-pass-count"><b>${total ? passed + "<span> / " + total + "</span>" : "—"}</b><span>Checks passed</span></div>${previewAudio ? `<audio controls preload="none" src="${esc(previewAudio)}" aria-label="Voice preview: ${esc(voiceName(r.voice))}"></audio>` : ""}</article>`;
    })
    .join("");
  pager(
    "voices",
    voicesPage,
    pages,
    list.length
      ? `${start + 1}–${start + shown.length} / ${list.length}`
      : "0 voices",
  );
}
function renderChecks() {
  const take = sample();
  if (!take) return;
  const keys = Object.keys(labels),
    grid = $("checks");
  const minimum = innerWidth <= 740 ? 36 : 30;
  const capacity = Math.max(
    1,
    Math.min(
      keys.length,
      Math.floor(grid.clientHeight / minimum) * (innerWidth > 740 ? 2 : 1),
    ),
  );
  const pages = Math.max(1, Math.ceil(keys.length / capacity));
  checksPage = Math.min(checksPage, pages - 1);
  const base = Math.floor(keys.length / pages),
    extra = keys.length % pages;
  const start = checksPage * base + Math.min(checksPage, extra);
  const count = base + (checksPage < extra ? 1 : 0);
  grid.style.gridTemplateRows = `repeat(${Math.ceil(count / (innerWidth > 740 ? 2 : 1))}, minmax(0, 1fr))`;
  grid.innerHTML = keys
    .slice(start, start + count)
    .map(
      (k) =>
        `<div class="check" data-check-id="${k}" role="group" aria-labelledby="question-${k}"><span class="check-question" id="question-${k}">${esc(labels[k])}${criterionDetails(k, entryTakes(take))}</span><div class="paired-answers">${answerControl(k, entryTakes(take))}</div></div>`,
    )
    .join("");
  pager(
    "checks",
    checksPage,
    pages,
    `${start + 1}–${start + count} / ${keys.length}`,
  );
  refreshAnswers();
}
function refreshAnswers() {
  const s = sample();
  if (!s) return;
  for (const row of document.querySelectorAll("#checks .check")) {
    const values = entryTakes(s)
      .filter((take) => take.status === "ok")
      .map((take) => saved.reviews[take.id]?.[row.dataset.checkId]);
    const shared = entryAnswer(row.dataset.checkId, entryTakes(s));
    row.querySelector(".mixed-answer").hidden = !(
      shared == null &&
      values.length &&
      values.every((v) => typeof v === "boolean")
    );
    for (const button of row.querySelectorAll("[data-entry-check]")) {
      const active = shared === (button.dataset.value === "true");
      button.classList.toggle("active", active);
      button.setAttribute("aria-pressed", String(active));
    }
    if (values.some((v) => v === true)) row.dataset.answer = "no";
    else if (values.every((v) => v === false)) row.dataset.answer = "yes";
    else delete row.dataset.answer;
    for (const button of row.querySelectorAll("[data-take-check]")) {
      const value =
        saved.reviews[button.dataset.sampleId]?.[button.dataset.takeCheck];
      const active = value === (button.dataset.value === "true");
      button.classList.toggle("active", active);
      button.setAttribute("aria-pressed", String(active));
    }
  }
  renderTimeline();
}
function renderTimeline() {
  const rows = samples(),
    strip = $("sample-timeline");
  const capacity = Math.max(
    1,
    Math.min(rows.length, Math.floor((strip.clientWidth + 5) / 34)),
  );
  const start = Math.floor(index / capacity) * capacity;
  strip.innerHTML = rows
    .slice(start, start + capacity)
    .map((take, offset) => {
      const i = start + offset;
      const reviewed = complete(take),
        changed = entryTakes(take).some(
          (t) => saved.reviewed[t.id] || saved.reviews[t.id]?.notes,
        );
      return `<button class="timeline-clip ${i === index ? "current" : ""}" data-sample-index="${i}" data-status="${reviewed ? "complete" : changed ? "partial" : "pending"}" ${i === index ? 'aria-current="step"' : ""} title="${esc(take.text)}" aria-label="Entry ${i + 1}: ${esc(categoryName(take))}"><span class="timeline-number">${i + 1}</span></button>`;
    })
    .join("");
}
function renderReferences() {
  const refs = speakers.get(voice)?.references || [],
    signature = JSON.stringify([voice, refs.map((r) => r.audio)]);
  if (signature === referenceSignature) return;
  referenceSignature = signature;
  $("references").innerHTML = referenceRecordings(voice);
}
function audioMetrics(metrics, criteria) {
  const fields = [
    ["UTMOSv2", "utmosv2", "bad_quality"],
    ["WER", "wer", "skipped_words"],
    ["CER", "cer", "skipped_words"],
    ["F0 (Hz)", "f0_mean_hz"],
    ["Phonemes/s", "phonemes_per_second", "bad_speed"],
  ];
  if (criteria) fields.push(["Voice sim", "voice_similarity", "wrong_speaker"]);
  return fields
    .map(
      ([label, k, check]) =>
        `<span>${label}<b class="${criteria?.[check]?.failed === true ? "problem-text" : ""}">${fmt(metrics?.[k])}</b></span>`,
    )
    .join("");
}
function renderPronunciation(transcriptId, take, audioId) {
  const transcript = $(transcriptId),
    text = transcript.textContent;
  const findings = take?.pronunciation?.findings || [];
  if (!findings.length) return;
  transcript.replaceChildren();
  for (const token of text.match(/\S+\s*/gu) || []) {
    const word = token
      .trim()
      .replace(/^[^\p{L}\p{N}]+|[^\p{L}\p{N}]+$/gu, "")
      .toLocaleLowerCase();
    const finding = findings.find((f) => f.word.toLocaleLowerCase() === word);
    if (!finding) {
      transcript.append(document.createTextNode(token));
      continue;
    }
    const button = document.createElement("button");
    button.className = "pronunciation-word";
    button.textContent = token.trimEnd();
    button.dataset.pronAudio = audioId;
    button.dataset.pronStart = Math.max(0, (finding.start || 0) - 0.16);
    button.title = `${finding.expected} → ${finding.detected}`;
    transcript.append(
      button,
      document.createTextNode(token.slice(token.trimEnd().length)),
    );
  }
}
const textMeasure = document.createElement("canvas").getContext("2d");
function splitText(text, element) {
  const style = getComputedStyle(element);
  textMeasure.font = style.font || `${style.fontSize} ${style.fontFamily}`;
  const lineHeight =
    parseFloat(style.lineHeight) || parseFloat(style.fontSize) * 1.4;
  const width = Math.max(20, element.clientWidth - 2);
  const lineLimit = Math.max(1, Math.floor(element.clientHeight / lineHeight));
  const lines = [],
    words = String(text).match(/\S+/gu) || [];
  let line = "";
  for (const word of words) {
    if (line && textMeasure.measureText(line + " " + word).width > width) {
      lines.push(line);
      line = "";
    }
    if (textMeasure.measureText(word).width > width) {
      if (line) {
        lines.push(line);
        line = "";
      }
      let part = "";
      for (const char of word) {
        if (part && textMeasure.measureText(part + char).width > width) {
          lines.push(part);
          part = "";
        }
        part += char;
      }
      line = part;
    } else line = line ? line + " " + word : word;
  }
  if (line) lines.push(line);
  const pages = [];
  for (let i = 0; i < lines.length; i += lineLimit)
    pages.push(lines.slice(i, i + lineLimit).join(" "));
  return pages.length ? pages : [""];
}
function renderTextPages() {
  if (screen !== "review" || !sample()) return;
  const takes = entryTakes(sample());
  const texts = [
    ["text", sample().text],
    ["asr-transcript", sample().asr_transcript ?? "Unavailable"],
    ["other-asr-transcript", takes[1]?.asr_transcript ?? "Unavailable"],
  ];
  let count = 1;
  for (const [id, text] of texts) {
    const element = $(id);
    if (!element.clientWidth || !element.clientHeight) continue;
    const chunks = splitText(text === "" ? "Empty transcript" : text, element);
    textPagination.set(id, chunks);
    count = Math.max(count, chunks.length);
  }
  textPage = Math.min(textPage, count - 1);
  for (const [id] of texts) {
    const chunks = textPagination.get(id) || [""];
    const page = Math.min(textPage, chunks.length - 1),
      element = $(id);
    element.textContent = chunks[page];
    element.dataset.page = page;
    element.dataset.pages = chunks.length;
  }
  renderPronunciation("asr-transcript", sample(), "audio");
  renderPronunciation("other-asr-transcript", takes[1], "other-audio");
  renderAlignedWords("asr-transcript", sample(), "audio");
  renderAlignedWords("other-asr-transcript", takes[1], "other-audio");
  pager("text", textPage, count, `Text ${textPage + 1} / ${count}`);
}
const normalizeWord = (word) =>
    word.toLocaleLowerCase().replace(/[^\p{L}\p{N}]/gu, ""),
  wordParts = (text) => text.toLocaleLowerCase().match(/[\p{L}\p{N}]+/gu) || [];
// Word edit script from the expected text to the transcript: for each heard word
// the expected word it replaces (null when it matches, "" when it is extra), and
// the expected words missing before each heard word (last entry: at the end).
function transcriptErrors(expected, heard) {
  const rows = expected.length + 1,
    columns = heard.length + 1,
    cost = new Uint16Array(rows * columns);
  for (let i = 0; i < rows; i++) cost[i * columns] = i;
  for (let j = 0; j < columns; j++) cost[j] = j;
  for (let i = 1; i < rows; i++)
    for (let j = 1; j < columns; j++)
      cost[i * columns + j] = Math.min(
        cost[(i - 1) * columns + j - 1] + (expected[i - 1] !== heard[j - 1]),
        cost[(i - 1) * columns + j] + 1,
        cost[i * columns + j - 1] + 1,
      );
  const replaced = new Array(heard.length).fill(null),
    missing = Array.from({ length: columns }, () => []);
  let i = expected.length,
    j = heard.length;
  while (i || j) {
    const here = cost[i * columns + j];
    if (
      i &&
      j &&
      here ===
        cost[(i - 1) * columns + j - 1] + (expected[i - 1] !== heard[j - 1])
    ) {
      if (expected[i - 1] !== heard[j - 1]) replaced[j - 1] = expected[i - 1];
      i--;
      j--;
    } else if (j && here === cost[i * columns + j - 1] + 1) replaced[--j] = "";
    else missing[j].unshift(expected[--i]);
  }
  return { distance: cost[rows * columns - 1], replaced, missing };
}
const alignedPages = new Map();
function renderAlignedWords(id, take, audioId) {
  if (!take?.asr_transcript) return;
  const words = take.asr_words || [];
  const element = $(id),
    chunks = textPagination.get(id) || [element.textContent];
  const normalize = normalizeWord;
  let cursor = 0,
    heard = 0;
  const pages = chunks.map((chunk) =>
    (chunk.match(/\S+|\s+/gu) || []).map((token) => {
      const normalized = normalize(token);
      if (!normalized) return { token };
      const item = { token, heard, parts: wordParts(token).length };
      heard += item.parts;
      const match = words.findIndex(
        (word, index) => index >= cursor && normalize(word.word) === normalized,
      );
      if (match < 0) return item;
      cursor = match + 1;
      return { ...item, index: match };
    }),
  );
  const said = pages.flat().flatMap((item) => wordParts(item.token));
  const errors = (
    take.asr_references?.length ? take.asr_references : [take.text]
  )
    .map((text) => transcriptErrors(wordParts(text), said))
    .reduce((best, next) => (next.distance < best.distance ? next : best));
  const missingMark = (missing) => {
    const mark = document.createElement("span");
    mark.className = "missing-words";
    mark.textContent = "‸";
    mark.title = `Missing: ${missing.join(" ")}`;
    return mark;
  };
  alignedPages.set(audioId, pages);
  element.replaceChildren();
  const visible = pages[Math.min(textPage, pages.length - 1)] || [];
  for (const item of visible) {
    if (item.heard == null) {
      element.append(document.createTextNode(item.token));
      continue;
    }
    const range = [item.heard, item.heard + item.parts],
      missing = errors.missing.slice(...range).flat(),
      replaced = errors.replaced.slice(...range).find((word) => word != null);
    if (missing.length) element.append(missingMark(missing));
    const span = document.createElement("span");
    span.textContent = item.token;
    if (replaced != null) {
      span.classList.add("transcript-error");
      span.title = replaced
        ? `Expected: ${replaced}`
        : "Not in the expected text";
    }
    if (item.index == null) {
      element.append(span);
      continue;
    }
    const word = words[item.index];
    span.classList.add("aligned-word");
    span.dataset.alignedAudio = audioId;
    span.dataset.wordStart = word.start;
    span.dataset.wordEnd = word.end;
    span.tabIndex = 0;
    span.setAttribute("role", "button");
    const finding = take.pronunciation?.findings?.find(
      (f) => normalize(f.word) === normalize(item.token),
    );
    if (finding) {
      span.classList.add("pronunciation-word");
      span.title = `${finding.expected} → ${finding.detected}`;
    }
    element.append(span);
  }
  if (visible === pages.at(-1) && errors.missing[said.length].length)
    element.append(missingMark(errors.missing[said.length]));
}
window.updateTranscriptPlayback = (audioId, time, playing) => {
  const pages = alignedPages.get(audioId);
  const audio = $(audioId);
  if (!pages || !audio) return;
  const words = JSON.parse(audio.dataset.words || "[]");
  const index = words.findIndex(
    (word) => time >= word.start && time < word.end,
  );
  const page = pages.findIndex((items) =>
    items.some((item) => item.index === index),
  );
  if (playing && page >= 0 && page !== textPage) {
    textPage = page;
    renderTextPages();
  }
  document
    .querySelectorAll(`[data-aligned-audio="${audioId}"]`)
    .forEach((span) => {
      span.classList.toggle(
        "current-word",
        time >= Number(span.dataset.wordStart) &&
          time < Number(span.dataset.wordEnd),
      );
    });
};
function playAlignedWord(event) {
  const span = event.target.closest("[data-aligned-audio]");
  if (
    !span ||
    (event.type === "keydown" && !["Enter", " "].includes(event.key))
  )
    return;
  event.preventDefault();
  const audio = $(span.dataset.alignedAudio);
  window.selectBenchmarkAudio?.(audio.id);
  audio.currentTime = Number(span.dataset.wordStart);
  audio.play().catch(() => {});
}
document.addEventListener("click", playAlignedWord);
document.addEventListener("keydown", playAlignedWord);
// The player swaps a loaded clip's src for a blob and keeps its URL in dataset.source.
function setAudio(element, url) {
  if ((element.dataset.source || element.getAttribute("src")) === url) return;
  delete element.dataset.source;
  element.src = url || "";
}
function referenceRecordings(voiceId) {
  return (speakers.get(voiceId)?.references || [])
    .slice(0, 1)
    .map(
      (r) =>
        `<div class="reference-recording"><audio id="reference-audio" controls preload="metadata" src="${esc(r.audio || "")}" aria-label="Reference recording"></audio><div class="reference-metrics">${audioMetrics(r.metrics)}</div></div>`,
    )
    .join("");
}
function clipComplete(s) {
  if (s.status !== "ok") return saved.reviews[s.id]?.unavailable === true;
  return (
    saved.reviewed[s.id] === true &&
    Object.keys(labels).every(
      (k) => typeof saved.reviews[s.id]?.[k] === "boolean",
    )
  );
}
function complete(s) {
  return entryTakes(s).every(clipComplete);
}
function humanVoiceResults() {
  return (data.voice_ranking || []).map((v) => {
    const rows = data.samples.filter((s) => s.speaker === v.voice);
    const failures = rows.reduce(
      (sum, s) =>
        sum +
        Object.entries(clipComplete(s) ? saved.reviews[s.id] || {} : {}).filter(
          ([k, value]) => hard.has(k) && value === true,
        ).length,
      0,
    );
    const reviewed = rows.filter(
      (s) => s.status === "ok" && clipComplete(s),
    ).length;
    return {
      voice: v.voice,
      samples: rows.length,
      reviewed,
      hard_failures: failures,
      status: failures
        ? "disqualified"
        : reviewed === rows.length
          ? "pass"
          : "pending",
    };
  });
}
function humanStatus(rows = humanVoiceResults()) {
  return rows.some((r) => r.status === "disqualified")
    ? "disqualified"
    : rows.length && rows.every((r) => r.status === "pass")
      ? "pass"
      : "pending";
}
function selectVoice(id) {
  voice = id;
  index = Math.max(
    0,
    samples().findIndex((s) => !complete(s)),
  );
  persist();
  $("voice").value = voice;
  show("review");
}
function openSample() {
  const rows = samples();
  if (!rows.length) return;
  index = Math.min(index, rows.length - 1);
  const s = sample(),
    review = saved.reviews[s.id] || {};
  $("voice").value = voice;
  renderReferences();
  const takes = entryTakes(s);
  $("text").textContent = s.text;
  $("take-metrics").innerHTML = audioMetrics(s.metrics, s.criteria || {});
  $("asr-transcript").textContent = s.asr_transcript ?? "Unavailable";
  renderPronunciation("asr-transcript", s, "audio");
  if (s.asr_transcript === "")
    $("asr-transcript").textContent = "Empty transcript";
  $("audio").dataset.words = JSON.stringify(s.asr_words || []);
  $("audio").hidden = !s.audio;
  setAudio($("audio"), s.audio);
  $("failure-message").hidden = s.status === "ok";
  $("review-fields").disabled = takes.every((take) => take.status !== "ok");
  $("other-audio").pause();
  const other = takes[1];
  $("other-audio").dataset.words = JSON.stringify(other?.asr_words || []);
  $("other-take-metrics").innerHTML = audioMetrics(
    other?.metrics,
    other?.criteria || {},
  );
  renderPronunciation("other-asr-transcript", other, "other-audio");
  $("other-audio").hidden = !other?.audio;
  $("other-asr-transcript-block").hidden = !other;
  $("other-asr-transcript").textContent =
    other?.asr_transcript === ""
      ? "Empty transcript"
      : (other?.asr_transcript ?? "Unavailable");
  $("other-label").textContent = other
    ? other.status === "ok"
      ? "Take 2"
      : "Take 2 · Generation failed"
    : "Another take unavailable";
  if (other) setAudio($("other-audio"), other.audio);
  const entryChanged = currentEntryId !== s.id;
  if (entryChanged) {
    currentEntryId = s.id;
    checksPage = textPage = 0;
  }
  window.initializeBenchmarkPlayers?.();
  if (entryChanged) window.selectBenchmarkAudio?.("audio");
  renderChecks();
  $("notes").value = review.notes || "";
  $("previous").disabled = index === 0;
  $("next").hidden = index === rows.length - 1;
  $("finish").hidden = index !== rows.length - 1;
  persist();
  refreshAnswers();
  requestAnimationFrame(renderTextPages);
  rememberContext();
  moveIn($("sample-panel"));
  moveIn($("review-fields"));
}
function reviewField(k, value) {
  const s = sample();
  if (!s) return;
  for (const take of entryTakes(s)) {
    saved.reviews[take.id] ||= {};
    saved.reviews[take.id][k] = value;
  }
  persist();
  refreshAnswers();
}
function advance() {
  const take = sample();
  if (take) {
    for (const row of entryTakes(take)) {
      if (
        row.status === "ok" &&
        Object.keys(labels).every(
          (k) => typeof saved.reviews[row.id]?.[k] === "boolean",
        )
      )
        saved.reviewed[row.id] = true;
    }
    persist();
  }
  if (index < samples().length - 1) {
    index++;
    openSample();
  } else show("results");
}
function criterionDetails(k, takes) {
  const checks = k === "inconsistent_generations" ? [takes[0]] : takes;
  const fields = checks.flatMap((take, i) => {
    const c = take.criteria?.[k];
    return [
      [
        k === "inconsistent_generations" ? "Pair score" : `Take ${i + 1}`,
        fmt(c?.value),
      ],
      [
        "Range",
        c
          ? `${c.lower == null ? "−∞" : fmt(c.lower)} … ${c.upper == null ? "∞" : fmt(c.upper)}`
          : "—",
      ],
      [
        "Automatic",
        c?.applicability === "not_applicable"
          ? "N/A"
          : c?.failed == null
            ? "Pending"
            : c.failed
              ? "No"
              : "Yes",
      ],
    ];
  });
  return `<span class="score-popover"><button class="score-trigger" aria-label="Scores: ${esc(labels[k])}" aria-expanded="false">i</button><span class="score-tooltip"><strong>${esc(labels[k])}</strong><dl>${fields.map(([name, value]) => `<div><dt>${esc(name)}</dt><dd>${esc(value)}</dd></div>`).join("")}</dl></span></span>`;
}
function renderModelComparison(rows) {
  const number = (value, digits = 3) =>
    value == null ? "—" : Number(value).toFixed(digits);
  const percent = (value) =>
    value == null ? "—" : `${number(value * 100, 1)}%`;
  const titles = [
    "Lang",
    "Takes",
    "WER",
    "CER",
    "UTMOS",
    "Sim",
    "Phonemes/s",
    "Checks passed",
  ];
  $("summary-models").innerHTML =
    `<div class="model-comparison"><table><thead><tr><th>Model</th>${titles.map((title) => `<th>${title}</th>`).join("")}</tr></thead><tbody>${rows.map((r) => `<tr><th scope="row">${esc(r.model)}</th>${[r.language.toUpperCase(), `${r.generated}/${r.takes}`, percent(r.wer), percent(r.cer), number(r.utmosv2), number(r.voice_similarity), number(r.phonemes_per_second, 2), `${r.passed}/${r.evaluated}`].map((value, i) => `<td data-label="${titles[i]}">${esc(value)}</td>`).join("")}</tr>`).join("")}</tbody></table></div>`;
}
function results() {
  const voices = summaryAllVoices
    ? data.voice_ranking.map((v) => v.voice)
    : [voice];
  const rows = Object.entries(labels).map(([k, label]) => {
    const perEntry = k === "inconsistent_generations";
    let automaticFailures = 0,
      automaticPending = 0,
      automaticApplicable = 0,
      reviewFailures = 0,
      reviewPending = 0,
      links = "";
    for (const id of voices) {
      let flagged = 0;
      reviewSamples(id).forEach((entry, i) => {
        const takes = entryTakes(entry);
        for (const take of perEntry ? [entry] : takes) {
          const check = take.criteria?.[k];
          if (check?.applicability !== "not_applicable") {
            automaticApplicable++;
            if (check?.failed === true) automaticFailures++;
            else if (check?.failed !== false) automaticPending++;
          }
          const answer = perEntry
            ? entryAnswer(k, takes)
            : saved.reviews[take.id]?.[k];
          if (
            !(perEntry ? complete(take) : clipComplete(take)) ||
            answer == null
          )
            reviewPending++;
          else if (answer === true) reviewFailures++;
        }
        if (
          !takes.some(
            (take) =>
              take.criteria?.[k]?.failed === true ||
              (clipComplete(take) && saved.reviews[take.id]?.[k] === true),
          )
        )
          return;
        flagged++;
        if (!summaryAllVoices)
          links += `<button data-open-entry="${esc(entry.id)}" aria-label="Entry ${i + 1}: ${esc(label)}">${i + 1}</button>`;
      });
      if (summaryAllVoices && flagged)
        links += `<button data-open-voice="${esc(id)}" aria-label="${esc(voiceName(id))}: ${flagged} flagged, ${esc(label)}">${esc(voiceName(id))}<b>${flagged}</b></button>`;
    }
    const automatic = automaticFailures
      ? `<span class="problem-text">${automaticFailures} failed</span>`
      : automaticPending
        ? `<span class="summary-muted">Pending</span>`
        : automaticApplicable
          ? `<span>Passed</span>`
          : `<span class="summary-muted">N/A</span>`;
    const manual = reviewFailures
      ? `<span class="problem-text">${reviewFailures} failed</span>`
      : reviewPending
        ? `<span class="summary-muted">—</span>`
        : `<span>Passed</span>`;
    return `<div class="summary-row" data-check-id="${k}"><span>${esc(label)}</span>${automatic}${manual}<div class="summary-links">${links}</div></div>`;
  });
  $("summary-links-title").textContent = summaryAllVoices
    ? "Flagged entries per voice"
    : "Flagged entries";
  $("result-checks").innerHTML = rows.join("");
}
function exportData() {
  const confirmed = new Set(
    data.samples.filter(clipComplete).map((take) => take.id),
  );
  const result = {
    ...data,
    human_reviews: Object.fromEntries(
      Object.entries(saved.reviews).filter(([id]) => confirmed.has(id)),
    ),
    draft_reviews: Object.fromEntries(
      Object.entries(saved.reviews).filter(([id]) => !confirmed.has(id)),
    ),
    human_reviewed: Object.fromEntries([...confirmed].map((id) => [id, true])),
    review_answer_convention: "true = problem; false = passes",
    human_voice_results: humanVoiceResults(),
    human_status: humanStatus(),
  };
  const blob = new Blob([JSON.stringify(result, null, 2)], {
      type: "application/json",
    }),
    a = document.createElement("a");
  a.href = URL.createObjectURL(blob);
  a.download = "benchmark-reviewed.json";
  a.click();
  setTimeout(() => URL.revokeObjectURL(a.href), 1000);
}
document.addEventListener("click", (e) => {
  const override = e.target.closest(".take-override");
  for (const menu of document.querySelectorAll(".take-override[open]"))
    if (menu !== override) menu.open = false;
  const takeButton = e.target.closest("[data-take-check]");
  if (takeButton) {
    const id = takeButton.dataset.sampleId;
    saved.reviews[id] ||= {};
    delete saved.reviewed[id];
    const value = takeButton.dataset.value === "true";
    if (saved.reviews[id][takeButton.dataset.takeCheck] === value)
      delete saved.reviews[id][takeButton.dataset.takeCheck];
    else saved.reviews[id][takeButton.dataset.takeCheck] = value;
    persist();
    refreshAnswers();
  }
  const bulk = e.target.closest("[data-entry-check]");
  if (bulk) {
    const first = data.samples.find((s) => s.id === bulk.dataset.entryId);
    const value = bulk.dataset.value === "true";
    const clear =
      entryAnswer(bulk.dataset.entryCheck, entryTakes(first)) === value;
    for (const take of entryTakes(first).filter((s) => s.status === "ok")) {
      saved.reviews[take.id] ||= {};
      delete saved.reviewed[take.id];
      if (clear) delete saved.reviews[take.id][bulk.dataset.entryCheck];
      else saved.reviews[take.id][bulk.dataset.entryCheck] = value;
    }
    persist();
    refreshAnswers();
  }

  const scoreButton = e.target.closest(".score-trigger");
  if (scoreButton) {
    const opening = scoreButton.getAttribute("aria-expanded") !== "true";
    for (const popover of document.querySelectorAll(".score-popover")) {
      popover.dataset.open = "false";
      popover.querySelector("button").setAttribute("aria-expanded", "false");
    }
    scoreButton.setAttribute("aria-expanded", String(opening));
    scoreButton.parentElement.dataset.open = String(opening);
  }
  const voiceCard = e.target.closest("[data-select-voice]");
  if (voiceCard && !e.target.closest("button, audio, select, label"))
    selectVoice(voiceCard.dataset.selectVoice);
  const languageButton = e.target.closest("[data-language]");
  if (languageButton && languageButton.tagName === "BUTTON") {
    languageFilter = languageButton.dataset.language;
    for (const b of document.querySelectorAll(".segmented button"))
      b.classList.toggle("active", b === languageButton);
    voicesPage = 0;
    ranking();
  }
  const resultVoice = e.target.closest("[data-open-voice]");
  if (resultVoice) {
    summaryAllVoices = false;
    voice = resultVoice.dataset.openVoice;
    persist();
    show("results");
  }
  const resultClip = e.target.closest("[data-open-entry]");
  if (resultClip) {
    const clip = data.samples.find(
      (s) => s.id === resultClip.dataset.openEntry,
    );
    if (clip) {
      voice = clip.speaker;
      index = samples().findIndex((s) => s.case_id === clip.case_id);
      show("review");
    }
  }
  const timelineClip = e.target.closest("[data-sample-index]");
  if (timelineClip && Number(timelineClip.dataset.sampleIndex) !== index) {
    index = Number(timelineClip.dataset.sampleIndex);
    openSample();
  }
  const screenButton = e.target.closest("button[data-screen]");
  if (screenButton) show(screenButton.dataset.screen);
  const review = e.target.closest("[data-review]");
  if (review) selectVoice(review.dataset.review);
});
$("previous").onclick = () => {
  index--;
  openSample();
};
$("next").onclick = advance;
$("finish").onclick = advance;
$("voices-prev").onclick = () => {
  voicesPage--;
  ranking();
};
$("voices-next").onclick = () => {
  voicesPage++;
  ranking();
};
$("checks-prev").onclick = () => {
  checksPage--;
  renderChecks();
};
$("checks-next").onclick = () => {
  checksPage++;
  renderChecks();
};
$("text-prev").onclick = () => {
  textPage--;
  renderTextPages();
};
$("text-next").onclick = () => {
  textPage++;
  renderTextPages();
};
$("notes").oninput = () => reviewField("notes", $("notes").value);
$("export").onclick = exportData;
$("voice").onchange = () => {
  if ($("voice").value === "__all__") {
    summaryAllVoices = true;
    results();
    return;
  }
  summaryAllVoices = false;
  const currentCase = sample()?.case_id;
  voice = $("voice").value;
  index = Math.max(0, matchingEntry(samples(), currentCase));
  persist();
  show(screen === "results" ? "results" : "review");
};
const options = (data.voice_ranking || [])
  .map(
    (v) =>
      `<option value="${esc(v.voice)}">${esc(voiceName(v.voice))} · ${v.language.toUpperCase()}</option>`,
  )
  .join("");
$("voice").innerHTML = options;
$("run-name").textContent = data.run.models.join(" · ");
$("voice").value = voice;
const incoming = new URLSearchParams(location.search);
if (data.voice_ranking.some((r) => r.voice === incoming.get("voice")))
  voice = incoming.get("voice");
let incomingClip = samples().findIndex(
  (s) =>
    s.case_id === incoming.get("case_id") &&
    s.reference_id === incoming.get("reference_id") &&
    String(s.seed) === incoming.get("seed"),
);
if (incomingClip < 0)
  incomingClip = samples().findIndex(
    (s) =>
      s.case_id === incoming.get("case_id") &&
      String(s.seed) === incoming.get("seed"),
  );
if (incomingClip < 0)
  incomingClip = matchingEntry(samples(), incoming.get("case_id"));
if (incomingClip >= 0) index = incomingClip;
$("voice").value = voice;
$("model-switch").innerHTML = modelPages
  .map(
    (m) =>
      `<option value="${esc(m.id)}" ${m.id === currentModel ? "selected" : ""} ${m.available === false ? "disabled" : ""}>${esc(m.label || m.id)}</option>`,
  )
  .join("");
$("model-switch").hidden = modelPages.length < 2;
$("run-name").hidden = modelPages.length > 1;
$("model-switch").onchange = () => {
  const target = modelPages.find((m) => m.id === $("model-switch").value);
  if (target && target.id !== currentModel)
    location.assign(contextUrl(target.url));
};
show(
  ["review", "results"].includes(incoming.get("screen"))
    ? incoming.get("screen") === "results" && incoming.get("case_id")
      ? "review"
      : incoming.get("screen")
    : "ranking",
);

document.addEventListener(
  "play",
  (event) => {
    for (const player of document.querySelectorAll("audio"))
      if (player !== event.target) player.pause();
  },
  true,
);

document.addEventListener("click", (event) => {
  const button = event.target.closest("[data-pron-audio]");
  if (!button) return;
  const audio = $(button.dataset.pronAudio);
  audio.currentTime = Number(button.dataset.pronStart);
  audio.play().catch(() => {});
});
document.addEventListener("keydown", (event) => {
  if (
    (event.key === "Enter" || event.key === " ") &&
    event.target.matches("[data-select-voice]")
  ) {
    event.preventDefault();
    selectVoice(event.target.dataset.selectVoice);
  }
  if (event.key === "Escape") {
    for (const popover of document.querySelectorAll(".score-popover")) {
      popover.dataset.open = "false";
      popover.querySelector("button").setAttribute("aria-expanded", "false");
    }
    document.activeElement?.blur();
  }
});

function positionScoreDetails(event) {
  const trigger = event.target.closest?.(".score-trigger");
  if (!trigger) return;
  const tooltip = trigger.parentElement.querySelector(".score-tooltip");
  const bounds = trigger.getBoundingClientRect();
  tooltip.style.left =
    Math.max(8, Math.min(bounds.left, innerWidth - tooltip.offsetWidth - 8)) +
    "px";
  tooltip.style.top =
    Math.max(
      8,
      Math.min(bounds.bottom + 8, innerHeight - tooltip.offsetHeight - 8),
    ) + "px";
}
document.addEventListener("pointerover", positionScoreDetails);
document.addEventListener("focusin", positionScoreDetails);

let layoutFrame = null;
function scheduleLayout() {
  if (layoutFrame != null) return;
  layoutFrame = requestAnimationFrame(() => {
    layoutFrame = null;
    if (screen === "ranking") ranking();
    else if (screen === "review") {
      renderTimeline();
      renderChecks();
      renderTextPages();
    }
  });
}
window.addEventListener("resize", scheduleLayout);
new ResizeObserver(scheduleLayout).observe(document.querySelector("main"));
const paragraphResize = new ResizeObserver(() => {
  if (screen === "review") requestAnimationFrame(renderTextPages);
});
for (const id of ["text", "asr-transcript", "other-asr-transcript"])
  paragraphResize.observe($(id));
document.fonts?.ready.then(scheduleLayout);
