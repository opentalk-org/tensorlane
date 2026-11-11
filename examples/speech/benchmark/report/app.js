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
const comparisonRows = data.model_comparison || [],
  voiceComparisonRows = data.voice_comparison || [];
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
  two_sentences: "Two sentences",
  three_sentences: "Three sentences",
  numbers: "Numbers",
  dates: "Dates",
  numbers_edge: "Complex numbers",
  dates_edge: "Complex dates",
  currency_edge: "Complex amounts",
  punctuation: "Mixed punctuation",
  period: "Full stops",
  ellipsis: "Ellipsis",
  comma: "Comma pauses",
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
  languagesMerged = false,
  modeFilter = "both",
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
// saved.reviews holds only what the reviewer chose (null: cleared); every other
// answer is the automatic verdict. Version 1 stored "problem" for every
// unanswered check; before it, a fully answered take counted as confirmed.
if (saved.answerDefaultsVersion == null)
  for (const take of data.samples)
    if (
      Object.keys(data.labels).every(
        (k) => typeof saved.reviews[take.id]?.[k] === "boolean",
      )
    )
      saved.reviewed[take.id] = true;
if (saved.answerDefaultsVersion === 1)
  for (const take of data.samples)
    if (!saved.reviewed[take.id])
      for (const k of Object.keys(data.labels))
        if (saved.reviews[take.id]?.[k] === true)
          delete saved.reviews[take.id][k];
saved.answerDefaultsVersion = 2;
const takesById = new Map(data.samples.map((take) => [take.id, take]));
// A check that does not apply to a take (a question check on a text without a question,
// the speaker check on a built-in voice) has no answer and is not asked for.
function applies(take, k) {
  return take.criteria?.[k]?.applicability !== "not_applicable";
}
function answerOf(take, k) {
  const review = saved.reviews[take.id],
    automatic = take.criteria?.[k]?.failed;
  if (review && k in review) return review[k] ?? undefined;
  if (!applies(take, k)) return undefined;
  return typeof automatic === "boolean" ? automatic : undefined;
}
function answered(take) {
  return Object.keys(labels).every(
    (k) => !applies(take, k) || typeof answerOf(take, k) === "boolean",
  );
}
const comparisonSort = {
  models: { column: null, descending: false },
  voices: { column: null, descending: false },
};
let checksPage = 0,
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
  const answer = answerOf(take, k);
  return `<div class="take-answer"><span>Take ${i + 1}</span><div class="answer-buttons">${[false, true].map((v) => `<button data-take-check="${esc(k)}" data-sample-id="${esc(take.id)}" data-value="${v}" aria-label="Take ${i + 1}: ${v ? "No" : "Yes"}, ${esc(labels[k])}" aria-pressed="${answer === v}" class="${answer === v ? "active" : ""}" ${take.status !== "ok" ? "disabled" : ""}>${v ? "No" : "Yes"}</button>`).join("")}</div></div>`;
}
function entryAnswer(k, takes) {
  const values = takes
    .filter((s) => s.status === "ok" && applies(s, k))
    .map((s) => answerOf(s, k));
  if (k === "inconsistent_generations" && values.some((v) => v === true))
    return true;
  if (values.length && values.every((v) => v === true)) return true;
  if (values.length && values.every((v) => v === false)) return false;
  return null;
}
function answerControl(k, takes) {
  const value = entryAnswer(k, takes);
  if (!takes.some((s) => applies(s, k)))
    return `<div class="entry-answer-control not-applicable">Does not apply to ${k === "wrong_speaker" && takes.every((s) => s.mode === "built-in") ? "a built-in voice" : "this text"}</div>`;
  const mixed =
    value == null &&
    takes.every((s) => !applies(s, k) || typeof answerOf(s, k) === "boolean");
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
function contextUrl(target, context = selectedContext()) {
  const url = new URL(target, location.href);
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
  renderComparisons();
  const list = (data.voice_ranking || []).filter(
    (r) => languageFilter === "all" || r.language === languageFilter,
  );
  const grid = $("ranks");
  const columns = Math.max(
    1,
    Math.floor(
      (grid.clientWidth + 8) / ((innerWidth <= 740 ? 160 : 245) + 8),
    ),
  );
  grid.style.gridTemplateColumns = `repeat(${columns}, minmax(0, 1fr))`;
  for (const audio of grid.querySelectorAll("audio")) audio.pause();
  grid.innerHTML = list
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
    if (row.querySelector(".not-applicable")) continue;
    const values = entryTakes(s)
      .filter((take) => take.status === "ok")
      .map((take) => answerOf(take, row.dataset.checkId));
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
      const value = answerOf(
        takesById.get(button.dataset.sampleId),
        button.dataset.takeCheck,
      );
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
const alignedPages = new Map();
function renderAlignedWords(id, take, audioId) {
  if (!take?.asr_transcript) return;
  const words = take.asr_words || [];
  const element = $(id),
    chunks = textPagination.get(id) || [element.textContent];
  const normalize = (word) =>
    word.toLocaleLowerCase().replace(/[^\p{L}\p{N}]/gu, "");
  let cursor = 0,
    heard = 0;
  const pages = chunks.map((chunk) =>
    (chunk.match(/\S+|\s+/gu) || []).map((token) => {
      if (!token.trim()) return { token };
      const item = { token, heard: heard++ },
        normalized = normalize(token);
      if (!normalized) return item;
      // A heard token is the source of its timed words: a number in digits has several,
      // "725" being seven, hundred, twenty and five over one span.
      let match = words.findIndex(
        (word, index) => index >= cursor && word.source === item.heard,
      );
      if (match < 0)
        match = words.findIndex(
          (word, index) => index >= cursor && normalize(word.word) === normalized,
        );
      if (match < 0) return item;
      cursor = match + 1;
      while (words[cursor]?.source === item.heard) cursor++;
      return { ...item, index: match };
    }),
  );
  const marks = new Map((take.asr_marks || []).map((m) => [m.word, m]));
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
    const mark = marks.get(item.heard),
      replaced = mark?.expected;
    if (mark?.missing.length) element.append(missingMark(mark.missing));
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
  if (visible === pages.at(-1) && marks.get(heard)?.missing.length)
    element.append(missingMark(marks.get(heard).missing));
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
  if (speakers.get(voiceId)?.adapter)
    return `<div class="reference-recording built-in-voice">Built-in voice</div>`;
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
    saved.reviewed[s.id] === true && answered(s)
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
        (clipComplete(s)
          ? [...hard].filter((k) => answerOf(s, k) === true).length
          : 0),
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
        row.status === "ok" && answered(row)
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
const modeNames = { clone: "Cloning", "built-in": "Built-in voices" };
// The mean, over the checks that apply in both modes and judged a take, of the share of
// takes each one passes.
function comparisonScore(r) {
  const shares = Object.keys(labels)
    .filter((k) => k !== "wrong_speaker" && r[k + "_judged"])
    .map((k) => 1 - r[k + "_failed"] / r[k + "_judged"]);
  return shares.length
    ? shares.reduce((sum, share) => sum + share, 0) / shares.length
    : null;
}
// One row per model and mode: counts are summed, each mean is weighted by the takes it
// averages, and the score is computed from the summed counts.
function mergeLanguages(rows) {
  const models = new Map();
  for (const r of rows) {
    const k = JSON.stringify([r.model, r.mode]);
    models.set(k, [...(models.get(k) || []), r]);
  }
  return [...models.values()].map((parts) => {
    const merged = {
      model: parts[0].model,
      mode: parts[0].mode,
      language: [...new Set(parts.map((r) => r.language))].sort().join("+"),
    };
    for (const k of Object.keys(parts[0]))
      if (/^(takes|generated|passed|evaluated)$|_(failed|judged)$/.test(k))
        merged[k] = parts.reduce((sum, r) => sum + (r[k] || 0), 0);
    for (const [k, weight] of [
      ["wer", "takes"],
      ["cer", "takes"],
      ["utmosv2", "generated"],
      ["voice_similarity", "generated"],
      ["phonemes_per_second", "generated"],
    ]) {
      const valued = parts.filter((r) => r[k] != null && r[weight]),
        total = valued.reduce((sum, r) => sum + r[weight], 0);
      merged[k] = total
        ? valued.reduce((sum, r) => sum + r[k] * r[weight], 0) / total
        : null;
    }
    merged.score = comparisonScore(merged);
    return merged;
  });
}
// The link a comparison row opens: its model's page, and for a voice's row that voice
// in Review at its first entry.
function comparisonLink(r, byVoice) {
  const page = modelPages.find(
    (m) => (m.label || m.id) === r.model && m.available !== false,
  );
  const here = page?.id === currentModel;
  if (!page || (byVoice && here && !reviewSamples(r.speaker).length))
    return esc(r.model);
  const context = byVoice
    ? { screen: "review", voice: r.speaker, clip: null }
    : selectedContext();
  return `<a href="${esc(contextUrl(here ? location.href : page.url, context))}" ${here ? `data-open-here="${esc(byVoice ? r.speaker : "")}"` : ""}>${esc(r.model)}</a>`;
}
// One comparison table: per model, language and mode, or per model, language, mode and voice.
function renderComparison(target, rows, sort, byVoice) {
  const number = (value, digits = 3) =>
    value == null ? "—" : Number(value).toFixed(digits);
  const percent = (value) =>
    value == null ? "—" : `${number(value * 100, 1)}%`;
  const share = (part, whole) => (whole ? part / whole : null);
  const checks = Object.keys(labels);
  // A column: its heading, the value it sorts by, and the text it shows.
  const columns = [
    ["Model", (r) => r.model, (r) => r.model],
    ...(byVoice
      ? [["Voice", (r) => r.speaker_name || r.speaker, (r) => r.speaker_name || r.speaker]]
      : []),
    ["Lang", (r) => r.language, (r) => r.language.toUpperCase()],
    ["Mode", (r) => modeNames[r.mode], (r) => modeNames[r.mode]],
    ["WER", (r) => r.wer, (r) => percent(r.wer)],
    ["CER", (r) => r.cer, (r) => percent(r.cer)],
    ["UTMOS", (r) => r.utmosv2, (r) => number(r.utmosv2)],
    [
      "Sim",
      (r) => r.voice_similarity,
      (r) => (r.mode === "built-in" ? "" : number(r.voice_similarity)),
    ],
    ["Phonemes/s", (r) => r.phonemes_per_second, (r) => number(r.phonemes_per_second, 2)],
    ["Score", (r) => r.score, (r) => percent(r.score)],
    [
      "Checks passed",
      (r) => share(r.passed, r.evaluated),
      (r) => `${percent(share(r.passed, r.evaluated))} (${r.passed}/${r.evaluated})`,
    ],
    // Per check, under its question: the takes that pass it, of those it judged.
    ...checks.map((k) => [
      labels[k],
      (r) => share(r[k + "_judged"] - r[k + "_failed"], r[k + "_judged"]),
      (r) =>
        r[k + "_judged"]
          ? `${percent(share(r[k + "_judged"] - r[k + "_failed"], r[k + "_judged"]))} (${r[k + "_judged"] - r[k + "_failed"]}/${r[k + "_judged"]})`
          : "—",
    ]),
  ];
  rows = rows.filter(
    (r) =>
      (languageFilter === "all" || r.language === languageFilter) &&
      (modeFilter === "both" || r.mode === modeFilter),
  );
  const mergeable = !byVoice && languageFilter === "all";
  if (mergeable && languagesMerged) rows = mergeLanguages(rows);
  if (sort.column != null) {
    const key = columns[sort.column][1],
      sign = sort.descending ? -1 : 1;
    // A row without a value stays last in either direction.
    rows = [...rows].sort((a, b) => {
      const x = key(a),
        y = key(b);
      if (x == null || y == null) return (x == null) - (y == null);
      return sign * (typeof x === "string" ? x.localeCompare(y) : x - y);
    });
  }
  const heading = ([title], column) =>
    `<th aria-sort="${sort.column !== column ? "none" : sort.descending ? "descending" : "ascending"}"><button data-sort="${column}" data-sort-table="${target}">${esc(title)}</button></th>`;
  // The table is rebuilt: it stays where it was scrolled sideways, and the heading clicked keeps the focus.
  const scrolled = $(target).querySelector(".comparison-scroll")?.scrollLeft || 0,
    focused = $(target).contains(document.activeElement)
      ? document.activeElement.dataset.sort
      : null;
  $(target).innerHTML =
    `<div class="model-comparison"><div class="comparison-heading"><h2>${byVoice ? "Models and voices" : "Models"}</h2>${byVoice ? "" : `<div class="comparison-controls"><div class="segmented" role="group" aria-label="Voices">${[["Cloning", "clone"], ["Built-in voices", "built-in"], ["Both", "both"]].map(([title, mode]) => `<button data-mode="${mode}" aria-pressed="${mode === modeFilter}" class="${mode === modeFilter ? "active" : ""}">${title}</button>`).join("")}</div><div class="segmented" role="group" aria-label="Languages">${[["Per language", false], ["Languages merged", true]].map(([title, merged]) => `<button data-merged="${merged}" aria-pressed="${mergeable && merged === languagesMerged}" class="${mergeable && merged === languagesMerged ? "active" : ""}" ${mergeable ? "" : "disabled"}>${title}</button>`).join("")}</div></div>`}</div><div class="comparison-scroll"><table><thead><tr>${columns.map(heading).join("")}</tr></thead><tbody>${rows.map((r) => `<tr>${columns.map(([title, , text], i) => (i === 0 ? `<th scope="row">${comparisonLink(r, byVoice)}</th>` : `<td data-label="${esc(title)}">${esc(text(r))}</td>`)).join("")}</tr>`).join("")}</tbody></table></div></div>`;
  const scroller = $(target).querySelector(".comparison-scroll");
  if (scroller) scroller.scrollLeft = scrolled;
  if (focused != null)
    $(target).querySelector(`[data-sort="${focused}"]`)?.focus({ preventScroll: true });
}
function renderComparisons() {
  const view = $("ranking"),
    top = view.scrollTop;
  renderComparison("summary-models", comparisonRows, comparisonSort.models, false);
  $("summary-voices").hidden = !voiceComparisonRows.length;
  renderComparison("summary-voices", voiceComparisonRows, comparisonSort.voices, true);
  view.scrollTop = top;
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
          const answer = perEntry ? entryAnswer(k, takes) : answerOf(take, k);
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
              (clipComplete(take) && answerOf(take, k) === true),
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
  const known = new Set(data.samples.map((take) => take.id));
  const touched = (id) =>
    saved.reviewed[id] === true ||
    Object.keys(saved.reviews[id] || {}).length > 0;
  // A marked take: its answers, where each came from, and the automatic values to compare with.
  const takes = data.samples
    .filter((take) => touched(take.id))
    .map((take) => {
      const review = saved.reviews[take.id] || {},
        answers = {},
        sources = {},
        automatic = {};
      for (const k of Object.keys(labels)) {
        const answer = answerOf(take, k),
          check = take.criteria?.[k];
        if (answer !== undefined) {
          answers[k] = answer;
          sources[k] = typeof review[k] === "boolean" ? "reviewer" : "automatic";
        }
        if (check)
          automatic[k] = {
            failed: check.failed ?? null,
            value: check.value ?? null,
            lower: check.lower ?? null,
            upper: check.upper ?? null,
          };
      }
      return {
        id: take.id,
        model: take.model,
        case_id: take.case_id,
        language: take.language,
        speaker: take.speaker,
        seed: take.seed,
        status: take.status,
        // Confirmed with Next; complete when every check also has an answer.
        confirmed: saved.reviewed[take.id] === true,
        complete: clipComplete(take),
        answers,
        answer_sources: sources,
        automatic,
        not_applicable: Object.keys(labels).filter((k) => !applies(take, k)),
        ...(review.notes ? { notes: review.notes } : {}),
        ...(review.unavailable ? { unavailable: true } : {}),
      };
    });
  // Marks this page stores for takes it does not show (an earlier run of the model).
  const unmatched = Object.fromEntries(
    [...new Set([...Object.keys(saved.reviews), ...Object.keys(saved.reviewed)])]
      .filter((id) => !known.has(id) && touched(id))
      .map((id) => [
        id,
        { review: saved.reviews[id] || {}, confirmed: saved.reviewed[id] === true },
      ]),
  );
  // Marks made on the pages of other models in this browser, as they are stored.
  const otherPages = {};
  for (let i = 0; i < localStorage.length; i++) {
    const name = localStorage.key(i);
    if (name === key || !name.startsWith("voice-review:")) continue;
    let other;
    try {
      other = JSON.parse(localStorage.getItem(name));
    } catch {
      continue;
    }
    const reviews = Object.fromEntries(
        Object.entries(other?.reviews || {}).filter(
          ([, review]) => Object.keys(review || {}).length,
        ),
      ),
      reviewed = Object.keys(other?.reviewed || {}).filter(
        (id) => other.reviewed[id] === true,
      );
    if (Object.keys(reviews).length || reviewed.length)
      otherPages[name] = { reviews, confirmed: reviewed };
  }
  // Nothing stored may be left out: every mark of this page is looked up in what is exported.
  const exported = new Map(takes.map((take) => [take.id, take])),
    missing = [];
  for (const id of new Set([...Object.keys(saved.reviews), ...Object.keys(saved.reviewed)])) {
    if (!touched(id) || id in unmatched) continue;
    const take = exported.get(id),
      review = saved.reviews[id] || {};
    if (!take) {
      missing.push(id);
      continue;
    }
    for (const [k, value] of Object.entries(review))
      if (
        (typeof value === "boolean" && take.answers[k] !== value) ||
        (k === "notes" && value && take.notes !== value) ||
        (k === "unavailable" && value && take.unavailable !== true)
      )
        missing.push(`${id}: ${k}`);
  }
  const result = {
    format: "tts-benchmark-review",
    version: 2,
    model: data.run.models,
    job_id: data.run.job_id,
    review_answer_convention: "true = problem; false = passes",
    labels,
    takes,
    unmatched,
    other_pages: otherPages,
    summary: {
      takes_on_page: data.samples.length,
      takes_exported: takes.length,
      confirmed: takes.filter((take) => take.confirmed).length,
      complete: takes.filter((take) => take.complete).length,
      reviewer_answers: takes.reduce(
        (sum, take) =>
          sum +
          Object.values(take.answer_sources).filter((v) => v === "reviewer").length,
        0,
      ),
      notes: takes.filter((take) => take.notes).length,
      unmatched: Object.keys(unmatched).length,
      other_pages: Object.keys(otherPages).length,
      missing,
    },
    human_voice_results: humanVoiceResults(),
    human_status: humanStatus(),
  };
  if (missing.length)
    alert(
      `Export is incomplete: ${missing.length} stored marks are not in the file. They are listed in summary.missing.`,
    );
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
    saved.reviews[id][takeButton.dataset.takeCheck] =
      answerOf(takesById.get(id), takeButton.dataset.takeCheck) === value
        ? null
        : value;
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
      saved.reviews[take.id][bulk.dataset.entryCheck] = clear ? null : value;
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
  const sortButton = e.target.closest("[data-sort]");
  if (sortButton) {
    const column = Number(sortButton.dataset.sort),
      sort =
        comparisonSort[
          sortButton.dataset.sortTable === "summary-voices" ? "voices" : "models"
        ];
    sort.descending = sort.column === column && !sort.descending;
    sort.column = column;
    renderComparisons();
  }
  const mergedButton = e.target.closest("[data-merged]");
  if (mergedButton) {
    languagesMerged = mergedButton.dataset.merged === "true";
    renderComparisons();
    $("summary-models")
      .querySelector(`[data-merged="${languagesMerged}"]`)
      .focus();
  }
  const modeButton = e.target.closest("[data-mode]");
  if (modeButton) {
    modeFilter = modeButton.dataset.mode;
    renderComparisons();
    $("summary-models").querySelector(`[data-mode="${modeFilter}"]`).focus();
  }
  // A row of the model this page shows needs no page load.
  const openHere = e.target.closest("[data-open-here]");
  if (openHere && !(e.ctrlKey || e.metaKey || e.shiftKey || e.altKey)) {
    e.preventDefault();
    $("model-switch").value = currentModel;
    if (openHere.dataset.openHere) {
      voice = openHere.dataset.openHere;
      index = 0;
      persist();
      show("review");
    }
  }
  const languageButton = e.target.closest("[data-language]");
  if (languageButton && languageButton.tagName === "BUTTON") {
    languageFilter = languageButton.dataset.language;
    for (const b of document.querySelectorAll("button[data-language]"))
      b.classList.toggle("active", b === languageButton);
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
// A link to a voice this model has no takes for opens Voices.
const incomingScreen =
  incoming.get("screen") === "review" &&
  incoming.get("voice") &&
  incoming.get("voice") !== voice &&
  !incoming.get("case_id")
    ? "ranking"
    : incoming.get("screen");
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
  ["review", "results"].includes(incomingScreen)
    ? incomingScreen === "results" && incoming.get("case_id")
      ? "review"
      : incomingScreen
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
