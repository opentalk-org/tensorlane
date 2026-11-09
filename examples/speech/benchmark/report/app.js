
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
for (const panel of document.querySelectorAll(".model-comparison")) {
  panel.hidden = comparisonRows.length === 0;
  const number = (v, digits = 3) => v == null ? "—" : Number(v).toFixed(digits);
  const percent = (v) => v == null ? "—" : `${number(v * 100, 1)}%`;
  panel.innerHTML = `<h2>Model comparison</h2><div class="comparison-scroll"><table><thead><tr><th>Model</th><th>Lang</th><th>WER ↓</th><th>CER ↓</th><th>UTMOS ↑</th><th>Sim ↑</th><th>Phonemes/s</th><th>Checks passed</th></tr></thead><tbody>${comparisonRows.map((r) => `<tr><th scope="row">${esc(r.model)}</th><td>${esc(r.language.toUpperCase())}</td><td>${percent(r.wer)}</td><td>${percent(r.cer)}</td><td>${number(r.utmosv2)}</td><td>${number(r.voice_similarity)}</td><td>${number(r.phonemes_per_second, 2)}</td><td>${r.passed}/${r.evaluated}</td></tr>`).join("")}</tbody></table></div><div class="comparison-notes"><span>WER/CER exclude confirmed looping.</span><span>Checks exclude pending and inapplicable.</span><span>Pocket identity calibration pending.</span></div>`;
}
const checkNames = {
  wrong_speaker: "Voice identity",
  tempo_changes: "Changes in pace",
  skipped_words: "WER / CER",
  punctuation_ignored: "Pauses",
  intonation_ignored: "Natural intonation",
  hallucinated_vocalizations: "Extra vocal sounds",
  acoustic_artifact: "Clicks & glitches",
  inconsistent_generations: "Inconsistent generations (voice, speed, intonation)",
  bad_speed: "Bad speed (too fast or too slow compared to prompt/text)",
  mispronunciation: "Pronunciation",
  bad_quality: "Audio clarity",
  question_exclamation_ignored: "Questions & exclamations",
  not_stopping: "Repeating or not stopping",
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
function statusTone(status) {
  return status === "pass"
    ? "success"
    : status === "disqualified"
      ? "danger"
      : "warning";
}
function humanLabel(status) {
  return status === "pass"
    ? "Passed"
    : status === "disqualified"
      ? "Not approved"
      : "Review incomplete";
}
function automaticLabel(status) {
  return status === "pass"
    ? "No major issues"
    : status === "disqualified"
      ? "Problems flagged"
      : "Needs review";
}
function moveIn(element) {
  if (element && !matchMedia("(prefers-reduced-motion: reduce)").matches)
    element.animate(
      [
        { opacity: 0.4, transform: element.id === "review" ? "none" : "translateY(6px)" },
        { opacity: 1, transform: "translateY(0)" },
      ],
      { duration: 170, easing: "cubic-bezier(.2,.8,.2,1)" },
    );
}
let languageFilter = "all",
  referenceSignature = "";
function setSaveStatus(text, tone = "neutral") {
  $("save-status").textContent = text;
  $("save-status").dataset.tone = tone;
}
function reviewKey(value) {
  let hash = 14695981039346656037n;
  for (const char of value)
    hash = BigInt.asUintN(
      64,
      (hash ^ BigInt(char.codePointAt(0))) * 1099511628211n,
    );
  return "voice-review:" + hash.toString(16);
}
const key = data.run.review_id || reviewKey(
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
saved.ranks ||= {};
let voice =
    saved.voice || data.voice_ranking?.[0]?.voice || data.samples[0]?.speaker,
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
  return [...entryGroups.values()].filter((rows) => rows[0].speaker === id).map((rows) => rows[0]);
}
function allEntries() {
  return data.voice_ranking.flatMap((v) => reviewSamples(v.voice));
}
function takeButtons(k, take, i, result = false) {
  const answer = saved.reviews[take.id]?.[k];
  return `<div class="take-answer"><span>Take ${i + 1}</span><div class="answer-buttons">${[false, true].map((v) => `<button data-take-check="${esc(k)}" data-sample-id="${esc(take.id)}" data-result="${result}" data-value="${v}" aria-label="Take ${i + 1}: ${v ? "Yes" : "No"}, ${esc(labels[k])}" aria-pressed="${answer === v}" class="${answer === v ? "active" : ""}" ${take.status !== "ok" ? "disabled" : ""}>${v ? "Yes" : "No"}</button>`).join("")}</div></div>`;
}
function entryAnswer(k, takes) {
  const values = takes.filter((s) => s.status === "ok").map((s) => saved.reviews[s.id]?.[k]);
  if (k === "inconsistent_generations" && values.some((v) => v === true)) return true;
  if (values.length && values.every((v) => v === true)) return true;
  if (values.length && values.every((v) => v === false)) return false;
  return null;
}
function answerControl(k, takes, result = false) {
  const value = entryAnswer(k, takes);
  const mixed = value == null && takes.every((s) => typeof saved.reviews[s.id]?.[k] === "boolean");
  const disabled = takes.every((s) => s.status !== "ok") ? "disabled" : "";
  return `<div class="entry-answer-control"><div class="answer-buttons">${[false, true].map((v) => `<button data-entry-check="${esc(k)}" data-entry-id="${esc(takes[0].id)}" data-result="${result}" data-value="${v}" aria-label="${v ? "Yes" : "No"}: ${esc(labels[k])}" aria-pressed="${value === v}" class="${value === v ? "active" : ""}" ${disabled}>${v ? "Yes" : "No"}</button>`).join("")}</div><span class="mixed-answer" ${mixed ? "" : "hidden"}>Mixed</span>${k !== "inconsistent_generations" ? `<details class="take-override"><summary aria-label="Per-take review: ${esc(labels[k])}" title="Per-take review">⋯</summary><div class="take-override-panel">${takes.map((take, i) => takeButtons(k, take, i, result)).join("")}</div></details>` : ""}</div>`;
}
const speakers = new Map((data.run.speakers || []).map((s) => [s.id, s])),
  samples = () => reviewSamples(voice),
  sample = () => samples()[index],
  labels = data.labels,
  hard = new Set(data.hard_gates),
  fmt = (v) => (v == null ? "—" : Number(v).toFixed(3)),
  voiceName = (id) =>
    (speakers.get(id)?.name || id || "").replace(/ · [a-f0-9]{5}$/i, "");
const modelPages = data.run.model_pages || [];
function selectedContext() {
  const resultClip =
    screen === "results"
      ? data.samples.find((s) => s.id === $("result-sample").value)
      : null;
  return {
    screen,
    voice:
      screen === "results"
        ? resultClip?.speaker || $("result-voice").value
        : voice,
    filterVoice: screen === "results" ? $("result-voice").value : null,
    clip: screen === "results" ? resultClip : sample(),
  };
}
function contextUrl(target) {
  const url = new URL(target, location.href),
    context = selectedContext();
  url.searchParams.set("screen", context.screen);
  url.searchParams.set("voice", context.voice);
  if (context.filterVoice)
    url.searchParams.set("filter_voice", context.filterVoice);
  else url.searchParams.delete("filter_voice");
  for (const field of ["case_id", "reference_id", "seed"])
    if (context.clip && context.screen !== "ranking")
      url.searchParams.set(field, context.clip[field]);
    else url.searchParams.delete(field);
  return url;
}
function rememberContext() {
  if (modelPages.length > 1)
    history.replaceState(null, "", contextUrl(location.href));
}
function referenceLabel(id, ref) {
  const index = (speakers.get(id)?.references || []).findIndex(
    (r) => r.id === ref,
  );
  return index < 0 ? ref : String.fromCharCode(65 + index);
}
function persist() {
  saved.voice = voice;
  try {
    localStorage.setItem(key, JSON.stringify(saved));
    setSaveStatus("✓ Saved", "success");
  } catch {
    setSaveStatus("Save failed · Download review", "danger");
  }
}
function show(name) {
  const previousScreen = screen;
  screen = name;
  document.body.dataset.screen = name;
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
function ranking() {
  $("ranks").innerHTML = (data.voice_ranking || [])
    .map((r) => {
      const rows = reviewSamples(r.voice),
        reviewed = rows.filter(complete).length;
      const preview =
        rows.find((s) => s.audio && s.category === "two_sentences")?.audio ||
        rows.find((s) => s.audio)?.audio;
      const ref = (speakers.get(r.voice)?.references || [])[0];
      const previewAudio = preview || ref?.audio;
      const passed = r.passed || 0;
      const total = passed + (r.failed || 0) + (r.pending || 0);
      const tone = r.failed
        ? "danger"
        : r.pending || !total
          ? "warning"
          : "success";
      return `<article class="voice-card ${r.rank === 1 ? "suggested" : ""}" data-select-voice="${esc(r.voice)}" tabindex="0" aria-label="Review ${esc(voiceName(r.voice))}" data-language="${esc(r.language)}" ${languageFilter !== "all" && languageFilter !== r.language ? "hidden" : ""}><div class="voice-card-top"><h2 class="voice-name">${esc(voiceName(r.voice))}</h2>${badge(r.language.toUpperCase(), "language-" + r.language)}</div><div class="voice-pass-count ${tone}"><b>${total ? passed + "<span> / " + total + "</span>" : "—"}</b><span>Criteria passed</span></div>${previewAudio ? `<audio controls preload="none" src="${esc(previewAudio)}" aria-label="${preview ? "Voice preview" : "Original recording"}: ${esc(voiceName(r.voice))}"></audio>` : ""}<div class="voice-card-bottom"><label class="rank-label">Rank<select data-rank="${esc(r.voice)}" aria-label="Your ranking for ${esc(voiceName(r.voice))}"><option value="">—</option>${data.voice_ranking.map((_, i) => `<option value="${i + 1}" ${saved.ranks[r.voice] === i + 1 ? "selected" : ""}>${i + 1}</option>`).join("")}</select></label><span class="reviewed-count">${reviewed}/${rows.length} reviewed</span><button class="${r.rank === 1 ? "primary" : ""}" data-review="${esc(r.voice)}">Review →</button></div></article>`;
    })
    .join("");
  $("overall-progress").textContent =
    `${allEntries().filter(complete).length} / ${allEntries().length} entries reviewed`;
}
function refreshAnswers() {
  const s = sample();
  if (!s) return;
  let answered = 0;
  for (const row of document.querySelectorAll("#checks .check")) {
    const values = entryTakes(s).filter((take) => take.status === "ok").map((take) => saved.reviews[take.id]?.[row.dataset.checkId]);
    if (row.dataset.checkId === "inconsistent_generations" ? entryAnswer(row.dataset.checkId, entryTakes(s)) != null : values.length && values.every((v) => typeof v === "boolean")) answered++;
    const shared = entryAnswer(row.dataset.checkId, entryTakes(s));
    row.querySelector(".mixed-answer").hidden = !(shared == null && values.length && values.every((v) => typeof v === "boolean"));
    for (const button of row.querySelectorAll("[data-entry-check]")) {
      const active = shared === (button.dataset.value === "true");
      button.classList.toggle("active", active);
      button.setAttribute("aria-pressed", String(active));
    }
    if (values.some((v) => v === true)) row.dataset.answer = "yes";
    else if (values.every((v) => v === false)) row.dataset.answer = "no";
    else delete row.dataset.answer;
    for (const button of row.querySelectorAll("[data-take-check]")) {
      const value = saved.reviews[button.dataset.sampleId]?.[button.dataset.takeCheck];
      const active = value === (button.dataset.value === "true");
      button.classList.toggle("active", active);
      button.setAttribute("aria-pressed", String(active));
    }
  }
  renderTimeline();
  $("answer-progress").textContent = `${answered} / ${Object.keys(labels).length} reviewed`;
}
function renderTimeline() {
  const rows = samples();
  const signature = rows.map((s) => s.id).join("|");
  if ($("sample-timeline").dataset.signature !== signature) {
    $("sample-timeline").innerHTML = rows
      .map(
        (s, i) =>
          `<button class="timeline-clip" data-sample-index="${i}" title="${esc(s.text)}"><span class="timeline-number">${i + 1}</span><span class="timeline-label">${esc(categoryName(s))}<small></small></span></button>`,
      )
      .join("");
    $("sample-timeline").dataset.signature = signature;
  }
  for (const [i, button] of [...$("sample-timeline").children].entries()) {
    const reviewed = complete(rows[i]);
    const partial = entryTakes(rows[i]).some((take) => Object.keys(labels).some(
      (k) => typeof saved.reviews[take.id]?.[k] === "boolean",
    ));
    const status = reviewed
      ? "Reviewed"
      : partial
        ? "In progress"
        : "Not reviewed";
    button.dataset.status = reviewed
      ? "complete"
      : partial
        ? "partial"
        : "pending";
    button.classList.toggle("current", i === index);
    if (i === index) button.setAttribute("aria-current", "step");
    else button.removeAttribute("aria-current");
    button.querySelector("small").textContent = status;
    button.setAttribute(
      "aria-label",
      `Clip ${i + 1}: ${categoryName(rows[i])}, ${status}`,
    );
  }
}
function renderReferences() {
  const refs = speakers.get(voice)?.references || [],
    signature = JSON.stringify([voice, refs.map((r) => r.audio)]);
  if (signature === referenceSignature) return;
  referenceSignature = signature;
  $("references").innerHTML = referenceRecordings(voice);
}
function audioMetrics(metrics, reference = false) {
  const fields = [["UTMOSv2", "utmosv2"], ["WER", "wer"], ["CER", "cer"], ["F0 (Hz)", "f0_mean_hz"], ["Phonemes/s", "phonemes_per_second"]];
  if (!reference) fields.push(["Voice sim", "voice_similarity"]);
  return fields
    .map(([label, k]) => `<span>${label}<b>${fmt(metrics?.[k])}</b></span>`).join("");
}
function renderPronunciation(transcriptId, sample, audioId) {
  const transcript = $(transcriptId);
  let panel = $(transcriptId + "-pronunciation");
  if (!panel) {
    panel = document.createElement("div");
    panel.id = transcriptId + "-pronunciation";
    panel.className = "pronunciation-findings";
    transcript.after(panel);
  }
  const findings = sample?.pronunciation?.findings || [];
  panel.hidden = findings.length === 0;
  panel.innerHTML = findings.length ? `<span>Pronunciation · ${findings.length}</span>${findings.map((w) => `<button type="button" data-pron-audio="${esc(audioId)}" data-pron-start="${Math.max(0, (w.start || 0) - 0.16)}" title="${esc(`${w.expected} → ${w.detected}\nAcoustic margin ${fmt(w.score)}; threshold ${fmt(sample.pronunciation.lower)}${w.transcript_error ? '\nAlso WER/CER' : ''}`)}">${esc(w.word)}${w.transcript_error ? '<small>WER/CER</small>' : ''}</button>`).join("")}` : "";
}
function referenceRecordings(voiceId) {
  return (speakers.get(voiceId)?.references || []).slice(0, 1).map((r) =>
    `<div class="reference-recording"><strong>Original ${esc(referenceLabel(voiceId, r.id))}</strong><audio controls preload="metadata" src="${esc(r.audio || "")}" aria-label="Original recording ${esc(referenceLabel(voiceId, r.id))}"></audio><div class="reference-metrics">${audioMetrics(r.metrics, true)}</div></div>`
  ).join("");
}
function clipComplete(s) {
  if (s.status !== "ok") return saved.reviews[s.id]?.unavailable === true;
  return Object.keys(labels).every(
    (k) => typeof saved.reviews[s.id]?.[k] === "boolean",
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
        Object.entries(saved.reviews[s.id] || {}).filter(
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
      manual_rank: saved.ranks[v.voice] || null,
    };
  });
}
function autoStatus(id) {
  const rows = (data.voice_ranking || []).filter(
    (r) => id === "all" || r.voice === id,
  );
  return rows.some((r) => r.status === "disqualified")
    ? "disqualified"
    : rows.length && rows.every((r) => r.status === "pass")
      ? "pass"
      : "pending";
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
  $("review-title").textContent = voiceName(voice);
  $("result-voice").value = voice;
  resultSamples();
  $("review-progress").textContent =
    `Entry ${index + 1} / ${rows.length} · ${rows.filter(complete).length} reviewed`;
  $("progress").max = rows.length;
  $("progress").value = rows.filter(complete).length;
  renderReferences();
  $("original-panel").querySelector(".badge").textContent = "1 recording";
  const takes = entryTakes(s);
  $("sample-label").textContent =
    `${categoryName(s)} · ${takes.length} takes`;
  $("text").textContent = s.text;
  $("take-metrics").innerHTML = audioMetrics(s.metrics);
  $("asr-transcript").textContent = s.asr_transcript ?? "Unavailable";
  renderPronunciation("asr-transcript", s, "audio");
  if (s.asr_transcript === "") $("asr-transcript").textContent = "Empty transcript";
  $("audio").hidden = !s.audio;
  if ($("audio").getAttribute("src") !== s.audio) {
    $("audio").src = s.audio || "";
    $("audio").load();
  }
  $("generation-error").textContent = s.error || "";
  $("failure-message").hidden = s.status === "ok";
  $("failure-details").hidden = s.status === "ok";
  $("review-fields").disabled = takes.every((take) => take.status !== "ok");
  $("skip-failed").hidden = takes.every((take) => take.status === "ok");
  $("other-audio").pause();
  const other = takes[1];
  $("other-take-metrics").innerHTML = audioMetrics(other?.metrics);
  renderPronunciation("other-asr-transcript", other, "other-audio");
  $("other-audio").hidden = !other?.audio;
    $("other-asr-transcript-block").hidden = !other;
    $("other-asr-transcript").textContent = other?.asr_transcript === "" ? "Empty transcript" : (other?.asr_transcript ?? "Unavailable");
  $("other-label").textContent = other
    ? (other.status === "ok" ? "Take 2" : "Take 2 · Generation failed")
    : "Another take unavailable";
  if (other && $("other-audio").getAttribute("src") !== other.audio)
    $("other-audio").src = other.audio;
  $("checks").innerHTML = Object.keys(labels).map((k) =>
    `<div class="check" data-check-id="${k}" role="group" aria-labelledby="question-${k}"><span class="check-question" id="question-${k}">${esc(labels[k])}</span><div class="paired-answers">${answerControl(k, takes)}</div></div>`
  ).join("");
  refreshRating();
  $("notes").value = review.notes || "";
  $("previous").disabled = index === 0;
  $("next").hidden = index === rows.length - 1;
  $("finish").hidden = index !== rows.length - 1;
  persist();
  refreshAnswers();
  const currentClip = $("sample-timeline").children[index];
  if (currentClip) {
    const strip = $("sample-timeline");
    strip.scrollLeft = Math.max(
      0,
      currentClip.offsetLeft -
        strip.offsetLeft -
        strip.clientWidth / 2 +
        currentClip.offsetWidth / 2,
    );
  }
  setSaveStatus(
    complete(s) ? "✓ Saved" : "Not reviewed",
    complete(s) ? "success" : "neutral",
  );
  rememberContext();
  moveIn($("sample-panel"));
  moveIn($("review-fields"));
}
function refreshRating() {
  const value = saved.reviews[sample()?.id]?.quality;
  for (const button of $("quality").querySelectorAll("[data-rating]")) {
    const active = value === Number(button.dataset.rating);
    button.classList.toggle("active", active);
    button.setAttribute("aria-pressed", String(active));
  }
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
  refreshRating();
}
function advance() {
  if (index < samples().length - 1) {
    index++;
    openSample();
    window.scrollTo({ top: 0, behavior: "instant" });
  } else show("results");
}
function humanVoiceResultsForClip(s) {
  if (
    Object.keys(labels).some(
      (k) => hard.has(k) && saved.reviews[s.id]?.[k] === true,
    )
  )
    return "disqualified";
  return clipComplete(s) ? "pass" : "pending";
}
function results() {
  const selected = $("result-voice").value || voice;
  const all =
    selected === "all"
      ? data.voice_ranking.flatMap((v) => reviewSamples(v.voice))
      : reviewSamples(selected);
  const selectedSample = $("result-sample").value;
  const rows =
    (selectedSample === "all" ? all : all.filter((s) => s.id === selectedSample)).flatMap(entryTakes);
  $("result-timeline").innerHTML =
    `<button class="timeline-clip ${selectedSample === "all" ? "current" : ""}" data-result-sample="all">Overview</button>` +
    all
      .map((s, i) => {
        const flagged =
          entryTakes(s).some((take) => Object.values(take.criteria || {}).some((c) => c.failed === true) ||
          Object.keys(labels).some((k) => saved.reviews[take.id]?.[k] === true));
        const status = flagged
          ? "Problems flagged"
          : complete(s)
            ? "Reviewed"
            : "Not reviewed";
        return `<button class="timeline-clip ${s.id === selectedSample ? "current" : ""}" data-result-sample="${esc(s.id)}" data-status="${flagged ? "flagged" : complete(s) ? "complete" : "pending"}" ${s.id === selectedSample ? 'aria-current="step"' : ""} title="${esc(s.text)}"><span class="timeline-number">${i + 1}</span><span class="timeline-label">${esc(categoryName(s))}<small>${status}</small></span></button>`;
      })
      .join("");
  const clip = selectedSample === "all" ? null : rows[0];
  $("result-clip").hidden = !clip;
  if (clip) {
    $("result-clip-title").textContent =
      `${categoryName(clip)} · ${rows.length} takes`;
    $("result-clip-text").textContent = clip.text;
    $("result-take-metrics").innerHTML = audioMetrics(clip.metrics);
    $("result-asr-transcript").textContent = clip.asr_transcript ?? "Unavailable";
    renderPronunciation("result-asr-transcript", clip, "result-audio");
    if (clip.asr_transcript === "") $("result-asr-transcript").textContent = "Empty transcript";
    $("result-audio").hidden = !clip.audio;
    if ($("result-audio").getAttribute("src") !== clip.audio)
      $("result-audio").src = clip.audio || "";
    const other = rows[1];
    $("result-other-take-metrics").innerHTML = audioMetrics(other?.metrics);
    renderPronunciation("result-other-asr-transcript", other, "result-other-audio");
    $("result-other-audio").hidden = !other?.audio;
    $("result-other-asr-transcript-block").hidden = !other;
    $("result-other-asr-transcript").textContent = other?.asr_transcript === "" ? "Empty transcript" : (other?.asr_transcript ?? "Unavailable");
    $("result-other-label").textContent = other
      ? (other.status === "ok" ? "Take 2" : "Take 2 · Generation failed")
      : "Another take unavailable";
    if (other && $("result-other-audio").getAttribute("src") !== other.audio)
      $("result-other-audio").src = other.audio;
    if ($("result-references").dataset.voice !== clip.speaker) {
      $("result-references").innerHTML = referenceRecordings(clip.speaker);
      $("result-references").dataset.voice = clip.speaker;
    }
    $("result-reference-count").textContent =
      "1 recording";
  } else {
    for (const audio of $("result-clip").querySelectorAll("audio"))
      audio.pause();
  }
  const total = rows.filter(clipComplete).length,
    autoFailures = rows.filter((s) =>
      Object.entries(s.criteria || {}).some(
        ([k, c]) => hard.has(k) && c.failed === true,
      ),
    ).length,
    humanFailures = rows.filter((s) =>
      Object.entries(saved.reviews[s.id] || {}).some(
        ([k, v]) => hard.has(k) && v === true,
      ),
    ).length;
  const human = clip
    ? (rows.some((s) => humanVoiceResultsForClip(s) === "disqualified") ? "disqualified" : rows.every(clipComplete) ? "pass" : "pending")
    : selected === "all"
      ? humanStatus()
      : humanVoiceResults().find((r) => r.voice === selected)?.status ||
        "pending";
  const automatic = clip
    ? rows.some((s) => Object.entries(s.criteria || {}).some(
        ([k, c]) => hard.has(k) && c.failed === true,
      ))
      ? "disqualified"
      : rows.some((s) => Object.values(s.criteria || {}).some(
            (c) => c.failed == null && c.applicability !== "not_applicable",
          ))
        ? "pending"
        : "pass"
    : autoStatus(selected);
  $("results-progress").textContent =
    `${total} / ${rows.length} takes reviewed`;
  $("result-summary").innerHTML = [
    ["Your decision", humanLabel(human), statusTone(human)],
    ["Automatic checks", automaticLabel(automatic), statusTone(automatic)],
    ["Takes reviewed", `${total} / ${rows.length}`, "neutral"],
    [
      "Takes with must-pass problems",
      String(humanFailures),
      humanFailures ? "danger" : "success",
    ],
  ]
    .map(
      ([label, value, tone]) =>
        `<div class="value" data-tone="${tone}">${label}<b>${esc(value)}</b></div>`,
    )
    .join("");
  const comparisonCards = [];
  for (const [k, label] of Object.entries(labels)) {
    const criterionRows = k === "inconsistent_generations" ? [...new Map(rows.map((s) => [entryTakes(s)[0].id, entryTakes(s)[0]])).values()] : rows;
    const checks = criterionRows.map((s) => s.criteria?.[k]),
      counts = { yes: 0, no: 0, pending: 0, na: 0 },
      manual = { yes: 0, no: 0, pending: 0 },
      values = [],
      ranges = new Set();
    let same = 0,
      compared = 0;
    for (let i = 0; i < criterionRows.length; i++) {
      const c = checks[i],
        answer = k === "inconsistent_generations" ? entryAnswer(k, entryTakes(criterionRows[i])) : saved.reviews[criterionRows[i].id]?.[k];
      if (!c || c.failed == null) {
        counts[c?.applicability === "not_applicable" ? "na" : "pending"]++;
      } else counts[c.failed ? "yes" : "no"]++;
      if (c?.value != null) values.push(c.value);
      if (c && (c.lower != null || c.upper != null))
        ranges.add(
          `${c.lower == null ? "−∞" : fmt(c.lower)} … ${c.upper == null ? "∞" : fmt(c.upper)}`,
        );
      manual[answer == null ? "pending" : answer ? "yes" : "no"]++;
      if (c?.failed != null && answer != null) {
        compared++;
        if (c.failed === answer) same++;
      }
    }
    const autoDecision =
      criterionRows.length === 1
        ? checks[0]?.applicability === "not_applicable"
          ? "N/A"
          : checks[0]?.failed == null
            ? "Pending"
            : checks[0].failed
              ? "Yes"
              : "No"
        : `${counts.yes} / ${counts.no} / ${counts.pending} / ${counts.na}`;
    const humanDecision =
      criterionRows.length === 1
        ? entryAnswer(k, entryTakes(criterionRows[0])) == null
          ? "Pending"
          : entryAnswer(k, entryTakes(criterionRows[0]))
            ? "Yes"
            : "No"
        : `${manual.yes} / ${manual.no} / ${manual.pending}`;
    const autoTone = counts.yes
      ? "danger"
      : counts.pending
        ? "warning"
        : counts.no
          ? "success"
          : "neutral";
    const userTone = manual.yes
      ? "danger"
      : manual.pending
        ? "warning"
        : "success";
    const autoText = counts.yes
      ? criterionRows.length === 1
        ? "Problem flagged"
        : `${counts.yes} ${counts.yes === 1 ? "take" : "takes"} flagged`
      : counts.pending
        ? "Pending"
        : counts.no
          ? "No problems flagged"
          : "Not needed";
    const userText = manual.yes
      ? criterionRows.length === 1
        ? "Problem heard"
        : `${manual.yes} ${manual.yes === 1 ? "take" : "takes"} flagged`
      : manual.pending
        ? rows.length === 1
          ? "Not reviewed"
          : `${manual.pending} left to review`
        : "No problems heard";
    const different = compared > 0 && same < compared;
    const flaggedRows = [...new Map(rows.filter(
      (s) => s.criteria?.[k]?.failed === true || saved.reviews[s.id]?.[k] === true,
    ).map((s) => [entryTakes(s)[0].id, entryTakes(s)[0]])).values()];
    const clipLinks =
      !clip && flaggedRows.length
        ? `<div class="flagged-clips">${flaggedRows.map((s) => `<button data-result-sample="${esc(entryTakes(s)[0].id)}">Entry ${all.findIndex((r) => r.speaker === s.speaker && r.case_id === s.case_id) + 1} ↗</button>`).join("")}</div>`
        : "";
    const baseline = data.calibration?.[clip?.speaker]?.baseline || {};
    const referenceMetric = {
      wrong_speaker: "reference_similarity",
      bad_quality: "utmosv2",
      skipped_words: "wer",
      mispronunciation: "cer",
      bad_speed: "phonemes_per_second",
      intonation_ignored: "pitch_range",
    }[k];
    const fields = clip
      ? [
          ...criterionRows.map((s, i) => [k === "inconsistent_generations" ? "Pair score" : `Take ${i + 1} score`, fmt(s.criteria?.[k]?.value)]),
          ["Metric", checks[0]?.measure || "—"],
          ["Target range", ranges.size ? [...ranges].join(" / ") : "—"],
          ...criterionRows.map((s, i) => [k === "inconsistent_generations" ? "Pair automatic" : `Take ${i + 1} automatic`, s.criteria?.[k]?.failed == null ? "Pending" : s.criteria[k].failed ? "Problem flagged" : "No problem"]),
          ["Your review", humanDecision],
          [
            "Agreement",
            compared ? Math.round((same / compared) * 100) + "%" : "—",
          ],
          ...(referenceMetric && baseline[referenceMetric] != null
            ? [["Reference", fmt(baseline[referenceMetric])]]
            : []),
        ]
      : [];
    const scoreDetails = `<div class="score-popover"><button class="score-trigger" aria-expanded="false" aria-controls="score-${k}" aria-label="Scores for ${esc(checkNames[k] || label)}"><svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" aria-hidden="true"><circle cx="12" cy="12" r="9"/><path d="M12 11v6M12 7v1"/></svg></button><div class="score-tooltip" id="score-${k}"><strong>${esc(checkNames[k] || label)}</strong>${clip ? `<dl>${fields.map(([name, value]) => `<div><dt>${esc(name)}</dt><dd>${esc(value)}</dd></div>`).join("")}</dl>` : "<p>—</p>"}</div></div>`;
    const reviewControl = clip
      ? answerControl(k, rows, true)
      : badge(userText, userTone);
    comparisonCards.push(
      `<article class="result-card ${different ? "different" : ""}"><div class="result-card-heading"><h3>${esc(checkNames[k] || label)}</h3><div class="result-card-actions">${different ? '<span class="difference-label">Different answers</span>' : ""}${scoreDetails}</div></div><div class="result-pair"><div><span class="muted">Automatic</span>${badge(autoText, autoTone)}</div><div><span class="muted">Your review</span>${reviewControl}</div></div>${clipLinks}</article>`,
    );
  }
  $("result-checks").innerHTML = comparisonCards.join("");
  $("next-voice").textContent = data.samples.some((s) => !complete(s))
    ? "Next voice →"
    : "All results →";
  $("continue").textContent =
    total === all.length ? "Listen again →" : "Continue listening →";
  if (screen === "results") rememberContext();
}
function resultSamples() {
  const id = $("result-voice").value;
  $("result-sample").innerHTML =
    '<option value="all">All clips</option>' +
    (id === "all" ? allEntries() : reviewSamples(id))
      .map(
        (s) =>
          `<option value="${esc(s.id)}">${id === "all" ? esc(voiceName(s.speaker)) + " · " : ""}${esc(categoryName(s))}</option>`,
      )
      .join("");
  results();
}
function exportData() {
  const result = {
    ...data,
    human_reviews: saved.reviews,
    manual_voice_ranking: saved.ranks,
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
  const rating = e.target.closest("[data-rating]");
  if (rating) {
    const value = Number(rating.dataset.rating);
    reviewField("quality", saved.reviews[sample().id]?.quality === value ? null : value);
  }
  const override = e.target.closest(".take-override");
  for (const menu of document.querySelectorAll(".take-override[open]"))
    if (menu !== override) menu.open = false;
  const takeButton = e.target.closest("[data-take-check]");
  if (takeButton) {
    const id = takeButton.dataset.sampleId;
    saved.reviews[id] ||= {};
    const value = takeButton.dataset.value === "true";
    if (saved.reviews[id][takeButton.dataset.takeCheck] === value) delete saved.reviews[id][takeButton.dataset.takeCheck];
    else saved.reviews[id][takeButton.dataset.takeCheck] = value;
    persist();
    refreshAnswers();
    if (takeButton.dataset.result === "true") results();
  }
  const bulk = e.target.closest("[data-entry-check]");
  if (bulk) {
    const first = data.samples.find((s) => s.id === bulk.dataset.entryId);
    const value = bulk.dataset.value === "true";
    const clear = entryAnswer(bulk.dataset.entryCheck, entryTakes(first)) === value;
    for (const take of entryTakes(first).filter((s) => s.status === "ok")) {
      saved.reviews[take.id] ||= {};
      if (clear) delete saved.reviews[take.id][bulk.dataset.entryCheck];
      else saved.reviews[take.id][bulk.dataset.entryCheck] = value;
    }
    persist();
    refreshAnswers();
    if (bulk.dataset.result === "true") results();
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
    for (const card of document.querySelectorAll(".voice-card")) {
      card.hidden =
        languageFilter !== "all" && card.dataset.language !== languageFilter;
      if (card.hidden) card.querySelector("audio")?.pause();
    }
  }
  const resultClip = e.target.closest("[data-result-sample]");
  if (resultClip) {
    $("result-sample").value = resultClip.dataset.resultSample;
    results();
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
document.addEventListener("change", (e) => {
  if (e.target.dataset.rank) {
    const id = e.target.dataset.rank,
      rank = Number(e.target.value) || null,
      old = saved.ranks[id];
    for (const k of Object.keys(saved.ranks))
      if (k !== id && rank && saved.ranks[k] === rank)
        saved.ranks[k] = old || null;
    saved.ranks[id] = rank;
    persist();
    for (const select of document.querySelectorAll("[data-rank]"))
      select.value = saved.ranks[select.dataset.rank] || "";
  }
});
$("voice").onchange = () => selectVoice($("voice").value);
$("skip-failed").onclick = () => {
  for (const take of entryTakes(sample()).filter((s) => s.status !== "ok")) {
    saved.reviews[take.id] ||= {};
    saved.reviews[take.id].unavailable = true;
  }
  persist();
  advance();
};
$("previous").onclick = () => {
  index--;
  openSample();
};
$("next").onclick = advance;
$("finish").onclick = advance;
$("no-remaining").onclick = () => {
  const consistency = entryAnswer("inconsistent_generations", entryTakes(sample()));
  for (const take of entryTakes(sample()).filter((s) => s.status === "ok")) {
    saved.reviews[take.id] ||= {};
    for (const k of Object.keys(labels))
      if (k === "inconsistent_generations" && consistency != null) saved.reviews[take.id][k] = consistency;
      else if (typeof saved.reviews[take.id][k] !== "boolean") saved.reviews[take.id][k] = false;
  }
  persist();
  refreshAnswers();
};
$("notes").oninput = () => reviewField("notes", $("notes").value);
$("export").onclick = exportData;
$("export-results").onclick = exportData;
$("result-voice").onchange = resultSamples;
$("result-sample").onchange = results;
$("review-result-clip").onclick = () => {
  const clip = data.samples.find((s) => s.id === $("result-sample").value);
  if (!clip) return;
  voice = clip.speaker;
  index = samples().findIndex((s) => s.id === clip.id);
  show("review");
};
$("continue").onclick = () =>
  $("result-voice").value === "all"
    ? selectVoice(voice)
    : selectVoice($("result-voice").value);
$("next-voice").onclick = () => {
  const ids = (data.voice_ranking || []).map((v) => v.voice),
    i = ids.indexOf($("result-voice").value);
  const next = [...ids.slice(i + 1), ...ids.slice(0, i + 1)].find((id) =>
    data.samples.some((s) => s.speaker === id && !complete(s)),
  );
  if (next) selectVoice(next);
  else {
    $("result-voice").value = "all";
    resultSamples();
    show("results");
  }
};
const options = (data.voice_ranking || [])
  .map(
    (v) =>
      `<option value="${esc(v.voice)}">${esc(voiceName(v.voice))} · ${v.language.toUpperCase()}</option>`,
  )
  .join("");
$("voice").innerHTML = options;
$("result-voice").innerHTML =
  '<option value="all">All voices</option>' + options;
$("result-voice").value = voice;
$("run-name").textContent = data.run.models.join(" · ");
$("run-counts").textContent =
  `${speakers.size} voices · ${allEntries().length} entries · ${data.samples.length} takes`;
$("voice").value = voice;
const incoming = new URLSearchParams(location.search);
if (speakers.has(incoming.get("voice"))) voice = incoming.get("voice");
let incomingClip = samples().findIndex(
  (s) =>
    s.case_id === incoming.get("case_id") &&
    s.reference_id === incoming.get("reference_id") &&
    String(s.seed) === incoming.get("seed"),
);
if (incomingClip < 0) incomingClip = samples().findIndex(
  (s) => s.case_id === incoming.get("case_id") && String(s.seed) === incoming.get("seed"),
);
if (incomingClip < 0) incomingClip = samples().findIndex((s) => s.case_id === incoming.get("case_id"));
if (incomingClip >= 0) index = incomingClip;
$("voice").value = voice;
$("result-voice").value =
  incoming.get("filter_voice") ||
  (incoming.get("voice") === "all" ? "all" : voice);
resultSamples();
if (incomingClip >= 0) $("result-sample").value = samples()[index].id;
$("model-switch").innerHTML = modelPages
  .map(
    (m) =>
      `<option value="${esc(m.id)}" ${m.id === data.run.models[0] ? "selected" : ""} ${m.available === false ? "disabled" : ""}>${esc(m.label || m.id)}</option>`,
  )
  .join("");
$("model-switch").hidden = modelPages.length < 2;
$("run-name").hidden = modelPages.length > 1;
$("model-switch").onchange = () => {
  const target = modelPages.find((m) => m.id === $("model-switch").value);
  if (target && target.id !== data.run.models[0])
    location.assign(contextUrl(target.url));
};
show(
  ["review", "results"].includes(incoming.get("screen"))
    ? incoming.get("screen")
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
;
    
