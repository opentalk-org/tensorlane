---
name: tensorlane
description: Use when working in a Tensorlane project (a folder with `tl.toml`, `.tlane` files, the `tl` command), and whenever the user points at something on their Tensorlane screen ("this table", "this row", "here", "what I have open") or wants to be shown something from it. Covers seeing and controlling the user's Workbench tabs with `tl ui state` and `tl ui show`, HTML pages for custom views, and checking, running, querying and debugging pipelines.
---

# Tensorlane

A project is a folder with `tl.toml`. `.tlane` files declare tables and the operations that compute them; `tl run` computes what changed and stores a commit on a data branch. The user follows along in the Workbench, a browser window served by `tl ui`. You can see and control that window.

## See what the user sees

When the user says "this", "here", "that row" or asks about their screen, look before you answer or ask:

```sh
tl ui state          # page, project, branch, run, selection, open row, filters, query, errors, highlighted text
tl ui state --full   # also the visible rows, lines or text
tl ui tabs           # every open tab, the one used last first
```

Take names from the answer: `table`, `cell`, `open_row._id`, `file` with `lines`, `selected`, `run.commit`. A visible range is not the whole table; use `tl sql` for totals.

## Show instead of paste

Open the thing itself when the user should look at rows, media, code, a graph or a comparison. Answer in text when a number or a sentence is enough.

```sh
tl ui show data.tlane:clips --where "cer > 0.3" --sort cer --desc
tl ui show data.tlane:clips.cer --row <_id>      # one row, opened, at a column
tl ui show ops/audio.py:115-140   # marked until the next click
tl ui show vad_segment --graph
tl ui show --sql 'SELECT domain, avg(cer) FROM "data.tlane:clips" GROUP BY domain'
tl ui show --changes main local ops/audio.py     # before, after, then a file, table or operation
tl ui show --run <id>                            # also `latest`, `local`
tl ui show --errors                              # also --logs --history --fleet --storage --projects
tl ui show report.html                           # any self-contained HTML page
tl ui show --app rater                          # an app of tl.toml, started if needed
```

- It moves the user's screen at once. Show one thing per answer, the one that matters, and say in your text what you opened. Do not navigate while they are only asking a question about what is on it.
- The command waits until the page has loaded and prints what is shown. Exit 1 means it is not shown: read `error`, fix the target and try again. Never say something is on screen after a failure.
- If no tab is open, it prints a link. Give the user that link.

**Whose screen.** With one person connected, nothing to do. If a command lists several people, ask the user for their name (**Connect agent** in the Workbench's top bar shows it) and run `tl ui link NAME` once. Use `--as NAME` for someone else and `--all` only when the user wants everyone to see it. Never guess a person.

**No window found.** Start one with `tl ui --port 0`, or `tl ui --scan DIR --port 0` for several projects, and give the user the printed address. For a window on another machine use `tl ui link NAME --url http://host:port`.

## Custom views

When no page answers the question (a chart, a side-by-side, a review form), copy [view.html](view.html), change its query and `draw`, and `tl ui show` it.

- `const db = tl.connect()` opens the project at the version the page shows, and `await db.sql(text).all()` returns its rows. Also `db.schema()`, `await db.files.url(row.audio)` for audio, images and video, and `for await (const change of db.table(name).watch())`. The page can also edit and run (`db.table(name).upsert(rows)`, `db.run(target)`), except at an older version.
- Everything has to be inside the file. CDNs, fonts and `fetch` are blocked, and `errors` in the answer says what was.
- Aggregate and `LIMIT` in SQL. Do not load a whole table into the page.
- `tl.describe(() => ({ picked }))` adds values to `tl ui state`, so you can read what the user chose.
- A page worth keeping belongs in the project as `views/<name>.html`.

## Work on a pipeline

```sh
tl check                          # validate; --codegen after changing a `type`
tl plan pipeline.tlane:samples    # what would run, and why, without running it
tl run pipeline.tlane:samples     # or a preset from tl.toml: tl run quick
tl status --errors --group-by op
tl sql 'SELECT op, _id, message FROM errors LIMIT 20'
```

- Plan before a run that may be large, and read which operations recompute.
- Quote table names in SQL: `"file.tlane:table"`. `_id` identifies a row across runs and `_pos` is its position.
- System tables include `errors`, `logs`, `calls` and `jobs`. Add `--json` to any command for output to parse.
- `--branch NAME` keeps an experiment apart: `tl run … --branch exp`, then `tl ui show --changes main exp`.
- Do not run `tl reset`, `tl gc`, `tl store rm` or `tl push` unless the user asks.

This is only enough to look around. To write or change `.tlane` code, use [references/pipelines.md](references/pipelines.md), [references/cli.md](references/cli.md), and `docs/language.md`. Do not guess syntax.
