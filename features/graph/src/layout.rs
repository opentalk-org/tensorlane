//! The box drawing of `fg diagram`: a layered DAG (longest-path layers, barycenter
//! ordering, back edges for loops). Each box is as wide as its text, from `MIN_BOX` to
//! `MAX_BOX` columns, and a row holds the boxes of a layer that fit in `WIDTH`; a layer with
//! more continues on the next row. Edges spanning rows run down lanes between and beside
//! the boxes. A pure function of the `Diagram`: the same diagram gives the same bytes.

use std::collections::{BTreeMap, BTreeSet};

/// Columns a diagram fits in.
pub const WIDTH: usize = 120;
/// Widths of a box, borders included: two of the widest fit in a row.
const MIN_BOX: usize = 16;
const MAX_BOX: usize = 34;
/// Gutter between two boxes of a row: room for lanes.
const GUTTER: usize = 9;
/// Narrowest column of a box's table; columns that do not fit become a `+k` cell.
const MIN_COLUMN: usize = 6;
/// Widest a column of a box's table grows for its cells.
const MAX_COLUMN: usize = 20;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Diagram {
    pub boxes: Vec<NodeBox>,
    pub edges: Vec<Edge>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NodeBox {
    pub key: String,
    pub kind: BoxKind,
    pub title: String,
    pub notes: Vec<String>,
    pub columns: Vec<String>,
    pub rows: Vec<Vec<String>>,
}

/// A table box (inputs, views, yields tables) has square corners, an op's box round ones.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum BoxKind {
    #[default]
    Table,
    Op,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Edge {
    pub from: String,
    pub to: String,
    pub label: Vec<String>,
}

fn len(s: &str) -> usize {
    s.chars().count()
}

/// `s` on one line in at most `w` characters, cut with `…`.
fn fit(s: &str, w: usize) -> String {
    let s: String = s
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    if len(&s) <= w {
        return s;
    }
    s.chars()
        .take(w.saturating_sub(1))
        .chain((w > 0).then_some('…'))
        .collect()
}

fn pad(s: &str, w: usize) -> String {
    format!("{s}{}", " ".repeat(w.saturating_sub(len(s))))
}

/// Header and rows of a box's table in `max` characters: as many columns as fit at
/// `MIN_COLUMN` each, then a `+k` cell for the `k` that do not. Spare width goes to the
/// columns whose values are wider, left to right.
fn table_lines(columns: &[String], rows: &[Vec<String>], max: usize) -> Vec<String> {
    const SEP: usize = 3;
    let all = columns.len();
    if all == 0 {
        return vec![];
    }
    let more = |n: usize| {
        if n < all {
            SEP + len(&format!("+{}", all - n))
        } else {
            0
        }
    };
    let mut n = all;
    while n > 1 && MIN_COLUMN * n + SEP * (n - 1) + more(n) > max {
        n -= 1;
    }
    let cell = |r: &[String], i: usize| -> String {
        fit(r.get(i).map(String::as_str).unwrap_or(""), usize::MAX)
    };
    let natural: Vec<usize> = (0..n)
        .map(|i| {
            rows.iter()
                .map(|r| len(&cell(r, i)))
                .chain([len(&columns[i])])
                .max()
                .unwrap_or(0)
        })
        .collect();
    let mut w: Vec<usize> = natural.iter().map(|&v| v.min(MIN_COLUMN)).collect();
    let mut spare = max.saturating_sub(w.iter().sum::<usize>() + SEP * (n - 1) + more(n));
    while spare > 0 {
        let Some(i) = (0..n).find(|&i| w[i] < natural[i]) else {
            break;
        };
        let grow = (natural[i] - w[i]).min(spare);
        w[i] += grow;
        spare -= grow;
    }
    let line = |cells: Vec<String>| {
        cells
            .iter()
            .zip(&w)
            .map(|(c, &w)| pad(&fit(c, w), w))
            .collect::<Vec<_>>()
            .join(" │ ")
    };
    let hidden = format!(" │ +{}", all - n);
    let mut out = vec![line(columns[..n].to_vec())];
    for r in rows {
        out.push(line((0..n).map(|i| cell(r, i)).collect()));
    }
    for (k, l) in out.iter_mut().enumerate() {
        if n < all {
            l.push_str(&if k == 0 {
                hidden.clone()
            } else {
                format!(" │ {}", " ".repeat(len(&hidden) - 3))
            });
        }
        *l = l.trim_end().to_string();
    }
    out
}

/// Width of a box's table with every column as wide as its header and cells (cells up to
/// `MAX_COLUMN`), and at least `MIN_COLUMN`.
fn table_width(columns: &[String], rows: &[Vec<String>]) -> usize {
    let widths = columns.iter().enumerate().map(|(i, c)| {
        let cells = rows
            .iter()
            .map(|r| r.get(i).map_or(0, |v| len(v)).min(MAX_COLUMN))
            .max()
            .unwrap_or(0);
        len(c).max(cells).max(MIN_COLUMN)
    });
    widths.sum::<usize>() + 3 * columns.len().saturating_sub(1)
}

/// Width of a box, borders included: its widest line, within `MIN_BOX..=MAX_BOX`.
fn box_width(b: &NodeBox) -> usize {
    let text = std::iter::once(&b.title)
        .chain(&b.notes)
        .map(|s| len(s))
        .max()
        .unwrap_or(0);
    (text.max(table_width(&b.columns, &b.rows)) + 4).clamp(MIN_BOX, MAX_BOX)
}

/// `text` in lines of at most `w`: wrapped where `wrap` can, else cut into pieces of `w`.
fn lines_of(text: &str, w: usize) -> Vec<String> {
    let text = fit(text, usize::MAX);
    wrap(&text, w).unwrap_or_else(|| {
        let chars: Vec<char> = text.chars().collect();
        chars.chunks(w).map(|c| c.iter().collect()).collect()
    })
}

fn box_lines(b: &NodeBox, width: usize) -> Vec<String> {
    let inner = width - 4;
    let mut content: Vec<String> = std::iter::once(&b.title)
        .chain(&b.notes)
        .flat_map(|s| lines_of(s, inner))
        .collect();
    content.extend(table_lines(&b.columns, &b.rows, inner));
    let [tl, tr, bl, br] = match b.kind {
        BoxKind::Table => ['┌', '┐', '└', '┘'],
        BoxKind::Op => ['╭', '╮', '╰', '╯'],
    };
    let rule = "─".repeat(inner + 2);
    let mut out = vec![format!("{tl}{rule}{tr}")];
    out.extend(content.iter().map(|c| format!("│ {} │", pad(c, inner))));
    out.push(format!("{bl}{rule}{br}"));
    out
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Node {
    Box(usize),
    /// A lane: where an edge spanning rows passes one row.
    Lane,
}

struct Seg {
    /// The layout edge it is part of.
    edge: usize,
    from: usize,
    to: usize,
    /// The edge's label, on its first segment.
    label: Vec<String>,
    /// The edge points up (a loop): an arrowhead at its start, none at its end.
    back: bool,
    first: bool,
    last: bool,
}

/// Edges that close a cycle, found by depth-first search in box order.
fn back_edges(n: usize, edges: &[(usize, usize)]) -> BTreeSet<usize> {
    fn visit(
        v: usize,
        out: &[Vec<usize>],
        edges: &[(usize, usize)],
        state: &mut [u8],
        back: &mut BTreeSet<usize>,
    ) {
        state[v] = 1;
        for &e in &out[v] {
            let w = edges[e].1;
            match state[w] {
                0 => visit(w, out, edges, state, back),
                1 => {
                    back.insert(e);
                }
                _ => {}
            }
        }
        state[v] = 2;
    }
    let mut out = vec![vec![]; n];
    for (i, &(a, _)) in edges.iter().enumerate() {
        out[a].push(i);
    }
    let mut state = vec![0u8; n];
    let mut back = BTreeSet::new();
    for v in 0..n {
        if state[v] == 0 {
            visit(v, &out, edges, &mut state, &mut back);
        }
    }
    back
}

/// Longest-path layer of each box, and the boxes in topological order (ties by index).
fn layers(n: usize, edges: &[(usize, usize)]) -> (Vec<usize>, Vec<usize>) {
    let mut indegree = vec![0; n];
    let mut out = vec![vec![]; n];
    for &(a, b) in edges {
        indegree[b] += 1;
        out[a].push(b);
    }
    let mut ready: BTreeSet<usize> = (0..n).filter(|&v| indegree[v] == 0).collect();
    let mut layer = vec![0; n];
    let mut order = vec![];
    while let Some(v) = ready.pop_first() {
        order.push(v);
        for &w in &out[v] {
            layer[w] = layer[w].max(layer[v] + 1);
            indegree[w] -= 1;
            if indegree[w] == 0 {
                ready.insert(w);
            }
        }
    }
    (layer, order)
}

fn crossings(edges: &[(usize, usize)], pos: &[usize], layer: &[usize]) -> usize {
    let mut c = 0;
    for (i, a) in edges.iter().enumerate() {
        for b in &edges[i + 1..] {
            if layer[a.0] == layer[b.0] && layer[a.1] == layer[b.1] {
                let (s, t) = (
                    pos[a.0] as i64 - pos[b.0] as i64,
                    pos[a.1] as i64 - pos[b.1] as i64,
                );
                if s * t < 0 {
                    c += 1;
                }
            }
        }
    }
    c
}

/// The diagram as box drawings in ```text fences: one per connected part of the graph, in
/// the order their first boxes were defined, each under a line naming its roots.
pub fn render(d: &Diagram) -> String {
    components(d)
        .iter()
        .map(|c| {
            let drawing = draw_component(&written_far(c));
            debug_assert_eq!(drawing.crossed, 0, "an edge crosses a box");
            let mut out = format!("From {}:\n\n```text\n{}", drawing.roots, drawing.text);
            if !drawing.legend.is_empty() {
                out.push('\n');
                for l in &drawing.legend {
                    out.push_str(l);
                    out.push('\n');
                }
            }
            out.push_str("```\n");
            out
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// The weakly connected parts of a diagram, each with its boxes in definition order.
fn components(d: &Diagram) -> Vec<Diagram> {
    let index: BTreeMap<&str, usize> = d
        .boxes
        .iter()
        .enumerate()
        .map(|(i, b)| (b.key.as_str(), i))
        .collect();
    let mut part: Vec<usize> = (0..d.boxes.len()).collect();
    fn find(part: &mut [usize], v: usize) -> usize {
        let mut r = v;
        while part[r] != r {
            r = part[r];
        }
        part[v] = r;
        r
    }
    for e in &d.edges {
        if let (Some(&a), Some(&b)) = (index.get(e.from.as_str()), index.get(e.to.as_str())) {
            let (ra, rb) = (find(&mut part, a), find(&mut part, b));
            part[ra.max(rb)] = ra.min(rb);
        }
    }
    let mut out: BTreeMap<usize, Diagram> = BTreeMap::new();
    for (i, b) in d.boxes.iter().enumerate() {
        let r = find(&mut part, i);
        out.entry(r).or_default().boxes.push(b.clone());
    }
    for e in &d.edges {
        if let Some(&a) = index.get(e.from.as_str())
            && index.contains_key(e.to.as_str())
        {
            let r = find(&mut part, a);
            out.entry(r).or_default().edges.push(e.clone());
        }
    }
    out.into_values().collect()
}

/// What `draw` measured besides the text, for tests.
#[derive(Debug)]
pub(crate) struct Drawing {
    roots: String,
    pub(crate) text: String,
    pub(crate) legend: Vec<String>,
    /// Cells of a box an edge passes through: none, by construction.
    pub(crate) crossed: usize,
}

/// An edge that found no free lane: the layers of the rows it passes, each with its most
/// boxes in a row, and the edges of its lane (`from`, `to` keys).
struct Blocked {
    layers: Vec<(usize, usize)>,
    edges: Vec<(String, String)>,
}

/// One part, with fewer boxes per row in a layer whose rows have no free lane left for an
/// edge passing them; once no such layer can shrink, lanes may be shared, and an edge that
/// still finds none is written in its boxes instead of drawn.
pub(crate) fn draw_component(d: &Diagram) -> Drawing {
    let mut d = d.clone();
    let mut caps: BTreeMap<usize, usize> = BTreeMap::new();
    let mut share = false;
    loop {
        match draw(&d, &caps, share) {
            Ok(drawing) => return drawing,
            Err(blocked) => match blocked.layers.iter().find(|(_, widest)| *widest > 1) {
                Some(&(l, widest)) => {
                    caps.insert(l, widest - 1);
                }
                None if !share => share = true,
                None => d = written(&d, &blocked.edges),
            },
        }
    }
}

/// Layers an edge may span and still be drawn; a longer one becomes a line in each box.
const MAX_SPAN: usize = 2;

/// `d` with each edge that spans more than `MAX_SPAN` layers written instead of drawn: the
/// source box gets `→ also read by <targets>`, the target box `← also reads <sources>`. A
/// source op is named by the column it writes, since one op may write several tables.
fn written_far(d: &Diagram) -> Diagram {
    let r = rank(d);
    let mut layer = vec![0; d.boxes.len()];
    for (l, boxes) in r.by_layer.iter().enumerate() {
        for &v in boxes {
            layer[v] = l;
        }
    }
    let far: BTreeSet<usize> = r
        .resolved
        .iter()
        .enumerate()
        .filter(|(i, (a, b, _))| !r.back.contains(i) && layer[*b] > layer[*a] + MAX_SPAN)
        .map(|(i, _)| i)
        .collect();
    let gone: Vec<(String, String)> = far
        .iter()
        .map(|&i| {
            let (a, b, _) = r.resolved[i];
            (d.boxes[a].key.clone(), d.boxes[b].key.clone())
        })
        .collect();
    written(d, &gone)
}

/// `d` with the edges `gone` (`from`, `to` keys) written in their boxes instead of drawn.
fn written(d: &Diagram, gone: &[(String, String)]) -> Diagram {
    if gone.is_empty() {
        return d.clone();
    }
    let index: BTreeMap<&str, usize> = d
        .boxes
        .iter()
        .enumerate()
        .map(|(i, b)| (b.key.as_str(), i))
        .collect();
    let mut reads: BTreeMap<usize, Vec<String>> = BTreeMap::new();
    let mut read_by: BTreeMap<usize, Vec<String>> = BTreeMap::new();
    for (a, b) in gone {
        let (Some(&a), Some(&b)) = (index.get(a.as_str()), index.get(b.as_str())) else {
            continue;
        };
        reads.entry(b).or_default().push(written_by(&d.boxes[a]));
        read_by
            .entry(a)
            .or_default()
            .push(format!("`{}`", name_of(&d.boxes[b])));
    }
    let gone: BTreeSet<(&str, &str)> = gone.iter().map(|(a, b)| (a.as_str(), b.as_str())).collect();
    let mut out = d.clone();
    out.edges
        .retain(|e| !gone.contains(&(e.from.as_str(), e.to.as_str())));
    for (v, names) in read_by {
        out.boxes[v]
            .notes
            .push(format!("→ also read by {}", names.join(", ")));
    }
    for (v, names) in reads {
        out.boxes[v]
            .notes
            .push(format!("← also reads {}", names.join(", ")));
    }
    out
}

/// What an edge from `b` carries: an op's written column (its `→ table.column` line), else
/// the box's name.
fn written_by(b: &NodeBox) -> String {
    match b.notes.iter().find_map(|n| n.strip_prefix("→ ")) {
        Some(column) if b.kind == BoxKind::Op => column.to_string(),
        _ => format!("`{}`", name_of(b)),
    }
}

/// The name inside a box title's backticks.
fn name_of(b: &NodeBox) -> &str {
    b.title.split('`').nth(1).unwrap_or(&b.title)
}

/// `text` in lines of at most `w`, broken after a space, `(`, `,`, `.` or `=`; `None` if a
/// piece between those is longer.
fn wrap(text: &str, w: usize) -> Option<Vec<String>> {
    let mut pieces = vec![];
    let mut piece = String::new();
    for c in text.chars() {
        piece.push(c);
        if matches!(c, ' ' | '(' | ',' | '.' | '=') {
            pieces.push(std::mem::take(&mut piece));
        }
    }
    pieces.push(piece);
    let mut out = vec![];
    let mut line = String::new();
    for p in pieces {
        if len(&line) + len(p.trim_end()) > w && !line.trim().is_empty() {
            out.push(line.trim_end().to_string());
            line.clear();
        }
        if len(p.trim_end()) > w {
            return None;
        }
        line.push_str(if line.is_empty() { p.trim_start() } else { &p });
    }
    if !line.trim().is_empty() {
        out.push(line.trim_end().to_string());
    }
    Some(out)
}

/// A group of segments of one channel drawn as one tree: one source feeding several
/// targets (a trunk that splits), several sources merging into one target, or one edge.
struct Net {
    segs: Vec<usize>,
    kind: NetKind,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum NetKind {
    Single,
    FanOut,
    FanIn,
}

const MAX_LABEL_LINES: usize = 6;

/// Layers and order within each layer: the boxes' longest-path layers over the edges with
/// back edges reversed, ordered by barycenter sweeps to the fewest crossings.
struct Ranked<'a> {
    resolved: Vec<(usize, usize, &'a Edge)>,
    back: BTreeSet<usize>,
    layout: Vec<(usize, usize)>,
    preds: Vec<Vec<usize>>,
    roots: Vec<String>,
    by_layer: Vec<Vec<usize>>,
}

fn rank(d: &Diagram) -> Ranked<'_> {
    let n = d.boxes.len();
    let index: BTreeMap<&str, usize> = d
        .boxes
        .iter()
        .enumerate()
        .map(|(i, b)| (b.key.as_str(), i))
        .collect();
    let resolved: Vec<(usize, usize, &Edge)> = d
        .edges
        .iter()
        .filter_map(|e| Some((*index.get(e.from.as_str())?, *index.get(e.to.as_str())?, e)))
        .filter(|(a, b, _)| a != b)
        .collect();
    let pairs: Vec<(usize, usize)> = resolved.iter().map(|&(a, b, _)| (a, b)).collect();
    let back = back_edges(n, &pairs);
    let layout: Vec<(usize, usize)> = pairs
        .iter()
        .enumerate()
        .map(|(i, &(a, b))| if back.contains(&i) { (b, a) } else { (a, b) })
        .collect();
    let (box_layer_of, order) = layers(n, &layout);
    let mut preds = vec![vec![]; n];
    let mut succs = vec![vec![]; n];
    for &(a, b) in &layout {
        succs[a].push(b);
        preds[b].push(a);
    }
    let roots: Vec<String> = order
        .iter()
        .filter(|&&v| preds[v].is_empty())
        .map(|&v| format!("`{}`", name_of(&d.boxes[v])))
        .collect();

    // Order within each layer: barycenter sweeps until the order is stable, keeping the
    // order with the fewest crossings.
    let layer_count = box_layer_of.iter().max().map_or(0, |m| m + 1);
    let mut by_layer: Vec<Vec<usize>> = vec![vec![]; layer_count];
    for &v in &order {
        by_layer[box_layer_of[v]].push(v);
    }
    let mut pos = vec![0; n];
    let set_pos = |layers: &[Vec<usize>], pos: &mut [usize]| {
        for l in layers {
            for (i, &v) in l.iter().enumerate() {
                pos[v] = i;
            }
        }
    };
    set_pos(&by_layer, &mut pos);
    let mut best = (crossings(&layout, &pos, &box_layer_of), by_layer.clone());
    for sweep in 0..64 {
        let before = by_layer.clone();
        for down in [true, false] {
            let ls: Vec<usize> = if down {
                (1..layer_count).collect()
            } else {
                (0..layer_count.saturating_sub(1)).rev().collect()
            };
            for l in ls {
                let nb = if down { &preds } else { &succs };
                let bary = |v: usize| -> f64 {
                    if nb[v].is_empty() {
                        pos[v] as f64
                    } else {
                        nb[v].iter().map(|&u| pos[u] as f64).sum::<f64>() / nb[v].len() as f64
                    }
                };
                let mut keyed: Vec<(f64, usize, usize)> =
                    by_layer[l].iter().map(|&v| (bary(v), pos[v], v)).collect();
                keyed.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
                by_layer[l] = keyed.into_iter().map(|k| k.2).collect();
                set_pos(&by_layer, &mut pos);
            }
            let c = crossings(&layout, &pos, &box_layer_of);
            if c < best.0 {
                best = (c, by_layer.clone());
            }
        }
        if by_layer == before && sweep > 0 {
            break;
        }
    }
    Ranked {
        resolved,
        back,
        layout,
        preds,
        roots,
        by_layer: best.1,
    }
}

fn draw(d: &Diagram, caps: &BTreeMap<usize, usize>, share: bool) -> Result<Drawing, Blocked> {
    let Ranked {
        resolved,
        back,
        layout,
        preds,
        roots,
        by_layer,
    } = rank(d);
    let n = d.boxes.len();

    // Rows of the boxes of a layer that fit in `WIDTH` (at most as many as `caps` says);
    // each row sits as near its boxes' predecessors as it can.
    let w: Vec<usize> = d.boxes.iter().map(box_width).collect();
    let mut row_layer = vec![];
    let mut rows: Vec<Vec<usize>> = vec![];
    for (l, boxes) in by_layer.iter().enumerate() {
        let cap = caps.get(&l).copied().unwrap_or(usize::MAX);
        let mut row: Vec<usize> = vec![];
        let mut end = 0;
        for &v in boxes {
            if !row.is_empty() && (end + GUTTER + w[v] > WIDTH || row.len() >= cap) {
                rows.push(std::mem::take(&mut row));
                row_layer.push(l);
            }
            end = if row.is_empty() { 0 } else { end + GUTTER } + w[v];
            row.push(v);
        }
        rows.push(row);
        row_layer.push(l);
    }
    let widest = |l: usize| {
        rows.iter()
            .zip(&row_layer)
            .filter(|(_, rl)| **rl == l)
            .map(|(r, _)| r.len())
            .max()
            .unwrap_or(0)
    };
    let widest: BTreeMap<usize, usize> = (0..by_layer.len()).map(|l| (l, widest(l))).collect();
    let depth = rows.len();
    let mut layer = vec![0usize; n];
    for (r, row) in rows.iter().enumerate() {
        for &v in row {
            layer[v] = r;
        }
    }
    let mut x = vec![0usize; n];
    for row in &rows {
        let want: Vec<Option<usize>> = row
            .iter()
            .map(|&v| {
                let placed: Vec<usize> = preds[v]
                    .iter()
                    .filter(|&&u| layer[u] < layer[v])
                    .map(|&u| x[u] + w[u] / 2)
                    .collect();
                (!placed.is_empty()).then(|| placed.iter().sum::<usize>() / placed.len())
            })
            .collect();
        for (v, at) in row.iter().zip(place_row(row, &want, &w)) {
            x[*v] = at;
        }
    }

    // Edges spanning rows run down lanes: a column clear of the boxes of the rows it
    // passes and of the other lanes in those rows and in the channels it crosses (band
    // `2r + 1` is row `r`, band `2r + 2` the channel below it). The edges of one box share
    // one lane, a trunk each leaves above its target; an edge closing a loop has its own.
    // Lanes keep a blank column beside a box when they can; with `share`, a lane may be
    // another edge's.
    let mut nodes: Vec<Node> = (0..n).map(Node::Box).collect();
    let mut used: BTreeSet<(usize, usize)> = BTreeSet::new();
    let mut groups: BTreeMap<(usize, usize), Vec<usize>> = BTreeMap::new();
    for (i, &(a, b)) in layout.iter().enumerate() {
        if layer[b] > layer[a] + 1 {
            let key = if back.contains(&i) {
                (n + i, 0)
            } else {
                (a, 0)
            };
            groups.entry(key).or_default().push(i);
        }
    }
    // (group, row) → its lane node.
    let mut lane_at: BTreeMap<((usize, usize), usize), usize> = BTreeMap::new();
    for (key, edges) in &groups {
        let a = layout[edges[0]].0;
        let ra = layer[a];
        let rb = edges
            .iter()
            .map(|&i| layer[layout[i].1])
            .max()
            .unwrap_or(ra);
        let bands = 2 * ra + 2..=2 * rb;
        let clear = |c: usize, margin: usize, shared: bool| {
            (ra + 1..rb).all(|r| {
                rows[r]
                    .iter()
                    .filter(|&&v| matches!(nodes[v], Node::Box(_)))
                    .all(|&v| c + margin < x[v] || c >= x[v] + w[v] + margin)
            }) && (shared || bands.clone().all(|band| !used.contains(&(band, c))))
        };
        let ends: Vec<usize> = std::iter::once(a)
            .chain(edges.iter().map(|&i| layout[i].1))
            .collect();
        let target = ends.iter().map(|&v| x[v] + w[v] / 2).sum::<usize>() / ends.len();
        let tries: &[(usize, bool)] = if share {
            &[(1, false), (0, false), (0, true)]
        } else {
            &[(1, false), (0, false)]
        };
        let lane = tries.iter().find_map(|&(margin, shared)| {
            (0..WIDTH)
                .filter(|&c| clear(c, margin, shared))
                .min_by_key(|&c| (c.abs_diff(target), c))
        });
        let Some(lane) = lane else {
            return Err(Blocked {
                layers: (ra + 1..rb)
                    .map(|r| (row_layer[r], widest[&row_layer[r]]))
                    .collect(),
                edges: edges
                    .iter()
                    .map(|&i| (resolved[i].2.from.clone(), resolved[i].2.to.clone()))
                    .collect(),
            });
        };
        for band in bands {
            used.insert((band, lane));
        }
        for (r, row) in rows.iter_mut().enumerate().take(rb).skip(ra + 1) {
            nodes.push(Node::Lane);
            x.push(lane);
            layer.push(r);
            row.push(nodes.len() - 1);
            lane_at.insert((*key, r), nodes.len() - 1);
        }
    }
    let mut segs: Vec<Seg> = vec![];
    let mut trunk_drawn: BTreeSet<(usize, usize)> = BTreeSet::new();
    for (i, &(a, b)) in layout.iter().enumerate() {
        let (ra, rb) = (layer[a], layer[b]);
        let is_back = back.contains(&i);
        let mut label: Vec<String> = vec![];
        if is_back {
            label.push("loop".to_string());
        }
        label.extend(
            resolved[i]
                .2
                .label
                .iter()
                .filter(|l| !l.is_empty())
                .cloned(),
        );
        let seg = |from: usize, to: usize, label: Vec<String>, first: bool, last: bool| Seg {
            edge: i,
            from,
            to,
            label,
            back: is_back,
            first,
            last,
        };
        if rb == ra + 1 {
            segs.push(seg(a, b, label, true, true));
            continue;
        }
        let key = if is_back { (n + i, 0) } else { (a, 0) };
        if is_back {
            // The arrowhead and the label go where the loop's edge points: its start.
            segs.push(seg(a, lane_at[&(key, ra + 1)], label, true, false));
            for r in ra + 1..rb - 1 {
                segs.push(seg(
                    lane_at[&(key, r)],
                    lane_at[&(key, r + 1)],
                    vec![],
                    false,
                    false,
                ));
            }
            segs.push(seg(lane_at[&(key, rb - 1)], b, vec![], false, true));
            continue;
        }
        if trunk_drawn.insert(key) {
            let last_row = groups[&key]
                .iter()
                .map(|&e| layer[layout[e].1])
                .max()
                .unwrap_or(rb);
            segs.push(seg(a, lane_at[&(key, ra + 1)], vec![], true, false));
            for r in ra + 1..last_row - 1 {
                segs.push(seg(
                    lane_at[&(key, r)],
                    lane_at[&(key, r + 1)],
                    vec![],
                    false,
                    false,
                ));
            }
        }
        segs.push(seg(lane_at[&(key, rb - 1)], b, label, false, true));
    }
    let drawn: Vec<Vec<String>> = d
        .boxes
        .iter()
        .zip(&w)
        .map(|(b, &w)| box_lines(b, w))
        .collect();
    let width = |v: usize| match nodes[v] {
        Node::Box(i) => w[i],
        Node::Lane => 1,
    };
    let center = |x: &[usize], v: usize| x[v] + width(v) / 2;

    // Nets: a box's edges to several boxes of the next row share one trunk; the edges
    // left over that end in one box merge into it.
    let mut nets: Vec<Net> = vec![];
    let mut net_of = vec![usize::MAX; segs.len()];
    for kind in [NetKind::FanOut, NetKind::FanIn] {
        let mut groups: BTreeMap<(usize, usize), Vec<usize>> = BTreeMap::new();
        for (s, seg) in segs.iter().enumerate() {
            if net_of[s] != usize::MAX || seg.back {
                continue;
            }
            let end = match kind {
                NetKind::FanOut => seg.from,
                _ => seg.to,
            };
            if kind == NetKind::FanOut || matches!(nodes[end], Node::Box(_)) {
                groups.entry((layer[seg.from], end)).or_default().push(s);
            }
        }
        for (_, g) in groups {
            if g.len() > 1 {
                for &s in &g {
                    net_of[s] = nets.len();
                }
                nets.push(Net { segs: g, kind });
            }
        }
    }
    for (s, net) in net_of.iter_mut().enumerate() {
        if *net == usize::MAX {
            *net = nets.len();
            nets.push(Net {
                segs: vec![s],
                kind: NetKind::Single,
            });
        }
    }

    // Ports: each net or edge takes one port on the bottom border of its source and one on
    // the top border of its target, ordered by where the other end is.
    let mut src_x = vec![0; segs.len()];
    let mut dst_x = vec![0; segs.len()];
    for v in 0..nodes.len() {
        for bottom in [true, false] {
            let mut users: BTreeMap<(usize, usize), Vec<usize>> = BTreeMap::new();
            for (s, seg) in segs.iter().enumerate() {
                let mine = if bottom { seg.from } else { seg.to };
                if mine != v {
                    continue;
                }
                let shared = match nets[net_of[s]].kind {
                    NetKind::FanOut => bottom,
                    NetKind::FanIn => !bottom,
                    NetKind::Single => false,
                };
                let key = if shared { (0, net_of[s]) } else { (1, s) };
                users.entry(key).or_default().push(s);
            }
            let mut ordered: Vec<(usize, (usize, usize))> = users
                .iter()
                .map(|(k, ss)| {
                    let at: usize = ss
                        .iter()
                        .map(|&s| center(&x, if bottom { segs[s].to } else { segs[s].from }))
                        .sum::<usize>()
                        / ss.len();
                    (at, *k)
                })
                .collect();
            ordered.sort();
            let k = ordered.len();
            for (j, (_, key)) in ordered.into_iter().enumerate() {
                let px = match nodes[v] {
                    Node::Box(i) => x[v] + (j + 1) * w[i] / (k + 1),
                    Node::Lane => x[v],
                };
                for &s in &users[&key] {
                    if bottom {
                        src_x[s] = px;
                    } else {
                        dst_x[s] = px;
                    }
                }
            }
        }
    }

    // Channels: a row is as tall as its tallest box; below it, each net gets its rows:
    // a turn, and its labels beside the lines they belong to, wrapped to the room up to
    // the next line in the channel. A label that does not fit gets a `[k]` and a line in
    // the legend under the drawing.
    let height = |v: usize| match nodes[v] {
        Node::Box(i) => drawn[i].len(),
        Node::Lane => 1,
    };
    let mut y = vec![0usize; depth];
    let mut track = vec![None; segs.len()];
    let mut placed: Vec<Vec<(usize, usize, String)>> = vec![vec![]; depth];
    let mut channel = vec![0usize; depth];
    let mut legend: Vec<String> = vec![];
    let mut marked = 0;
    let mut top = 0;
    for l in 0..depth {
        y[l] = top;
        let h = rows[l].iter().map(|&v| height(v)).max().unwrap_or(1);
        let mine: Vec<usize> = (0..nets.len())
            .filter(|&k| layer[segs[nets[k].segs[0]].from] == l)
            .collect();
        let xs = |k: usize, src: bool| -> Vec<usize> {
            nets[k]
                .segs
                .iter()
                .map(|&s| if src { src_x[s] } else { dst_x[s] })
                .collect()
        };
        // A net turning at x turns after any net arriving at x has left it.
        let mut before: BTreeMap<usize, BTreeSet<usize>> = BTreeMap::new();
        for &a in &mine {
            for &b in &mine {
                if a != b && xs(a, true).iter().any(|sx| xs(b, false).contains(sx)) {
                    before.entry(b).or_default().insert(a);
                }
            }
        }
        let labelled = |k: usize| nets[k].segs.iter().any(|&s| !segs[s].label.is_empty());
        let key = |k: usize| {
            (
                labelled(k),
                xs(k, true).into_iter().max().unwrap_or(0),
                usize::MAX - k,
            )
        };
        let mut done = BTreeSet::new();
        let mut r = 0;
        while done.len() < mine.len() {
            let pending = || mine.iter().copied().filter(|k| !done.contains(k));
            let ready = pending()
                .filter(|k| before.get(k).is_none_or(|b| b.is_subset(&done)))
                .max_by_key(|&k| key(k))
                .or_else(|| pending().max_by_key(|&k| key(k)))
                .unwrap();
            let turns = |k: usize| nets[k].segs.iter().any(|&s| src_x[s] != dst_x[s]);
            let net = &nets[ready];
            // Labels beside the target lines after the turn for a trunk or an edge turning
            // left, else beside the source lines before it.
            let after = match net.kind {
                NetKind::FanOut => true,
                NetKind::FanIn => false,
                NetKind::Single => dst_x[net.segs[0]] < src_x[net.segs[0]],
            };
            // The lines beside this net's labels: nets placed above have turned onto their
            // targets, nets below still come down from their sources.
            let mut present = BTreeSet::new();
            for &k in &mine {
                let (src, dst) = match (k == ready, done.contains(&k), turns(k)) {
                    (true, _, _) => (!after, after),
                    (_, _, false) => (true, true),
                    (_, true, true) => (false, true),
                    (_, false, true) => (true, false),
                };
                present.extend(xs(k, true).into_iter().filter(|_| src));
                present.extend(xs(k, false).into_iter().filter(|_| dst));
            }
            let room = |lx: usize| {
                let next = present.range(lx.saturating_sub(1)..).next().copied();
                next.unwrap_or(WIDTH + 1)
                    .min(WIDTH + 1)
                    .saturating_sub(lx + 1)
            };
            done.insert(ready);
            let turns = turns(ready);
            let mut texts: Vec<(usize, Vec<String>)> = vec![];
            for &s in &net.segs {
                if segs[s].label.is_empty() {
                    continue;
                }
                let lx = if after { dst_x[s] } else { src_x[s] } + 2;
                let w = room(lx);
                let wrapped: Option<Vec<String>> = segs[s]
                    .label
                    .iter()
                    .map(|line| wrap(line, w))
                    .collect::<Option<Vec<Vec<String>>>>()
                    .map(|v| v.concat())
                    .filter(|v| v.len() <= MAX_LABEL_LINES);
                let lines = wrapped.unwrap_or_else(|| {
                    marked += 1;
                    let mark = format!("[{marked}]");
                    let e = &resolved[segs[s].edge];
                    let text = format!(
                        "{mark} from `{}` to `{}`: {}",
                        name_of(&d.boxes[e.0]),
                        name_of(&d.boxes[e.1]),
                        segs[s].label.join(" · ")
                    );
                    legend.extend(wrap(&text, WIDTH).unwrap_or_else(|| vec![text.clone()]));
                    if len(&mark) <= w { vec![mark] } else { vec![] }
                });
                texts.push((lx, lines));
            }
            let rows_needed = texts.iter().map(|(_, l)| l.len()).max().unwrap_or(0);
            let at = if after && turns { r + 1 } else { r };
            for (lx, lines) in texts {
                for (k, line) in lines.into_iter().enumerate() {
                    placed[l].push((lx, at + k, line));
                }
            }
            if turns {
                let t = if after { r } else { r + rows_needed };
                for &s in &net.segs {
                    track[s] = Some(t);
                }
                r += 1;
            }
            r += rows_needed;
        }
        channel[l] = h;
        top += h + if l + 1 < depth { r + 1 } else { 0 };
    }

    let mut g = Grid::default();
    for (i, lines) in drawn.iter().enumerate() {
        for (k, line) in lines.iter().enumerate() {
            g.text(x[i], y[layer[i]] + k, line);
        }
    }
    let mut marks: Vec<(usize, usize, char)> = vec![];
    for (s, seg) in segs.iter().enumerate() {
        let l = layer[seg.from];
        let c0 = y[l] + channel[l];
        let end = y[l + 1] - 1;
        let start = match nodes[seg.from] {
            Node::Box(i) => {
                let border = y[l] + drawn[i].len() - 1;
                marks.push((src_x[s], border, '┬'));
                border + 1
            }
            Node::Lane => y[l],
        };
        let (sx, dx) = (src_x[s], dst_x[s]);
        match track[s] {
            Some(t) => {
                if start == c0 + t {
                    g.at(sx, start).1 |= U;
                } else {
                    g.line((sx, start), (sx, c0 + t));
                }
                g.line((sx, c0 + t), (dx, c0 + t));
                g.line((dx, c0 + t), (dx, end));
            }
            None => g.line((sx, start), (sx, end)),
        }
        if seg.back && seg.first {
            marks.push((sx, start, '^'));
        }
        if let Node::Box(_) = nodes[seg.to]
            && seg.last
        {
            marks.push(if seg.back {
                (dx, end + 1, '┴')
            } else {
                (dx, end, 'v')
            });
        }
    }
    let mut crossed = 0;
    for (i, lines) in drawn.iter().enumerate() {
        for k in 1..lines.len() - 1 {
            for c in x[i] + 1..x[i] + w[i] - 1 {
                crossed += usize::from(g.at(c, y[layer[i]] + k).1 != 0);
            }
        }
    }
    for (mx, my, c) in marks {
        g.at(mx, my).0 = c;
    }
    for (l, texts) in placed.iter().enumerate() {
        for (lx, row, text) in texts {
            g.text(*lx, y[l] + channel[l] + row, text);
        }
    }
    Ok(Drawing {
        roots: roots.join(", "),
        text: g.render(),
        legend,
        crossed,
    })
}

/// Left columns of a row's boxes in order, `GUTTER` apart within `WIDTH`, their centers
/// as near the `want`ed ones as they can be: neighbors that would overlap move as a block
/// centered on their wants. A row that wants nothing is centered.
fn place_row(row: &[usize], want: &[Option<usize>], w: &[usize]) -> Vec<usize> {
    let total = row.iter().map(|&v| w[v]).sum::<usize>() + GUTTER * (row.len() - 1);
    // (first box, boxes, sum of wanted starts, width) of each block.
    let mut blocks: Vec<(usize, i64, i64, usize)> = vec![];
    for (i, &v) in row.iter().enumerate() {
        let wanted = match want[i] {
            Some(c) => c as i64 - (w[v] / 2) as i64,
            None => (WIDTH.saturating_sub(total) / 2) as i64,
        };
        let mut b = (i, 1, wanted, w[v]);
        while let Some(&p) = blocks.last() {
            let start = |b: (usize, i64, i64, usize)| b.2.div_euclid(b.1);
            if start(p) + (p.3 + GUTTER) as i64 <= start(b) {
                break;
            }
            let shift = (p.3 + GUTTER) as i64;
            b = (p.0, p.1 + b.1, p.2 + b.2 - shift * b.1, p.3 + GUTTER + b.3);
            blocks.pop();
        }
        blocks.push(b);
    }
    let mut x = vec![0usize; row.len()];
    for (first, count, sum, _) in blocks {
        let mut at = sum.div_euclid(count).max(0) as usize;
        for (i, &v) in row.iter().enumerate().skip(first).take(count as usize) {
            x[i] = at;
            at += w[v] + GUTTER;
        }
    }
    let mut end = 0;
    for (i, &v) in row.iter().enumerate() {
        x[i] = x[i].max(if i == 0 { 0 } else { end + GUTTER });
        end = x[i] + w[v];
    }
    let mut limit = WIDTH + GUTTER;
    for (i, &v) in row.iter().enumerate().rev() {
        x[i] = x[i].min(limit - GUTTER - w[v]);
        limit = x[i];
    }
    x
}

const U: u8 = 1;
const D: u8 = 2;
const L: u8 = 4;
const R: u8 = 8;

#[derive(Default)]
struct Grid {
    cells: Vec<Vec<(char, u8)>>,
}

impl Grid {
    fn at(&mut self, x: usize, y: usize) -> &mut (char, u8) {
        if self.cells.len() <= y {
            self.cells.resize(y + 1, vec![]);
        }
        let row = &mut self.cells[y];
        if row.len() <= x {
            row.resize(x + 1, (' ', 0));
        }
        &mut row[x]
    }
    fn text(&mut self, x: usize, y: usize, s: &str) {
        for (i, c) in s.chars().enumerate() {
            self.at(x + i, y).0 = c;
        }
    }
    /// An axis-aligned line from one point to another.
    fn line(&mut self, (x0, y0): (usize, usize), (x1, y1): (usize, usize)) {
        if x0 == x1 {
            let (a, b) = (y0.min(y1), y0.max(y1));
            for y in a..=b {
                let m = if a == b {
                    U | D
                } else if y == a {
                    D
                } else if y == b {
                    U
                } else {
                    U | D
                };
                self.at(x0, y).1 |= m;
            }
        } else {
            let (a, b) = (x0.min(x1), x0.max(x1));
            for x in a..=b {
                let m = if x == a {
                    R
                } else if x == b {
                    L
                } else {
                    L | R
                };
                self.at(x, y0).1 |= m;
            }
        }
    }
    fn render(&self) -> String {
        let mut out = String::new();
        for row in &self.cells {
            let line: String = row
                .iter()
                .map(|&(c, m)| match (c, m) {
                    (' ', 0) => ' ',
                    (' ', m) => match m {
                        _ if m == U | D | L | R => '┼',
                        _ if m == U | D | R => '├',
                        _ if m == U | D | L => '┤',
                        _ if m == L | R | D => '┬',
                        _ if m == L | R | U => '┴',
                        _ if m == D | R => '┌',
                        _ if m == D | L => '┐',
                        _ if m == U | R => '└',
                        _ if m == U | L => '┘',
                        _ if m & (L | R) != 0 && m & (U | D) == 0 => '─',
                        _ => '│',
                    },
                    (c, _) => c,
                })
                .collect();
            out.push_str(line.trim_end());
            out.push('\n');
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(key: &str, columns: &[&str]) -> NodeBox {
        NodeBox {
            key: key.into(),
            kind: BoxKind::Table,
            title: format!("table `{key}`"),
            notes: vec![],
            columns: columns.iter().map(|c| c.to_string()).collect(),
            rows: vec![],
        }
    }

    fn e(from: &str, to: &str, label: &[&str]) -> Edge {
        Edge {
            from: from.into(),
            to: to.into(),
            label: label.iter().map(|l| l.to_string()).collect(),
        }
    }

    fn docs() -> NodeBox {
        let mut d = b("docs", &["text", "_id"]);
        d.rows = vec![
            vec!["one two".into(), "a".into()],
            vec!["three".into(), "b".into()],
        ];
        d
    }

    /// A call's edge: its lines are in its op's box, as `describe` draws it.
    fn call(from: &str, to: &str) -> Edge {
        e(from, to, &[])
    }

    fn shapes() -> BTreeMap<&'static str, Diagram> {
        let mut out = BTreeMap::new();
        out.insert(
            "chain",
            Diagram {
                boxes: vec![
                    docs(),
                    NodeBox {
                        key: "op:words".into(),
                        kind: BoxKind::Op,
                        title: "op `split`".into(),
                        notes: ["split(text)", "1→N (yield) · on default", "→ words"]
                            .map(String::from)
                            .to_vec(),
                        columns: vec![],
                        rows: vec![],
                    },
                    b("words", &["w", "_id"]),
                    b("counts", &["n", "_id"]),
                ],
                edges: vec![
                    call("docs", "op:words"),
                    call("op:words", "words"),
                    e("words", "counts", &["SQL"]),
                ],
            },
        );
        out.insert(
            "fan-out",
            Diagram {
                boxes: vec![docs(), b("a", &["_id"]), b("b", &["_id"]), b("c", &["_id"])],
                edges: vec![
                    call("docs", "a"),
                    e("docs", "b", &["SQL"]),
                    call("docs", "c"),
                ],
            },
        );
        out.insert(
            "fan-in",
            Diagram {
                boxes: vec![
                    b("a", &["_id"]),
                    b("b", &["_id"]),
                    b("c", &["_id"]),
                    b("joined", &["_id"]),
                ],
                edges: vec![
                    e("a", "joined", &["SQL"]),
                    e("b", "joined", &["SQL"]),
                    e("c", "joined", &["SQL"]),
                ],
            },
        );
        out.insert(
            "diamond",
            Diagram {
                boxes: vec![
                    docs(),
                    b("left", &["_id"]),
                    b("right", &["_id"]),
                    b("joined", &["_id"]),
                ],
                edges: vec![
                    e("docs", "left", &["SQL"]),
                    e("docs", "right", &["SQL"]),
                    e("left", "joined", &["SQL"]),
                    e("right", "joined", &["SQL"]),
                ],
            },
        );
        out.insert(
            "loop",
            Diagram {
                boxes: vec![
                    b("policies", &["_id"]),
                    b("episodes", &["_id"]),
                    b("train", &["_id"]),
                ],
                edges: vec![
                    call("policies", "episodes"),
                    call("episodes", "train"),
                    e("train", "policies", &[".of(Policy)"]),
                ],
            },
        );
        out.insert(
            "two components",
            Diagram {
                boxes: vec![
                    docs(),
                    b("words", &["w", "_id"]),
                    b("inbox", &["_id"]),
                    b("chars", &["_id"]),
                ],
                edges: vec![call("docs", "words"), call("inbox", "chars")],
            },
        );
        out
    }

    #[test]
    fn layouts_match_their_drawings() {
        let golden = include_str!("layout_golden.txt");
        let mut got = String::new();
        for (name, d) in shapes() {
            got.push_str(&format!("{name}\n{}", render(&d)));
            for c in components(&d) {
                let drawing = draw_component(&c);
                assert_eq!(drawing.crossed, 0, "{name}: an edge crosses a box");
                assert!(drawing.legend.is_empty(), "{name}: {:?}", drawing.legend);
            }
        }
        assert!(got.lines().all(|l| len(l) <= WIDTH));
        assert!(!got.contains('…'), "no label is cut");
        assert_eq!(
            got.matches("```text").count(),
            7,
            "two components, two blocks"
        );
        if std::env::var_os("FG_BLESS").is_some() {
            std::fs::write(
                concat!(env!("CARGO_MANIFEST_DIR"), "/src/layout_golden.txt"),
                &got,
            )
            .unwrap();
        }
        assert_eq!(got, golden, "FG_BLESS=1 rewrites src/layout_golden.txt");
    }

    #[test]
    fn a_label_with_no_room_is_numbered_in_the_legend() {
        let mut d = Diagram::default();
        d.boxes.push(b("src", &["_id"]));
        for i in 0..3 {
            d.boxes.push(b(&format!("t{i}"), &["_id"]));
            d.edges.push(e(
                "src",
                &format!("t{i}"),
                &[
                    "N→M (yield)",
                    "a_call_with_an_unbreakable_name_that_does_not_fit(x)",
                ],
            ));
        }
        let drawing = draw_component(&d);
        assert!(
            drawing
                .legend
                .iter()
                .any(|l| l.starts_with("[1] from `src` to `t")),
            "{drawing:?}"
        );
        assert!(!drawing.text.contains('…'), "{}", drawing.text);
    }

    #[test]
    fn rows_get_fewer_boxes_before_a_lane_is_shared() {
        let mut wide = Diagram::default();
        for i in 0..9 {
            wide.boxes.push(b(
                &format!("t{i}"),
                &["a_long_column_name", "another", "_id"],
            ));
            if i > 0 {
                wide.edges.push(e("t0", &format!("t{i}"), &["SQL"]));
            }
        }
        for i in 1..9 {
            wide.boxes.push(b(&format!("u{i}"), &["_id"]));
            wide.edges
                .push(e(&format!("t{i}"), &format!("u{i}"), &["SQL"]));
            wide.edges.push(e("t0", &format!("u{i}"), &["SQL"]));
        }
        let out = render(&wide);
        assert_eq!(out, render(&wide));
        assert!(out.lines().all(|l| len(l) <= WIDTH), "{out}");
        assert_eq!(draw_component(&wide).crossed, 0);
    }

    #[test]
    fn cells_are_cut_to_fit_the_box() {
        let mut docs = b("docs", &["_id", "text", "words"]);
        docs.rows = vec![vec![
            "a".into(),
            "a long sentence that does not fit at all".into(),
            "8".into(),
        ]];
        let out = render(&Diagram {
            boxes: vec![docs],
            edges: vec![],
        });
        assert!(out.lines().all(|l| len(l.trim()) <= MAX_BOX), "{out}");
        assert!(out.contains('…'), "{out}");
    }

    #[test]
    fn columns_that_do_not_fit_become_a_count() {
        let cols: Vec<String> = (0..30).map(|i| format!("column_{i}")).collect();
        let lines = table_lines(&cols, &[], MAX_BOX - 4);
        assert!(len(&lines[0]) <= MAX_BOX - 4, "{lines:?}");
        let headers: Vec<&str> = lines[0].split(" │ ").collect();
        let (count, shown) = headers.split_last().unwrap();
        assert!(shown.len() >= 2, "{lines:?}");
        assert_eq!(*count, format!("+{}", cols.len() - shown.len()));
        assert!(shown.iter().all(|h| len(h) >= MIN_COLUMN), "{lines:?}");
    }

    /// Dense layers whose boxes, one per row, still leave no shared lane for an edge (`one`),
    /// and a shared draw blocked at a layer that could still shrink (`shrinkable`).
    #[test]
    fn dense_layers_draw_without_a_free_lane() {
        fn diagram(boxes: &[(&str, &[&str])], edges: &[(&str, &str)]) -> Diagram {
            Diagram {
                boxes: boxes.iter().map(|(k, c)| b(k, c)).collect(),
                edges: edges.iter().map(|(f, t)| e(f, t, &["SQL"])).collect(),
            }
        }
        let one = diagram(
            &[
                ("t0_0", &["col1xxx", "col2xxx", "col3xxxxxxxxxx"]),
                ("t0_1", &["col1xxxxxx", "col2xxxxx", "col3"]),
                ("t0_2", &["col1xx", "col2xxx", "col3xxxxxxxxxx"]),
                ("t1_0", &["col1xxxxxxxxxx", "col2xxxxxxxxx"]),
                ("t1_2", &["col1xxxxxxx"]),
                ("t1_3", &["col3"]),
                ("t1_4", &["col0xxx"]),
                ("t1_5", &["col1xxxxxxxxx", "col2xxxxxx", "col3"]),
                ("t2_0", &["col0xxxx"]),
                ("t2_2", &["col2xxxxxx", "col3xxxxxxxx"]),
                ("t2_4", &["col0xxxxxxxxxxx", "col2xx"]),
                ("t2_6", &["col1xxxx", "col2xxxxxxxxxx"]),
                ("t2_7", &["col2xxx", "col3xxxxx"]),
            ],
            &[
                ("t0_2", "t1_0"),
                ("t0_1", "t1_2"),
                ("t0_0", "t1_3"),
                ("t0_1", "t1_4"),
                ("t0_0", "t1_5"),
                ("t1_5", "t2_0"),
                ("t1_3", "t2_2"),
                ("t0_2", "t2_2"),
                ("t0_2", "t2_4"),
                ("t0_1", "t2_4"),
                ("t1_2", "t2_6"),
                ("t0_0", "t2_6"),
                ("t0_0", "t2_6"),
                ("t1_4", "t2_7"),
                ("t0_2", "t2_7"),
            ],
        );
        let shrinkable = diagram(
            &[
                ("t0_0", &["col0xxxxxxxxx", "col1xxxxxxx", "col2xxxxxxxxxx"]),
                ("t0_1", &["col0xxx"]),
                ("t0_2", &["col0xx"]),
                ("t0_3", &["col0xxxxxxx"]),
                (
                    "t1_0",
                    &["col0xxxxxxxxx", "col1xxxxxxxxx", "col2", "col3xx"],
                ),
                ("t1_1", &["col0xxxxxxxxxxx", "col1xx"]),
                (
                    "t1_2",
                    &[
                        "col0xxxxx",
                        "col1xxxxxxxxxxx",
                        "col2xxxxxxxxxxx",
                        "col3xxxxxxxxxxx",
                    ],
                ),
                ("t1_3", &["col0xxxxxxxxxxx", "col1x", "col2x"]),
                ("t1_4", &["col0x"]),
                ("t1_5", &["col0xxxxxxxxxx"]),
                ("t1_6", &["col0x", "col1xxx", "col2x", "col3xxxxxxxxxx"]),
                ("t1_7", &["col0xxxxxxxxxx"]),
                ("t2_1", &["col0xxxxxxx", "col1xxxxxxxxxx", "col2xxxxxx"]),
                ("t2_3", &["col0xxxxxxxx", "col1x"]),
                ("t2_5", &["col0", "col1xxxxxxxxxxx", "col2xx"]),
                (
                    "t2_6",
                    &["col0xxxxxxxxx", "col1xxxxx", "col2xxxx", "col3xxxxxxxxxxx"],
                ),
                (
                    "t3_0",
                    &[
                        "col0xxxxxxxx",
                        "col1xxxxxxxxx",
                        "col2xxxxxx",
                        "col3xxxxxxxxxxx",
                    ],
                ),
                (
                    "t3_1",
                    &[
                        "col0xxxxxxxxxx",
                        "col1xxxxxxx",
                        "col2xxxxxxxxxxx",
                        "col3xxxxxxxxx",
                    ],
                ),
                (
                    "t3_3",
                    &[
                        "col0xxxxxxxx",
                        "col1xxxxxxxxxxx",
                        "col2xxxxxxxxxxx",
                        "col3x",
                    ],
                ),
                ("t3_5", &["col0xx"]),
                ("t3_6", &["col0x"]),
                ("t4_0", &["col0xxxxxxxx", "col1xxx"]),
                ("t4_1", &["col0xxxxxx", "col1xxx", "col2xxxxxx"]),
                ("t5_2", &["col0xxxx", "col1xxxxxxxxxx"]),
                ("t5_3", &["col0xxxx", "col1xxxxxxx", "col2xxxxxxx"]),
            ],
            &[
                ("t0_2", "t1_0"),
                ("t0_1", "t1_1"),
                ("t0_0", "t1_2"),
                ("t0_0", "t1_3"),
                ("t0_3", "t1_4"),
                ("t0_1", "t1_5"),
                ("t0_1", "t1_6"),
                ("t0_2", "t1_7"),
                ("t1_7", "t2_1"),
                ("t1_6", "t2_3"),
                ("t0_3", "t2_3"),
                ("t1_2", "t2_5"),
                ("t1_5", "t2_6"),
                ("t1_4", "t3_0"),
                ("t1_1", "t3_0"),
                ("t1_1", "t3_1"),
                ("t1_0", "t3_3"),
                ("t2_1", "t3_5"),
                ("t2_3", "t3_6"),
                ("t3_3", "t4_0"),
                ("t3_5", "t4_1"),
                ("t2_3", "t4_1"),
                ("t3_6", "t5_2"),
                ("t4_0", "t5_3"),
            ],
        );
        for d in [one, shrinkable] {
            let out = render(&d);
            assert!(out.lines().all(|l| len(l) <= WIDTH), "{out}");
            assert_eq!(draw_component(&written_far(&d)).crossed, 0, "{out}");
        }
    }
}
