//! The box drawing of `fg diagram`: a layered DAG (longest-path layers of at most three
//! boxes, barycenter ordering, back edges for loops) with orthogonal edges on a character
//! grid. A pure function of the `Diagram`: the same diagram gives the same bytes.

use std::collections::{BTreeMap, BTreeSet};

/// Widest box, borders included.
pub const MAX_BOX: usize = 40;
const INNER: usize = MAX_BOX - 4;
const PER_LAYER: usize = 3;
const GAP: usize = 4;
const MAX_LABEL: usize = 40;
/// Columns a diagram aims to fit in.
const WIDTH: usize = 120;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Diagram {
    pub boxes: Vec<NodeBox>,
    pub edges: Vec<Edge>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NodeBox {
    pub key: String,
    pub title: String,
    pub notes: Vec<String>,
    pub columns: Vec<String>,
    pub rows: Vec<Vec<String>>,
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

/// Header and rows of a box's table in at most `max` characters: the widest columns
/// shrink first; columns that still do not fit become one `…` column.
fn table_lines(columns: &[String], rows: &[Vec<String>], max: usize) -> Vec<String> {
    if columns.is_empty() {
        return vec![];
    }
    const SEP: usize = 3;
    const MIN: usize = 2;
    let all = columns.len();
    let mut n = all;
    while n > 1 && MIN * n + SEP * (n - 1) + if n < all { SEP + 1 } else { 0 } > max {
        n -= 1;
    }
    let more = n < all;
    let budget = max - if more { SEP + 1 } else { 0 };
    fn cell(r: &[String], i: usize) -> &str {
        r.get(i).map(String::as_str).unwrap_or("")
    }
    let mut w: Vec<usize> = (0..n)
        .map(|i| {
            rows.iter()
                .map(|r| len(&fit(cell(r, i), usize::MAX)))
                .chain([len(&columns[i])])
                .max()
                .unwrap_or(0)
                .max(1)
        })
        .collect();
    while w.iter().sum::<usize>() + SEP * (n - 1) > budget {
        let widest = (0..n).max_by_key(|&i| (w[i], usize::MAX - i)).unwrap();
        if w[widest] <= MIN {
            break;
        }
        w[widest] -= 1;
    }
    let line = |cells: Vec<&str>| {
        let mut parts: Vec<String> = cells
            .iter()
            .zip(&w)
            .map(|(c, &w)| pad(&fit(c, w), w))
            .collect();
        if more {
            parts.push("…".into());
        }
        parts.join(" │ ").trim_end().to_string()
    };
    let mut out = vec![line(columns[..n].iter().map(String::as_str).collect())];
    for r in rows {
        out.push(line((0..n).map(|i| cell(r, i)).collect()));
    }
    out
}

fn box_lines(b: &NodeBox, min_inner: usize) -> Vec<String> {
    let mut content: Vec<String> = std::iter::once(&b.title)
        .chain(&b.notes)
        .map(|s| fit(s, INNER))
        .collect();
    content.extend(table_lines(&b.columns, &b.rows, INNER));
    let iw = content
        .iter()
        .map(|c| len(c))
        .max()
        .unwrap_or(0)
        .max(min_inner)
        .min(INNER);
    let mut out = vec![format!("┌{}┐", "─".repeat(iw + 2))];
    out.extend(content.iter().map(|c| format!("│ {} │", pad(c, iw))));
    out.push(format!("└{}┘", "─".repeat(iw + 2)));
    out
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Node {
    Box(usize),
    Dummy,
}

struct Seg {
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

/// Layer of each box: one below its lowest predecessor, or further down when that layer
/// already holds `PER_LAYER` boxes or no room for it within `WIDTH` columns (edges
/// passing through a layer take 3 columns each). Also returns the boxes in the order they
/// were placed.
fn layers(widths: &[usize], edges: &[(usize, usize)]) -> (Vec<usize>, Vec<usize>) {
    let n = widths.len();
    let mut indegree = vec![0; n];
    let mut out = vec![vec![]; n];
    let mut preds = vec![vec![]; n];
    for &(a, b) in edges {
        indegree[b] += 1;
        out[a].push(b);
        preds[b].push(a);
    }
    let mut ready: BTreeSet<usize> = (0..n).filter(|&v| indegree[v] == 0).collect();
    let mut layer = vec![0; n];
    let mut boxes: Vec<usize> = vec![];
    let mut used: Vec<usize> = vec![];
    let mut order = vec![];
    while let Some(v) = ready.pop_first() {
        let mut l = layer[v];
        loop {
            if boxes.len() <= l {
                boxes.resize(l + 1, 0);
                used.resize(l + 1, 0);
            }
            let fits = boxes[l] == 0 || used[l] + GAP + widths[v] <= WIDTH;
            if boxes[l] < PER_LAYER && fits {
                break;
            }
            l += 1;
        }
        boxes[l] += 1;
        used[l] += widths[v] + if boxes[l] > 1 { GAP } else { 0 };
        for &p in &preds[v] {
            for u in &mut used[layer[p] + 1..l] {
                *u += 3;
            }
        }
        layer[v] = l;
        order.push(v);
        for &w in &out[v] {
            layer[w] = layer[w].max(l + 1);
            indegree[w] -= 1;
            if indegree[w] == 0 {
                ready.insert(w);
            }
        }
    }
    (layer, order)
}

fn crossings(segs: &[Seg], pos: &[usize], layer: &[usize]) -> usize {
    let mut by_layer: BTreeMap<usize, Vec<(usize, usize)>> = BTreeMap::new();
    for s in segs {
        by_layer
            .entry(layer[s.from])
            .or_default()
            .push((pos[s.from], pos[s.to]));
    }
    by_layer
        .values()
        .map(|v| {
            let mut c = 0;
            for (i, a) in v.iter().enumerate() {
                for b in &v[i + 1..] {
                    if (a.0 < b.0 && a.1 > b.1) || (a.0 > b.0 && a.1 < b.1) {
                        c += 1;
                    }
                }
            }
            c
        })
        .sum()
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
    fn free(&self, x: usize, y: usize) -> bool {
        self.cells
            .get(y)
            .and_then(|r| r.get(x))
            .is_none_or(|&(c, m)| c == ' ' && m == 0)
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

/// The diagram as a box drawing in a ```text fence.
pub fn render(d: &Diagram) -> String {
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
    let natural: Vec<usize> = d.boxes.iter().map(|b| len(&box_lines(b, 0)[0])).collect();
    let (box_layer, order) = layers(&natural, &layout);

    // Nodes: boxes, then one dummy per layer an edge passes through.
    let mut nodes: Vec<Node> = (0..n).map(Node::Box).collect();
    let mut layer = box_layer.clone();
    let mut segs: Vec<Seg> = vec![];
    for (i, &(a, b)) in layout.iter().enumerate() {
        let mut chain = vec![a];
        for l in layer[a] + 1..layer[b] {
            nodes.push(Node::Dummy);
            layer.push(l);
            chain.push(nodes.len() - 1);
        }
        chain.push(b);
        let is_back = back.contains(&i);
        let k = chain.len() - 1;
        for (j, w) in chain.windows(2).enumerate() {
            let mut label = vec![];
            if j == 0 {
                if is_back {
                    label.push("loop".to_string());
                }
                label.extend(resolved[i].2.label.iter().map(|l| fit(l, MAX_LABEL)));
            }
            segs.push(Seg {
                from: w[0],
                to: w[1],
                label,
                back: is_back,
                first: j == 0,
                last: j + 1 == k,
            });
        }
    }
    let depth = layer.iter().max().map_or(0, |m| m + 1);
    let mut rows: Vec<Vec<usize>> = vec![vec![]; depth];
    for &v in &order {
        rows[layer[v]].push(v);
    }
    for v in n..nodes.len() {
        rows[layer[v]].push(v);
    }

    // Ordering: barycenter sweeps, keeping the order with the fewest crossings.
    let mut preds = vec![vec![]; nodes.len()];
    let mut succs = vec![vec![]; nodes.len()];
    for s in &segs {
        succs[s.from].push(s.to);
        preds[s.to].push(s.from);
    }
    let mut pos = vec![0; nodes.len()];
    let set_pos = |rows: &[Vec<usize>], pos: &mut [usize]| {
        for r in rows {
            for (i, &v) in r.iter().enumerate() {
                pos[v] = i;
            }
        }
    };
    set_pos(&rows, &mut pos);
    let mut best = (crossings(&segs, &pos, &layer), rows.clone());
    for sweep in 0..8 {
        let ls: Vec<usize> = if sweep % 2 == 0 {
            (1..depth).collect()
        } else {
            (0..depth.saturating_sub(1)).rev().collect()
        };
        for l in ls {
            let nb = if sweep % 2 == 0 { &preds } else { &succs };
            let bary = |v: usize| -> f64 {
                if nb[v].is_empty() {
                    pos[v] as f64
                } else {
                    nb[v].iter().map(|&u| pos[u] as f64).sum::<f64>() / nb[v].len() as f64
                }
            };
            let mut keyed: Vec<(f64, usize, usize)> =
                rows[l].iter().map(|&v| (bary(v), pos[v], v)).collect();
            keyed.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
            rows[l] = keyed.into_iter().map(|k| k.2).collect();
            set_pos(&rows, &mut pos);
        }
        let c = crossings(&segs, &pos, &layer);
        if c < best.0 {
            best = (c, rows.clone());
        }
    }
    rows = best.1;
    set_pos(&rows, &mut pos);

    // Widths: a box is wide enough to give each edge its own port.
    let mut outs = vec![0usize; nodes.len()];
    let mut ins = vec![0usize; nodes.len()];
    for s in &segs {
        outs[s.from] += 1;
        ins[s.to] += 1;
    }
    let drawn: Vec<Vec<String>> = (0..n)
        .map(|i| box_lines(&d.boxes[i], (2 * outs[i].max(ins[i]) + 3).saturating_sub(4)))
        .collect();
    let width = |v: usize| match nodes[v] {
        Node::Box(i) => len(&drawn[i][0]),
        Node::Dummy => 1,
    };
    // Labels start right of a box's middle; the gap after a box leaves them room.
    let mut overhang = vec![0usize; nodes.len()];
    for s in &segs {
        let w = width(s.from);
        let longest = s.label.iter().map(|l| len(l)).max().unwrap_or(0);
        overhang[s.from] = overhang[s.from].max((w / 2 + 3 + longest).saturating_sub(w));
    }
    let gap = |a: usize, b: usize| match (nodes[a], nodes[b]) {
        (Node::Box(_), Node::Box(_)) => GAP.max(overhang[a]),
        (Node::Box(_), Node::Dummy) => 2.max(overhang[a]),
        _ => 2,
    };

    // Placement: each node centered under (or over) its neighbors, pushed right of the
    // node before it.
    let mut x = vec![0usize; nodes.len()];
    for r in &rows {
        let mut at = 0;
        for (i, &v) in r.iter().enumerate() {
            if i > 0 {
                at += gap(r[i - 1], v);
            }
            x[v] = at;
            at += width(v);
        }
    }
    let center = |x: &[usize], v: usize| x[v] + width(v) / 2;
    let passes: Vec<(usize, bool)> = (1..depth)
        .map(|l| (l, true))
        .chain((0..depth.saturating_sub(1)).rev().map(|l| (l, false)))
        .chain((1..depth).map(|l| (l, true)))
        .collect();
    for (l, down) in passes {
        let nb = if down { &preds } else { &succs };
        let mut right = 0usize;
        for (i, &v) in rows[l].iter().enumerate() {
            let want = if nb[v].is_empty() {
                x[v]
            } else {
                let c = nb[v].iter().map(|&u| center(&x, u)).sum::<usize>() / nb[v].len();
                c.saturating_sub(width(v) / 2)
            };
            let min = if i == 0 {
                0
            } else {
                right + gap(rows[l][i - 1], v)
            };
            x[v] = want.max(min);
            right = x[v] + width(v);
        }
    }
    let shift = x.iter().copied().min().unwrap_or(0);
    for v in &mut x {
        *v -= shift;
    }
    // A layer pushed past `WIDTH` moves back left, as far as its own width allows.
    for r in &rows {
        let packed: usize = r.iter().map(|&v| width(v)).sum::<usize>()
            + r.windows(2).map(|w| gap(w[0], w[1])).sum::<usize>();
        let mut limit = WIDTH.max(packed);
        for (i, &v) in r.iter().enumerate().rev() {
            x[v] = x[v].min(limit.saturating_sub(width(v)));
            if i > 0 {
                limit = x[v].saturating_sub(gap(r[i - 1], v));
            }
        }
    }

    // Ports: outgoing edges spread along the bottom border, incoming along the top.
    let mut src_x = vec![0; segs.len()];
    let mut dst_x = vec![0; segs.len()];
    for v in 0..nodes.len() {
        let w = width(v);
        let place = |mine: Vec<(usize, usize)>, out: &mut Vec<usize>| {
            let k = mine.len();
            let mut mine = mine;
            mine.sort();
            for (j, (_, s)) in mine.into_iter().enumerate() {
                out[s] = match nodes[v] {
                    Node::Box(_) => x[v] + (j + 1) * w / (k + 1),
                    Node::Dummy => x[v],
                };
            }
        };
        let mine: Vec<(usize, usize)> = (0..segs.len())
            .filter(|&s| segs[s].from == v)
            .map(|s| (center(&x, segs[s].to), s))
            .collect();
        place(mine, &mut src_x);
        let mine: Vec<(usize, usize)> = (0..segs.len())
            .filter(|&s| segs[s].to == v)
            .map(|s| (center(&x, segs[s].from), s))
            .collect();
        place(mine, &mut dst_x);
    }

    // Rows: a layer is as tall as its tallest box; below it, a channel where each edge
    // gets its label rows and one row to turn: labelled edges first, rightmost first.
    let height = |v: usize| match nodes[v] {
        Node::Box(i) => drawn[i].len(),
        Node::Dummy => 1,
    };
    let mut y = vec![0usize; depth];
    let mut label_row = vec![0; segs.len()];
    let mut track = vec![None; segs.len()];
    let mut channel = vec![0usize; depth];
    let mut top = 0;
    for l in 0..depth {
        y[l] = top;
        let h = rows[l].iter().map(|&v| height(v)).max().unwrap_or(1);
        let mine: Vec<usize> = (0..segs.len())
            .filter(|&s| layer[segs[s].from] == l)
            .collect();
        // An edge turning at x turns after any edge arriving at x has left it.
        let mut before: BTreeMap<usize, BTreeSet<usize>> = BTreeMap::new();
        for &a in &mine {
            for &b in &mine {
                if a != b && src_x[a] == dst_x[b] {
                    before.entry(b).or_default().insert(a);
                }
            }
        }
        let mut done = BTreeSet::new();
        let mut r = 0;
        while done.len() < mine.len() {
            let ready = mine
                .iter()
                .filter(|s| !done.contains(*s))
                .filter(|s| before.get(s).is_none_or(|b| b.is_subset(&done)))
                .max_by_key(|&&s| (!segs[s].label.is_empty(), src_x[s], usize::MAX - s))
                .or_else(|| {
                    mine.iter()
                        .filter(|s| !done.contains(*s))
                        .max_by_key(|&&s| (!segs[s].label.is_empty(), src_x[s], usize::MAX - s))
                })
                .copied()
                .unwrap();
            done.insert(ready);
            label_row[ready] = r;
            r += segs[ready].label.len();
            if src_x[ready] != dst_x[ready] {
                track[ready] = Some(r);
                r += 1;
            }
        }
        channel[l] = h;
        top += h + if l + 1 < depth { r + 1 } else { 0 };
    }

    let mut g = Grid::default();
    for (i, lines) in drawn.iter().enumerate() {
        for (k, line) in lines.iter().enumerate() {
            g.text(x[i], y[box_layer[i]] + k, line);
        }
    }
    let mut marks: Vec<(usize, usize, char)> = vec![];
    let mut labels: Vec<(usize, usize, &str)> = vec![];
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
            Node::Dummy => y[l],
        };
        let (sx, dx) = (src_x[s], dst_x[s]);
        match track[s] {
            Some(t) => {
                g.line((sx, start), (sx, c0 + t));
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
        for (k, text) in seg.label.iter().enumerate() {
            labels.push((sx + 2, c0 + label_row[s] + k, text));
        }
    }
    for (mx, my, c) in marks {
        g.at(mx, my).0 = c;
    }
    for (lx, ly, text) in labels {
        let room = (0..len(text) + 1)
            .take_while(|&i| g.free(lx + i, ly) && lx + i < WIDTH)
            .count();
        let room = if room > len(text) {
            len(text)
        } else {
            room.saturating_sub(1)
        };
        g.text(lx, ly, &fit(text, room));
    }
    format!("```text\n{}```\n", g.render())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(key: &str, columns: &[&str]) -> NodeBox {
        NodeBox {
            key: key.into(),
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

    fn shapes() -> BTreeMap<&'static str, Diagram> {
        let docs = || {
            let mut d = b("docs", &["_id", "text"]);
            d.rows = vec![
                vec!["a".into(), "one two".into()],
                vec!["b".into(), "three".into()],
            ];
            d
        };
        let mut out = BTreeMap::new();
        out.insert(
            "chain",
            Diagram {
                boxes: vec![
                    docs(),
                    b("words", &["_id", "_parent", "w"]),
                    b("counts", &["_id", "n"]),
                ],
                edges: vec![
                    e("docs", "words", &["1→N (yield)", "split(text)"]),
                    e("words", "counts", &["SQL"]),
                ],
            },
        );
        out.insert(
            "fan-out",
            Diagram {
                boxes: vec![docs(), b("a", &["_id"]), b("b", &["_id"]), b("c", &["_id"])],
                edges: vec![
                    e("docs", "a", &["1→N (yield)", "f(text)"]),
                    e("docs", "b", &["SQL"]),
                    e("docs", "c", &["N→1 (Iterable in, return)", "total(docs)"]),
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
                    e(
                        "policies",
                        "episodes",
                        &["1→N, stream read in full", "play(players)"],
                    ),
                    e(
                        "episodes",
                        "train",
                        &["N→M (Iterable in, yield)", "learn(episodes)"],
                    ),
                    e("train", "policies", &[".of(Policy)"]),
                ],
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
        }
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
    fn rendering_is_deterministic_and_fits_120_columns() {
        let mut wide = Diagram::default();
        for i in 0..9 {
            wide.boxes.push(b(
                &format!("t{i}"),
                &["_id", "a_long_column_name", "another"],
            ));
            if i > 0 {
                wide.edges.push(e("t0", &format!("t{i}"), &["SQL"]));
            }
        }
        let out = render(&wide);
        assert_eq!(out, render(&wide));
        assert!(out.lines().all(|l| len(l) <= 120), "{out}");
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
        assert!(out.lines().all(|l| len(l) <= MAX_BOX), "{out}");
        assert!(out.contains('…'), "{out}");
    }

    #[test]
    fn many_columns_end_in_one_ellipsis_column() {
        let cols: Vec<String> = (0..30).map(|i| format!("c{i}")).collect();
        let lines = table_lines(&cols, &[], INNER);
        assert!(
            len(&lines[0]) <= INNER && lines[0].ends_with('…'),
            "{lines:?}"
        );
    }
}
