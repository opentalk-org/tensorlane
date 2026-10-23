//! The box drawing of `fg diagram`: a layered DAG (longest-path layers, barycenter
//! ordering, back edges for loops) on a fixed grid. Every box is `BOX` columns wide and a
//! row holds at most `PER_ROW` of them, so no line passes `WIDTH`; a layer with more boxes
//! continues on the next row. Edges spanning rows run down lanes between and beside the
//! boxes. A pure function of the `Diagram`: the same diagram gives the same bytes.

use std::collections::{BTreeMap, BTreeSet};

/// Columns a diagram fits in.
pub const WIDTH: usize = 120;
/// Width of every box, borders included.
pub const BOX: usize = 34;
const INNER: usize = BOX - 4;
/// Gutter between two boxes of a row: room for lanes.
const GUTTER: usize = 9;
const PER_ROW: usize = (WIDTH + GUTTER) / (BOX + GUTTER);
const SLOT: usize = BOX + GUTTER;
/// Narrowest column of a box's table; columns that do not fit become a `+k` cell.
const MIN_COLUMN: usize = 6;
const MAX_LABEL: usize = 40;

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

fn box_lines(b: &NodeBox) -> Vec<String> {
    let mut content: Vec<String> = std::iter::once(&b.title)
        .chain(&b.notes)
        .map(|s| fit(s, INNER))
        .collect();
    content.extend(table_lines(&b.columns, &b.rows, INNER));
    let mut out = vec![format!("┌{}┐", "─".repeat(INNER + 2))];
    out.extend(content.iter().map(|c| format!("│ {} │", pad(c, INNER))));
    out.push(format!("└{}┘", "─".repeat(INNER + 2)));
    out
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Node {
    Box(usize),
    /// A lane: where an edge spanning rows passes one row.
    Lane,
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
    let (box_layer_of, order) = layers(n, &layout);

    // Order within each layer: barycenter sweeps, keeping the fewest crossings.
    let layer_count = box_layer_of.iter().max().map_or(0, |m| m + 1);
    let mut by_layer: Vec<Vec<usize>> = vec![vec![]; layer_count];
    for &v in &order {
        by_layer[box_layer_of[v]].push(v);
    }
    let mut preds = vec![vec![]; n];
    let mut succs = vec![vec![]; n];
    for &(a, b) in &layout {
        succs[a].push(b);
        preds[b].push(a);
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
    for sweep in 0..8 {
        let down = sweep % 2 == 0;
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
    by_layer = best.1;

    // Rows of at most `PER_ROW` boxes; each box takes the slots nearest its predecessors.
    let mut rows: Vec<Vec<usize>> = by_layer
        .iter()
        .flat_map(|l| l.chunks(PER_ROW).map(<[usize]>::to_vec))
        .collect();
    let depth = rows.len();
    let mut layer = vec![0usize; n];
    for (r, row) in rows.iter().enumerate() {
        for &v in row {
            layer[v] = r;
        }
    }
    let center = |slot: usize| slot * SLOT + BOX / 2;
    let mut x = vec![0usize; n];
    for row in &rows {
        let k = row.len();
        let want: Vec<Option<usize>> = row
            .iter()
            .map(|&v| {
                let placed: Vec<usize> = preds[v]
                    .iter()
                    .filter(|&&u| layer[u] < layer[v])
                    .map(|&u| x[u] + BOX / 2)
                    .collect();
                (!placed.is_empty()).then(|| placed.iter().sum::<usize>() / placed.len())
            })
            .collect();
        let mut best: Option<((usize, usize), Vec<usize>)> = None;
        for mask in 0u32..(1 << PER_ROW) {
            if mask.count_ones() as usize != k {
                continue;
            }
            let slots: Vec<usize> = (0..PER_ROW).filter(|s| mask & (1 << s) != 0).collect();
            let near: usize = slots
                .iter()
                .zip(&want)
                .filter_map(|(&s, w)| w.map(|w| center(s).abs_diff(w)))
                .sum();
            let middle = (slots.iter().map(|&s| center(s)).sum::<usize>() / k).abs_diff(WIDTH / 2);
            if best.as_ref().is_none_or(|(c, _)| (near, middle) < *c) {
                best = Some(((near, middle), slots));
            }
        }
        if let Some((_, slots)) = best {
            for (&v, s) in row.iter().zip(slots) {
                x[v] = s * SLOT;
            }
        }
    }

    // Edges spanning rows: one lane, a column clear of the boxes of the rows it passes and
    // of the other lanes in those rows and in the channels it crosses (band `2r + 1` is
    // row `r`, band `2r + 2` the channel below it). Lanes keep a blank column beside a
    // box when they can.
    let mut nodes: Vec<Node> = (0..n).map(Node::Box).collect();
    let mut used: BTreeSet<(usize, usize)> = BTreeSet::new();
    let mut segs: Vec<Seg> = vec![];
    for (i, &(a, b)) in layout.iter().enumerate() {
        let (ra, rb) = (layer[a], layer[b]);
        let mut chain = vec![a];
        if rb > ra + 1 {
            let bands = 2 * ra + 2..=2 * rb;
            let clear = |c: usize, margin: usize, shared: bool| {
                (ra + 1..rb).all(|r| {
                    rows[r]
                        .iter()
                        .filter(|&&v| matches!(nodes[v], Node::Box(_)))
                        .all(|&v| c + margin < x[v] || c >= x[v] + BOX + margin)
                }) && (shared || bands.clone().all(|band| !used.contains(&(band, c))))
            };
            let target = x[a] + x[b] + BOX;
            // Last, a lane another edge also uses: the drawing stays within `WIDTH`.
            let lane = [(1, false), (0, false), (0, true)]
                .into_iter()
                .find_map(|(margin, shared)| {
                    (0..WIDTH)
                        .filter(|&c| clear(c, margin, shared))
                        .min_by_key(|&c| ((2 * c).abs_diff(target), c))
                })
                .unwrap_or(WIDTH - 1);
            for band in bands {
                used.insert((band, lane));
            }
            for (r, row) in rows.iter_mut().enumerate().take(rb).skip(ra + 1) {
                nodes.push(Node::Lane);
                x.push(lane);
                layer.push(r);
                row.push(nodes.len() - 1);
                chain.push(nodes.len() - 1);
            }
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
    let drawn: Vec<Vec<String>> = d.boxes.iter().map(box_lines).collect();
    let width = |v: usize| match nodes[v] {
        Node::Box(_) => BOX,
        Node::Lane => 1,
    };
    let box_layer = layer.clone();
    let center = |x: &[usize], v: usize| x[v] + width(v) / 2;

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
                    Node::Lane => x[v],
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
        Node::Lane => 1,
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
            // An edge turning left has its label after the turn, beside the line into its
            // target: the lines of the edges left of it would cut it short before.
            if dst_x[ready] < src_x[ready] {
                track[ready] = Some(r);
                label_row[ready] = r + 1;
                r += 1 + segs[ready].label.len();
            } else {
                label_row[ready] = r;
                r += segs[ready].label.len();
                if src_x[ready] != dst_x[ready] {
                    track[ready] = Some(r);
                    r += 1;
                }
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
            Node::Lane => y[l],
        };
        let (sx, dx) = (src_x[s], dst_x[s]);
        match track[s] {
            Some(t) => {
                if start == c0 + t {
                    g.at(sx, start).1 |= U; // turns right below the border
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
        let lx = if dx < sx { dx + 2 } else { sx + 2 };
        for (k, text) in seg.label.iter().enumerate() {
            labels.push((lx, c0 + label_row[s] + k, text));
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
            let mut d = b("docs", &["text", "_id"]);
            d.rows = vec![
                vec!["one two".into(), "a".into()],
                vec!["three".into(), "b".into()],
            ];
            d
        };
        let mut out = BTreeMap::new();
        out.insert(
            "chain",
            Diagram {
                boxes: vec![
                    docs(),
                    b("words", &["w", "_id"]),
                    b("counts", &["n", "_id"]),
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
                    e("docs", "c", &["N→1 (return)", "total(docs)"]),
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
                        &["1→N (yield) + stream in", "play(players)"],
                    ),
                    e("episodes", "train", &["N→M (yield)", "learn(episodes)"]),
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
        assert!(got.lines().all(|l| len(l) <= WIDTH));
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
        assert!(out.lines().all(|l| len(l) <= WIDTH), "{out}");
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
        assert!(out.lines().all(|l| len(l.trim()) <= BOX), "{out}");
        assert!(out.contains('…'), "{out}");
    }

    #[test]
    fn columns_that_do_not_fit_become_a_count() {
        let cols: Vec<String> = (0..30).map(|i| format!("column_{i}")).collect();
        let lines = table_lines(&cols, &[], INNER);
        assert!(
            len(&lines[0]) <= INNER && lines[0].ends_with("+27"),
            "{lines:?}"
        );
        let headers: Vec<&str> = lines[0].split(" │ ").collect();
        let (count, shown) = headers.split_last().unwrap();
        assert_eq!(*count, "+27");
        assert!(shown.iter().all(|h| len(h) >= MIN_COLUMN), "{lines:?}");
    }
}
