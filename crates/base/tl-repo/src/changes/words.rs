//! Word-level changes inside changed lines, as a diff editor highlights them.
//! A run of removed lines followed by a run of added lines pairs up line by
//! line; each pair is split into words, spaces and single symbols, and the
//! tokens outside their longest common subsequence are the changed ranges.

/// Token pairs compared per line pair; longer pairs keep whole-line marks.
const BUDGET: usize = 40_000;

/// Changed ranges per hunk line: `(line index, [[start, end)…])` in UTF-16
/// code units, the offsets a browser's string uses.
pub type Words = Vec<(usize, Vec<[u32; 2]>)>;

/// The changed words of one hunk's marked lines (`-x`, `+y`, ` z`).
pub fn words(lines: &[String]) -> Words {
    let mut out = Words::new();
    let mut i = 0;
    while i < lines.len() {
        let run =
            |from: usize, sign: char| (from..lines.len()).take_while(|&k| lines[k].starts_with(sign)).count();
        let removed = run(i, '-');
        let added = run(i + removed, '+');
        if removed == 0 || added == 0 {
            i += removed.max(1);
            continue;
        }
        for k in 0..removed.min(added) {
            let (old, new) = (i + k, i + removed + k);
            if let Some([a, b]) = pair(&lines[old][1..], &lines[new][1..]) {
                out.push((old, a));
                out.push((new, b));
            }
        }
        i += removed + added;
    }
    out.sort_by_key(|(line, _)| *line);
    out
}

/// Changed ranges of `a` and `b`, or None when they share no word at all
/// (a rewritten line reads better marked whole) or are too long to compare.
fn pair(a: &str, b: &str) -> Option<[Vec<[u32; 2]>; 2]> {
    let (x, y) = (tokens(a), tokens(b));
    if x.len() * y.len() > BUDGET {
        return None;
    }
    // lcs[i][j]: common tokens of x[i..] and y[j..].
    let width = y.len() + 1;
    let mut lcs = vec![0u32; (x.len() + 1) * width];
    for i in (0..x.len()).rev() {
        for j in (0..y.len()).rev() {
            lcs[i * width + j] = if x[i].1 == y[j].1 {
                lcs[(i + 1) * width + j + 1] + 1
            } else {
                lcs[(i + 1) * width + j].max(lcs[i * width + j + 1])
            };
        }
    }
    let (mut keep_x, mut keep_y) = (vec![false; x.len()], vec![false; y.len()]);
    let (mut i, mut j) = (0, 0);
    while i < x.len() && j < y.len() {
        if x[i].1 == y[j].1 {
            (keep_x[i], keep_y[j]) = (true, true);
            (i, j) = (i + 1, j + 1);
        } else if lcs[(i + 1) * width + j] >= lcs[i * width + j + 1] {
            i += 1;
        } else {
            j += 1;
        }
    }
    let shared = x.iter().zip(&keep_x).any(|(t, kept)| *kept && !t.1.trim().is_empty());
    shared.then(|| [ranges(&x, &keep_x), ranges(&y, &keep_y)])
}

/// Tokens with their UTF-16 start: identifier runs, space runs, one symbol.
fn tokens(text: &str) -> Vec<(u32, &str)> {
    let class = |c: char| {
        if c.is_alphanumeric() || c == '_' {
            1
        } else if c.is_whitespace() {
            2
        } else {
            0
        }
    };
    let mut out: Vec<(u32, &str)> = Vec::new();
    let (mut start, mut unit, mut last) = (0usize, 0u32, None);
    for (at, c) in text.char_indices() {
        let kind = class(c);
        if at > start && (kind == 0 || Some(kind) != last) {
            out.push((unit - text[start..at].encode_utf16().count() as u32, &text[start..at]));
            start = at;
        }
        last = Some(kind);
        unit += c.len_utf16() as u32;
    }
    if start < text.len() {
        out.push((unit - text[start..].encode_utf16().count() as u32, &text[start..]));
    }
    out
}

/// Adjacent changed tokens merge into one range.
fn ranges(tokens: &[(u32, &str)], kept: &[bool]) -> Vec<[u32; 2]> {
    let mut out: Vec<[u32; 2]> = Vec::new();
    for ((start, text), kept) in tokens.iter().zip(kept) {
        if *kept {
            continue;
        }
        let end = start + text.encode_utf16().count() as u32;
        match out.last_mut() {
            Some(last) if last[1] == *start => last[1] = end,
            _ => out.push([*start, end]),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::words;

    fn lines(text: &[&str]) -> Vec<String> {
        text.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn a_changed_argument_marks_only_that_word() {
        let hunk = lines(&[" let a = 1", "-let second = [4, 5, 6]", "+let second = [4, 5, 7, 8]", " end"]);
        let found = words(&hunk);
        // Old "6" at 20..21; new "7, 8" at 20..24.
        assert_eq!(found, vec![(1, vec![[20, 21]]), (2, vec![[20, 24]])]);
    }

    #[test]
    fn runs_pair_line_by_line_and_extra_lines_stay_whole() {
        let hunk = lines(&["-x = f(a)", "-y = 2", "+x = f(b)", "+y = 3", "+z = 4"]);
        let found = words(&hunk);
        assert_eq!(found.iter().map(|(l, _)| *l).collect::<Vec<_>>(), [0, 1, 2, 3]);
        assert_eq!(found[0].1, [[6, 7]]);
        assert_eq!(found[2].1, [[6, 7]]);
    }

    #[test]
    fn rewritten_lines_and_non_ascii_use_browser_offsets() {
        assert!(words(&lines(&["-alpha beta", "+gamma delta"])).is_empty());
        // "é" is one UTF-16 unit, "𝑥" two: offsets count units, not bytes.
        let found = words(&lines(&["-s = \"é𝑥\" + a", "+s = \"é𝑥\" + b"]));
        assert_eq!(found, vec![(0, vec![[12, 13]]), (1, vec![[12, 13]])]);
    }
}
