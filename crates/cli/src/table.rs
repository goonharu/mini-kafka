//! Plain-text tables for terminal output.

/// Renders `rows` under `header`: columns left-aligned, two spaces apart,
/// no trailing spaces, one line per row.
///
/// In a row shorter than the header, the last cell spans the columns left
/// over (e.g. an error in place of several values): it does not widen its
/// column for the other rows.
pub fn render(header: &[&str], rows: &[Vec<String>]) -> String {
    let mut widths: Vec<usize> = header.iter().map(|h| h.chars().count()).collect();
    for row in rows {
        let spans = row.len() < header.len();
        for (i, cell) in row.iter().enumerate() {
            if spans && i + 1 == row.len() {
                continue;
            }
            let len = cell.chars().count();
            match widths.get_mut(i) {
                Some(w) => *w = (*w).max(len),
                None => widths.push(len),
            }
        }
    }
    let mut out = String::new();
    let header_row: Vec<String> = header.iter().map(|h| (*h).to_owned()).collect();
    for row in std::iter::once(&header_row).chain(rows) {
        let mut line = String::new();
        for (i, cell) in row.iter().enumerate() {
            if i > 0 {
                line.push_str("  ");
            }
            line.push_str(cell);
            // A spanning cell can be wider than its column.
            let pad = widths[i].saturating_sub(cell.chars().count());
            line.extend(std::iter::repeat_n(' ', pad));
        }
        out.push_str(line.trim_end());
        out.push('\n');
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aligns_columns_and_trims() {
        let out = render(
            &["TOPIC", "P"],
            &[
                vec!["chat".into(), "10".into()],
                vec!["statistics".into(), "2".into()],
            ],
        );
        assert_eq!(
            out,
            "TOPIC       P\n\
             chat        10\n\
             statistics  2\n"
        );
    }

    #[test]
    fn last_cell_of_a_short_row_spans_without_widening() {
        let out = render(
            &["P", "A", "B"],
            &[
                vec!["0".into(), "1".into(), "2".into()],
                vec!["1".into(), "a long error".into()],
            ],
        );
        assert_eq!(
            out,
            "P  A  B\n\
             0  1  2\n\
             1  a long error\n"
        );
    }

    #[test]
    fn header_only() {
        assert_eq!(render(&["A", "B"], &[]), "A  B\n");
    }
}
