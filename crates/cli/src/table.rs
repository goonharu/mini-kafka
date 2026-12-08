//! Plain-text tables for terminal output.

/// Renders `rows` under `header`: columns left-aligned, two spaces apart,
/// no trailing spaces, one line per row.
pub fn render(header: &[&str], rows: &[Vec<String>]) -> String {
    let mut widths: Vec<usize> = header.iter().map(|h| h.chars().count()).collect();
    for row in rows {
        for (i, cell) in row.iter().enumerate() {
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
            let pad = widths[i] - cell.chars().count();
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
    fn header_only() {
        assert_eq!(render(&["A", "B"], &[]), "A  B\n");
    }
}
