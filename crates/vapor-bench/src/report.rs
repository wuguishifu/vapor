//! Results as Markdown tables, and the arithmetic for repeated runs.

use std::fmt::Write;

/// A Markdown table, with its columns padded so it reads as a table in a terminal too.
#[derive(Debug, Default)]
pub struct Table {
    header: Vec<String>,
    rows: Vec<Vec<String>>,
}

impl Table {
    pub fn new<S: Into<String>>(header: impl IntoIterator<Item = S>) -> Table {
        Table {
            header: header.into_iter().map(Into::into).collect(),
            rows: Vec::new(),
        }
    }

    pub fn row<S: Into<String>>(&mut self, cells: impl IntoIterator<Item = S>) {
        let row: Vec<String> = cells.into_iter().map(Into::into).collect();
        assert_eq!(row.len(), self.header.len(), "a row has a cell per column");
        self.rows.push(row);
    }

    pub fn render(&self) -> String {
        let widths: Vec<usize> = (0..self.header.len())
            .map(|column| {
                std::iter::once(&self.header)
                    .chain(&self.rows)
                    .map(|row| row[column].chars().count())
                    .max()
                    .unwrap_or(0)
                    .max(3)
            })
            .collect();
        let mut out = String::new();
        let line = |out: &mut String, cells: &[String]| {
            out.push('|');
            for (cell, width) in cells.iter().zip(&widths) {
                let pad = width - cell.chars().count();
                let _ = write!(out, " {cell}{} |", " ".repeat(pad));
            }
            out.push('\n');
        };
        line(&mut out, &self.header);
        let rule: Vec<String> = widths.iter().map(|width| "-".repeat(*width)).collect();
        line(&mut out, &rule);
        for row in &self.rows {
            line(&mut out, row);
        }
        out
    }
}

/// The median and range of repeated measurements.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Spread {
    pub median: f64,
    pub min: f64,
    pub max: f64,
}

impl Spread {
    /// Panics on no measurements: every caller runs at least one.
    pub fn of(values: &[f64]) -> Spread {
        assert!(!values.is_empty(), "nothing was measured");
        let mut sorted = values.to_vec();
        sorted.sort_by(f64::total_cmp);
        let middle = sorted.len() / 2;
        let median = if sorted.len() % 2 == 1 {
            sorted[middle]
        } else {
            (sorted[middle - 1] + sorted[middle]) / 2.0
        };
        Spread {
            median,
            min: sorted[0],
            max: sorted[sorted.len() - 1],
        }
    }

    /// How far the extremes are from the median, as a percentage of it: `±4%`. Empty for one
    /// measurement, which has no spread to speak of.
    pub fn range(&self, runs: usize) -> String {
        if runs < 2 || self.median == 0.0 {
            return String::new();
        }
        let below = (self.median - self.min) / self.median * 100.0;
        let above = (self.max - self.median) / self.median * 100.0;
        format!("-{below:.0}% / +{above:.0}%")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_table_is_markdown_with_padded_columns() {
        let mut table = Table::new(["op", "ops/s"]);
        table.row(["GET", "1,000,000"]);
        table.row(["SET", "9"]);
        assert_eq!(
            table.render(),
            "| op  | ops/s     |\n\
             | --- | --------- |\n\
             | GET | 1,000,000 |\n\
             | SET | 9         |\n"
        );
    }

    #[test]
    fn widths_count_characters_not_bytes() {
        let mut table = Table::new(["p50"]);
        table.row(["41 µs"]);
        assert_eq!(table.render(), "| p50   |\n| ----- |\n| 41 µs |\n");
    }

    #[test]
    #[should_panic(expected = "a cell per column")]
    fn a_short_row_is_a_bug() {
        Table::new(["a", "b"]).row(["only one"]);
    }

    #[test]
    fn the_median_and_range_of_runs() {
        assert_eq!(
            Spread::of(&[3.0, 1.0, 2.0]),
            Spread {
                median: 2.0,
                min: 1.0,
                max: 3.0
            }
        );
        assert_eq!(Spread::of(&[4.0, 1.0, 2.0, 3.0]).median, 2.5);
        assert_eq!(Spread::of(&[5.0]).range(1), "");
        assert_eq!(Spread::of(&[90.0, 100.0, 104.0]).range(3), "-10% / +4%");
    }
}
