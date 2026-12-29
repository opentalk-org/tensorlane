//! Rows in columns for a person. The first batch with rows sets the widths, since later ones are not known yet.
use std::io::{self, Write};

use arrow_array::RecordBatch;
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use tl_core::{Result, runtime};

#[derive(Default)]
pub(super) struct Table {
    /// Of each column, once its header is out.
    widths: Vec<usize>,
    names: Vec<String>,
}

fn width(cell: &str) -> usize {
    cell.lines().map(|line| line.chars().count()).max().unwrap_or(0)
}

impl Table {
    pub fn write(&mut self, out: &mut dyn Write, batch: &RecordBatch) -> Result<()> {
        if self.names.is_empty() {
            self.names = batch.schema().fields().iter().map(|field| field.name().clone()).collect();
        }
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let options = FormatOptions::default().with_display_error(true);
        let columns = batch.columns().iter().map(|column| ArrayFormatter::try_new(column, &options));
        let columns = columns.collect::<std::result::Result<Vec<_>, _>>().map_err(runtime)?;
        let row = |at: usize| columns.iter().map(move |column| column.value(at).to_string());
        let rows: Vec<Vec<String>> = (0..batch.num_rows()).map(|at| row(at).collect()).collect();
        if self.widths.is_empty() {
            let widest = |at: usize| rows.iter().map(|row| width(&row[at])).max().unwrap_or(0);
            self.widths =
                self.names.iter().enumerate().map(|(at, name)| width(name).max(widest(at))).collect();
            self.head(out).map_err(runtime)?;
        }
        rows.iter().try_for_each(|row| self.line(out, row)).map_err(runtime)
    }

    pub fn finish(mut self, out: &mut dyn Write) -> Result<()> {
        if self.names.is_empty() {
            return Ok(());
        }
        if self.widths.is_empty() {
            self.widths = self.names.iter().map(|name| width(name)).collect();
            self.head(out).map_err(runtime)?;
        }
        self.border(out).map_err(runtime)
    }

    fn head(&self, out: &mut dyn Write) -> io::Result<()> {
        self.border(out)?;
        self.line(out, &self.names)?;
        self.border(out)
    }

    fn border(&self, out: &mut dyn Write) -> io::Result<()> {
        self.widths.iter().try_for_each(|width| write!(out, "+{}", "-".repeat(width + 2)))?;
        writeln!(out, "+")
    }

    /// A cell with several lines makes the row as high.
    fn line(&self, out: &mut dyn Write, cells: &[String]) -> io::Result<()> {
        let height = cells.iter().map(|cell| cell.lines().count()).max().unwrap_or(1).max(1);
        for at in 0..height {
            for (cell, width) in cells.iter().zip(&self.widths) {
                write!(out, "| {:width$} ", cell.lines().nth(at).unwrap_or_default())?;
            }
            writeln!(out, "|")?;
        }
        Ok(())
    }
}
