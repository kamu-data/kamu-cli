// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::io::Write;
use std::mem::take;

use console::{Alignment, measure_text_width, pad_str};
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use odf::utils::data::format::{RecordsWriter, WriterError};

use super::records_writers::RecordsFormat;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Prints a table whose rows keep coming: each batch at once, under one header.
///
/// The first batch sets the width of each column for good. A longer value that
/// comes later continues on the next lines of its cell, as does a value with
/// line breaks.
pub(crate) struct StreamingTableWriter<W> {
    out: W,
    format: RecordsFormat,
    widths: Vec<usize>,
}

impl<W> StreamingTableWriter<W>
where
    W: Write,
{
    pub fn new(format: RecordsFormat, out: W) -> Self {
        Self {
            out,
            format,
            widths: Vec::new(),
        }
    }

    /// Leaves text columns room for later values, such as the next status
    const MIN_TEXT_WIDTH: usize = 10;

    fn set_widths(&mut self, schema: &Schema, rows: &[Vec<String>]) {
        self.widths = schema
            .fields()
            .iter()
            .enumerate()
            .map(|(col, field)| {
                let min_width = if field.data_type() == &DataType::Utf8 {
                    Self::MIN_TEXT_WIDTH
                } else {
                    1
                };
                rows.iter()
                    .flat_map(|row| row[col].lines())
                    .chain([field.name().as_str()])
                    .map(measure_text_width)
                    .fold(min_width, usize::max)
            })
            .collect();
    }

    /// The lines a cell takes in a column
    fn wrap(cell: &str, width: usize) -> Vec<String> {
        let mut lines = Vec::new();
        for text in cell.lines() {
            let mut line = String::new();
            for c in text.chars() {
                line.push(c);
                if measure_text_width(&line) > width {
                    line.pop();
                    lines.push(take(&mut line));
                    line.push(c);
                }
            }
            lines.push(line);
        }
        lines
    }

    fn write_header(&mut self, header: &[String]) -> Result<(), WriterError> {
        self.write_separator('┌', '┬', '┐')?;
        self.write_row(header, |_| Alignment::Center)?;
        self.write_separator('├', '┼', '┤')
    }

    fn write_separator(
        &mut self,
        left: char,
        junction: char,
        right: char,
    ) -> Result<(), WriterError> {
        let line = self
            .widths
            .iter()
            .map(|width| "─".repeat(width + 2))
            .collect::<Vec<_>>()
            .join(&junction.to_string());
        writeln!(self.out, "{left}{line}{right}")?;
        Ok(())
    }

    fn write_row(
        &mut self,
        cells: &[String],
        alignment_of: impl Fn(usize) -> Alignment,
    ) -> Result<(), WriterError> {
        let wrapped = cells
            .iter()
            .zip(&self.widths)
            .map(|(cell, width)| Self::wrap(cell, *width))
            .collect::<Vec<_>>();
        let height = wrapped.iter().map(Vec::len).max().unwrap_or_default();

        for i in 0..height {
            let line = wrapped
                .iter()
                .zip(&self.widths)
                .enumerate()
                .map(|(col, (lines, width))| {
                    let text = lines.get(i).map_or("", String::as_str);
                    format!(" {} ", pad_str(text, *width, alignment_of(col), None))
                })
                .collect::<Vec<_>>()
                .join("│");
            writeln!(self.out, "│{line}│")?;
        }
        Ok(())
    }
}

impl<W> RecordsWriter for StreamingTableWriter<W>
where
    W: Write,
{
    fn write_batch(&mut self, records: &RecordBatch) -> Result<(), WriterError> {
        let alignments = (0..records.num_columns())
            .map(|col| self.format.get_column_format(col).alignment())
            .collect::<Vec<_>>();
        let rows = (0..records.num_rows())
            .map(|row| {
                (0..records.num_columns())
                    .map(|col| {
                        // Tabs have no width of their own
                        self.format
                            .format(row, col, records.column(col))
                            .replace('\t', " ")
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();

        if self.widths.is_empty() {
            let schema = records.schema();
            self.set_widths(&schema, &rows);
            let header = schema
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect::<Vec<_>>();
            self.write_header(&header)?;
        }

        for row in &rows {
            self.write_row(row, |col| alignments[col])?;
        }
        self.out.flush()?;
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;

    use super::*;
    use crate::output::{ColumnFormat, outcome_records};

    #[test]
    fn test_streaming_table_keeps_its_header_and_widths() {
        let mut out = Vec::new();
        let format = RecordsFormat::new().with_column_formats(vec![
            ColumnFormat::new().with_style_spec("l"),
            ColumnFormat::new().with_null_value("-"),
        ]);
        let mut writer = StreamingTableWriter::new(format, &mut out);
        writer
            .write_batch(&outcome_records(&[("task-é", None)]))
            .unwrap();
        writer
            .write_batch(&outcome_records(&[
                ("a-longer-task-é", Some("Success")),
                ("two\nlines", None),
                ("", Some("日本語日本語")),
            ]))
            .unwrap();

        assert_eq!(
            String::from_utf8(out).unwrap(),
            indoc::indoc!(
                r#"
                ┌────────────┬────────────┐
                │    Name    │  Outcome   │
                ├────────────┼────────────┤
                │ task-é     │          - │
                │ a-longer-t │    Success │
                │ ask-é      │            │
                │ two        │          - │
                │ lines      │            │
                │            │ 日本語日本 │
                │            │         語 │
                "#
            )
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
