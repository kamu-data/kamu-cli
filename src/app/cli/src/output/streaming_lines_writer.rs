// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::io::Write;

use datafusion::arrow::record_batch::RecordBatch;
use odf::utils::data::format::{
    CsvWriter,
    CsvWriterOptions,
    JsonLineDelimitedWriter,
    RecordsWriter,
    WriterError,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Prints one line per record, each complete as soon as it is written. The
/// writers for output that ends put the line break before the next record.
pub(crate) struct StreamingLinesWriter<W> {
    out: W,
    format: LinesFormat,
    is_first: bool,
}

impl<W> StreamingLinesWriter<W> {
    pub fn new(format: LinesFormat, out: W) -> Self {
        Self {
            out,
            format,
            is_first: true,
        }
    }
}

impl<W> RecordsWriter for StreamingLinesWriter<W>
where
    W: Write,
{
    fn write_batch(&mut self, records: &RecordBatch) -> Result<(), WriterError> {
        if records.num_rows() == 0 {
            return Ok(());
        }
        match self.format {
            LinesFormat::Csv => {
                let options = CsvWriterOptions {
                    header: self.is_first,
                    ..CsvWriterOptions::default()
                };
                CsvWriter::new(&mut self.out, options).write_batch(records)?;
            }
            LinesFormat::NdJson => {
                JsonLineDelimitedWriter::new(&mut self.out).write_batch(records)?;
            }
        }
        writeln!(self.out)?;
        self.out.flush()?;
        self.is_first = false;
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Copy)]
pub(crate) enum LinesFormat {
    /// With one header
    Csv,
    NdJson,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;

    use super::*;
    use crate::output::outcome_records;

    #[test]
    fn test_streaming_lines_are_complete_after_each_batch() {
        for (format, expected) in [
            (
                LinesFormat::Csv,
                ["Name,Outcome\na,\n", "Name,Outcome\na,\nb,\n"],
            ),
            (
                LinesFormat::NdJson,
                [
                    "{\"Name\":\"a\",\"Outcome\":null}\n",
                    "{\"Name\":\"a\",\"Outcome\":null}\n{\"Name\":\"b\",\"Outcome\":null}\n",
                ],
            ),
        ] {
            let mut writer = StreamingLinesWriter::new(format, Vec::new());
            for (name, expected) in ["a", "b"].into_iter().zip(expected) {
                writer
                    .write_batch(&outcome_records(&[(name, None)]))
                    .unwrap();
                assert_eq!(String::from_utf8(writer.out.clone()).unwrap(), expected);
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
