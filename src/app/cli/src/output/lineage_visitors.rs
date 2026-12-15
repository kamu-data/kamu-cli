// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashSet;
use std::fmt::{self, Write};
use std::path::PathBuf;
use std::{fs, io, mem};

use internal_error::{InternalError, ResultIntoInternal};
use kamu::domain::*;
use kamu::{DotStyle, DotVisitor};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Shell
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) struct ShellVisitor {
    buffer: Vec<String>,
    tenancy_config: TenancyConfig,
}

impl ShellVisitor {
    pub fn new(tenancy_config: TenancyConfig) -> Self {
        Self {
            buffer: Vec::new(),
            tenancy_config,
        }
    }
}

impl LineageVisitor for ShellVisitor {
    fn begin(&mut self) {}

    fn enter(&mut self, dataset: &NodeInfo<'_>) -> bool {
        let fmt = match dataset {
            NodeInfo::Local { handle, .. } => match handle.kind {
                odf::DatasetKind::Root => format!(
                    "{}{}",
                    console::style(self.tenancy_config.display_alias(handle)).bold(),
                    console::style(": Root").dim(),
                ),
                odf::DatasetKind::Derivative => format!(
                    "{}{}",
                    console::style(self.tenancy_config.display_alias(handle)).bold(),
                    console::style(": Derivative").dim(),
                ),
            },
            NodeInfo::Remote { alias, .. } => {
                format!(
                    "{}{}",
                    console::style(alias).dim(),
                    console::style(": N/A").dim(),
                )
            }
        };

        self.buffer.push(fmt);

        if let &NodeInfo::Remote { .. } = dataset {
            self.buffer.push(format!("{}", console::style("???").dim()));
        }

        true
    }

    fn exit(&mut self, dataset: &NodeInfo<'_>) {
        let num_deps = match dataset {
            NodeInfo::Local { dependencies, .. } => dependencies.len(),
            NodeInfo::Remote { .. } => 1, // Questionmark dep
        };

        let mut deps_left = num_deps;

        for line in self.buffer.iter_mut().rev() {
            if deps_left == 0 {
                break;
            }

            let is_last = deps_left == num_deps;

            let suffix = if line.starts_with(['└', '├', '│', ' ']) {
                if is_last { "    " } else { "│   " }
            } else {
                deps_left -= 1;

                if is_last { "└── " } else { "├── " }
            };
            line.insert_str(0, suffix);
        }
    }

    fn done(&mut self) -> Result<(), InternalError> {
        for line in &self.buffer {
            println!("{line}");
        }
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// CSV
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) struct CsvVisitor {
    visited: HashSet<odf::DatasetAlias>,
    tenancy_config: TenancyConfig,
}

impl CsvVisitor {
    pub fn new(tenancy_config: TenancyConfig) -> Self {
        Self {
            visited: HashSet::new(),
            tenancy_config,
        }
    }
}

impl LineageVisitor for CsvVisitor {
    fn begin(&mut self) {
        println!("name,available,depends_on");
    }

    fn enter(&mut self, dataset: &NodeInfo<'_>) -> bool {
        let alias = dataset.display_alias(self.tenancy_config);
        if !self.visited.insert(alias.clone()) {
            return false;
        }

        match dataset {
            NodeInfo::Local { dependencies, .. } => {
                for dep in *dependencies {
                    println!("\"{alias}\",\"true\",\"{}\"", dep.name);
                }
            }
            NodeInfo::Remote { .. } => {
                println!("\"{alias}\",\"false\",\"\"");
            }
        }

        true
    }

    fn exit(&mut self, _dataset: &NodeInfo<'_>) {}

    fn done(&mut self) -> Result<(), InternalError> {
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// HTML
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) struct HtmlVisitor<W: Write> {
    dot_visitor: DotVisitor<String, HtmlStyle>,
    writer: W,
    tenancy_config: TenancyConfig,
}

impl<W: Write> HtmlVisitor<W> {
    pub fn new(writer: W, tenancy_config: TenancyConfig) -> Self {
        Self {
            dot_visitor: DotVisitor::new_with_style(String::new(), tenancy_config),
            writer,
            tenancy_config,
        }
    }

    fn unwrap(self) -> W {
        self.writer
    }

    const TEMPLATE: &'static str = include_str!("../../resources/lineage.html");
}

impl<W: Write + Send> LineageVisitor for HtmlVisitor<W> {
    fn begin(&mut self) {
        self.dot_visitor.begin();
    }

    fn enter(&mut self, dataset: &NodeInfo<'_>) -> bool {
        self.dot_visitor.enter(dataset)
    }

    fn exit(&mut self, dataset: &NodeInfo<'_>) {
        self.dot_visitor.exit(dataset);
    }

    fn done(&mut self) -> Result<(), InternalError> {
        self.dot_visitor.done()?;
        let mut visitor = DotVisitor::new_with_style(String::new(), self.tenancy_config);
        mem::swap(&mut visitor, &mut self.dot_visitor);
        let dot = visitor.unwrap();
        let dot_encoded = urlencoding::encode(&dot);

        let html = Self::TEMPLATE.replace("<URL_ENCODED_DOT>", &dot_encoded);
        write!(self.writer, "{html}").int_err()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

struct HtmlStyle;

impl DotStyle for HtmlStyle {
    fn root_style() -> String {
        r#"style="fill: orange""#.to_string()
    }

    fn derivative_style() -> String {
        r#"style="fill: lightblue""#.to_string()
    }

    fn remote_style() -> String {
        r#"style="fill: lightgrey""#.to_string()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// HTML Browse
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) struct HtmlBrowseVisitor {
    html_visitor: HtmlVisitor<String>,
    temp_path: PathBuf,
    tenancy_config: TenancyConfig,
}

impl HtmlBrowseVisitor {
    pub fn new<P: Into<PathBuf>>(temp_path: P, tenancy_config: TenancyConfig) -> Self {
        Self {
            html_visitor: HtmlVisitor::new(String::new(), tenancy_config),
            temp_path: temp_path.into(),
            tenancy_config,
        }
    }
}

impl LineageVisitor for HtmlBrowseVisitor {
    fn begin(&mut self) {
        self.html_visitor.begin();
    }

    fn enter(&mut self, dataset: &NodeInfo<'_>) -> bool {
        self.html_visitor.enter(dataset)
    }

    fn exit(&mut self, dataset: &NodeInfo<'_>) {
        self.html_visitor.exit(dataset);
    }

    fn done(&mut self) -> Result<(), InternalError> {
        self.html_visitor.done()?;

        let mut visitor = HtmlVisitor::new(String::new(), self.tenancy_config);
        mem::swap(&mut visitor, &mut self.html_visitor);

        fs::write(&self.temp_path, visitor.unwrap()).int_err()?;
        webbrowser::open(url::Url::from_file_path(&self.temp_path).unwrap().as_ref()).int_err()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) struct WriteAdapter<W>(pub W);

impl<W: io::Write> Write for WriteAdapter<W> {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        write!(self.0, "{s}").map_err(|_| fmt::Error)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
