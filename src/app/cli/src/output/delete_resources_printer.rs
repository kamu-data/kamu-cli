// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_resources::ResourcePhase;

use crate::output::OutputConfig;
use crate::resources::{DeleteResourceTarget, DeleteResourcesSummary};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) struct DeleteResourcesPrinter;

impl DeleteResourcesPrinter {
    pub(crate) fn print_success(
        target: &DeleteResourceTarget,
        phase: ResourcePhase,
        output_config: &OutputConfig,
    ) {
        if output_config.quiet {
            return;
        }

        let label = match phase {
            ResourcePhase::Deleting => console::style("Deleting").yellow().bold(),
            ResourcePhase::Pending
            | ResourcePhase::Reconciling
            | ResourcePhase::Ready
            | ResourcePhase::Degraded
            | ResourcePhase::Failed
            | ResourcePhase::Deleted => console::style("Deleted").green().bold(),
        };

        eprintln!("{label}: {}", target.display_name());
    }

    pub(crate) fn print_retry_hint(output_config: &OutputConfig) {
        if output_config.quiet {
            return;
        }

        eprintln!(
            "  {} its cleanup has not finished; a later command retries it once its backoff ends",
            console::style("hint").yellow().bold(),
        );
    }

    pub(crate) fn print_rolled_back(target: &DeleteResourceTarget, output_config: &OutputConfig) {
        if output_config.quiet {
            return;
        }

        eprintln!(
            "{}: {}",
            console::style("Not deleted (rolled back)").yellow().bold(),
            target.display_name()
        );
    }

    pub(crate) fn print_unconfirmed(target: &DeleteResourceTarget) {
        eprintln!(
            "{}: {}",
            console::style("Not confirmed").yellow().bold(),
            target.display_name()
        );
    }

    pub(crate) fn print_dry_run_success(
        target: &DeleteResourceTarget,
        output_config: &OutputConfig,
    ) {
        if output_config.quiet {
            return;
        }

        eprintln!(
            "{}: {}",
            console::style("Deleted (dry-run)").cyan().bold(),
            target.display_name()
        );
    }

    pub(crate) fn print_ignored(selector: &str, dry_run: bool, output_config: &OutputConfig) {
        if output_config.quiet {
            return;
        }

        let label = if dry_run {
            "Ignored (dry-run)"
        } else {
            "Ignored"
        };

        eprintln!("{}: {}", console::style(label).yellow().bold(), selector);
    }

    pub(crate) fn print_failed(selector: &str, message: &str, dry_run: bool) {
        let label = if dry_run {
            "Failed (dry-run)"
        } else {
            "Failed"
        };

        eprintln!("{}: {selector}", console::style(label).red().bold());
        eprintln!("  {} {}", console::style("error").red().bold(), message);
    }

    pub(crate) fn print_summary(summary: &DeleteResourcesSummary, dry_run: bool) {
        let deleted_label = if dry_run {
            "deleted (dry-run)"
        } else {
            "deleted"
        };

        let deleting = if summary.deleting > 0 {
            format!(", {} deleting", summary.deleting)
        } else {
            String::new()
        };
        let rolled_back = if summary.rolled_back > 0 {
            format!(", {} rolled back", summary.rolled_back)
        } else {
            String::new()
        };

        let unconfirmed = if summary.unconfirmed > 0 {
            format!(", {} not confirmed", summary.unconfirmed)
        } else {
            String::new()
        };

        eprintln!(
            "{} {} item(s): {} {}{deleting}{unconfirmed}, {} ignored, {} failed{rolled_back}",
            console::style("Summary").bold(),
            summary.total_items,
            summary.deleted,
            deleted_label,
            summary.ignored,
            summary.failed,
        );
    }

    pub(crate) fn batch_failure_summary(error_count: usize, dry_run: bool) -> String {
        format!(
            "Failed to {} {} resource(s)",
            if dry_run {
                "preview deletion of"
            } else {
                "delete"
            },
            error_count
        )
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
