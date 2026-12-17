// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::mem::take;

use crate::completion::PositionalKind;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The subcommand the cursor sits in
pub(crate) struct ActiveCommand<'a> {
    pub command: &'a clap::Command,
    /// Matched subcommand names, outermost first, distinguishing
    /// `context delete` from the top-level `delete`.
    path: Vec<String>,
    /// Free tokens already consumed: `kamu get <type> <name>...` accepts a
    /// type selector only in the first slot.
    free_positionals_before_cursor: usize,
}

impl<'a> ActiveCommand<'a> {
    /// Walks the tokens before the cursor, skipping options and their values so
    /// neither halts discovery nor counts as a positional.
    pub fn find(cli: &'a clap::Command, args: &[String], current: usize) -> Self {
        let mut active = Self {
            command: cli,
            path: Vec::new(),
            free_positionals_before_cursor: 0,
        };
        let mut expecting_option_value = false;

        for arg in args.iter().take(current).skip(1) {
            if take(&mut expecting_option_value) {
                continue;
            }

            if let Some(opt) = active.find_option(arg) {
                expecting_option_value = opt.get_action().takes_values();
                continue;
            }

            // An unrecognised flag, or one with its value attached
            // (`--context=prod`, `-cprod`): not a positional, nothing pending.
            if arg.starts_with('-') {
                continue;
            }

            match active
                .command
                .get_subcommands()
                .find(|s| s.get_name() == arg.as_str() || s.get_visible_aliases().any(|a| a == arg))
            {
                Some(sub) => {
                    active.command = sub;
                    active.path.push(sub.get_name().to_owned());
                }
                None => active.free_positionals_before_cursor += 1,
            }
        }

        active
    }

    /// The option a whole token names: `--long` or `-s`, exactly. Attached
    /// spellings carry their own value, so they must not match.
    pub(super) fn find_option(&self, token: &str) -> Option<&'a clap::Arg> {
        if let Some(long) = token.strip_prefix("--") {
            if long.is_empty() || long.contains('=') {
                return None;
            }
            return self.command.get_opts().find(|o| o.get_long() == Some(long));
        }

        let short = token.strip_prefix('-')?;
        let mut chars = short.chars();
        let c = chars.next()?;
        if chars.next().is_some() {
            return None;
        }
        self.command.get_opts().find(|o| o.get_short() == Some(c))
    }

    /// Maps a positional of the command to the domain behind it.
    /// Matching the path, not the bare id, keeps context-name completion off the
    /// other commands spelling a positional `name`.
    pub(super) fn classify_positional(&self, positional_id: &str) -> Option<PositionalKind> {
        let path: Vec<&str> = self.path.iter().map(String::as_str).collect();
        let first_slot = self.free_positionals_before_cursor == 0;

        let kind = match (path.as_slice(), positional_id) {
            // `get`/`delete` take a selector only in the first slot; every `list`
            // slot is one.
            (["delete"], "target") if first_slot => PositionalKind::ResourceType {
                with_any_selector: true,
                with_dataset_targets: true,
            },
            (["list"], "targets") => PositionalKind::ResourceType {
                with_any_selector: true,
                with_dataset_targets: true,
            },
            // `get` takes `%` but never the dataset pseudo-targets.
            (["get"], "args") if first_slot => PositionalKind::ResourceType {
                with_any_selector: true,
                with_dataset_targets: false,
            },

            // Commands taking an existing context name; `context add` takes a new
            // one and is absent by construction. Each accepts a single name, so a
            // filled slot means any further token is already invalid.
            (["context"] | ["context", "use" | "check" | "delete"], "name") if first_slot => {
                PositionalKind::ContextName
            }

            (_, "alias") => PositionalKind::Alias,
            (_, "cfgkey") => PositionalKind::ConfigKey,
            (_, "dataset") => PositionalKind::Dataset,
            (_, "file" | "manifest") => PositionalKind::Path,
            (_, "repository") => PositionalKind::Repository,

            _ => return None,
        };

        Some(kind)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
