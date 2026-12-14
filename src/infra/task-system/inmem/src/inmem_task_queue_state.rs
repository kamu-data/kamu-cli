// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::atomic::AtomicI64;

use database_common::{
    InMemoryTransactionParticipant,
    InMemoryTransactionalMap,
    in_memory_transaction_participant,
};
use dill::*;
use kamu_task_system::{ConcurrencyKey, TaskQueueEntry};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) struct InMemoryTaskQueueState {
    pub(crate) entries: InMemoryTransactionalMap<odf::ResourceID, TaskQueueEntry>,
    /// The unique index on the concurrency keys of claimed entries
    pub(crate) claimed_keys: InMemoryTransactionalMap<ConcurrencyKey, odf::ResourceID>,
    pub(crate) last_sequence: AtomicI64,
}

#[component(pub(crate))]
#[interface(dyn InMemoryTransactionParticipant)]
#[scope(Singleton)]
impl InMemoryTaskQueueState {
    pub fn new() -> Self {
        Self {
            entries: InMemoryTransactionalMap::new(),
            claimed_keys: InMemoryTransactionalMap::new(),
            last_sequence: AtomicI64::new(0),
        }
    }
}

in_memory_transaction_participant!(InMemoryTaskQueueState, entries, claimed_keys);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
