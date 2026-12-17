// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use dill::Catalog;

use crate::{DatabaseTransactionManager, TransactionRef};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A transaction a test keeps open while other transactions run, and commits
/// when it chooses: e.g. one that took a sequence value first but commits
/// after a later one
pub struct OpenTransaction {
    transaction_manager: Arc<dyn DatabaseTransactionManager>,
    transaction: TransactionRef,
    catalog: Catalog,
}

impl OpenTransaction {
    pub async fn begin(catalog: &Catalog) -> Self {
        let transaction_manager = catalog.get_one::<dyn DatabaseTransactionManager>().unwrap();
        let transaction = transaction_manager.make_transaction_ref().await.unwrap();
        let catalog = transaction.chained_catalog(catalog);
        Self {
            transaction_manager,
            transaction,
            catalog,
        }
    }

    /// Resolves components in this transaction
    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    pub async fn commit(self) {
        // The chained catalog holds a reference to the transaction
        drop(self.catalog);
        self.transaction_manager
            .commit_transaction(self.transaction)
            .await
            .unwrap();
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
