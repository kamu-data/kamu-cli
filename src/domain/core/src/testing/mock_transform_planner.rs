// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use chrono::Utc;
use datafusion::arrow::datatypes::Schema;
use kamu_datasets::ResolvedDatasetsMap;

use crate::engine::{TransformRequestExt, TransformRequestInputExt};
use crate::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl MockTransformPlanner {
    /// Elaborates a transform without inputs. The request's head is a fixed
    /// placeholder: the mocked executors report the heads they commit.
    pub fn make_expect_elaborate_transform(self, target_alias: odf::DatasetAliasResolved) -> Self {
        self.make_expect_elaborate_transform_reading(target_alias, Vec::new())
    }

    /// Elaborates a transform that reads `inputs`, without new data in them
    pub fn make_expect_elaborate_transform_reading(
        mut self,
        target_alias: odf::DatasetAliasResolved,
        inputs: Vec<odf::DatasetHandle>,
    ) -> Self {
        self.expect_elaborate_transform()
            .withf(move |target| target.get_alias() == target_alias)
            .times(1)
            .returning(move |target| {
                Ok(TransformElaboration::Elaborated(TransformExecutionPlan {
                    request: TransformRequestExt {
                        dataset_handle: target.get_handle().clone(),
                        block_ref: odf::BlockRef::Head,
                        head: odf::Multihash::from_digest_sha3_256(b"elaborated-head"),
                        transform: Self::mock_transform(),
                        transform_block: odf::Multihash::from_digest_sha3_256(b"set-transform"),
                        system_time: Utc::now(),
                        schema: None,
                        prev_offset: None,
                        vocab: odf::metadata::DatasetVocabulary::default(),
                        inputs: inputs.iter().map(Self::unchanged_input).collect(),
                        prev_checkpoint: None,
                    },
                    datasets_map: ResolvedDatasetsMap::default(),
                }))
            });
        self
    }

    pub fn make_expect_elaborate_transform_up_to_date(
        mut self,
        target_alias: odf::DatasetAliasResolved,
    ) -> Self {
        self.expect_elaborate_transform()
            .withf(move |target| target.get_alias() == target_alias)
            .times(1)
            .returning(|_| Ok(TransformElaboration::UpToDate));
        self
    }

    /// Reports an input whose history was rewritten
    /// The input whose history diverged in
    /// [`Self::make_expect_elaborate_transform_diverged`]
    pub fn diverged_input() -> odf::DatasetHandle {
        odf::DatasetHandle::new_seeded(
            odf::ResourceOwnerHandle::new_user_seeded("kamu"),
            "input",
            odf::DatasetKind::Root,
        )
    }

    pub fn make_expect_elaborate_transform_diverged(
        self,
        target_alias: odf::DatasetAliasResolved,
    ) -> Self {
        self.make_expect_elaborate_transform_error(target_alias, || {
            InvalidInputIntervalError {
                input_dataset: Self::diverged_input().into(),
                head: odf::Multihash::from_digest_sha3_256(b"head"),
                tail: odf::Multihash::from_digest_sha3_256(b"tail"),
            }
            .into()
        })
    }

    pub fn make_expect_elaborate_transform_error(
        mut self,
        target_alias: odf::DatasetAliasResolved,
        make_error: impl Fn() -> TransformElaborateError + Send + 'static,
    ) -> Self {
        self.expect_elaborate_transform()
            .withf(move |target| target.get_alias() == target_alias)
            .times(1)
            .returning(move |_| Err(make_error()));
        self
    }

    fn mock_transform() -> odf::metadata::Transform {
        odf::metadata::Transform::Sql(odf::metadata::TransformSql {
            engine: "mock".to_string(),
            version: None,
            query: None,
            queries: Some(Vec::new()),
            temporal_tables: None,
        })
    }

    fn unchanged_input(handle: &odf::DatasetHandle) -> TransformRequestInputExt {
        TransformRequestInputExt {
            dataset_handle: handle.clone(),
            alias: handle.name.to_string(),
            vocab: odf::metadata::DatasetVocabulary::default(),
            prev_block_hash: Some(odf::Multihash::from_digest_sha3_256(b"input-head")),
            new_block_hash: None,
            prev_offset: None,
            new_offset: None,
            schema: Arc::new(Schema::empty()),
            data_slices: Vec::new(),
            explicit_watermarks: Vec::new(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
