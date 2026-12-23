// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use serde_json::Value;
use uuid::Uuid;

use crate::{
    TaskResourceSpec,
    TaskResourceSpecInput,
    TaskSpecCanonicalizationError,
    TypedTaskKind,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Applies a manifest to one typed kind the way apply does, with its target
/// already resolved and nothing of the node involved: the kind's own rules only
pub struct TypedTaskKindApply;

impl TypedTaskKindApply {
    /// The dataset every applied manifest of a kind with a target works on
    pub fn target() -> odf::metadata::datasets::DatasetHandle {
        use odf::metadata::auth::{AccountDid, AccountName, ResourceOwnerHandle, User};
        use odf::metadata::datasets::{DatasetDid, DatasetHandle, DatasetKind};
        use odf::metadata::resources::{ResourceID, ResourceName};

        DatasetHandle {
            account: ResourceOwnerHandle {
                r#type: User::type_uri().clone(),
                id: ResourceID::new(Uuid::from_u128(1)),
                did: AccountDid::new_seeded_ed25519(b"alice"),
                name: AccountName::new_unchecked("alice"),
            },
            id: ResourceID::new(Uuid::from_u128(2)),
            did: DatasetDid::new_seeded_ed25519(b"foo"),
            name: ResourceName::new_unchecked("foo"),
            kind: DatasetKind::Root,
        }
    }

    /// [`Self::target`] as a stored spec writes it
    pub fn stored_target() -> Value {
        serde_json::to_value(odf::metadata::serde::yaml::datasets::DatasetHandle::from(
            Self::target(),
        ))
        .unwrap()
    }

    /// The spec apply stores for `input`: a manifest, or a spec in the stored
    /// form, as an earlier apply wrote it
    pub fn canonical<K: TypedTaskKind>(
        input: Value,
    ) -> Result<TaskResourceSpec, TaskSpecCanonicalizationError> {
        let input = serde_json::from_value::<TaskResourceSpecInput>(input)
            .map_err(TaskSpecCanonicalizationError::from)?;
        let (common, params) = match input {
            TaskResourceSpecInput::Manifest(manifest) => {
                K::check_manifest(&manifest)?;
                (manifest.common.into_unresolved()?, manifest.params)
            }
            TaskResourceSpecInput::Canonical(spec) => {
                (spec.common().clone(), spec.params().clone())
            }
        };
        let target = K::HAS_TARGET.then(Self::target);
        let spec =
            TaskResourceSpec::new(K::KIND.to_string(), common.canonicalized()?, target, params);
        K::canonicalized_spec(&spec)
    }

    /// [`Self::canonical`] as JSON, checked to stay the same when applied
    /// again
    pub fn canonical_json<K: TypedTaskKind>(manifest: Value) -> Value {
        let stored = serde_json::to_value(Self::accepted::<K>(manifest)).unwrap();
        assert_eq!(
            serde_json::to_value(Self::accepted::<K>(stored.clone())).unwrap(),
            stored
        );
        stored
    }

    /// The message a refused manifest gets
    pub fn refusal<K: TypedTaskKind>(manifest: Value) -> String {
        let text = manifest.to_string();
        match Self::canonical::<K>(manifest) {
            Ok(spec) => panic!("{text} accepted as {}", serde_json::json!(spec)),
            Err(err) => err.to_string(),
        }
    }

    /// The concurrency key of the spec apply stores for `manifest`
    pub fn concurrency_key<K: TypedTaskKind>(manifest: Value) -> Option<String> {
        K::concurrency_key(&Self::accepted::<K>(manifest)).map(|key| key.as_ref().to_string())
    }

    fn accepted<K: TypedTaskKind>(manifest: Value) -> TaskResourceSpec {
        let text = manifest.to_string();
        Self::canonical::<K>(manifest).unwrap_or_else(|err| panic!("{text} refused: {err}"))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
