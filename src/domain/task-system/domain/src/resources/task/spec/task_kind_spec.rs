// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::{InternalError, ResultIntoInternal};
use kamu_resources::{ApplyResourceRejection, ResourceSpecPreApplyContext};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::{
    ConcurrencyKey,
    TaskManifestSpec,
    TaskResource,
    TaskResourceSpec,
    TaskSpecCanonicalizationError,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A task kind, as the crate that runs it plugs it into the task system: what
/// its spec accepts, how apply prepares it, and how its tasks queue and are
/// seen. The task system knows of a kind only through this.
///
/// Most kinds implement [`TypedTaskKind`] instead, which a generic component
/// of the task-system services adapts to this
#[async_trait::async_trait]
pub trait TaskKindSpec: Send + Sync {
    /// `kind` as written: an ODF kind's short name or a Kamu kind's URI
    fn kind(&self) -> &'static str;

    /// Other spellings of [`Self::kind`] a manifest may use; apply stores
    /// [`Self::kind`]
    fn aliases(&self) -> &'static [&'static str] {
        &[]
    }

    /// Whether two specs of the kind stored by apply mean the same task, though
    /// their written forms may differ
    fn same_spec(&self, current: &TaskResourceSpec, new: &TaskResourceSpec) -> bool {
        current == new
    }

    /// Whether a task of the kind works on a dataset, its target, which the task
    /// system resolves
    fn has_target(&self) -> bool;

    /// Refuses a manifest that gives fields the kind does not accept
    fn check_manifest(
        &self,
        manifest: &TaskManifestSpec,
    ) -> Result<(), TaskSpecCanonicalizationError>;

    /// The spec to store: the kind's defaults filled, its rules checked, and
    /// references of its own resolved as the applying principal. Takes the spec
    /// with its common fields canonical and its target resolved, and the fields
    /// of the kind as a manifest or an earlier apply gave them. Idempotent
    async fn prepare(
        &self,
        spec: TaskResourceSpec,
        context: &ResourceSpecPreApplyContext<'_, TaskResource>,
    ) -> Result<Result<TaskResourceSpec, ApplyResourceRejection>, InternalError>;

    /// Tasks of one key run one at a time, in the order they were queued
    fn concurrency_key(&self, spec: &TaskResourceSpec) -> Option<ConcurrencyKey>;

    /// Whether reading a task of the kind takes `Maintain` on its target rather
    /// than `Read`, as its spec names what only maintainers may see
    fn read_needs_maintain(&self) -> bool {
        false
    }

    /// The published documents of a Kamu kind; an ODF kind has none of its
    /// own, as ODF's documents describe it
    fn documents(&self) -> Option<TaskKindDocuments> {
        None
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The JSON Schema documents of a kind: of its stored spec and of its input
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TaskKindDocuments {
    pub stored: &'static str,
    pub input: &'static str,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A task kind with a typed form of its spec, which workers read and flows
/// build. Its rules need nothing but the spec
pub trait TypedTaskKind: Send + Sync + 'static {
    /// `kind` as written: an ODF kind's short name or a Kamu kind's URI
    const KIND: &'static str;

    /// Other spellings of [`Self::KIND`] a manifest may use
    const ALIASES: &'static [&'static str] = &[];

    /// Whether a task of the kind works on a dataset
    const HAS_TARGET: bool;

    /// Whether reading a task of the kind takes `Maintain` on its target
    const READ_NEEDS_MAINTAIN: bool = false;

    /// The published documents of a Kamu kind
    const DOCUMENTS: Option<TaskKindDocuments> = None;

    /// The stored spec, typed. Its equality decides whether two stored specs
    /// mean the same task
    type Spec: Send + PartialEq;

    /// Reads the stored spec from every field but `kind`
    fn read_fields(
        fields: serde_json::Map<String, serde_json::Value>,
    ) -> Result<Self::Spec, serde_json::Error>;

    /// Writes every field of the stored spec but `kind`
    fn write_fields(
        spec: &Self::Spec,
    ) -> Result<serde_json::Map<String, serde_json::Value>, serde_json::Error>;

    /// Refuses the fields of a manifest, `kind` left out, that the kind does not
    /// accept
    fn check_manifest_fields(
        fields: serde_json::Map<String, serde_json::Value>,
    ) -> Result<(), serde_json::Error>;

    /// Fills the kind's defaults and checks its rules. Idempotent
    fn canonicalized(spec: Self::Spec) -> Result<Self::Spec, TaskSpecCanonicalizationError> {
        Ok(spec)
    }

    /// Tasks of one key run one at a time: by default those of one target
    fn concurrency_key(spec: &TaskResourceSpec) -> Option<ConcurrencyKey> {
        spec.target()
            .map(|target| ConcurrencyKey::new(target.id.to_string()))
    }

    /// [`Self::canonicalized`] over a spec in the stored form
    fn canonicalized_spec(
        spec: &TaskResourceSpec,
    ) -> Result<TaskResourceSpec, TaskSpecCanonicalizationError> {
        let fields = spec
            .to_fields()
            .map_err(TaskSpecCanonicalizationError::from)?;
        let typed = Self::canonicalized(
            Self::read_fields(fields).map_err(TaskSpecCanonicalizationError::from)?,
        )?;
        let fields = Self::write_fields(&typed).map_err(TaskSpecCanonicalizationError::from)?;
        TaskResourceSpec::from_fields(Self::KIND, fields)
            .map_err(TaskSpecCanonicalizationError::from)
    }

    /// Whether two stored specs of the kind read as equal typed specs; specs
    /// that do not read compare as written
    fn same_spec(current: &TaskResourceSpec, new: &TaskResourceSpec) -> bool {
        if current.kind() != Self::KIND || new.kind() != Self::KIND {
            return current == new;
        }
        let read = |spec: &TaskResourceSpec| {
            spec.to_fields()
                .ok()
                .and_then(|fields| Self::read_fields(fields).ok())
        };
        if let (Some(current_typed), Some(new_typed)) = (read(current), read(new)) {
            current_typed == new_typed
        } else {
            current == new
        }
    }

    /// [`Self::check_manifest_fields`] over a manifest
    fn check_manifest(manifest: &TaskManifestSpec) -> Result<(), TaskSpecCanonicalizationError> {
        let fields = manifest
            .to_fields()
            .map_err(TaskSpecCanonicalizationError::from)?;
        Self::check_manifest_fields(fields).map_err(TaskSpecCanonicalizationError::from)
    }

    /// Reads a stored spec of the kind
    fn read(spec: &TaskResourceSpec) -> Result<Self::Spec, InternalError> {
        if spec.kind() != Self::KIND {
            return Err(InternalError::new(format!(
                "A task of kind '{}' read as one of kind '{}'",
                spec.kind(),
                Self::KIND
            )));
        }
        Self::read_fields(spec.to_fields().int_err()?).int_err()
    }

    /// The stored spec of a typed one, as flows build it. Not canonicalized:
    /// apply does that
    fn spec(spec: &Self::Spec) -> Result<TaskResourceSpec, InternalError> {
        TaskResourceSpec::from_fields(Self::KIND, Self::write_fields(spec).int_err()?).int_err()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Reads and writes the fields of an ODF kind's spec through its YAML proxy, as
/// ODF publishes them
pub struct OdfTaskFields;

impl OdfTaskFields {
    pub fn read<TProxy>(
        fields: serde_json::Map<String, serde_json::Value>,
    ) -> Result<TProxy::Dto, serde_json::Error>
    where
        TProxy: DeserializeOwned + odf::metadata::serde::yaml::IntoDto,
    {
        use serde::de::Error as _;

        serde_json::from_value::<TProxy>(serde_json::Value::Object(fields))?
            .into_dto()
            .map_err(serde_json::Error::custom)
    }

    pub fn write<TProxy>(
        dto: TProxy::Dto,
    ) -> Result<serde_json::Map<String, serde_json::Value>, serde_json::Error>
    where
        TProxy: Serialize + odf::metadata::serde::yaml::IntoDto + From<TProxy::Dto>,
    {
        use serde::ser::Error as _;

        let serde_json::Value::Object(fields) = serde_json::to_value(TProxy::from(dto))? else {
            return Err(serde_json::Error::custom(
                "the fields of an ODF task spec must form an object",
            ));
        };
        Ok(fields)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
