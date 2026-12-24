// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeSet;

use serde_json::{Value, json};

use crate::{TaskManifestSpec, TypedTaskKind};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Checks the published documents of a kind, its stored form and its input,
/// against what the kind's spec reads. `full_manifest` gives every field a
/// manifest accepts; `stored_only` are the fields only the node sets
pub fn assert_kind_documents_match<K: TypedTaskKind>(full_manifest: &Value, stored_only: &[&str]) {
    let name = K::KIND.rsplit('/').next().unwrap();
    let documents = K::DOCUMENTS.unwrap_or_else(|| panic!("{name} publishes no documents"));
    let stored_document = KindDocument::parse(name, documents.stored);
    let input_document = KindDocument::parse(&format!("{name}Input"), documents.input);
    let check = |manifest: &Value| {
        serde_json::from_value::<TaskManifestSpec>(manifest.clone())
            .is_ok_and(|manifest| K::check_manifest(&manifest).is_ok())
    };
    assert!(check(full_manifest), "{name}");

    for document in [&stored_document, &input_document] {
        assert_eq!(document.0["properties"]["kind"]["const"], json!(K::KIND));
    }
    assert_eq!(input_document.0["canonicalType"], json!(K::KIND));

    let manifest_fields = keys(full_manifest);
    assert_eq!(input_document.allowed_fields(), manifest_fields, "{name}");
    let stored_fields = manifest_fields
        .iter()
        .cloned()
        .chain(stored_only.iter().map(ToString::to_string))
        .collect::<BTreeSet<_>>();
    assert_eq!(stored_document.allowed_fields(), stored_fields, "{name}");

    let required_by_code: BTreeSet<String> = manifest_fields
        .into_iter()
        .filter(|field| {
            let mut without = full_manifest.clone();
            without.as_object_mut().unwrap().remove(field);
            !check(&without)
        })
        .collect();
    for document in [&stored_document, &input_document] {
        assert_eq!(document.required_fields(), required_by_code, "{name}");
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A published document of a kind
struct KindDocument(Value);

impl KindDocument {
    /// Fields of ODF's `Transform`, which every Kamu kind document inherits
    const INHERITED_FIELDS: [&str; 5] = ["name", "target", "serviceAccount", "onNoOp", "onFailure"];

    fn parse(name: &str, document: &str) -> Self {
        let document: Value = serde_json::from_str(document).unwrap();
        assert_eq!(
            document["$id"],
            json!(format!("https://kamu.dev/schemas/tasks/v1alpha1/{name}"))
        );
        Self(document)
    }

    /// The fields the document allows: its own, plus those it inherits and
    /// does not forbid
    fn allowed_fields(&self) -> BTreeSet<String> {
        let properties = &self.0["properties"];
        Self::INHERITED_FIELDS
            .iter()
            .map(ToString::to_string)
            .chain(keys(properties))
            .filter(|field| properties[field] != json!(false))
            .collect()
    }

    fn required_fields(&self) -> BTreeSet<String> {
        self.0["required"]
            .as_array()
            .unwrap()
            .iter()
            .map(|field| field.as_str().unwrap().to_string())
            .collect()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

fn keys(object: &Value) -> BTreeSet<String> {
    object.as_object().unwrap().keys().cloned().collect()
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
