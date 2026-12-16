// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use super::DatasetKind;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// SQLx
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(feature = "sqlx")]
impl DatasetKind {
    fn as_sql_str(self) -> &'static str {
        match self {
            Self::Root => "root",
            Self::Derivative => "derivative",
        }
    }

    fn from_sql_str(value: &str) -> Result<Self, ::sqlx::error::BoxDynError> {
        match value {
            "root" => Ok(Self::Root),
            "derivative" => Ok(Self::Derivative),
            _ => Err(format!("Invalid dataset kind: {value}").into()),
        }
    }
}

#[cfg(feature = "sqlx")]
impl<'r, DB: ::sqlx::Database> ::sqlx::Decode<'r, DB> for DatasetKind
where
    &'r str: ::sqlx::Decode<'r, DB>,
{
    fn decode(
        value: <DB as ::sqlx::database::Database>::ValueRef<'r>,
    ) -> Result<Self, ::sqlx::error::BoxDynError> {
        let value = <&str as ::sqlx::Decode<DB>>::decode(value)?;
        Self::from_sql_str(value)
    }
}

#[cfg(feature = "sqlx")]
impl<'q, DB: ::sqlx::Database> ::sqlx::Encode<'q, DB> for DatasetKind
where
    &'q str: ::sqlx::Encode<'q, DB>,
{
    fn encode_by_ref(
        &self,
        buf: &mut <DB as ::sqlx::Database>::ArgumentBuffer,
    ) -> Result<::sqlx::encode::IsNull, ::sqlx::error::BoxDynError> {
        <&str as ::sqlx::Encode<'q, DB>>::encode(self.as_sql_str(), buf)
    }

    fn size_hint(&self) -> usize {
        <&str as ::sqlx::Encode<'q, DB>>::size_hint(&self.as_sql_str())
    }
}

#[cfg(feature = "sqlx-postgres")]
impl ::sqlx::Type<::sqlx::Postgres> for DatasetKind {
    fn type_info() -> <::sqlx::Postgres as ::sqlx::Database>::TypeInfo {
        ::sqlx::postgres::PgTypeInfo::with_name("dataset_kind")
    }
}

#[cfg(feature = "sqlx-sqlite")]
impl ::sqlx::Type<::sqlx::Sqlite> for DatasetKind {
    fn type_info() -> <::sqlx::Sqlite as ::sqlx::Database>::TypeInfo {
        <&str as ::sqlx::Type<::sqlx::Sqlite>>::type_info()
    }

    fn compatible(ty: &<::sqlx::Sqlite as ::sqlx::Database>::TypeInfo) -> bool {
        <&str as ::sqlx::Type<::sqlx::Sqlite>>::compatible(ty)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
