// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use strum::IntoStaticStr;

use crate::prelude::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Settings of a push flow
#[derive(InputObject, Debug)]
pub struct FlowConfigPushInput {
    /// Remote dataset to push to
    pub destination: SyncEndpointInput,
    /// Whether to replace a remote history that diverged
    #[graphql(default = false)]
    pub force: bool,
    /// Whether to create the remote dataset when it does not exist
    #[graphql(default = true)]
    pub create_if_not_exists: bool,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Remote dataset, with the credentials to reach it
#[derive(InputObject, Debug)]
pub struct SyncEndpointInput {
    /// URL of the remote dataset, without a user name, password, query or
    /// fragment
    pub url: String,
    /// Credentials to send, none when null
    pub auth: Option<SyncAuthInput>,
}

impl SyncEndpointInput {
    pub(crate) fn into_odf(self) -> Result<odf::metadata::tasks::SyncEndpointInput, String> {
        Ok(odf::metadata::tasks::SyncEndpointInput {
            url: self.url,
            auth: self.auth.map(SyncAuthInput::into_odf).transpose()?,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Credentials of a remote dataset, as values of sets of the dataset's owner
#[derive(OneofObject, Debug)]
pub enum SyncAuthInput {
    /// Bearer token in the `Authorization` header
    Bearer(SyncAuthBearerInput),
    /// HTTP headers
    Headers(SyncAuthHeadersInput),
    /// AWS credentials of an S3 endpoint
    Aws(SyncAuthAwsInput),
}

impl SyncAuthInput {
    fn into_odf(self) -> Result<odf::metadata::tasks::SyncAuthInput, String> {
        use odf::metadata::tasks as t;

        let optional = |value: Option<ConfigValueRefInput>| {
            value.map(ConfigValueRefInput::into_odf).transpose()
        };
        Ok(match self {
            Self::Bearer(auth) => t::SyncAuthInput::Bearer(t::SyncAuthInputBearer {
                token: auth.token.into_odf()?,
            }),
            Self::Headers(auth) => t::SyncAuthInput::Headers(t::SyncAuthInputHeaders {
                headers: auth
                    .headers
                    .into_iter()
                    .map(|header| {
                        Ok(t::SyncAuthHeaderInput {
                            name: header.name,
                            value: header.value.into_odf()?,
                        })
                    })
                    .collect::<Result<_, String>>()?,
            }),
            Self::Aws(auth) => t::SyncAuthInput::Aws(t::SyncAuthInputAws {
                endpoint: auth.endpoint,
                region: auth.region,
                access_key: optional(auth.access_key)?,
                secret_key: optional(auth.secret_key)?,
            }),
        })
    }
}

/// Bearer token in the `Authorization` header
#[derive(InputObject, Debug)]
pub struct SyncAuthBearerInput {
    /// The token
    pub token: ConfigValueRefInput,
}

/// HTTP headers
#[derive(InputObject, Debug)]
pub struct SyncAuthHeadersInput {
    /// The headers, each with its value
    pub headers: Vec<SyncAuthHeaderInput>,
}

/// HTTP header
#[derive(InputObject, Debug)]
pub struct SyncAuthHeaderInput {
    /// Name of the header
    pub name: String,
    /// Value of the header
    pub value: ConfigValueRefInput,
}

/// AWS credentials of an S3 endpoint
#[derive(InputObject, Debug)]
pub struct SyncAuthAwsInput {
    /// Endpoint of an S3-compatible storage, AWS when null
    pub endpoint: Option<String>,
    /// Region of the bucket
    pub region: Option<String>,
    /// Access key, given together with the secret key; anonymous access when
    /// both are null
    pub access_key: Option<ConfigValueRefInput>,
    /// Secret key, given together with the access key
    pub secret_key: Option<ConfigValueRefInput>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Value of a set of the dataset's owner
#[derive(InputObject, Debug)]
pub struct ConfigValueRefInput {
    /// Type of the set
    #[graphql(name = "type")]
    pub set_type: ConfigSetType,
    /// Name of the set
    pub name: String,
    /// Key of the value in the set
    pub path: String,
}

impl ConfigValueRefInput {
    fn into_odf(self) -> Result<odf::metadata::config::ValueRef, String> {
        let set_type: &str = self.set_type.into();
        Ok(odf::metadata::config::ValueRef {
            account: None,
            id: None,
            r#type: Some(odf::metadata::resources::TypeRef::Name(
                odf::metadata::resources::TypeName::new_unchecked(set_type),
            )),
            name: Some(self.name.parse().map_err(|e| format!("{e}"))?),
            path: Some(self.path),
        })
    }
}

/// Type of a set of configuration values
#[derive(Enum, Debug, Copy, Clone, PartialEq, Eq, IntoStaticStr)]
pub enum ConfigSetType {
    /// Set of secret values
    SecretSet,
    /// Set of plain values
    VariableSet,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use odf::metadata::tasks as t;
    use pretty_assertions::assert_eq;

    use super::*;

    #[test]
    fn test_headers_keep_every_header_with_its_name_and_value() {
        let input = SyncAuthInput::Headers(SyncAuthHeadersInput {
            headers: vec![
                SyncAuthHeaderInput {
                    name: "Authorization".to_string(),
                    value: Refs::input(ConfigSetType::SecretSet, "tokens", "auth"),
                },
                SyncAuthHeaderInput {
                    name: "X-Org".to_string(),
                    value: Refs::input(ConfigSetType::VariableSet, "org", "id"),
                },
            ],
        });

        assert_eq!(
            input.into_odf(),
            Ok(t::SyncAuthInput::Headers(t::SyncAuthInputHeaders {
                headers: vec![
                    t::SyncAuthHeaderInput {
                        name: "Authorization".to_string(),
                        value: Refs::expected("SecretSet", "tokens", "auth"),
                    },
                    t::SyncAuthHeaderInput {
                        name: "X-Org".to_string(),
                        value: Refs::expected("VariableSet", "org", "id"),
                    },
                ],
            }))
        );
    }

    #[test]
    fn test_aws_keys_land_in_their_own_fields() {
        let input = SyncAuthInput::Aws(SyncAuthAwsInput {
            endpoint: Some("https://s3.example.com".to_string()),
            region: Some("eu-west-1".to_string()),
            access_key: Some(Refs::input(ConfigSetType::SecretSet, "aws", "access")),
            secret_key: Some(Refs::input(ConfigSetType::SecretSet, "aws", "secret")),
        });

        assert_eq!(
            input.into_odf(),
            Ok(t::SyncAuthInput::Aws(t::SyncAuthInputAws {
                endpoint: Some("https://s3.example.com".to_string()),
                region: Some("eu-west-1".to_string()),
                access_key: Some(Refs::expected("SecretSet", "aws", "access")),
                secret_key: Some(Refs::expected("SecretSet", "aws", "secret")),
            }))
        );
    }

    #[test]
    fn test_invalid_set_name_is_refused() {
        let input = SyncAuthInput::Bearer(SyncAuthBearerInput {
            token: Refs::input(ConfigSetType::SecretSet, "bad name", "token"),
        });

        let error = input.into_odf().unwrap_err();

        assert!(error.contains("'bad name'"), "{error}");
    }

    /// References to values of sets, as given and as converted
    struct Refs;

    impl Refs {
        fn input(set_type: ConfigSetType, name: &str, path: &str) -> ConfigValueRefInput {
            ConfigValueRefInput {
                set_type,
                name: name.to_string(),
                path: path.to_string(),
            }
        }

        fn expected(type_name: &str, name: &str, path: &str) -> odf::metadata::config::ValueRef {
            odf::metadata::config::ValueRef {
                account: None,
                id: None,
                r#type: Some(odf::metadata::resources::TypeRef::Name(
                    odf::metadata::resources::TypeName::new_unchecked(type_name),
                )),
                name: Some(odf::metadata::resources::ResourceName::new_unchecked(name)),
                path: Some(path.to_string()),
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
