// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The credentials of a sync endpoint, with each value reference resolved to a
/// handle by `resolve`
pub async fn resolve_sync_auth<E, F, Fut>(
    auth: odf::metadata::tasks::SyncAuthInput,
    resolve: F,
) -> Result<odf::metadata::tasks::SyncAuth, E>
where
    F: Fn(odf::metadata::config::ValueRef) -> Fut,
    Fut: Future<Output = Result<odf::metadata::config::ValueHandle, E>>,
{
    use odf::metadata::tasks::{SyncAuth, SyncAuthInput};

    Ok(match auth {
        SyncAuthInput::Bearer(auth) => SyncAuth::Bearer(odf::metadata::tasks::SyncAuthBearer {
            token: resolve(auth.token).await?,
        }),
        SyncAuthInput::Aws(auth) => {
            let access_key = match auth.access_key {
                Some(key) => Some(resolve(key).await?),
                None => None,
            };
            let secret_key = match auth.secret_key {
                Some(key) => Some(resolve(key).await?),
                None => None,
            };
            SyncAuth::Aws(odf::metadata::tasks::SyncAuthAws {
                endpoint: auth.endpoint,
                region: auth.region,
                access_key,
                secret_key,
            })
        }
        SyncAuthInput::Headers(auth) => {
            let mut headers = Vec::with_capacity(auth.headers.len());
            for header in auth.headers {
                headers.push(odf::metadata::tasks::SyncAuthHeader {
                    name: header.name,
                    value: resolve(header.value).await?,
                });
            }
            SyncAuth::Headers(odf::metadata::tasks::SyncAuthHeaders { headers })
        }
    })
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
