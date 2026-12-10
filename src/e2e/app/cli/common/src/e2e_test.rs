// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::future::Future;
use std::path::PathBuf;

use internal_error::ResultIntoInternal;
use kamu_cli_puppet::extensions::ServerOutput;
use reqwest::Url;

use crate::KamuApiServerClient;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn api_server_e2e_test<ServerRunFut, Fixture, FixtureFut>(
    base_url: Url,
    workspace_path: PathBuf,
    server_run_fut: ServerRunFut,
    fixture: Fixture,
) where
    ServerRunFut: Future<Output = ServerOutput>,
    Fixture: FnOnce(KamuApiServerClient) -> FixtureFut,
    FixtureFut: Future<Output = ()> + Send + 'static,
{
    let test_fut = async move {
        let kamu_api_server_client = KamuApiServerClient::new(base_url, workspace_path);

        kamu_api_server_client.e2e().ready().await?;

        let fixture_res = {
            // tokio::spawn() is used to catch panic, otherwise the test will hang
            tokio::spawn(fixture(kamu_api_server_client.clone())).await
        };

        kamu_api_server_client.e2e().shutdown().await?;

        fixture_res.int_err()
    };

    let (server_output, test_res) = tokio::join!(server_run_fut, test_fut);

    if let Err(e) = test_res {
        let mut panic_message = format!("Fixture execution error:\n{e:?}\n");

        panic_message += "Server output:\n";
        panic_message += "stdout:\n";
        panic_message += server_output.stdout.as_str();
        panic_message += "\n";
        panic_message += "stderr:\n";
        panic_message += server_output.stderr.as_str();
        panic_message += "\n";

        panic!("{panic_message}");
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
