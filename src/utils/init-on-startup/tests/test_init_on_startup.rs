// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashSet;
use std::marker::PhantomData;
use std::sync::{Arc, Mutex};

use dill::*;
use init_on_startup::{
    InitOnStartup,
    InitOnStartupMeta,
    JobSelector,
    RunStartupJobsOptions,
    StartupJobsError,
    run_startup_jobs,
    run_startup_jobs_ex,
};
use internal_error::InternalError;
use pretty_assertions::{assert_eq, assert_matches};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

struct JobExecutions {
    job_names: Arc<Mutex<Vec<&'static str>>>,
}

#[component(pub)]
#[scope(Singleton)]
impl JobExecutions {
    pub fn new() -> Self {
        Self {
            job_names: Arc::new(Mutex::new(vec![])),
        }
    }

    pub fn add_job(&self, job_name: &'static str) {
        self.job_names.lock().unwrap().push(job_name);
    }

    pub fn job_names(&self) -> Vec<&'static str> {
        let inner = &*self.job_names.lock().unwrap();
        inner.clone()
    }

    pub fn reset(&self) {
        self.job_names.lock().unwrap().clear();
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Names a startup job and the jobs it depends on
trait TestJobSpec: Send + Sync + 'static {
    const JOB_NAME: &'static str;
    /// What the job records in [`JobExecutions`] when it runs
    const EXECUTION_NAME: &'static str;
    const DEPENDS_ON: &'static [&'static str];
}

struct TestJob<S: TestJobSpec> {
    job_executions: Arc<JobExecutions>,
    _spec: PhantomData<fn() -> S>,
}

#[component(pub)]
#[interface(dyn InitOnStartup)]
#[meta(InitOnStartupMeta {
    job_name: S::JOB_NAME,
    requires_transaction: false,
    depends_on: S::DEPENDS_ON,
})]
#[scope(Singleton)]
impl<S: TestJobSpec> TestJob<S> {
    fn new(job_executions: Arc<JobExecutions>) -> Self {
        Self {
            job_executions,
            _spec: PhantomData,
        }
    }
}

#[async_trait::async_trait]
impl<S: TestJobSpec> InitOnStartup for TestJob<S> {
    async fn run_initialization(&self) -> Result<(), InternalError> {
        self.job_executions.add_job(S::EXECUTION_NAME);
        Ok(())
    }
}

/// Declares the spec of a [`TestJob`] and names the job `TestJob<suffix>`
macro_rules! test_startup_job {
    ($job_suffix: ident, $depends_on: expr) => {
        test_startup_job!(
            $job_suffix,
            concat!("TestJob", stringify!($job_suffix)),
            $depends_on
        );
    };
    ($job_suffix: ident, $job_name: expr, $depends_on: expr) => {
        paste::paste! {
            struct [<TestJobSpec $job_suffix>];

            impl TestJobSpec for [<TestJobSpec $job_suffix>] {
                const JOB_NAME: &'static str = $job_name;
                const EXECUTION_NAME: &'static str = concat!("TestJob", stringify!($job_suffix));
                const DEPENDS_ON: &'static [&'static str] = $depends_on;
            }

            type [<TestJob $job_suffix>] = TestJob<[<TestJobSpec $job_suffix>]>;
        }
    };
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_independent_jobs() {
    test_startup_job!(A, &[]);
    test_startup_job!(B, &[]);
    test_startup_job!(C, &[]);

    let catalog = CatalogBuilder::new()
        .add::<JobExecutions>()
        .add::<TestJobA>()
        .add::<TestJobB>()
        .add::<TestJobC>()
        .build();

    run_startup_jobs(&catalog).await.unwrap();

    // The order of executions is random, but all 3 must be present
    let executions = catalog.get_one::<JobExecutions>().unwrap();
    assert_eq!(
        ["TestJobA", "TestJobB", "TestJobC"]
            .into_iter()
            .collect::<HashSet<_>>(),
        executions.job_names().into_iter().collect(),
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_independent_jobs_with_job_selector() {
    test_startup_job!(A, &[]);
    test_startup_job!(B, &[]);
    test_startup_job!(C, &[]);

    let catalog = CatalogBuilder::new()
        .add::<JobExecutions>()
        .add::<TestJobA>()
        .add::<TestJobB>()
        .add::<TestJobC>()
        .build();

    // 1-st run
    run_startup_jobs_ex(
        &catalog,
        RunStartupJobsOptions::builder()
            .job_selector(JobSelector::AllOf(HashSet::from(["TestJobA"])))
            .build(),
    )
    .await
    .unwrap();

    let executions = catalog.get_one::<JobExecutions>().unwrap();
    assert_eq!(["TestJobA"], *executions.job_names());

    executions.reset();

    // 2-nd run
    run_startup_jobs_ex(
        &catalog,
        RunStartupJobsOptions::builder()
            .job_selector(JobSelector::NoneOf(HashSet::from(["TestJobA"])))
            .build(),
    )
    .await
    .unwrap();

    assert_eq!(
        HashSet::from(["TestJobB", "TestJobC"]),
        executions.job_names().into_iter().collect()
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_linear_dependency() {
    test_startup_job!(A, &[]);
    test_startup_job!(B, &["TestJobA"]);
    test_startup_job!(C, &["TestJobB"]);

    let catalog = CatalogBuilder::new()
        .add::<JobExecutions>()
        .add::<TestJobA>()
        .add::<TestJobB>()
        .add::<TestJobC>()
        .build();

    run_startup_jobs(&catalog).await.unwrap();

    // The order of executions must respect dependencies
    let executions = catalog.get_one::<JobExecutions>().unwrap();
    assert_eq!(
        vec!["TestJobA", "TestJobB", "TestJobC"],
        executions.job_names(),
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_linear_dependency_with_job_selector() {
    test_startup_job!(A, &[]);
    test_startup_job!(B, &["TestJobA"]);
    test_startup_job!(C, &["TestJobB"]);

    let catalog = CatalogBuilder::new()
        .add::<JobExecutions>()
        .add::<TestJobA>()
        .add::<TestJobB>()
        .add::<TestJobC>()
        .build();

    // 1-st run
    run_startup_jobs_ex(
        &catalog,
        RunStartupJobsOptions::builder()
            .job_selector(JobSelector::NoneOf(HashSet::from(["TestJobB"])))
            .build(),
    )
    .await
    .unwrap();

    // The order of executions must respect dependencies
    let executions = catalog.get_one::<JobExecutions>().unwrap();
    assert_eq!(["TestJobA", "TestJobC"], *executions.job_names());

    executions.reset();

    // 2-nd run
    run_startup_jobs_ex(
        &catalog,
        RunStartupJobsOptions::builder()
            .job_selector(JobSelector::AllOf(HashSet::from(["TestJobB"])))
            .build(),
    )
    .await
    .unwrap();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_branching_dependency() {
    test_startup_job!(A, &[]);
    test_startup_job!(B, &["TestJobA"]);
    test_startup_job!(C, &["TestJobA"]);

    let catalog = CatalogBuilder::new()
        .add::<JobExecutions>()
        .add::<TestJobA>()
        .add::<TestJobB>()
        .add::<TestJobC>()
        .build();

    run_startup_jobs(&catalog).await.unwrap();

    // Job A always runs first, while B & C may run in any order
    let executions = catalog.get_one::<JobExecutions>().unwrap();
    let actual_job_names = executions.job_names();
    assert_eq!("TestJobA", actual_job_names[0]);
    assert!(
        actual_job_names[1..] == ["TestJobB", "TestJobC"]
            || actual_job_names[1..] == ["TestJobC", "TestJobB"]
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_missing_dependency() {
    test_startup_job!(B, &["TestJobA"]);

    let catalog = CatalogBuilder::new()
        .add::<JobExecutions>()
        .add::<TestJobB>()
        .build();

    let res = run_startup_jobs(&catalog).await;
    assert_matches!(res, Err(StartupJobsError::DependsOnUnresolved(x))
        if x.job_name == "TestJobB" && x.unresolved_depends_on == "TestJobA"
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_dependency_loop() {
    test_startup_job!(A, &["TestJobC"]);
    test_startup_job!(B, &["TestJobA"]);
    test_startup_job!(C, &["TestJobB"]);

    let catalog = CatalogBuilder::new()
        .add::<JobExecutions>()
        .add::<TestJobA>()
        .add::<TestJobB>()
        .add::<TestJobC>()
        .build();

    let res = run_startup_jobs(&catalog).await;
    assert_matches!(res, Err(StartupJobsError::DependsOnLoop(_)));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_non_unique_jobs() {
    test_startup_job!(A1, "A", &[]);
    test_startup_job!(A2, "A", &[]);

    let catalog = CatalogBuilder::new()
        .add::<JobExecutions>()
        .add::<TestJobA1>()
        .add::<TestJobA2>()
        .build();

    let res = run_startup_jobs(&catalog).await;
    assert_matches!(res, Err(StartupJobsError::JobNameNonUnique(x)) if x.job_name == "A");
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
