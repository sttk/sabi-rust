// Copyright (C) 2024-2026 Takayuki Sato. All Rights Reserved.
// This program is free software under MIT License.
// See the file LICENSE in this distribution for more details.

use crate::panic::panic_to_string;
use crate::tokio::{AsyncGroup, ErrEntry};
use crate::AsyncGroupError;

use futures::{future, FutureExt};
use std::future::Future;
use std::panic::AssertUnwindSafe;

impl AsyncGroup {
    pub(crate) fn new() -> Self {
        Self {
            tasks: Vec::new(),
            attrs: Vec::new(),
            index: 0,
            name: Default::default(),
        }
    }

    /// Adds an asynchronous task to this group.
    ///
    /// The task is boxed and held until the group is joined, at which point all registered
    /// tasks are awaited concurrently using [`futures::future::join_all`].
    ///
    /// # Type Parameters
    ///
    /// - `Fut`: The future type (`Future<Output = errs::Result<()>> + Send + 'static`).
    ///
    /// # Arguments
    ///
    /// - `future`: The asynchronous task to run.
    #[allow(clippy::doc_overindented_list_items)]
    pub fn add<Fut>(&mut self, future: Fut)
    where
        Fut: Future<Output = errs::Result<()>> + Send + 'static,
    {
        self.tasks.push(Box::pin(future));
        self.attrs.push((self.index, self.name.clone()));
    }

    pub(crate) async fn join_and_collect_errors_async(self, errors: &mut Vec<ErrEntry>) {
        if self.tasks.is_empty() {
            return;
        }

        let tasks = self
            .tasks
            .into_iter()
            .map(|task| AssertUnwindSafe(task).catch_unwind());

        let result_all = future::join_all(tasks).await;

        for (i, result) in result_all.into_iter().enumerate() {
            match result {
                Ok(Ok(_)) => {}
                Ok(Err(err)) => {
                    errors.push(ErrEntry {
                        index: self.attrs[i].0,
                        name: self.attrs[i].1.clone(),
                        err,
                    });
                }
                Err(payload) => {
                    let err =
                        errs::Err::new(AsyncGroupError::ThreadPanicked(panic_to_string(&payload)));
                    errors.push(ErrEntry {
                        index: self.attrs[i].0,
                        name: self.attrs[i].1.clone(),
                        err,
                    });
                }
            }
        }
    }

    pub(crate) async fn join_and_ignore_errors_async(self) {
        let tasks = self
            .tasks
            .into_iter()
            .map(|task| AssertUnwindSafe(task).catch_unwind());

        let _ = future::join_all(tasks).await;
    }
}

#[cfg_attr(coverage_nightly, coverage(off))]
#[cfg(test)]
pub(crate) mod _test_doubles;
#[cfg_attr(coverage_nightly, coverage(off))]
#[cfg(test)]
mod _test_join_and_collect_errors_async;
#[cfg_attr(coverage_nightly, coverage(off))]
#[cfg(test)]
mod _test_join_and_ignore_errors_async;
