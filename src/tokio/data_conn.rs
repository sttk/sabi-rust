// Copyright (C) 2024-2026 Takayuki Sato. All Rights Reserved.
// This program is free software under MIT License.
// See the file LICENSE in this distribution for more details.

use crate::panic::panic_to_string;
use crate::tokio::{
    AsyncGroup, DataConn, DataConnContainer, DataConnManager, ErrEntry, SendSyncNonNull,
};
use crate::{TxnFailureCause, TxnFailureReport, TxnFailureRollback};

use futures::FutureExt;
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::{any, mem, panic, thread};

/// Error type representing failures that occur during asynchronous [`DataConn`] operations.
#[allow(clippy::enum_variant_names)]
#[derive(Debug)]
pub enum DataConnError {
    /// Failure during the asynchronous pre-commit phase of one or more data connections.
    FailToPreCommitDataConn {
        /// Collection of errors from failed pre-commit operations.
        errors: Vec<ErrEntry>,
    },
    /// Failure during the asynchronous commit phase of one or more data connections.
    FailToCommitDataConn {
        /// Collection of errors from failed commit operations.
        errors: Vec<ErrEntry>,
    },
    /// Failure during the asynchronous post-commit phase of one or more data connections.
    FailToPostCommitDataConn {
        /// Collection of errors from failed post-commit operations.
        errors: Vec<ErrEntry>,
    },
    /// The retrieved data connection could not be cast to the requested concrete type.
    FailToCastDataConn {
        /// Name of the data connection.
        name: Arc<str>,
        /// Expected target connection type name.
        to_type_name: &'static str,
    },
    /// Indicates that a panic occurred in the pre-commit phase of a data coneciton.
    PanicInPreCommit(String),
    /// Indicates that a panic occurred in the is_committed phase of a data coneciton.
    PanicInIsCommitted(String),
    /// Indicates that a panic occurred in the commit phase of a data coneciton.
    PanicInCommit(String),
    /// Indicates that a panic occurred in the post-commit phase of a data coneciton.
    PanicInPostCommit(String),
    /// Indicates that a panic occurred in the rollback phase of one or more data conecitons.
    PanicInRollback(String),
}

// NOTE: Uses the thin-pointer approach (#[repr(C)] + function pointers).
//
// DataConn itself isn't generic, so rewriting this as Box<dyn DataConn> +
// downcasting via Any is technically possible and works correctly on its
// own.
//
// However, DataSrcContainer (thin-pointer approach) holds its raw pointer
// as SendSyncNonNull<DataSrcContainer>, i.e. with the default type
// arguments (S = NoopDataSrc, C = NoopDataConn). If DataConnContainer were
// dyn-DataConn-based, DataSrcContainer::create_data_conn_fn would have to
// return Box<C> to its caller, and that C would be determined by the
// static type of the function pointer read out through an unsafe pointer
// (i.e. the default type arguments) rather than by the actual C the
// caller (the user) requests via get_data_conn::<C>. That C ends up fixed
// at NoopDataConn regardless of what the caller actually asked for. This
// mismatch between the static C and the real runtime value, once passed
// into DataConnContainer::new, causes the value to be erased under the
// wrong type — a bug that was actually observed in practice (e.g. a
// MyDataConn ending up treated as a NoopDataConn).
//
// Since DataSrcContainer uses the thin-pointer approach, DataConnContainer
// keeps the same approach as well, in order to interface with it safely.

impl<C> DataConnContainer<C>
where
    C: DataConn + 'static,
{
    pub(crate) fn new(name: impl Into<Arc<str>>, data_conn: Box<C>) -> Self {
        Self {
            drop_fn: drop_data_conn::<C>,
            is_fn: is_data_conn::<C>,
            type_fn: type_of_data_conn::<C>,
            commit_fn: commit_data_conn_async::<C>,
            pre_commit_fn: pre_commit_data_conn_async::<C>,
            post_commit_fn: post_commit_data_conn_async::<C>,
            is_committed_fn: is_committed_data_conn::<C>,
            rollback_fn: rollback_data_conn_async::<C>,
            on_txn_failure_fn: on_txn_failure_data_conn_async::<C>,
            close_fn: close_data_conn::<C>,
            abend_fn: abend_data_conn::<C>,

            name: name.into(),
            data_conn,
        }
    }
}

fn drop_data_conn<C>(ptr: *const DataConnContainer)
where
    C: DataConn + 'static,
{
    unsafe {
        drop(Box::from_raw(ptr as *mut DataConnContainer<C>));
    }
}

fn is_data_conn<C>(type_id: any::TypeId) -> bool
where
    C: DataConn + 'static,
{
    any::TypeId::of::<C>() == type_id
}

fn type_of_data_conn<C>() -> &'static str
where
    C: DataConn + 'static,
{
    any::type_name::<C>()
}

fn commit_data_conn_async<C>(
    ptr: *const DataConnContainer,
    ag: &mut AsyncGroup,
) -> Pin<Box<dyn Future<Output = errs::Result<()>> + Send + '_>>
where
    C: DataConn + 'static,
{
    let container = unsafe { &mut *(ptr as *mut DataConnContainer<C>) };
    Box::pin(container.data_conn.commit_async(ag))
}

fn pre_commit_data_conn_async<C>(
    ptr: *const DataConnContainer,
    ag: &mut AsyncGroup,
) -> Pin<Box<dyn Future<Output = errs::Result<()>> + Send + '_>>
where
    C: DataConn + 'static,
{
    let container = unsafe { &mut *(ptr as *mut DataConnContainer<C>) };
    Box::pin(container.data_conn.pre_commit_async(ag))
}

fn post_commit_data_conn_async<C>(
    ptr: *const DataConnContainer,
    ag: &mut AsyncGroup,
) -> Pin<Box<dyn Future<Output = errs::Result<()>> + Send + '_>>
where
    C: DataConn + 'static,
{
    let container = unsafe { &mut *(ptr as *mut DataConnContainer<C>) };
    Box::pin(container.data_conn.post_commit_async(ag))
}

fn is_committed_data_conn<C>(ptr: *const DataConnContainer) -> bool
where
    C: DataConn + 'static,
{
    let container = unsafe { &*(ptr as *const DataConnContainer<C>) };
    container.data_conn.is_committed()
}

fn rollback_data_conn_async<C>(
    ptr: *const DataConnContainer,
    ag: &mut AsyncGroup,
) -> Pin<Box<dyn Future<Output = errs::Result<()>> + Send + '_>>
where
    C: DataConn + 'static,
{
    let container = unsafe { &mut *(ptr as *mut DataConnContainer<C>) };
    Box::pin(container.data_conn.rollback_async(ag))
}

fn on_txn_failure_data_conn_async<C>(
    ptr: *const DataConnContainer,
    ag: &mut AsyncGroup,
    reports: Arc<[TxnFailureReport]>,
) -> Pin<Box<dyn Future<Output = ()> + Send + '_>>
where
    C: DataConn + 'static,
{
    let container = unsafe { &mut *(ptr as *mut DataConnContainer<C>) };
    Box::pin(container.data_conn.on_txn_failure_async(ag, reports))
}

fn close_data_conn<C>(ptr: *const DataConnContainer)
where
    C: DataConn + 'static,
{
    let container = unsafe { &mut *(ptr as *mut DataConnContainer<C>) };
    container.data_conn.close();
}

fn abend_data_conn<C>(ptr: *const DataConnContainer)
where
    C: DataConn + 'static,
{
    let container = unsafe { &mut *(ptr as *mut DataConnContainer<C>) };
    container.data_conn.abend();
}

impl DataConnManager {
    pub(crate) fn new() -> Self {
        Self {
            vec: Vec::new(),
            index_map: HashMap::new(),
            ordered_names: Box::new([]),
            committed: false,
        }
    }

    pub(crate) fn with_commit_order(names: &[&str]) -> Self {
        let mut ordered_names: Vec<Arc<str>> = Vec::with_capacity(names.len());
        let mut index_map = HashMap::with_capacity(names.len());
        for &name in names {
            let arc: Arc<str> = Arc::from(name);
            match index_map.entry(Arc::clone(&arc)) {
                Entry::Vacant(ent) => {
                    ent.insert(ordered_names.len());
                    ordered_names.push(arc);
                }
                Entry::Occupied(_) => {}
            }
        }

        Self {
            vec: vec![None; ordered_names.len()],
            index_map,
            ordered_names: ordered_names.into(),
            committed: false,
        }
    }

    pub(crate) async fn get_or_add_async<C, F>(
        &mut self,
        name: Arc<str>,
        supply: F,
    ) -> errs::Result<*mut DataConnContainer<C>>
    where
        C: DataConn + 'static,
        F: AsyncFnOnce(&str) -> errs::Result<SendSyncNonNull<DataConnContainer>>,
    {
        if let Some(index) = self.index_map.get(&name) {
            let index = *index;
            if let Some(ssnnptr) = &self.vec[index] {
                return Self::to_typed_ptr(ssnnptr);
            }

            let ssnnptr = supply(&name).await?;
            let ptr = ssnnptr.non_null_ptr.as_ptr();
            let cont_name = unsafe { &(*ptr).name };
            self.index_map.insert(cont_name.clone(), index);
            self.vec[index] = Some(ssnnptr);
            return Self::to_typed_ptr(&ssnnptr);
        }

        let ssnnptr = supply(&name).await?;
        let ptr = ssnnptr.non_null_ptr.as_ptr();
        let cont_name = unsafe { &(*ptr).name };
        self.index_map.insert(cont_name.clone(), self.vec.len());
        self.vec.push(Some(ssnnptr));
        Self::to_typed_ptr(&ssnnptr)
    }

    fn to_typed_ptr<C>(
        ssnnptr: &SendSyncNonNull<DataConnContainer>,
    ) -> errs::Result<*mut DataConnContainer<C>>
    where
        C: DataConn + 'static,
    {
        let ptr = ssnnptr.non_null_ptr.as_ptr();
        let name = unsafe { &(*ptr).name };
        let type_id = any::TypeId::of::<C>();
        let is_fn = unsafe { (*ptr).is_fn };

        if !is_fn(type_id) {
            return Err(errs::Err::new(DataConnError::FailToCastDataConn {
                name: name.clone(),
                to_type_name: any::type_name::<C>(),
            }));
        }

        let typed_ptr = ptr as *mut DataConnContainer<C>;
        Ok(typed_ptr)
    }

    pub(crate) fn new_txn_failure_reports(
        &self,
        logic_result: &errs::Result<()>,
    ) -> Vec<TxnFailureReport> {
        let mut reports = Vec::new();
        for ssnnptr in self.vec.iter().flatten() {
            let ptr = ssnnptr.non_null_ptr.as_ptr();
            let name = unsafe { (*ptr).name.clone() };
            let type_fn = unsafe { (*ptr).type_fn };
            let report = TxnFailureReport::new(name, type_fn(), logic_result);
            reports.push(report);
        }
        reports
    }

    pub(crate) async fn commit_async(
        &mut self,
        reports: &mut [TxnFailureReport],
    ) -> Result<(), (errs::Err, thread::Result<()>)> {
        let mut errors = Vec::new();
        let mut first_panic: thread::Result<()> = Ok(());

        let mut ag = AsyncGroup::new();
        for (i, ssnnptr) in self.vec.iter().flatten().enumerate() {
            let ptr = ssnnptr.non_null_ptr.as_ptr();
            let name = unsafe { &(*ptr).name };
            ag.index = i;
            ag.name = name.clone();
            match panic::AssertUnwindSafe(async {
                let ptr = ssnnptr.non_null_ptr.as_ptr();
                let pre_commit_fn = unsafe { (*ptr).pre_commit_fn };
                pre_commit_fn(ptr, &mut ag).await
            })
            .catch_unwind()
            .await
            {
                Ok(Ok(_)) => {}
                Ok(Err(err)) => {
                    errors.push(ErrEntry {
                        index: i,
                        name: name.clone(),
                        err,
                    });
                    break;
                }
                Err(payload) => {
                    errors.push(ErrEntry {
                        index: i,
                        name: name.clone(),
                        err: errs::Err::new(DataConnError::PanicInPreCommit(panic_to_string(
                            &payload,
                        ))),
                    });
                    first_panic = first_panic.and(Err(payload));
                    break;
                }
            }
        }
        ag.join_and_collect_errors_async(&mut errors).await;

        if !errors.is_empty() {
            for ee in errors.iter() {
                let report = &mut reports[ee.index];
                report.cause = TxnFailureCause::PreCommitFailure(ee.err.clone());
            }
            let err = errs::Err::new(DataConnError::FailToPreCommitDataConn { errors });
            return Err((err, first_panic));
        }

        let mut ag = AsyncGroup::new();
        for (i, ssnnptr) in self.vec.iter().flatten().enumerate() {
            let ptr = ssnnptr.non_null_ptr.as_ptr();
            let name = unsafe { &(*ptr).name };
            match panic::AssertUnwindSafe(async {
                let ptr = ssnnptr.non_null_ptr.as_ptr();
                let is_committed_fn = unsafe { (*ptr).is_committed_fn };
                is_committed_fn(ptr)
            })
            .catch_unwind()
            .await
            {
                Ok(true) => {
                    // Set this alongside the committed state by IsCommitted, during the rollback
                    // process
                    //report.cause = TxnFailureCause::NoneByCommitted;
                    continue;
                }
                Ok(false) => {}
                Err(payload) => {
                    errors.push(ErrEntry {
                        index: i,
                        name: name.clone(),
                        err: errs::Err::new(DataConnError::PanicInIsCommitted(panic_to_string(
                            &payload,
                        ))),
                    });
                    first_panic = first_panic.and(Err(payload));
                    break;
                }
            };

            ag.index = i;
            ag.name = name.clone();
            match panic::AssertUnwindSafe(async {
                let ptr = ssnnptr.non_null_ptr.as_ptr();
                let commit_fn = unsafe { (*ptr).commit_fn };
                commit_fn(ptr, &mut ag).await
            })
            .catch_unwind()
            .await
            {
                Ok(Ok(_)) => {}
                Ok(Err(err)) => {
                    errors.push(ErrEntry {
                        index: i,
                        name: name.clone(),
                        err,
                    });
                    break;
                }
                Err(payload) => {
                    errors.push(ErrEntry {
                        index: i,
                        name: name.clone(),
                        err: errs::Err::new(DataConnError::PanicInCommit(panic_to_string(
                            &payload,
                        ))),
                    });
                    first_panic = first_panic.and(Err(payload));
                    break;
                }
            }
        }
        ag.join_and_collect_errors_async(&mut errors).await;

        if !errors.is_empty() {
            for ee in errors.iter() {
                let report = &mut reports[ee.index];
                report.cause = TxnFailureCause::CommitFailure(ee.err.clone());
            }
            let err = errs::Err::new(DataConnError::FailToCommitDataConn { errors });
            return Err((err, first_panic));
        }

        self.committed = true;

        let mut ag = AsyncGroup::new();
        for (i, ssnnptr) in self.vec.iter().flatten().enumerate() {
            let ptr = ssnnptr.non_null_ptr.as_ptr();
            let name = unsafe { &(*ptr).name };
            ag.index = i;
            ag.name = name.clone();
            match panic::AssertUnwindSafe(async {
                let ptr = ssnnptr.non_null_ptr.as_ptr();
                let post_commit_fn = unsafe { (*ptr).post_commit_fn };
                post_commit_fn(ptr, &mut ag).await
            })
            .catch_unwind()
            .await
            {
                Ok(Ok(_)) => {}
                Ok(Err(err)) => {
                    errors.push(ErrEntry {
                        index: i,
                        name: name.clone(),
                        err,
                    });
                    // don't break;
                }
                Err(payload) => {
                    errors.push(ErrEntry {
                        index: i,
                        name: name.clone(),
                        err: errs::Err::new(DataConnError::PanicInPostCommit(panic_to_string(
                            &payload,
                        ))),
                    });
                    first_panic = first_panic.and(Err(payload));
                    // don't break;
                }
            }
        }
        ag.join_and_collect_errors_async(&mut errors).await;

        if !errors.is_empty() {
            for ee in errors.iter() {
                let report = &mut reports[ee.index];
                report.cause = TxnFailureCause::PostCommitFailure(ee.err.clone());
            }
            let err = errs::Err::new(DataConnError::FailToPostCommitDataConn { errors });
            return Err((err, first_panic));
        }

        Ok(())
    }

    pub(crate) async fn rollback_async(
        &mut self,
        mut reports: Vec<TxnFailureReport>,
    ) -> thread::Result<()> {
        let mut errors = Vec::new();
        let mut first_panic: thread::Result<()> = Ok(());

        let mut ag = AsyncGroup::new();
        for (i, ssnnptr) in self.vec.iter().flatten().enumerate() {
            let ptr = ssnnptr.non_null_ptr.as_ptr();
            let name = unsafe { &(*ptr).name };
            match panic::AssertUnwindSafe(async {
                let ptr = ssnnptr.non_null_ptr.as_ptr();
                let is_committed_fn = unsafe { (*ptr).is_committed_fn };
                is_committed_fn(ptr)
            })
            .catch_unwind()
            .await
            {
                Ok(true) => {
                    if let TxnFailureCause::NoneByUncommitted = reports[i].cause {
                        reports[i].cause = TxnFailureCause::NoneByCommitted;
                    }
                    continue;
                }
                Ok(false) => {}
                Err(payload) => {
                    let err = errs::Err::new(DataConnError::PanicInIsCommitted(panic_to_string(
                        &payload,
                    )));
                    errors.push(ErrEntry {
                        index: i,
                        name: name.clone(),
                        err,
                    });
                    first_panic = first_panic.and(Err(payload));
                }
            }
            if self.committed {
                continue;
            }

            ag.index = i;
            ag.name = name.clone();
            match panic::AssertUnwindSafe(async {
                let ptr = ssnnptr.non_null_ptr.as_ptr();
                let rollback_fn = unsafe { (*ptr).rollback_fn };
                rollback_fn(ptr, &mut ag).await
            })
            .catch_unwind()
            .await
            {
                Ok(Ok(_)) => {
                    reports[i].rollback = TxnFailureRollback::NoneByRolledBack;
                }
                Ok(Err(err)) => {
                    errors.push(ErrEntry {
                        index: i,
                        name: name.clone(),
                        err,
                    });
                }
                Err(payload) => {
                    let err =
                        errs::Err::new(DataConnError::PanicInRollback(panic_to_string(&payload)));
                    errors.push(ErrEntry {
                        index: i,
                        name: name.clone(),
                        err,
                    });
                    first_panic = first_panic.and(Err(payload));
                }
            }
        }
        ag.join_and_collect_errors_async(&mut errors).await;

        if !errors.is_empty() {
            for ee in errors.into_iter().rev() {
                reports[ee.index].rollback = TxnFailureRollback::RollbackFailure(ee.err);
            }
        }

        let reports: Arc<[TxnFailureReport]> = Arc::from(reports);

        let mut ag = AsyncGroup::new();
        for ssnnptr in self.vec.iter().flatten() {
            let reports_clone = Arc::clone(&reports);
            let thread_result = panic::AssertUnwindSafe(async {
                let ptr = ssnnptr.non_null_ptr.as_ptr();
                let on_txn_failure_fn = unsafe { (*ptr).on_txn_failure_fn };
                on_txn_failure_fn(ptr, &mut ag, reports_clone).await;
            })
            .catch_unwind()
            .await;
            first_panic = first_panic.and(thread_result);
        }
        ag.join_and_ignore_errors_async().await;

        first_panic
    }

    pub(crate) fn close(&mut self) -> thread::Result<()> {
        self.index_map.clear();
        for (i, nm) in self.ordered_names.iter().enumerate() {
            self.index_map.insert(nm.clone(), i);
        }

        let mut vec: Vec<Option<SendSyncNonNull<DataConnContainer>>> =
            vec![None; self.ordered_names.len()];
        mem::swap(&mut self.vec, &mut vec);

        let mut first_panic = Ok(());

        for ssnnptr in vec.iter().flatten().rev() {
            let ptr = ssnnptr.non_null_ptr.as_ptr();
            let thread_result = panic::catch_unwind(panic::AssertUnwindSafe(|| {
                let close_fn = unsafe { (*ptr).close_fn };
                close_fn(ptr);
            }));
            first_panic = first_panic.and(thread_result);

            let thread_result = panic::catch_unwind(panic::AssertUnwindSafe(|| {
                let drop_fn = unsafe { (*ptr).drop_fn };
                drop_fn(ptr);
            }));
            first_panic = first_panic.and(thread_result);
        }

        self.committed = false;

        first_panic
    }

    pub(crate) fn abend(&mut self) {
        let vec = mem::take(&mut self.vec);

        for ssnnptr in vec.iter().flatten().rev() {
            let ptr = ssnnptr.non_null_ptr.as_ptr();
            let _ = panic::catch_unwind(panic::AssertUnwindSafe(|| {
                let close_fn = unsafe { (*ptr).close_fn };
                close_fn(ptr);
            }));
            let _ = panic::catch_unwind(panic::AssertUnwindSafe(|| {
                let drop_fn = unsafe { (*ptr).drop_fn };
                drop_fn(ptr);
            }));
        }

        self.index_map.clear();
        self.committed = false;
    }
}

impl Drop for DataConnManager {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

#[cfg_attr(coverage_nightly, coverage(off))]
#[cfg(test)]
mod _test_commit_and_rollback;
#[cfg_attr(coverage_nightly, coverage(off))]
#[cfg(test)]
pub(crate) mod _test_doubles;
#[cfg_attr(coverage_nightly, coverage(off))]
#[cfg(test)]
mod _test_new_and_add;
#[cfg_attr(coverage_nightly, coverage(off))]
#[cfg(test)]
mod _test_only_rollback;
#[cfg_attr(coverage_nightly, coverage(off))]
#[cfg(test)]
mod _test_utils;
