// Copyright (C) 2024-2026 Takayuki Sato. All Rights Reserved.
// This program is free software under MIT License.
// See the file LICENSE in this distribution for more details.

use crate::panic::panic_to_string;
use crate::tokio::{
    AsyncGroup, DataConn, DataConnContainer, DataSrc, DataSrcContainer, DataSrcManager, ErrEntry,
    SendSyncNonNull,
};

use futures::FutureExt;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::{any, mem, panic, ptr, thread};

/// Error type representing failures during asynchronous [`DataSrc`] registration,
/// initialization, or connection creation.
#[derive(Debug)]
pub enum DataSrcError {
    /// Failed to register a global data source.
    FailToRegisterGlobalDataSrc {
        /// Name of the data source being registered.
        name: Arc<str>,
    },

    /// One or more global data sources failed during their asynchronous setup phase.
    FailToSetupGlobalDataSrcs {
        /// Collection of errors from failed setup operations.
        errors: Vec<ErrEntry>,
    },

    /// Global data sources are currently being initialized by another task.
    DuringSetupGlobalDataSrcs,

    /// Global data sources have already been initialized.
    AlreadySetupGlobalDataSrcs,

    /// A created data connection could not be cast to the requested concrete type.
    FailToCastCreatedDataConn {
        /// Name of the data connection.
        name: Arc<str>,
        /// Expected target connection type name.
        to_type_name: &'static str,
    },

    /// Failed to create a new data connection instance asynchronously.
    FailToCreateDataConn {
        /// Name of the data connection.
        name: Arc<str>,
        /// Type name of the data connection being created.
        data_conn_type: &'static str,
    },

    /// No data source with the specified name was found to create the requested data connection.
    NoDataSrcToCreateDataConn {
        /// Name of the missing data source.
        name: Arc<str>,
        /// Expected type name of the data connection.
        data_conn_type: &'static str,
    },

    /// Indicates that a panic occurred in the setup phase of a data coneciton.
    PanicInSetup(String),
}

// NOTE: Uses the thin-pointer approach (#[repr(C)] + function pointers).
//
// Different DataSrc<C> implementations, each with a different C, must be
// mixed together in a single Vec<T>. Making it dyn would fix T =
// dyn DataSrc<C>, which pins C to one concrete type; a separate Vec<T>
// would then be needed for each C, which defeats this requirement.
//
// Also, if the value produced by create_data_conn_fn were passed to
// DataConnContainer::new by the caller (DataSrcManager) to be type-erased
// there, the static type of the function pointer read out through an
// unsafe pointer (i.e. the default type arguments) would end up
// disagreeing with the actual runtime value, causing it to be erased
// under the wrong type — a bug that was actually observed in practice.
// Type erasure (wrapping) must always be completed inside the
// monomorphized function itself; this is another reason dyn cannot be
// used here.

impl<S, C> DataSrcContainer<S, C>
where
    S: DataSrc<C> + 'static,
    C: DataConn + 'static,
{
    pub(crate) fn new(name: impl Into<Arc<str>>, data_src: S, local: bool) -> Self {
        Self {
            drop_fn: drop_data_src::<S, C>,
            close_fn: close_data_src::<S, C>,
            is_data_conn_fn: is_data_conn::<C>,

            setup_fn: setup_data_src_async::<S, C>,
            create_data_conn_fn: create_data_conn_async::<S, C>,

            local,
            name: name.into(),
            data_src,
        }
    }
}

fn drop_data_src<S, C>(ptr: *const DataSrcContainer)
where
    S: DataSrc<C>,
    C: DataConn + 'static,
{
    let typed_ptr = ptr as *mut DataSrcContainer<S, C>;
    drop(unsafe { Box::from_raw(typed_ptr) });
}

fn close_data_src<S, C>(ptr: *const DataSrcContainer)
where
    S: DataSrc<C>,
    C: DataConn + 'static,
{
    let typed_ptr = ptr as *mut DataSrcContainer<S, C>;
    unsafe { (*typed_ptr).data_src.close() };
}

fn is_data_conn<C>(type_id: any::TypeId) -> bool
where
    C: DataConn + 'static,
{
    any::TypeId::of::<C>() == type_id
}

fn setup_data_src_async<S, C>(
    ptr: *const DataSrcContainer,
    ag: &mut AsyncGroup,
) -> Pin<Box<dyn Future<Output = errs::Result<()>> + Send + '_>>
where
    S: DataSrc<C> + 'static,
    C: DataConn + 'static,
{
    let typed_ptr = ptr as *mut DataSrcContainer<S, C>;
    let data_src = unsafe { &mut (*typed_ptr).data_src };
    Box::pin(data_src.setup_async(ag))
}

#[allow(clippy::type_complexity)]
fn create_data_conn_async<'a, S, C>(
    ptr: *const DataSrcContainer,
) -> Pin<Box<dyn Future<Output = errs::Result<Box<DataConnContainer<C>>>> + Send + 'a>>
where
    S: DataSrc<C> + 'a,
    C: DataConn + 'static,
{
    let typed_ptr = ptr as *mut DataSrcContainer<S, C>;
    let data_src = unsafe { &mut (*typed_ptr).data_src };
    let name = unsafe { &(*typed_ptr).name };
    Box::pin(async move {
        let conn: Box<C> = data_src.create_data_conn_async().await?;
        Ok(Box::new(DataConnContainer::<C>::new(
            name.to_string(),
            conn,
        )))
    })
}

impl DataSrcManager {
    pub(crate) const fn new(local: bool) -> Self {
        Self {
            vec_unready: Vec::new(),
            vec_ready: Vec::new(),
            local,
            is_abnormal: false,
        }
    }

    pub(crate) fn prepend(&mut self, vec: Vec<SendSyncNonNull<DataSrcContainer>>) {
        if self.is_abnormal {
            return;
        }
        self.vec_unready.splice(0..0, vec);
    }

    pub(crate) fn add<S, C>(&mut self, name: impl Into<Arc<str>>, ds: S)
    where
        S: DataSrc<C> + 'static,
        C: DataConn + 'static,
    {
        if self.is_abnormal {
            return;
        }
        let boxed = Box::new(DataSrcContainer::<S, C>::new(name, ds, self.local));
        let ptr = ptr::NonNull::from(Box::leak(boxed)).cast::<DataSrcContainer>();
        self.vec_unready.push(SendSyncNonNull::new(ptr));
    }

    pub(crate) fn remove(&mut self, name: impl AsRef<str>) -> thread::Result<()> {
        let extracted_vec: Vec<_> = self
            .vec_ready
            .extract_if(.., |ssnnptr| {
                unsafe { &(*ssnnptr.non_null_ptr.as_ptr()).name }.as_ref() == name.as_ref()
            })
            .collect();

        let mut first_panic: thread::Result<()> = Ok(());

        for ssnnptr in extracted_vec.iter().rev() {
            let ptr = ssnnptr.non_null_ptr.as_ptr();
            if let Err(payload) = panic::catch_unwind(panic::AssertUnwindSafe(|| {
                let close_fn = unsafe { (*ptr).close_fn };
                close_fn(ptr);
            })) {
                first_panic = first_panic.and(Err(payload));
            }
            if let Err(payload) = panic::catch_unwind(panic::AssertUnwindSafe(|| {
                let drop_fn = unsafe { (*ptr).drop_fn };
                drop_fn(ptr);
            })) {
                first_panic = first_panic.and(Err(payload));
            }
        }

        let extracted_vec: Vec<_> = self
            .vec_unready
            .extract_if(.., |ssnnptr| {
                unsafe { &(*ssnnptr.non_null_ptr.as_ptr()).name }.as_ref() == name.as_ref()
            })
            .collect();

        for ssnnptr in extracted_vec.iter().rev() {
            let ptr = ssnnptr.non_null_ptr.as_ptr();
            if let Err(payload) = panic::catch_unwind(panic::AssertUnwindSafe(|| {
                let drop_fn = unsafe { (*ptr).drop_fn };
                drop_fn(ptr);
            })) {
                first_panic = first_panic.and(Err(payload));
            }
        }

        first_panic
    }

    pub(crate) fn close(&mut self) -> thread::Result<()> {
        let mut first_panic: thread::Result<()> = Ok(());

        let vec = mem::take(&mut self.vec_ready);
        for ssnnptr in vec.into_iter().rev() {
            let ptr = ssnnptr.non_null_ptr.as_ptr();
            if let Err(payload) = panic::catch_unwind(panic::AssertUnwindSafe(|| {
                let close_fn = unsafe { (*ptr).close_fn };
                close_fn(ptr);
            })) {
                first_panic = first_panic.and(Err(payload));
            }
            if let Err(payload) = panic::catch_unwind(panic::AssertUnwindSafe(|| {
                let drop_fn = unsafe { (*ptr).drop_fn };
                drop_fn(ptr);
            })) {
                first_panic = first_panic.and(Err(payload));
            }
        }
        let vec = mem::take(&mut self.vec_unready);
        for ssnnptr in vec.into_iter().rev() {
            if let Err(payload) = panic::catch_unwind(panic::AssertUnwindSafe(|| {
                let ptr = ssnnptr.non_null_ptr.as_ptr();
                let drop_fn = unsafe { (*ptr).drop_fn };
                drop_fn(ptr);
            })) {
                first_panic = first_panic.and(Err(payload));
            }
        }

        first_panic
    }

    pub(crate) fn close_on_panic(&mut self, indices: &[usize]) {
        self.is_abnormal = true;

        for &idx in indices.iter().rev() {
            if let Some(ssnnptr) = self.vec_unready.get(idx) {
                let _ = panic::catch_unwind(panic::AssertUnwindSafe(|| {
                    let ptr = ssnnptr.non_null_ptr.as_ptr();
                    let close_fn = unsafe { (*ptr).close_fn };
                    close_fn(ptr);
                }));
            }
        }

        let vec = mem::take(&mut self.vec_unready);
        for ssnnptr in vec.into_iter().rev() {
            let _ = panic::catch_unwind(panic::AssertUnwindSafe(|| {
                let ptr = ssnnptr.non_null_ptr.as_ptr();
                let drop_fn = unsafe { (*ptr).drop_fn };
                drop_fn(ptr);
            }));
        }

        let vec = mem::take(&mut self.vec_ready);
        for ssnnptr in vec.into_iter().rev() {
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
    }

    pub(crate) async fn setup_async(&mut self, errors: &mut Vec<ErrEntry>) -> thread::Result<()> {
        if self.vec_unready.is_empty() {
            return Ok(());
        }

        let mut first_panic: thread::Result<()> = Ok(());

        let mut ag = AsyncGroup::new();
        let mut n_done = 0;

        for (i, ssnnptr) in self.vec_unready.iter().enumerate() {
            n_done += 1;
            let ptr = ssnnptr.non_null_ptr.as_ptr();
            let name = unsafe { &(*ptr).name };
            ag.index = i;
            ag.name = name.clone();
            match panic::AssertUnwindSafe(async {
                let ptr = ssnnptr.non_null_ptr.as_ptr();
                let setup_fn = unsafe { (*ptr).setup_fn };
                setup_fn(ptr, &mut ag).await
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
                        err: errs::Err::new(DataSrcError::PanicInSetup(panic_to_string(&payload))),
                    });
                    first_panic = first_panic.and(Err(payload));
                    break;
                }
            }
        }

        ag.join_and_collect_errors_async(errors).await;

        if errors.is_empty() {
            self.vec_ready.append(&mut self.vec_unready);
            return Ok(());
        }

        for ssnnptr in self.vec_unready[0..n_done].iter().rev() {
            if let Err(payload) = panic::AssertUnwindSafe(async {
                let ptr = ssnnptr.non_null_ptr.as_ptr();
                let close_fn = unsafe { (*ptr).close_fn };
                close_fn(ptr)
            })
            .catch_unwind()
            .await
            {
                first_panic = first_panic.and(Err(payload));
            }
        }

        if first_panic.is_err() {
            self.close_on_panic(&[]);
        }
        first_panic
    }

    pub(crate) async fn setup_with_order_async(
        &mut self,
        names: &[&str],
        errors: &mut Vec<ErrEntry>,
    ) -> thread::Result<()> {
        if self.vec_unready.is_empty() {
            return Ok(());
        }

        let mut index_map: HashMap<&str, usize> = HashMap::with_capacity(names.len());
        // Using rev because earlier ones take precedence when names overlap
        for (i, nm) in names.iter().rev().enumerate() {
            index_map.insert(*nm, names.len() - 1 - i);
        }

        let mut ordered_indexes = Vec::<Option<usize>>::with_capacity(self.vec_unready.len());
        ordered_indexes.resize(names.len(), None);

        for (vec_index, ssnnptr) in self.vec_unready.iter().enumerate() {
            let ptr = ssnnptr.non_null_ptr.as_ptr();
            let name = unsafe { (*ptr).name.clone() };
            if let Some(order_index) = index_map.remove(name.as_ref()) {
                ordered_indexes[order_index] = Some(vec_index);
            } else {
                ordered_indexes.push(Some(vec_index));
            }
        }

        let mut first_panic: thread::Result<()> = Ok(());

        let mut ag = AsyncGroup::new();
        let mut n_done = 0;

        for vec_index_opt in ordered_indexes.iter() {
            n_done += 1;
            if let Some(vec_index) = vec_index_opt {
                let ssnnptr = &self.vec_unready[*vec_index];
                let ptr = ssnnptr.non_null_ptr.as_ptr();
                let name = unsafe { &(*ptr).name };
                ag.index = *vec_index;
                ag.name = name.clone();
                match panic::AssertUnwindSafe(async {
                    let ptr = ssnnptr.non_null_ptr.as_ptr();
                    let setup_fn = unsafe { (*ptr).setup_fn };
                    setup_fn(ptr, &mut ag).await
                })
                .catch_unwind()
                .await
                {
                    Ok(Ok(_)) => {}
                    Ok(Err(err)) => {
                        errors.push(ErrEntry {
                            index: *vec_index,
                            name: name.clone(),
                            err,
                        });
                        break;
                    }
                    Err(payload) => {
                        errors.push(ErrEntry {
                            index: *vec_index,
                            name: name.clone(),
                            err: errs::Err::new(DataSrcError::PanicInSetup(panic_to_string(
                                &payload,
                            ))),
                        });
                        first_panic = first_panic.and(Err(payload));
                        break;
                    }
                }
            }
        }

        ag.join_and_collect_errors_async(errors).await;

        if errors.is_empty() {
            let old_unready = mem::take(&mut self.vec_unready);
            // Maximizing performance by pre-allocating the required capacity.
            self.vec_ready
                .reserve(ordered_indexes.iter().flatten().count());
            for vec_index in ordered_indexes.iter().flatten() {
                self.vec_ready.push(old_unready[*vec_index]);
            }
            return Ok(());
        }

        for vec_index in ordered_indexes.iter().take(n_done).flatten().rev() {
            let ssnnptr = &self.vec_unready[*vec_index];
            if let Err(payload) = panic::AssertUnwindSafe(async {
                let ptr = ssnnptr.non_null_ptr.as_ptr();
                let close_fn = unsafe { (*ptr).close_fn };
                close_fn(ptr)
            })
            .catch_unwind()
            .await
            {
                first_panic = first_panic.and(Err(payload));
            }
        }

        if first_panic.is_err() {
            self.close_on_panic(&[]);
        }
        first_panic
    }

    pub(crate) fn copy_ds_ready_to_map(&self, index_map: &mut HashMap<Arc<str>, (bool, usize)>) {
        for (i, ssnnptr) in self.vec_ready.iter().enumerate() {
            let ptr = ssnnptr.non_null_ptr.as_ptr();
            let name = unsafe { (*ptr).name.clone() };
            index_map.insert(name, (self.local, i));
        }
    }

    pub(crate) async fn create_data_conn_async<C>(
        &self,
        index: usize,
        name: impl AsRef<str>,
    ) -> errs::Result<Box<DataConnContainer>>
    where
        C: DataConn + 'static,
    {
        if let Some(ssnnptr) = self.vec_ready.get(index) {
            let ptr = ssnnptr.non_null_ptr.as_ptr();
            let type_id = any::TypeId::of::<C>();
            let is_fn = unsafe { (*ptr).is_data_conn_fn };
            let create_data_conn_fn = unsafe { (*ptr).create_data_conn_fn };
            if !is_fn(type_id) {
                Err(errs::Err::new(DataSrcError::FailToCastCreatedDataConn {
                    name: name.as_ref().into(),
                    to_type_name: any::type_name::<C>(),
                }))
            } else {
                match create_data_conn_fn(ptr).await {
                    Ok(boxed) => Ok(boxed),
                    Err(err) => Err(errs::Err::with_source(
                        DataSrcError::FailToCreateDataConn {
                            name: name.as_ref().into(),
                            data_conn_type: any::type_name::<C>(),
                        },
                        err,
                    )),
                }
            }
        } else {
            Err(errs::Err::new(DataSrcError::NoDataSrcToCreateDataConn {
                name: name.as_ref().into(),
                data_conn_type: any::type_name::<C>(),
            }))
        }
    }
}

impl Drop for DataSrcManager {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

#[cfg_attr(coverage_nightly, coverage(off))]
#[cfg(test)]
mod _test_create_data_conn;
#[cfg_attr(coverage_nightly, coverage(off))]
#[cfg(test)]
pub(crate) mod _test_doubles;
#[cfg_attr(coverage_nightly, coverage(off))]
#[cfg(test)]
mod _test_new_add_remove_close;
#[cfg_attr(coverage_nightly, coverage(off))]
#[cfg(test)]
mod _test_panic;
#[cfg_attr(coverage_nightly, coverage(off))]
#[cfg(test)]
mod _test_setup;
#[cfg_attr(coverage_nightly, coverage(off))]
#[cfg(test)]
mod _test_utils;
