// Copyright (C) 2024-2026 Takayuki Sato. All Rights Reserved.
// This program is free software under MIT License.
// See the file LICENSE in this distribution for more details.

use crate::tokio::{
    DataConn, DataConnManager, DataHub, DataRun, DataSrc, DataSrcManager, ErrEntry,
    SendSyncNonNull, TxnFailureReport,
};

use crate::tokio::global_setup::{
    copy_global_data_srcs_to_map, create_data_conn_from_global_data_src_async,
};

use std::collections::HashMap;
use std::sync::Arc;
use std::{any, marker, ptr, thread};

/// Error type representing failures that occur within an asynchronous [`DataHub`].
#[derive(Debug)]
pub enum DataHubError {
    /// One or more session-local data sources failed during their asynchronous setup phase.
    FailToSetupLocalDataSrcs {
        /// Collection of errors from failed setup operations.
        errors: Vec<ErrEntry>,
    },

    /// No data source with the specified name was found to create the requested connection.
    NoDataSrcToCreateDataConn {
        /// Identifier name of the missing data source.
        name: Arc<str>,
        /// Expected type name of the data connection.
        data_conn_type: &'static str,
    },

    /// One or more errors occurred during the execution of asynchronous logic functions.
    FailToRunLogic {
        /// Collection of errors from failed logic functions.
        errors: Vec<ErrEntry>,
    },

    /// Indicates that a panic occurred in the application's business logic.
    PanicInLogic(String),

    /// The data hub is in an abnormal state and cannot be used.
    AbnormalState,
}

impl DataRun {
    fn new() -> Self {
        let mut data_src_map = HashMap::new();
        copy_global_data_srcs_to_map(&mut data_src_map);

        Self {
            local_data_src_manager: DataSrcManager::new(true),
            data_src_map,
            data_conn_manager: DataConnManager::new(),
            fixed: false,
        }
    }

    fn with_commit_order(names: &[&str]) -> Self {
        let mut data_src_map = HashMap::new();
        copy_global_data_srcs_to_map(&mut data_src_map);

        Self {
            local_data_src_manager: DataSrcManager::new(true),
            data_src_map,
            data_conn_manager: DataConnManager::with_commit_order(names),
            fixed: false,
        }
    }

    #[inline]
    pub(crate) fn is_abnormal(&self) -> bool {
        self.local_data_src_manager.is_abnormal
    }

    #[inline]
    pub(crate) fn uses<S, C>(&mut self, name: impl Into<Arc<str>>, ds: S)
    where
        S: DataSrc<C> + 'static,
        C: DataConn + 'static,
    {
        if self.fixed {
            return;
        }
        self.local_data_src_manager.add(name, ds);
    }

    #[inline]
    pub(crate) fn disuses(&mut self, name: impl AsRef<str>) -> thread::Result<()> {
        if self.fixed {
            return Ok(());
        }
        self.data_src_map.remove(name.as_ref());
        self.local_data_src_manager.remove(name)
    }

    pub(crate) async fn begin_async(&mut self) -> Result<(), (errs::Err, thread::Result<()>)> {
        self.fixed = true;

        let mut errors = Vec::new();
        let panicked = self.local_data_src_manager.setup_async(&mut errors).await;

        if errors.is_empty() {
            self.local_data_src_manager
                .copy_ds_ready_to_map(&mut self.data_src_map);
            Ok(())
        } else {
            self.fixed = false;
            let err = errs::Err::new(DataHubError::FailToSetupLocalDataSrcs { errors });
            Err((err, panicked))
        }
    }

    #[inline]
    pub(crate) fn new_txn_failure_reports(
        &self,
        logic_result: &errs::Result<()>,
    ) -> Vec<TxnFailureReport> {
        self.data_conn_manager.new_txn_failure_reports(logic_result)
    }

    #[inline]
    pub(crate) async fn commit_async(
        &mut self,
        reports: &mut [TxnFailureReport],
    ) -> Result<(), (errs::Err, thread::Result<()>)> {
        self.data_conn_manager.commit_async(reports).await
    }

    #[inline]
    pub(crate) async fn rollback_async(
        &mut self,
        reports: Vec<TxnFailureReport>,
    ) -> thread::Result<()> {
        self.data_conn_manager.rollback_async(reports).await
    }

    #[inline]
    pub(crate) fn end(&mut self) -> thread::Result<()> {
        let result = self.data_conn_manager.close();
        if result.is_err() {
            result
        } else {
            self.fixed = false;
            Ok(())
        }
    }

    #[inline]
    pub(crate) fn abend(&mut self) {
        self.local_data_src_manager.is_abnormal = true;
        self.data_src_map.clear();
        self.data_conn_manager.abend();
        self.local_data_src_manager.close_on_panic(&[]);
    }

    pub(crate) async fn get_data_conn_async<C>(&mut self, name: &str) -> errs::Result<&mut C>
    where
        C: DataConn + 'static,
    {
        let typed_ssnnptr = self
            .data_conn_manager
            .get_or_add_async::<C, _>(name.into(), async |nm| {
                if let Some((local, index)) = self.data_src_map.get(nm) {
                    let boxed = if *local {
                        self.local_data_src_manager
                            .create_data_conn_async::<C>(*index, nm)
                            .await?
                    } else {
                        create_data_conn_from_global_data_src_async::<C>(*index, nm).await?
                    };

                    let nnptr = ptr::NonNull::from(Box::leak(boxed));
                    return Ok(SendSyncNonNull::new(nnptr));
                }

                Err(errs::Err::new(DataHubError::NoDataSrcToCreateDataConn {
                    name: nm.into(),
                    data_conn_type: any::type_name::<C>(),
                }))
            })
            .await?;

        Ok(unsafe { &mut (*typed_ssnnptr).data_conn })
    }
}

impl<T: 'static + Send> DataHub<T> {
    /// Creates a new asynchronous `DataHub` instance.
    ///
    /// The newly created hub inherits all registered global data sources.
    ///
    /// # Returns
    ///
    /// A new asynchronous [`DataHub<T>`] instance.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// struct MyScope;
    /// let hub = sabi::tokio::DataHub::<MyScope>::new();
    /// ```
    #[allow(clippy::new_without_default)]
    #[inline]
    pub fn new() -> Self {
        Self {
            run: DataRun::new(),
            _phantom: marker::PhantomData,
        }
    }

    /// Creates a new asynchronous `DataHub` instance with a specified commit order for data
    /// connections.
    ///
    /// During a transaction commit, connections listed in `names` are committed first in
    /// the given order. Any connections not listed are committed afterward in the order
    /// they were accessed.
    ///
    /// # Arguments
    ///
    /// - `names`: Slice of connection identifier names determining the commit order.
    ///
    /// # Returns
    ///
    /// A new [`DataHub<T>`] instance configured with the specified commit order.
    #[inline]
    pub fn with_commit_order(names: &[&str]) -> Self {
        Self {
            run: DataRun::with_commit_order(names),
            _phantom: marker::PhantomData,
        }
    }
}

#[cfg_attr(coverage_nightly, coverage(off))]
#[cfg(test)]
mod _test_compile;
