use super::_test_doubles::*;
use super::*;
use crate::_test_utils::black_out_line_no_in_slice;
use std::ptr;
use std::sync::{Arc, Mutex};

#[test]
fn test_only_rollback_and_first_is_sync() {
    let logger = Arc::new(Mutex::new(Vec::new()));

    {
        let mut manager = DataConnManager::new();

        let conn = SyncDataConn::new(1, logger.clone(), Fail::None);
        let boxed = Box::new(DataConnContainer::new("foo", Box::new(conn)));
        let nnptr = ptr::NonNull::from(Box::leak(boxed)).cast::<DataConnContainer>();
        let ssnnptr = SendSyncNonNull::new(nnptr);
        match manager.get_or_add::<SyncDataConn, _>("foo".into(), |_| Ok(ssnnptr)) {
            Ok(cont) => assert_eq!(cont.cast::<DataConnContainer>(), nnptr.as_ptr()),
            Err(err) => panic!("{err:?}"),
        }

        let conn = AsyncDataConn::new(2, logger.clone(), Fail::None);
        let boxed = Box::new(DataConnContainer::new("bar", Box::new(conn)));
        let nnptr = ptr::NonNull::from(Box::leak(boxed)).cast::<DataConnContainer>();
        let ssnnptr = SendSyncNonNull::new(nnptr);
        match manager.get_or_add::<AsyncDataConn, _>("bar".into(), |_| Ok(ssnnptr)) {
            Ok(cont) => assert_eq!(cont.cast::<DataConnContainer>(), nnptr.as_ptr()),
            Err(err) => panic!("{err:?}"),
        }

        let reports = manager.new_txn_failure_reports(&Ok(()));
        assert!(manager.rollback(reports).is_ok());
    }

    assert_eq!(
        black_out_line_no_in_slice(&logger.lock().unwrap()),
        &[
            "SyncDataConn::new 1",
            "AsyncDataConn::new 2",
            "SyncDataConn::rollback 1",
            "AsyncDataConn::rollback 2",
            "SyncDataConn::on_txn_failure 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::AsyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }]",
            "AsyncDataConn::on_txn_failure 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::AsyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }]",
            "AsyncDataConn::close 2",
            "AsyncDataConn::drop 2",
            "SyncDataConn::close 1",
            "SyncDataConn::drop 1",
        ]
    );
}

#[test]
fn test_only_rollback_and_first_is_async() {
    let logger = Arc::new(Mutex::new(Vec::new()));

    {
        let mut manager = DataConnManager::new();

        let conn = AsyncDataConn::new(1, logger.clone(), Fail::None);
        let boxed = Box::new(DataConnContainer::new("foo".to_string(), Box::new(conn)));
        let nnptr = ptr::NonNull::from(Box::leak(boxed)).cast::<DataConnContainer>();
        let ssnnptr = SendSyncNonNull::new(nnptr);
        match manager.get_or_add::<AsyncDataConn, _>("bar".into(), |_| Ok(ssnnptr)) {
            Ok(cont) => assert_eq!(cont.cast::<DataConnContainer>(), nnptr.as_ptr()),
            Err(err) => panic!("{err:?}"),
        }

        let conn = SyncDataConn::new(2, logger.clone(), Fail::None);
        let boxed = Box::new(DataConnContainer::new("bar", Box::new(conn)));
        let nnptr = ptr::NonNull::from(Box::leak(boxed)).cast::<DataConnContainer>();
        let ssnnptr = SendSyncNonNull::new(nnptr);
        match manager.get_or_add::<SyncDataConn, _>("bar".into(), |_| Ok(ssnnptr)) {
            Ok(cont) => assert_eq!(cont.cast::<DataConnContainer>(), nnptr.as_ptr()),
            Err(err) => panic!("{err:?}"),
        }

        let reports = manager.new_txn_failure_reports(&Ok(()));
        assert!(manager.rollback(reports).is_ok());
    }

    assert_eq!(
        black_out_line_no_in_slice(&logger.lock().unwrap()),
        &[
            "AsyncDataConn::new 1",
            "SyncDataConn::new 2",
            "SyncDataConn::rollback 2",
            "AsyncDataConn::rollback 1",
            "SyncDataConn::on_txn_failure 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::AsyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }]",
            "AsyncDataConn::on_txn_failure 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::AsyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::close 2",
            "SyncDataConn::drop 2",
            "AsyncDataConn::close 1",
            "AsyncDataConn::drop 1",
        ]
    );
}

#[test]
fn test_only_rollback_and_second_rollback_failed() {
    let logger = Arc::new(Mutex::new(Vec::new()));

    {
        let mut manager = DataConnManager::new();

        let conn = SyncDataConn::new(1, logger.clone(), Fail::None);
        let boxed = Box::new(DataConnContainer::new("foo", Box::new(conn)));
        let nnptr = ptr::NonNull::from(Box::leak(boxed)).cast::<DataConnContainer>();
        let ssnnptr = SendSyncNonNull::new(nnptr);
        match manager.get_or_add::<SyncDataConn, _>("foo".into(), |_| Ok(ssnnptr)) {
            Ok(cont) => assert_eq!(cont.cast::<DataConnContainer>(), nnptr.as_ptr()),
            Err(err) => panic!("{err:?}"),
        }

        let conn = AsyncDataConn::new(2, logger.clone(), Fail::Rollback);
        let boxed = Box::new(DataConnContainer::new("bar", Box::new(conn)));
        let nnptr = ptr::NonNull::from(Box::leak(boxed)).cast::<DataConnContainer>();
        let ssnnptr = SendSyncNonNull::new(nnptr);
        match manager.get_or_add::<AsyncDataConn, _>("bar".into(), |_| Ok(ssnnptr)) {
            Ok(cont) => assert_eq!(cont.cast::<DataConnContainer>(), nnptr.as_ptr()),
            Err(err) => panic!("{err:?}"),
        }

        let reports = manager.new_txn_failure_reports(&Ok(()));
        assert!(manager.rollback(reports).is_ok());
    }

    #[cfg(unix)]
    assert_eq!(
        black_out_line_no_in_slice(&logger.lock().unwrap()),
        &[
            "SyncDataConn::new 1",
            "AsyncDataConn::new 2",
            "SyncDataConn::rollback 1",
            "AsyncDataConn::rollback 2 failed",
            "SyncDataConn::on_txn_failure 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::AsyncDataConn\", cause: NoneByUncommitted, rollback: RollbackFailure(errs::Err { reason = alloc::string::String \"???\", file = src/data_conn/_test_doubles.rs, line = *** }) }]",
            "AsyncDataConn::on_txn_failure 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::AsyncDataConn\", cause: NoneByUncommitted, rollback: RollbackFailure(errs::Err { reason = alloc::string::String \"???\", file = src/data_conn/_test_doubles.rs, line = *** }) }]",
            "AsyncDataConn::close 2",
            "AsyncDataConn::drop 2",
            "SyncDataConn::close 1",
            "SyncDataConn::drop 1",
        ]
    );
    #[cfg(windows)]
    assert_eq!(
        black_out_line_no_in_slice(&logger.lock().unwrap()),
        &[
            "SyncDataConn::new 1",
            "AsyncDataConn::new 2",
            "SyncDataConn::rollback 1",
            "AsyncDataConn::rollback 2 failed",
            "SyncDataConn::on_txn_failure 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::AsyncDataConn\", cause: NoneByUncommitted, rollback: RollbackFailure(errs::Err { reason = alloc::string::String \"???\", file = src\\data_conn\\_test_doubles.rs, line = *** }) }]",
            "AsyncDataConn::on_txn_failure 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::AsyncDataConn\", cause: NoneByUncommitted, rollback: RollbackFailure(errs::Err { reason = alloc::string::String \"???\", file = src\\data_conn\\_test_doubles.rs, line = *** }) }]",
            "AsyncDataConn::close 2",
            "AsyncDataConn::drop 2",
            "SyncDataConn::close 1",
            "SyncDataConn::drop 1",
        ]
    );
}

#[test]
fn test_only_rollback_and_first_rollback_failed() {
    let logger = Arc::new(Mutex::new(Vec::new()));

    {
        let mut manager = DataConnManager::new();

        let conn = SyncDataConn::new(1, logger.clone(), Fail::Rollback);
        let boxed = Box::new(DataConnContainer::new("foo", Box::new(conn)));
        let nnptr = ptr::NonNull::from(Box::leak(boxed)).cast::<DataConnContainer>();
        let ssnnptr = SendSyncNonNull::new(nnptr);
        match manager.get_or_add::<SyncDataConn, _>("foo".into(), |_| Ok(ssnnptr)) {
            Ok(cont) => assert_eq!(cont.cast::<DataConnContainer>(), nnptr.as_ptr()),
            Err(err) => panic!("{err:?}"),
        }

        let conn = AsyncDataConn::new(2, logger.clone(), Fail::None);
        let boxed = Box::new(DataConnContainer::new("bar", Box::new(conn)));
        let nnptr = ptr::NonNull::from(Box::leak(boxed)).cast::<DataConnContainer>();
        let ssnnptr = SendSyncNonNull::new(nnptr);
        match manager.get_or_add::<AsyncDataConn, _>("bar".into(), |_| Ok(ssnnptr)) {
            Ok(cont) => assert_eq!(cont.cast::<DataConnContainer>(), nnptr.as_ptr()),
            Err(err) => panic!("{err:?}"),
        }

        let reports = manager.new_txn_failure_reports(&Ok(()));
        assert!(manager.rollback(reports).is_ok());
    }

    #[cfg(unix)]
    assert_eq!(
        black_out_line_no_in_slice(&logger.lock().unwrap()),
        &[
            "SyncDataConn::new 1",
            "AsyncDataConn::new 2",
            "SyncDataConn::rollback 1 failed",
            "AsyncDataConn::rollback 2",
            "SyncDataConn::on_txn_failure 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: RollbackFailure(errs::Err { reason = alloc::string::String \"???\", file = src/data_conn/_test_doubles.rs, line = *** }) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::AsyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }]",
            "AsyncDataConn::on_txn_failure 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: RollbackFailure(errs::Err { reason = alloc::string::String \"???\", file = src/data_conn/_test_doubles.rs, line = *** }) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::AsyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }]",
            "AsyncDataConn::close 2",
            "AsyncDataConn::drop 2",
            "SyncDataConn::close 1",
            "SyncDataConn::drop 1",
        ]
    );
    #[cfg(windows)]
    assert_eq!(
        black_out_line_no_in_slice(&logger.lock().unwrap()),
        &[
            "SyncDataConn::new 1",
            "AsyncDataConn::new 2",
            "SyncDataConn::rollback 1 failed",
            "AsyncDataConn::rollback 2",
            "SyncDataConn::on_txn_failure 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: RollbackFailure(errs::Err { reason = alloc::string::String \"???\", file = src\\data_conn\\_test_doubles.rs, line = *** }) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::AsyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }]",
            "AsyncDataConn::on_txn_failure 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: RollbackFailure(errs::Err { reason = alloc::string::String \"???\", file = src\\data_conn\\_test_doubles.rs, line = *** }) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::AsyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }]",
            "AsyncDataConn::close 2",
            "AsyncDataConn::drop 2",
            "SyncDataConn::close 1",
            "SyncDataConn::drop 1",
        ]
    );
}
