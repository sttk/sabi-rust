use crate::_test_utils::black_out_line_no_in_slice;
use crate::tokio::data_conn::_test_doubles::*;
use crate::tokio::data_src::_test_doubles::*;
use crate::tokio::*;

use std::panic::panic_any;
use std::sync::{Arc, Mutex};

#[tokio::test]
async fn test_get_data_conn_by_creating_but_failed_to_cast() {
    let logger = Arc::new(Mutex::new(Vec::<String>::new()));

    {
        struct Abc;
        let mut runner = LogicRunner::new(DataHub::<Abc>::new());

        runner.uses("foo", SyncDataSrc::new(1, logger.clone(), Fail::None));
        runner.uses("bar", SyncDataSrc::new(2, logger.clone(), Fail::None));

        assert_eq!(runner.hub.run.local_data_src_manager.vec_unready.len(), 2);
        assert_eq!(runner.hub.run.local_data_src_manager.vec_ready.len(), 0);
        assert_eq!(runner.hub.run.local_data_src_manager.local, true);
        assert_eq!(runner.hub.run.data_src_map.len(), 0);
        assert_eq!(runner.hub.run.data_conn_manager.vec.len(), 0);
        assert_eq!(runner.hub.run.data_conn_manager.index_map.len(), 0);
        assert_eq!(runner.hub.run.fixed, false);

        let logger_clone = logger.clone();

        if let Err(err) = runner
            .txn_async(move |data| {
                let logger_clone2 = logger_clone.clone();
                Box::pin(async move {
                    let _conn1 = data.get_data_conn_async::<SyncDataConn>("foo").await?;
                    let _conn2 = data.get_data_conn_async::<AsyncDataConn>("bar").await?;
                    logger_clone2
                        .lock()
                        .unwrap()
                        .push("Run the logic".to_string());
                    Ok(())
                })
            })
            .await
        {
            match err.reason::<DataHubError>() {
                Ok(DataHubError::FailToRunLogic { errors }) => {
                    assert_eq!(errors.len(), 1);
                    assert_eq!(errors[0].index, 0);
                    assert_eq!(errors[0].name, "LogicRunner#txn_async(logic)".into());
                    match errors[0].err.reason::<DataSrcError>() {
                        Ok(DataSrcError::FailToCastCreatedDataConn { name, to_type_name }) => {
                            assert_eq!(*name, "bar".into());
                            assert_eq!(
                                *to_type_name,
                                "sabi::tokio::data_conn::_test_doubles::AsyncDataConn"
                            );
                        }
                        _ => panic_any(errors[0].err.clone()),
                    }
                }
                _ => panic_any(err),
            }
        } else {
            panic!();
        }

        assert_eq!(runner.hub.run.local_data_src_manager.vec_unready.len(), 0);
        assert_eq!(runner.hub.run.local_data_src_manager.vec_ready.len(), 2);
        assert_eq!(runner.hub.run.local_data_src_manager.local, true);
        assert_eq!(runner.hub.run.data_src_map.len(), 2);
        assert_eq!(runner.hub.run.data_conn_manager.vec.len(), 0);
        assert_eq!(runner.hub.run.data_conn_manager.index_map.len(), 0);
        assert_eq!(runner.hub.run.fixed, false);
    }

    #[cfg(unix)]
    assert_eq!(
        black_out_line_no_in_slice(&logger.lock().unwrap()),
        &[
            "SyncDataSrc::new 1",
            "SyncDataSrc::new 2",
            "SyncDataSrc::setup_async 1",
            "SyncDataSrc::setup_async 2",
            "SyncDataSrc::create_data_conn_async 1",
            "SyncDataConn::new 1",
            "SyncDataConn::rollback_async 1",
            "SyncDataConn::on_txn_failure_async 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::tokio::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::tokio::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn_async(logic)\", err: errs::Err { reason = sabi::tokio::data_src::DataSrcError FailToCastCreatedDataConn { name: \"bar\", to_type_name: \"sabi::tokio::data_conn::_test_doubles::AsyncDataConn\" }, file = src/tokio/data_src.rs, line = *** } }] }, file = src/tokio/logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::close 1",
            "SyncDataConn::drop 1",
            "SyncDataSrc::close 2",
            "SyncDataSrc::drop 2",
            "SyncDataSrc::close 1",
            "SyncDataSrc::drop 1",
        ]
    );
    #[cfg(windows)]
    assert_eq!(
        black_out_line_no_in_slice(&logger.lock().unwrap()),
        &[
            "SyncDataSrc::new 1",
            "SyncDataSrc::new 2",
            "SyncDataSrc::setup_async 1",
            "SyncDataSrc::setup_async 2",
            "SyncDataSrc::create_data_conn_async 1",
            "SyncDataConn::new 1",
            "SyncDataConn::rollback_async 1",
            "SyncDataConn::on_txn_failure_async 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::tokio::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::tokio::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn_async(logic)\", err: errs::Err { reason = sabi::tokio::data_src::DataSrcError FailToCastCreatedDataConn { name: \"bar\", to_type_name: \"sabi::tokio::data_conn::_test_doubles::AsyncDataConn\" }, file = src\\tokio\\data_src.rs, line = *** } }] }, file = src/tokio/logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::close 1",
            "SyncDataConn::drop 1",
            "SyncDataSrc::close 2",
            "SyncDataSrc::drop 2",
            "SyncDataSrc::close 1",
            "SyncDataSrc::drop 1",
        ]
    );
}

#[tokio::test]
async fn test_get_data_conn_by_using_cache() {
    let logger = Arc::new(Mutex::new(Vec::<String>::new()));

    {
        struct Abc;
        let mut runner = LogicRunner::new(DataHub::<Abc>::with_commit_order(&["bar", "foo"]));

        runner.uses("foo", SyncDataSrc::new(1, logger.clone(), Fail::None));
        runner.uses("bar", SyncDataSrc::new(2, logger.clone(), Fail::None));

        assert_eq!(runner.hub.run.local_data_src_manager.vec_unready.len(), 2);
        assert_eq!(runner.hub.run.local_data_src_manager.vec_ready.len(), 0);
        assert_eq!(runner.hub.run.local_data_src_manager.local, true);
        assert_eq!(runner.hub.run.data_src_map.len(), 0);
        assert_eq!(runner.hub.run.data_conn_manager.vec.len(), 2);
        assert_eq!(runner.hub.run.data_conn_manager.index_map.len(), 2);
        assert_eq!(runner.hub.run.fixed, false);

        let logger_clone = logger.clone();

        assert!(runner
            .txn_async(move |data| {
                let logger_clone2 = logger_clone.clone();
                Box::pin(async move {
                    let _conn1 = data.get_data_conn_async::<SyncDataConn>("foo").await?;
                    let _conn2 = data.get_data_conn_async::<SyncDataConn>("bar").await?;

                    let _conn1 = data.get_data_conn_async::<SyncDataConn>("foo").await?;
                    let _conn2 = data.get_data_conn_async::<SyncDataConn>("bar").await?;
                    logger_clone2
                        .lock()
                        .unwrap()
                        .push("Run the logic".to_string());
                    Ok(())
                })
            })
            .await
            .is_ok());

        assert_eq!(runner.hub.run.local_data_src_manager.vec_unready.len(), 0);
        assert_eq!(runner.hub.run.local_data_src_manager.vec_ready.len(), 2);
        assert_eq!(runner.hub.run.local_data_src_manager.local, true);
        assert_eq!(runner.hub.run.data_src_map.len(), 2);
        assert_eq!(runner.hub.run.data_conn_manager.vec.len(), 2);
        assert_eq!(runner.hub.run.data_conn_manager.index_map.len(), 2);
        assert_eq!(runner.hub.run.fixed, false);
    }

    assert_eq!(
        *logger.lock().unwrap(),
        &[
            "SyncDataSrc::new 1",
            "SyncDataSrc::new 2",
            "SyncDataSrc::setup_async 1",
            "SyncDataSrc::setup_async 2",
            "SyncDataSrc::create_data_conn_async 1",
            "SyncDataConn::new 1",
            "SyncDataSrc::create_data_conn_async 2",
            "SyncDataConn::new 2",
            "Run the logic",
            "SyncDataConn::pre_commit_async 2",
            "SyncDataConn::pre_commit_async 1",
            "SyncDataConn::commit_async 2",
            "SyncDataConn::commit_async 1",
            "SyncDataConn::post_commit_async 2",
            "SyncDataConn::post_commit_async 1",
            "SyncDataConn::close 1",
            "SyncDataConn::drop 1",
            "SyncDataConn::close 2",
            "SyncDataConn::drop 2",
            "SyncDataSrc::close 2",
            "SyncDataSrc::drop 2",
            "SyncDataSrc::close 1",
            "SyncDataSrc::drop 1",
        ]
    );
}

#[tokio::test]
async fn test_get_data_conn_by_using_cache_but_failed_to_cast() {
    let logger = Arc::new(Mutex::new(Vec::<String>::new()));

    {
        struct Abc;
        let mut runner = LogicRunner::new(DataHub::<Abc>::new());

        runner.uses("foo", SyncDataSrc::new(1, logger.clone(), Fail::None));
        runner.uses("bar", SyncDataSrc::new(2, logger.clone(), Fail::None));

        assert_eq!(runner.hub.run.local_data_src_manager.vec_unready.len(), 2);
        assert_eq!(runner.hub.run.local_data_src_manager.vec_ready.len(), 0);
        assert_eq!(runner.hub.run.local_data_src_manager.local, true);
        assert_eq!(runner.hub.run.data_src_map.len(), 0);
        assert_eq!(runner.hub.run.data_conn_manager.vec.len(), 0);
        assert_eq!(runner.hub.run.data_conn_manager.index_map.len(), 0);
        assert_eq!(runner.hub.run.fixed, false);

        let logger_clone = logger.clone();

        if let Err(err) = runner
            .txn_async(move |data| {
                let logger_clone2 = logger_clone.clone();
                Box::pin(async move {
                    let _conn1 = data.get_data_conn_async::<SyncDataConn>("foo").await?;
                    let _conn2 = data.get_data_conn_async::<SyncDataConn>("bar").await?;

                    let _conn2 = data.get_data_conn_async::<AsyncDataConn>("bar").await?;
                    logger_clone2
                        .lock()
                        .unwrap()
                        .push("Run the logic".to_string());
                    Ok(())
                })
            })
            .await
        {
            match err.reason::<DataHubError>() {
                Ok(DataHubError::FailToRunLogic { errors }) => {
                    assert_eq!(errors.len(), 1);
                    assert_eq!(errors[0].index, 0);
                    assert_eq!(errors[0].name, "LogicRunner#txn_async(logic)".into());
                    match errors[0].err.reason::<DataConnError>() {
                        Ok(DataConnError::FailToCastDataConn { name, to_type_name }) => {
                            assert_eq!(*name, "bar".into());
                            assert_eq!(
                                *to_type_name,
                                "sabi::tokio::data_conn::_test_doubles::AsyncDataConn"
                            );
                        }
                        _ => panic_any(errors[0].err.clone()),
                    }
                }
                _ => panic_any(err),
            }
        } else {
            panic!();
        }

        assert_eq!(runner.hub.run.local_data_src_manager.vec_unready.len(), 0);
        assert_eq!(runner.hub.run.local_data_src_manager.vec_ready.len(), 2);
        assert_eq!(runner.hub.run.local_data_src_manager.local, true);
        assert_eq!(runner.hub.run.data_src_map.len(), 2);
        assert_eq!(runner.hub.run.data_conn_manager.vec.len(), 0);
        assert_eq!(runner.hub.run.data_conn_manager.index_map.len(), 0);
        assert_eq!(runner.hub.run.fixed, false);
    }

    #[cfg(unix)]
    assert_eq!(
        black_out_line_no_in_slice(&logger.lock().unwrap()),
        &[
            "SyncDataSrc::new 1",
            "SyncDataSrc::new 2",
            "SyncDataSrc::setup_async 1",
            "SyncDataSrc::setup_async 2",
            "SyncDataSrc::create_data_conn_async 1",
            "SyncDataConn::new 1",
            "SyncDataSrc::create_data_conn_async 2",
            "SyncDataConn::new 2",
            "SyncDataConn::rollback_async 1",
            "SyncDataConn::rollback_async 2",
            "SyncDataConn::on_txn_failure_async 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::tokio::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::tokio::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn_async(logic)\", err: errs::Err { reason = sabi::tokio::data_conn::DataConnError FailToCastDataConn { name: \"bar\", to_type_name: \"sabi::tokio::data_conn::_test_doubles::AsyncDataConn\" }, file = src/tokio/data_conn.rs, line = *** } }] }, file = src/tokio/logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::tokio::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::tokio::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn_async(logic)\", err: errs::Err { reason = sabi::tokio::data_conn::DataConnError FailToCastDataConn { name: \"bar\", to_type_name: \"sabi::tokio::data_conn::_test_doubles::AsyncDataConn\" }, file = src/tokio/data_conn.rs, line = *** } }] }, file = src/tokio/logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::on_txn_failure_async 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::tokio::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::tokio::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn_async(logic)\", err: errs::Err { reason = sabi::tokio::data_conn::DataConnError FailToCastDataConn { name: \"bar\", to_type_name: \"sabi::tokio::data_conn::_test_doubles::AsyncDataConn\" }, file = src/tokio/data_conn.rs, line = *** } }] }, file = src/tokio/logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::tokio::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::tokio::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn_async(logic)\", err: errs::Err { reason = sabi::tokio::data_conn::DataConnError FailToCastDataConn { name: \"bar\", to_type_name: \"sabi::tokio::data_conn::_test_doubles::AsyncDataConn\" }, file = src/tokio/data_conn.rs, line = *** } }] }, file = src/tokio/logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::close 2",
            "SyncDataConn::drop 2",
            "SyncDataConn::close 1",
            "SyncDataConn::drop 1",
            "SyncDataSrc::close 2",
            "SyncDataSrc::drop 2",
            "SyncDataSrc::close 1",
            "SyncDataSrc::drop 1",
        ]
    );
    #[cfg(windows)]
    assert_eq!(
        black_out_line_no_in_slice(&logger.lock().unwrap()),
        &[
            "SyncDataSrc::new 1",
            "SyncDataSrc::new 2",
            "SyncDataSrc::setup_async 1",
            "SyncDataSrc::setup_async 2",
            "SyncDataSrc::create_data_conn_async 1",
            "SyncDataConn::new 1",
            "SyncDataSrc::create_data_conn_async 2",
            "SyncDataConn::new 2",
            "SyncDataConn::rollback_async 1",
            "SyncDataConn::rollback_async 2",
            "SyncDataConn::on_txn_failure_async 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::tokio::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::tokio::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn_async(logic)\", err: errs::Err { reason = sabi::tokio::data_conn::DataConnError FailToCastDataConn { name: \"bar\", to_type_name: \"sabi::tokio::data_conn::_test_doubles::AsyncDataConn\" }, file = src\\tokio\\data_conn.rs, line = *** } }] }, file = src\\tokio\\logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::tokio::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::tokio::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn_async(logic)\", err: errs::Err { reason = sabi::tokio::data_conn::DataConnError FailToCastDataConn { name: \"bar\", to_type_name: \"sabi::tokio::data_conn::_test_doubles::AsyncDataConn\" }, file = src\\tokio\\data_conn.rs, line = *** } }] }, file = src\\tokio\\logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::on_txn_failure_async 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::tokio::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::tokio::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn_async(logic)\", err: errs::Err { reason = sabi::tokio::data_conn::DataConnError FailToCastDataConn { name: \"bar\", to_type_name: \"sabi::tokio::data_conn::_test_doubles::AsyncDataConn\" }, file = src\\tokio\\data_conn.rs, line = *** } }] }, file = src\\tokio\\logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::tokio::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::tokio::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn_async(logic)\", err: errs::Err { reason = sabi::tokio::data_conn::DataConnError FailToCastDataConn { name: \"bar\", to_type_name: \"sabi::tokio::data_conn::_test_doubles::AsyncDataConn\" }, file = src\\tokio\\data_conn.rs, line = *** } }] }, file = src\\tokio\\logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::close 2",
            "SyncDataConn::drop 2",
            "SyncDataConn::close 1",
            "SyncDataConn::drop 1",
            "SyncDataSrc::close 2",
            "SyncDataSrc::drop 2",
            "SyncDataSrc::close 1",
            "SyncDataSrc::drop 1",
        ]
    );
}
