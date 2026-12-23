use crate::_test_utils::black_out_line_no_in_slice;
use crate::data_conn::_test_doubles::*;
use crate::data_src::_test_doubles::*;
use crate::{DataAcc, DataConnError, DataHub, DataHubError, LogicRunner};
use std::sync::{Arc, Mutex};

#[test]
fn test_txn_with_no_data_srcs() {
    let logger = Arc::new(Mutex::new(Vec::<String>::new()));

    {
        struct Abc;
        let mut runner = LogicRunner::new(DataHub::<Abc>::new());

        assert!(runner
            .txn(|_data| {
                logger.lock().unwrap().push("Run the logic".to_string());
                Ok(())
            })
            .is_ok());

        assert!(runner.hub.run.local_data_src_manager.vec_unready.is_empty());
        assert!(runner.hub.run.local_data_src_manager.vec_ready.is_empty());
        assert!(runner.hub.run.local_data_src_manager.local);
        assert_eq!(runner.hub.run.data_src_map.len(), 0);
        assert_eq!(runner.hub.run.data_conn_manager.vec.len(), 0);
        assert_eq!(runner.hub.run.data_conn_manager.index_map.len(), 0);
        assert!(!runner.hub.run.fixed);
    }

    assert_eq!(*logger.lock().unwrap(), &["Run the logic"]);
}

#[test]
fn test_txn_with_some_data_srcs() {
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

        assert!(runner
            .txn(|data| {
                let _conn1 = data.get_data_conn::<SyncDataConn>("foo")?;
                let _conn2 = data.get_data_conn::<SyncDataConn>("bar")?;
                logger.lock().unwrap().push("Run the logic".to_string());
                Ok(())
            })
            .is_ok());

        assert_eq!(runner.hub.run.local_data_src_manager.vec_unready.len(), 0);
        assert_eq!(runner.hub.run.local_data_src_manager.vec_ready.len(), 2);
        assert_eq!(runner.hub.run.local_data_src_manager.local, true);
        assert_eq!(runner.hub.run.data_src_map.len(), 2);
        assert_eq!(runner.hub.run.data_conn_manager.vec.len(), 0);
        assert_eq!(runner.hub.run.data_conn_manager.index_map.len(), 0);
        assert_eq!(runner.hub.run.fixed, false);
    }

    assert_eq!(
        *logger.lock().unwrap(),
        &[
            "SyncDataSrc::new 1",
            "SyncDataSrc::new 2",
            "SyncDataSrc::setup 1",
            "SyncDataSrc::setup 2",
            "SyncDataSrc::create_data_conn 1",
            "SyncDataConn::new 1",
            "SyncDataSrc::create_data_conn 2",
            "SyncDataConn::new 2",
            "Run the logic",
            "SyncDataConn::pre_commit 1",
            "SyncDataConn::pre_commit 2",
            "SyncDataConn::commit 1",
            "SyncDataConn::commit 2",
            "SyncDataConn::post_commit 1",
            "SyncDataConn::post_commit 2",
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

#[test]
fn test_txn_but_failed_to_begin() {
    let logger = Arc::new(Mutex::new(Vec::<String>::new()));

    {
        struct Abc;
        let mut runner = LogicRunner::new(DataHub::<Abc>::new());

        runner.uses("foo", SyncDataSrc::new(1, logger.clone(), Fail::None));
        runner.uses("bar", SyncDataSrc::new(2, logger.clone(), Fail::Setup));
        runner.uses("baz", SyncDataSrc::new(3, logger.clone(), Fail::None));

        assert_eq!(runner.hub.run.local_data_src_manager.vec_unready.len(), 3);
        assert_eq!(runner.hub.run.local_data_src_manager.vec_ready.len(), 0);
        assert_eq!(runner.hub.run.local_data_src_manager.local, true);
        assert_eq!(runner.hub.run.data_src_map.len(), 0);
        assert_eq!(runner.hub.run.data_conn_manager.vec.len(), 0);
        assert_eq!(runner.hub.run.data_conn_manager.index_map.len(), 0);
        assert_eq!(runner.hub.run.fixed, false);

        if let Err(err) = runner.txn(|data| {
            let _conn1 = data.get_data_conn::<SyncDataConn>("foo")?;
            let _conn2 = data.get_data_conn::<SyncDataConn>("bar")?;
            let _conn3 = data.get_data_conn::<SyncDataConn>("baz")?;
            logger.lock().unwrap().push("Run the logic".to_string());
            Ok(())
        }) {
            match err.reason::<DataHubError>() {
                Ok(DataHubError::FailToSetupLocalDataSrcs { errors }) => {
                    assert_eq!(errors.len(), 1);
                    assert_eq!(errors[0].index, 1);
                    assert_eq!(errors[0].name, "bar".into());
                    assert_eq!(errors[0].err.reason::<String>().unwrap(), "XXX");
                }
                _ => panic!(),
            }
        } else {
            panic!();
        }

        assert_eq!(runner.hub.run.local_data_src_manager.vec_unready.len(), 3);
        assert_eq!(runner.hub.run.local_data_src_manager.vec_ready.len(), 0);
        assert_eq!(runner.hub.run.local_data_src_manager.local, true);
        assert_eq!(runner.hub.run.data_src_map.len(), 0);
        assert_eq!(runner.hub.run.data_conn_manager.vec.len(), 0);
        assert_eq!(runner.hub.run.data_conn_manager.index_map.len(), 0);
        assert_eq!(runner.hub.run.fixed, false);
    }

    assert_eq!(
        *logger.lock().unwrap(),
        &[
            "SyncDataSrc::new 1",
            "SyncDataSrc::new 2",
            "SyncDataSrc::new 3",
            "SyncDataSrc::setup 1",
            "SyncDataSrc::setup 2 failed",
            "SyncDataSrc::close 2",
            "SyncDataSrc::close 1",
            "SyncDataSrc::drop 3",
            "SyncDataSrc::drop 2",
            "SyncDataSrc::drop 1",
        ]
    );
}

#[test]
fn test_txn_but_failed_to_run_logic() {
    let logger = Arc::new(Mutex::new(Vec::<String>::new()));

    {
        struct Abc;
        let mut runner = LogicRunner::new(DataHub::<Abc>::new());
        runner.uses("foo", SyncDataSrc::new(1, logger.clone(), Fail::None));
        runner.uses("bar", SyncDataSrc::new(2, logger.clone(), Fail::None));

        if let Err(err) = runner.txn(|data| {
            let _conn1 = data.get_data_conn::<SyncDataConn>("foo")?;
            let _conn2 = data.get_data_conn::<SyncDataConn>("bar")?;
            logger
                .lock()
                .unwrap()
                .push("Run the logic but failed".to_string());
            Err(errs::Err::new("logic error".to_string()))
        }) {
            match err.reason::<DataHubError>() {
                Ok(DataHubError::FailToRunLogic { errors }) => {
                    assert_eq!(errors.len(), 1);
                    assert_eq!(errors[0].index, 0);
                    assert_eq!(errors[0].name, "LogicRunner#txn(logic)".into());
                    assert_eq!(errors[0].err.reason::<String>().unwrap(), "logic error");
                }
                _ => panic!(),
            }
        } else {
            panic!();
        }
    }

    #[cfg(unix)]
    assert_eq!(
        black_out_line_no_in_slice(&logger.lock().unwrap()),
        [
            "SyncDataSrc::new 1",
            "SyncDataSrc::new 2",
            "SyncDataSrc::setup 1",
            "SyncDataSrc::setup 2",
            "SyncDataSrc::create_data_conn 1",
            "SyncDataConn::new 1",
            "SyncDataSrc::create_data_conn 2",
            "SyncDataConn::new 2",
            "Run the logic but failed",
            "SyncDataConn::rollback 1",
            "SyncDataConn::rollback 2",
            "SyncDataConn::on_txn_failure 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = alloc::string::String \"logic error\", file = src/logic_runner/_test_txn.rs, line = *** } }] }, file = src/logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = alloc::string::String \"logic error\", file = src/logic_runner/_test_txn.rs, line = *** } }] }, file = src/logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::on_txn_failure 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = alloc::string::String \"logic error\", file = src/logic_runner/_test_txn.rs, line = *** } }] }, file = src/logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = alloc::string::String \"logic error\", file = src/logic_runner/_test_txn.rs, line = *** } }] }, file = src/logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }]",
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
        [
            "SyncDataSrc::new 1",
            "SyncDataSrc::new 2",
            "SyncDataSrc::setup 1",
            "SyncDataSrc::setup 2",
            "SyncDataSrc::create_data_conn 1",
            "SyncDataConn::new 1",
            "SyncDataSrc::create_data_conn 2",
            "SyncDataConn::new 2",
            "Run the logic but failed",
            "SyncDataConn::rollback 1",
            "SyncDataConn::rollback 2",
            "SyncDataConn::on_txn_failure 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = alloc::string::String \"logic error\", file = src\\logic_runner\\_test_txn.rs, line = *** } }] }, file = src\\logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = alloc::string::String \"logic error\", file = src\\logic_runner\\_test_txn.rs, line = *** } }] }, file = src\\logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::on_txn_failure 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = alloc::string::String \"logic error\", file = src\\logic_runner\\_test_txn.rs, line = *** } }] }, file = src\\logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = alloc::string::String \"logic error\", file = src\\logic_runner\\_test_txn.rs, line = *** } }] }, file = src\\logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }]",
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

#[test]
fn test_txn_but_failed_to_pre_commit() {
    let logger = Arc::new(Mutex::new(Vec::<String>::new()));

    {
        struct Abc;
        let mut runner = LogicRunner::new(DataHub::<Abc>::new());
        runner.uses("foo", SyncDataSrc::new(1, logger.clone(), Fail::None));
        runner.uses("bar", SyncDataSrc::new(2, logger.clone(), Fail::PreCommit));
        runner.uses("baz", SyncDataSrc::new(3, logger.clone(), Fail::None));

        if let Err(err) = runner.txn(|data| {
            let _conn1 = data.get_data_conn::<SyncDataConn>("foo")?;
            let _conn2 = data.get_data_conn::<SyncDataConn>("bar")?;
            let _conn3 = data.get_data_conn::<SyncDataConn>("baz")?;
            logger.lock().unwrap().push("Run the logic".to_string());
            Ok(())
        }) {
            match err.reason::<DataConnError>() {
                Ok(DataConnError::FailToPreCommitDataConn { errors }) => {
                    assert_eq!(errors.len(), 1);
                    assert_eq!(errors[0].index, 1);
                    assert_eq!(errors[0].name, "bar".into());
                    assert_eq!(errors[0].err.reason::<String>().unwrap(), "zzz");
                }
                _ => panic!("{err:?}"),
            }
        } else {
            panic!();
        }
    }

    #[cfg(unix)]
    assert_eq!(
        black_out_line_no_in_slice(&logger.lock().unwrap()),
        [
            "SyncDataSrc::new 1",
            "SyncDataSrc::new 2",
            "SyncDataSrc::new 3",
            "SyncDataSrc::setup 1",
            "SyncDataSrc::setup 2",
            "SyncDataSrc::setup 3",
            "SyncDataSrc::create_data_conn 1",
            "SyncDataConn::new 1",
            "SyncDataSrc::create_data_conn 2",
            "SyncDataConn::new 2",
            "SyncDataSrc::create_data_conn 3",
            "SyncDataConn::new 3",
            "Run the logic",
            "SyncDataConn::pre_commit 1",
            "SyncDataConn::pre_commit 2 failed",
            "SyncDataConn::rollback 1",
            "SyncDataConn::rollback 2",
            "SyncDataConn::rollback 3",
            "SyncDataConn::on_txn_failure 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: PreCommitFailure(errs::Err { reason = alloc::string::String \"zzz\", file = src/data_conn/_test_doubles.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"baz\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::on_txn_failure 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: PreCommitFailure(errs::Err { reason = alloc::string::String \"zzz\", file = src/data_conn/_test_doubles.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"baz\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::on_txn_failure 3",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: PreCommitFailure(errs::Err { reason = alloc::string::String \"zzz\", file = src/data_conn/_test_doubles.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"baz\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::close 3",
            "SyncDataConn::drop 3",
            "SyncDataConn::close 2",
            "SyncDataConn::drop 2",
            "SyncDataConn::close 1",
            "SyncDataConn::drop 1",
            "SyncDataSrc::close 3",
            "SyncDataSrc::drop 3",
            "SyncDataSrc::close 2",
            "SyncDataSrc::drop 2",
            "SyncDataSrc::close 1",
            "SyncDataSrc::drop 1",
        ]
    );
    #[cfg(windows)]
    assert_eq!(
        black_out_line_no_in_slice(&logger.lock().unwrap()),
        [
            "SyncDataSrc::new 1",
            "SyncDataSrc::new 2",
            "SyncDataSrc::new 3",
            "SyncDataSrc::setup 1",
            "SyncDataSrc::setup 2",
            "SyncDataSrc::setup 3",
            "SyncDataSrc::create_data_conn 1",
            "SyncDataConn::new 1",
            "SyncDataSrc::create_data_conn 2",
            "SyncDataConn::new 2",
            "SyncDataSrc::create_data_conn 3",
            "SyncDataConn::new 3",
            "Run the logic",
            "SyncDataConn::pre_commit 1",
            "SyncDataConn::pre_commit 2 failed",
            "SyncDataConn::rollback 1",
            "SyncDataConn::rollback 2",
            "SyncDataConn::rollback 3",
            "SyncDataConn::on_txn_failure 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: PreCommitFailure(errs::Err { reason = alloc::string::String \"zzz\", file = src\\data_conn\\_test_doubles.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"baz\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::on_txn_failure 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: PreCommitFailure(errs::Err { reason = alloc::string::String \"zzz\", file = src\\data_conn\\_test_doubles.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"baz\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::on_txn_failure 3",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: PreCommitFailure(errs::Err { reason = alloc::string::String \"zzz\", file = src\\data_conn\\_test_doubles.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"baz\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::close 3",
            "SyncDataConn::drop 3",
            "SyncDataConn::close 2",
            "SyncDataConn::drop 2",
            "SyncDataConn::close 1",
            "SyncDataConn::drop 1",
            "SyncDataSrc::close 3",
            "SyncDataSrc::drop 3",
            "SyncDataSrc::close 2",
            "SyncDataSrc::drop 2",
            "SyncDataSrc::close 1",
            "SyncDataSrc::drop 1",
        ]
    );
}

#[test]
fn test_txn_but_failed_to_commit() {
    let logger = Arc::new(Mutex::new(Vec::<String>::new()));

    {
        struct Abc;
        let mut runner = LogicRunner::new(DataHub::<Abc>::new());
        runner.uses("foo", SyncDataSrc::new(1, logger.clone(), Fail::None));
        runner.uses("bar", SyncDataSrc::new(2, logger.clone(), Fail::Commit));
        runner.uses("baz", SyncDataSrc::new(3, logger.clone(), Fail::None));

        if let Err(err) = runner.txn(|data| {
            let _conn1 = data.get_data_conn::<SyncDataConn>("foo")?;
            let _conn2 = data.get_data_conn::<SyncDataConn>("bar")?;
            let _conn3 = data.get_data_conn::<SyncDataConn>("baz")?;
            logger.lock().unwrap().push("Run the logic".to_string());
            Ok(())
        }) {
            match err.reason::<DataConnError>() {
                Ok(DataConnError::FailToCommitDataConn { errors }) => {
                    assert_eq!(errors.len(), 1);
                    assert_eq!(errors[0].index, 1);
                    assert_eq!(errors[0].name, "bar".into());
                    assert_eq!(errors[0].err.reason::<String>().unwrap(), "ZZZ");
                }
                _ => panic!("{err:?}"),
            }
        } else {
            panic!();
        }
    }

    #[cfg(unix)]
    assert_eq!(
        black_out_line_no_in_slice(&logger.lock().unwrap()),
        [
            "SyncDataSrc::new 1",
            "SyncDataSrc::new 2",
            "SyncDataSrc::new 3",
            "SyncDataSrc::setup 1",
            "SyncDataSrc::setup 2",
            "SyncDataSrc::setup 3",
            "SyncDataSrc::create_data_conn 1",
            "SyncDataConn::new 1",
            "SyncDataSrc::create_data_conn 2",
            "SyncDataConn::new 2",
            "SyncDataSrc::create_data_conn 3",
            "SyncDataConn::new 3",
            "Run the logic",
            "SyncDataConn::pre_commit 1",
            "SyncDataConn::pre_commit 2",
            "SyncDataConn::pre_commit 3",
            "SyncDataConn::commit 1",
            "SyncDataConn::commit 2 failed",
            "SyncDataConn::rollback 2",
            "SyncDataConn::rollback 3",
            "SyncDataConn::on_txn_failure 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByCommitted, rollback: NoneByNotRolledBack }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: CommitFailure(errs::Err { reason = alloc::string::String \"ZZZ\", file = src/data_conn/_test_doubles.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"baz\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::on_txn_failure 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByCommitted, rollback: NoneByNotRolledBack }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: CommitFailure(errs::Err { reason = alloc::string::String \"ZZZ\", file = src/data_conn/_test_doubles.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"baz\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::on_txn_failure 3",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByCommitted, rollback: NoneByNotRolledBack }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: CommitFailure(errs::Err { reason = alloc::string::String \"ZZZ\", file = src/data_conn/_test_doubles.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"baz\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::close 3",
            "SyncDataConn::drop 3",
            "SyncDataConn::close 2",
            "SyncDataConn::drop 2",
            "SyncDataConn::close 1",
            "SyncDataConn::drop 1",
            "SyncDataSrc::close 3",
            "SyncDataSrc::drop 3",
            "SyncDataSrc::close 2",
            "SyncDataSrc::drop 2",
            "SyncDataSrc::close 1",
            "SyncDataSrc::drop 1",
        ]
    );
    #[cfg(windows)]
    assert_eq!(
        black_out_line_no_in_slice(&logger.lock().unwrap()),
        [
            "SyncDataSrc::new 1",
            "SyncDataSrc::new 2",
            "SyncDataSrc::new 3",
            "SyncDataSrc::setup 1",
            "SyncDataSrc::setup 2",
            "SyncDataSrc::setup 3",
            "SyncDataSrc::create_data_conn 1",
            "SyncDataConn::new 1",
            "SyncDataSrc::create_data_conn 2",
            "SyncDataConn::new 2",
            "SyncDataSrc::create_data_conn 3",
            "SyncDataConn::new 3",
            "Run the logic",
            "SyncDataConn::pre_commit 1",
            "SyncDataConn::pre_commit 2",
            "SyncDataConn::pre_commit 3",
            "SyncDataConn::commit 1",
            "SyncDataConn::commit 2 failed",
            "SyncDataConn::rollback 2",
            "SyncDataConn::rollback 3",
            "SyncDataConn::on_txn_failure 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByCommitted, rollback: NoneByNotRolledBack }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: CommitFailure(errs::Err { reason = alloc::string::String \"ZZZ\", file = src\\data_conn\\_test_doubles.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"baz\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::on_txn_failure 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByCommitted, rollback: NoneByNotRolledBack }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: CommitFailure(errs::Err { reason = alloc::string::String \"ZZZ\", file = src\\data_conn\\_test_doubles.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"baz\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::on_txn_failure 3",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByCommitted, rollback: NoneByNotRolledBack }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: CommitFailure(errs::Err { reason = alloc::string::String \"ZZZ\", file = src\\data_conn\\_test_doubles.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"baz\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::close 3",
            "SyncDataConn::drop 3",
            "SyncDataConn::close 2",
            "SyncDataConn::drop 2",
            "SyncDataConn::close 1",
            "SyncDataConn::drop 1",
            "SyncDataSrc::close 3",
            "SyncDataSrc::drop 3",
            "SyncDataSrc::close 2",
            "SyncDataSrc::drop 2",
            "SyncDataSrc::close 1",
            "SyncDataSrc::drop 1",
        ]
    );
}

#[test]
fn test_txn_but_failed_to_post_commit() {
    let logger = Arc::new(Mutex::new(Vec::<String>::new()));

    {
        struct Abc;
        let mut runner = LogicRunner::new(DataHub::<Abc>::new());
        runner.uses("foo", SyncDataSrc::new(1, logger.clone(), Fail::None));
        runner.uses("bar", SyncDataSrc::new(2, logger.clone(), Fail::PostCommit));
        runner.uses("baz", SyncDataSrc::new(3, logger.clone(), Fail::None));

        if let Err(err) = runner.txn(|data| {
            let _conn1 = data.get_data_conn::<SyncDataConn>("foo")?;
            let _conn2 = data.get_data_conn::<SyncDataConn>("bar")?;
            let _conn3 = data.get_data_conn::<SyncDataConn>("baz")?;
            logger.lock().unwrap().push("Run the logic".to_string());
            Ok(())
        }) {
            match err.reason::<DataConnError>() {
                Ok(DataConnError::FailToPostCommitDataConn { errors }) => {
                    assert_eq!(errors.len(), 1);
                    assert_eq!(errors[0].index, 1);
                    assert_eq!(errors[0].name, "bar".into());
                    assert_eq!(errors[0].err.reason::<String>().unwrap(), "!!!");
                }
                _ => panic!("{err:?}"),
            }
        } else {
            panic!();
        }
    }

    #[cfg(unix)]
    assert_eq!(
        black_out_line_no_in_slice(&logger.lock().unwrap()),
        [
            "SyncDataSrc::new 1",
            "SyncDataSrc::new 2",
            "SyncDataSrc::new 3",
            "SyncDataSrc::setup 1",
            "SyncDataSrc::setup 2",
            "SyncDataSrc::setup 3",
            "SyncDataSrc::create_data_conn 1",
            "SyncDataConn::new 1",
            "SyncDataSrc::create_data_conn 2",
            "SyncDataConn::new 2",
            "SyncDataSrc::create_data_conn 3",
            "SyncDataConn::new 3",
            "Run the logic",
            "SyncDataConn::pre_commit 1",
            "SyncDataConn::pre_commit 2",
            "SyncDataConn::pre_commit 3",
            "SyncDataConn::commit 1",
            "SyncDataConn::commit 2",
            "SyncDataConn::commit 3",
            "SyncDataConn::post_commit 1",
            "SyncDataConn::post_commit 2 failed",
            "SyncDataConn::post_commit 3",
            "SyncDataConn::on_txn_failure 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByCommitted, rollback: NoneByNotRolledBack }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: PostCommitFailure(errs::Err { reason = alloc::string::String \"!!!\", file = src/data_conn/_test_doubles.rs, line = *** }), rollback: NoneByNotRolledBack }, TxnFailureReport { data_conn_name: \"baz\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByCommitted, rollback: NoneByNotRolledBack }]",
            "SyncDataConn::on_txn_failure 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByCommitted, rollback: NoneByNotRolledBack }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: PostCommitFailure(errs::Err { reason = alloc::string::String \"!!!\", file = src/data_conn/_test_doubles.rs, line = *** }), rollback: NoneByNotRolledBack }, TxnFailureReport { data_conn_name: \"baz\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByCommitted, rollback: NoneByNotRolledBack }]",
            "SyncDataConn::on_txn_failure 3",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByCommitted, rollback: NoneByNotRolledBack }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: PostCommitFailure(errs::Err { reason = alloc::string::String \"!!!\", file = src/data_conn/_test_doubles.rs, line = *** }), rollback: NoneByNotRolledBack }, TxnFailureReport { data_conn_name: \"baz\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByCommitted, rollback: NoneByNotRolledBack }]",
            "SyncDataConn::close 3",
            "SyncDataConn::drop 3",
            "SyncDataConn::close 2",
            "SyncDataConn::drop 2",
            "SyncDataConn::close 1",
            "SyncDataConn::drop 1",
            "SyncDataSrc::close 3",
            "SyncDataSrc::drop 3",
            "SyncDataSrc::close 2",
            "SyncDataSrc::drop 2",
            "SyncDataSrc::close 1",
            "SyncDataSrc::drop 1",
        ]
    );
    #[cfg(windows)]
    assert_eq!(
        black_out_line_no_in_slice(&logger.lock().unwrap()),
        [
            "SyncDataSrc::new 1",
            "SyncDataSrc::new 2",
            "SyncDataSrc::new 3",
            "SyncDataSrc::setup 1",
            "SyncDataSrc::setup 2",
            "SyncDataSrc::setup 3",
            "SyncDataSrc::create_data_conn 1",
            "SyncDataConn::new 1",
            "SyncDataSrc::create_data_conn 2",
            "SyncDataConn::new 2",
            "SyncDataSrc::create_data_conn 3",
            "SyncDataConn::new 3",
            "Run the logic",
            "SyncDataConn::pre_commit 1",
            "SyncDataConn::pre_commit 2",
            "SyncDataConn::pre_commit 3",
            "SyncDataConn::commit 1",
            "SyncDataConn::commit 2",
            "SyncDataConn::commit 3",
            "SyncDataConn::post_commit 1",
            "SyncDataConn::post_commit 2 failed",
            "SyncDataConn::post_commit 3",
            "SyncDataConn::on_txn_failure 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByCommitted, rollback: NoneByNotRolledBack }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: PostCommitFailure(errs::Err { reason = alloc::string::String \"!!!\", file = src\\data_conn\\_test_doubles.rs, line = *** }), rollback: NoneByNotRolledBack }, TxnFailureReport { data_conn_name: \"baz\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByCommitted, rollback: NoneByNotRolledBack }]",
            "SyncDataConn::on_txn_failure 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByCommitted, rollback: NoneByNotRolledBack }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: PostCommitFailure(errs::Err { reason = alloc::string::String \"!!!\", file = src\\data_conn\\_test_doubles.rs, line = *** }), rollback: NoneByNotRolledBack }, TxnFailureReport { data_conn_name: \"baz\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByCommitted, rollback: NoneByNotRolledBack }]",
            "SyncDataConn::on_txn_failure 3",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByCommitted, rollback: NoneByNotRolledBack }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: PostCommitFailure(errs::Err { reason = alloc::string::String \"!!!\", file = src\\data_conn\\_test_doubles.rs, line = *** }), rollback: NoneByNotRolledBack }, TxnFailureReport { data_conn_name: \"baz\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByCommitted, rollback: NoneByNotRolledBack }]",
            "SyncDataConn::close 3",
            "SyncDataConn::drop 3",
            "SyncDataConn::close 2",
            "SyncDataConn::drop 2",
            "SyncDataConn::close 1",
            "SyncDataConn::drop 1",
            "SyncDataSrc::close 3",
            "SyncDataSrc::drop 3",
            "SyncDataSrc::close 2",
            "SyncDataSrc::drop 2",
            "SyncDataSrc::close 1",
            "SyncDataSrc::drop 1",
        ]
    );
}

#[test]
fn test_txn_but_failed_to_rollback() {
    let logger = Arc::new(Mutex::new(Vec::<String>::new()));

    {
        struct Abc;
        let mut runner = LogicRunner::new(DataHub::<Abc>::new());
        runner.uses("foo", SyncDataSrc::new(1, logger.clone(), Fail::None));
        runner.uses("bar", SyncDataSrc::new(2, logger.clone(), Fail::Rollback));
        runner.uses("baz", SyncDataSrc::new(3, logger.clone(), Fail::None));

        if let Err(err) = runner.txn(|data| {
            let _conn1 = data.get_data_conn::<SyncDataConn>("foo")?;
            let _conn2 = data.get_data_conn::<SyncDataConn>("bar")?;
            let _conn3 = data.get_data_conn::<SyncDataConn>("baz")?;
            logger
                .lock()
                .unwrap()
                .push("Run the logic but failed".to_string());
            Err(errs::Err::new("fail".to_string()))
        }) {
            match err.reason::<DataHubError>() {
                Ok(DataHubError::FailToRunLogic { errors }) => {
                    assert_eq!(errors.len(), 1);
                    assert_eq!(errors[0].index, 0);
                    assert_eq!(errors[0].name, "LogicRunner#txn(logic)".into());
                    assert_eq!(errors[0].err.reason::<String>().unwrap(), "fail");
                }
                _ => panic!(),
            }
        } else {
            panic!();
        }
    }

    #[cfg(unix)]
    assert_eq!(
        black_out_line_no_in_slice(&logger.lock().unwrap()),
        [
            "SyncDataSrc::new 1",
            "SyncDataSrc::new 2",
            "SyncDataSrc::new 3",
            "SyncDataSrc::setup 1",
            "SyncDataSrc::setup 2",
            "SyncDataSrc::setup 3",
            "SyncDataSrc::create_data_conn 1",
            "SyncDataConn::new 1",
            "SyncDataSrc::create_data_conn 2",
            "SyncDataConn::new 2",
            "SyncDataSrc::create_data_conn 3",
            "SyncDataConn::new 3",
            "Run the logic but failed",
            "SyncDataConn::rollback 1",
            "SyncDataConn::rollback 2 failed",
            "SyncDataConn::rollback 3",
            "SyncDataConn::on_txn_failure 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = alloc::string::String \"fail\", file = src/logic_runner/_test_txn.rs, line = *** } }] }, file = src/logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = alloc::string::String \"fail\", file = src/logic_runner/_test_txn.rs, line = *** } }] }, file = src/logic_runner.rs, line = *** }), rollback: RollbackFailure(errs::Err { reason = alloc::string::String \"???\", file = src/data_conn/_test_doubles.rs, line = *** }) }, TxnFailureReport { data_conn_name: \"baz\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = alloc::string::String \"fail\", file = src/logic_runner/_test_txn.rs, line = *** } }] }, file = src/logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::on_txn_failure 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = alloc::string::String \"fail\", file = src/logic_runner/_test_txn.rs, line = *** } }] }, file = src/logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = alloc::string::String \"fail\", file = src/logic_runner/_test_txn.rs, line = *** } }] }, file = src/logic_runner.rs, line = *** }), rollback: RollbackFailure(errs::Err { reason = alloc::string::String \"???\", file = src/data_conn/_test_doubles.rs, line = *** }) }, TxnFailureReport { data_conn_name: \"baz\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = alloc::string::String \"fail\", file = src/logic_runner/_test_txn.rs, line = *** } }] }, file = src/logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::on_txn_failure 3",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = alloc::string::String \"fail\", file = src/logic_runner/_test_txn.rs, line = *** } }] }, file = src/logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = alloc::string::String \"fail\", file = src/logic_runner/_test_txn.rs, line = *** } }] }, file = src/logic_runner.rs, line = *** }), rollback: RollbackFailure(errs::Err { reason = alloc::string::String \"???\", file = src/data_conn/_test_doubles.rs, line = *** }) }, TxnFailureReport { data_conn_name: \"baz\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = alloc::string::String \"fail\", file = src/logic_runner/_test_txn.rs, line = *** } }] }, file = src/logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::close 3",
            "SyncDataConn::drop 3",
            "SyncDataConn::close 2",
            "SyncDataConn::drop 2",
            "SyncDataConn::close 1",
            "SyncDataConn::drop 1",
            "SyncDataSrc::close 3",
            "SyncDataSrc::drop 3",
            "SyncDataSrc::close 2",
            "SyncDataSrc::drop 2",
            "SyncDataSrc::close 1",
            "SyncDataSrc::drop 1",
        ]
    );
    #[cfg(windows)]
    assert_eq!(
        black_out_line_no_in_slice(&logger.lock().unwrap()),
        [
            "SyncDataSrc::new 1",
            "SyncDataSrc::new 2",
            "SyncDataSrc::new 3",
            "SyncDataSrc::setup 1",
            "SyncDataSrc::setup 2",
            "SyncDataSrc::setup 3",
            "SyncDataSrc::create_data_conn 1",
            "SyncDataConn::new 1",
            "SyncDataSrc::create_data_conn 2",
            "SyncDataConn::new 2",
            "SyncDataSrc::create_data_conn 3",
            "SyncDataConn::new 3",
            "Run the logic but failed",
            "SyncDataConn::rollback 1",
            "SyncDataConn::rollback 2 failed",
            "SyncDataConn::rollback 3",
            "SyncDataConn::on_txn_failure 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = alloc::string::String \"fail\", file = src\\logic_runner\\_test_txn.rs, line = *** } }] }, file = src\\logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = alloc::string::String \"fail\", file = src\\logic_runner\\_test_txn.rs, line = *** } }] }, file = src\\logic_runner.rs, line = *** }), rollback: RollbackFailure(errs::Err { reason = alloc::string::String \"???\", file = src\\data_conn\\_test_doubles.rs, line = *** }) }, TxnFailureReport { data_conn_name: \"baz\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = alloc::string::String \"fail\", file = src\\logic_runner\\_test_txn.rs, line = *** } }] }, file = src\\logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::on_txn_failure 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = alloc::string::String \"fail\", file = src\\logic_runner\\_test_txn.rs, line = *** } }] }, file = src\\logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = alloc::string::String \"fail\", file = src\\logic_runner\\_test_txn.rs, line = *** } }] }, file = src\\logic_runner.rs, line = *** }), rollback: RollbackFailure(errs::Err { reason = alloc::string::String \"???\", file = src\\data_conn\\_test_doubles.rs, line = *** }) }, TxnFailureReport { data_conn_name: \"baz\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = alloc::string::String \"fail\", file = src\\logic_runner\\_test_txn.rs, line = *** } }] }, file = src\\logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::on_txn_failure 3",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = alloc::string::String \"fail\", file = src\\logic_runner\\_test_txn.rs, line = *** } }] }, file = src\\logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = alloc::string::String \"fail\", file = src\\logic_runner\\_test_txn.rs, line = *** } }] }, file = src\\logic_runner.rs, line = *** }), rollback: RollbackFailure(errs::Err { reason = alloc::string::String \"???\", file = src\\data_conn\\_test_doubles.rs, line = *** }) }, TxnFailureReport { data_conn_name: \"baz\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = alloc::string::String \"fail\", file = src\\logic_runner\\_test_txn.rs, line = *** } }] }, file = src\\logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::close 3",
            "SyncDataConn::drop 3",
            "SyncDataConn::close 2",
            "SyncDataConn::drop 2",
            "SyncDataConn::close 1",
            "SyncDataConn::drop 1",
            "SyncDataSrc::close 3",
            "SyncDataSrc::drop 3",
            "SyncDataSrc::close 2",
            "SyncDataSrc::drop 2",
            "SyncDataSrc::close 1",
            "SyncDataSrc::drop 1",
        ]
    );
}

#[test]
fn test_txn_with_commit_order() {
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

        assert!(runner
            .txn(|data| {
                let _conn1 = data.get_data_conn::<SyncDataConn>("foo")?;
                let _conn2 = data.get_data_conn::<SyncDataConn>("bar")?;
                logger.lock().unwrap().push("Run the logic".to_string());
                Ok(())
            })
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
            "SyncDataSrc::setup 1",
            "SyncDataSrc::setup 2",
            "SyncDataSrc::create_data_conn 1",
            "SyncDataConn::new 1",
            "SyncDataSrc::create_data_conn 2",
            "SyncDataConn::new 2",
            "Run the logic",
            "SyncDataConn::pre_commit 2",
            "SyncDataConn::pre_commit 1",
            "SyncDataConn::commit 2",
            "SyncDataConn::commit 1",
            "SyncDataConn::post_commit 2",
            "SyncDataConn::post_commit 1",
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
