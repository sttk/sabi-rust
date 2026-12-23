use crate::_test_utils::black_out_line_no_in_slice;
use crate::data_conn::_test_doubles::*;
use crate::data_src::_test_doubles::*;
use crate::{DataAcc, DataHub, LogicRunner};

use std::panic;
use std::sync::{Arc, Mutex};

#[test]
fn test_run_logic_panic() {
    let logger = Arc::new(Mutex::new(Vec::<String>::new()));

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

    match panic::catch_unwind(panic::AssertUnwindSafe(|| {
        runner.run(|data| {
            let _conn1 = data.get_data_conn::<SyncDataConn>("foo")?;
            let _conn2 = data.get_data_conn::<SyncDataConn>("bar")?;
            logger
                .lock()
                .unwrap()
                .push("Run the logic but panicked".to_string());
            panic!("run logic panic");
        })
    })) {
        Err(payload) => {
            assert_eq!(*payload.downcast::<&str>().unwrap(), "run logic panic");
        }
        _ => panic!(),
    }

    assert_eq!(runner.hub.run.local_data_src_manager.vec_unready.len(), 0);
    assert_eq!(runner.hub.run.local_data_src_manager.vec_ready.len(), 0);
    assert_eq!(runner.hub.run.local_data_src_manager.local, true);
    assert_eq!(runner.hub.run.data_src_map.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.vec.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.index_map.len(), 0);
    assert_eq!(runner.hub.run.fixed, true);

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
            "Run the logic but panicked",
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
fn test_run_close_panic() {
    let logger = Arc::new(Mutex::new(Vec::<String>::new()));

    struct Abc;
    let mut runner = LogicRunner::new(DataHub::<Abc>::new());

    runner.uses("foo", SyncDataSrc::new(1, logger.clone(), Fail::None));
    runner.uses(
        "bar",
        SyncDataSrc::new(2, logger.clone(), Fail::ClosePanicked),
    );

    assert_eq!(runner.hub.run.local_data_src_manager.vec_unready.len(), 2);
    assert_eq!(runner.hub.run.local_data_src_manager.vec_ready.len(), 0);
    assert_eq!(runner.hub.run.local_data_src_manager.local, true);
    assert_eq!(runner.hub.run.data_src_map.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.vec.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.index_map.len(), 0);
    assert_eq!(runner.hub.run.fixed, false);

    match panic::catch_unwind(panic::AssertUnwindSafe(|| {
        runner.run(|data| {
            let _conn1 = data.get_data_conn::<SyncDataConn>("foo")?;
            let _conn2 = data.get_data_conn::<SyncDataConn>("bar")?;
            logger.lock().unwrap().push("Run the logic".to_string());
            Ok(())
        })
    })) {
        Err(payload) => {
            assert_eq!(*payload.downcast::<&str>().unwrap(), "close panicked");
        }
        _ => panic!(),
    }

    assert_eq!(runner.hub.run.local_data_src_manager.vec_unready.len(), 0);
    assert_eq!(runner.hub.run.local_data_src_manager.vec_ready.len(), 0);
    assert_eq!(runner.hub.run.local_data_src_manager.local, true);
    assert_eq!(runner.hub.run.data_src_map.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.vec.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.index_map.len(), 0);
    assert_eq!(runner.hub.run.fixed, true);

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
            "SyncDataConn::close 2 panicked",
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
fn test_txn_logic_panic() {
    let logger = Arc::new(Mutex::new(Vec::<String>::new()));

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

    match panic::catch_unwind(panic::AssertUnwindSafe(|| {
        runner.txn(|data| {
            let _conn1 = data.get_data_conn::<SyncDataConn>("foo")?;
            let _conn2 = data.get_data_conn::<SyncDataConn>("bar")?;
            logger
                .lock()
                .unwrap()
                .push("Run the logic but panicked".to_string());
            panic!("run logic panic");
        })
    })) {
        Err(payload) => {
            assert_eq!(*payload.downcast::<&str>().unwrap(), "run logic panic");
        }
        _ => panic!(),
    }

    assert_eq!(runner.hub.run.local_data_src_manager.vec_unready.len(), 0);
    assert_eq!(runner.hub.run.local_data_src_manager.vec_ready.len(), 0);
    assert_eq!(runner.hub.run.local_data_src_manager.local, true);
    assert_eq!(runner.hub.run.data_src_map.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.vec.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.index_map.len(), 0);
    assert_eq!(runner.hub.run.fixed, true);

    #[cfg(unix)]
    assert_eq!(
        black_out_line_no_in_slice(&logger.lock().unwrap()),
        &[
            "SyncDataSrc::new 1",
            "SyncDataSrc::new 2",
            "SyncDataSrc::setup 1",
            "SyncDataSrc::setup 2",
            "SyncDataSrc::create_data_conn 1",
            "SyncDataConn::new 1",
            "SyncDataSrc::create_data_conn 2",
            "SyncDataConn::new 2",
            "Run the logic but panicked",
            "SyncDataConn::rollback 1",
            "SyncDataConn::rollback 2",
            "SyncDataConn::on_txn_failure 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = sabi::data_hub::DataHubError PanicInLogic(\"run logic panic\"), file = src/logic_runner.rs, line = *** } }] }, file = src/logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = sabi::data_hub::DataHubError PanicInLogic(\"run logic panic\"), file = src/logic_runner.rs, line = *** } }] }, file = src/logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::on_txn_failure 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = sabi::data_hub::DataHubError PanicInLogic(\"run logic panic\"), file = src/logic_runner.rs, line = *** } }] }, file = src/logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = sabi::data_hub::DataHubError PanicInLogic(\"run logic panic\"), file = src/logic_runner.rs, line = *** } }] }, file = src/logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }]",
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
            "SyncDataSrc::setup 1",
            "SyncDataSrc::setup 2",
            "SyncDataSrc::create_data_conn 1",
            "SyncDataConn::new 1",
            "SyncDataSrc::create_data_conn 2",
            "SyncDataConn::new 2",
            "Run the logic but panicked",
            "SyncDataConn::rollback 1",
            "SyncDataConn::rollback 2",
            "SyncDataConn::on_txn_failure 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = sabi::data_hub::DataHubError PanicInLogic(\"run logic panic\"), file = src\\logic_runner.rs, line = *** } }] }, file = src\\logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = sabi::data_hub::DataHubError PanicInLogic(\"run logic panic\"), file = src\\logic_runner.rs, line = *** } }] }, file = src\\logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::on_txn_failure 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = sabi::data_hub::DataHubError PanicInLogic(\"run logic panic\"), file = src\\logic_runner.rs, line = *** } }] }, file = src\\logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = sabi::data_hub::DataHubError PanicInLogic(\"run logic panic\"), file = src\\logic_runner.rs, line = *** } }] }, file = src\\logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }]",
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
fn test_pre_commit_panic() {
    let logger = Arc::new(Mutex::new(Vec::<String>::new()));

    struct Abc;
    let mut runner = LogicRunner::new(DataHub::<Abc>::new());

    runner.uses(
        "foo",
        SyncDataSrc::new(1, logger.clone(), Fail::PreCommitPanicked),
    );
    runner.uses("bar", SyncDataSrc::new(2, logger.clone(), Fail::None));

    assert_eq!(runner.hub.run.local_data_src_manager.vec_unready.len(), 2);
    assert_eq!(runner.hub.run.local_data_src_manager.vec_ready.len(), 0);
    assert_eq!(runner.hub.run.local_data_src_manager.local, true);
    assert_eq!(runner.hub.run.data_src_map.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.vec.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.index_map.len(), 0);
    assert_eq!(runner.hub.run.fixed, false);

    match panic::catch_unwind(panic::AssertUnwindSafe(|| {
        runner.txn(|data| {
            let _conn1 = data.get_data_conn::<SyncDataConn>("foo")?;
            let _conn2 = data.get_data_conn::<SyncDataConn>("bar")?;
            logger.lock().unwrap().push("Run the logic".to_string());
            Ok(())
        })
    })) {
        Err(payload) => {
            assert_eq!(*payload.downcast::<&str>().unwrap(), "pre_commit panicked");
        }
        _ => panic!(),
    }

    assert_eq!(runner.hub.run.local_data_src_manager.vec_unready.len(), 0);
    assert_eq!(runner.hub.run.local_data_src_manager.vec_ready.len(), 0);
    assert_eq!(runner.hub.run.local_data_src_manager.local, true);
    assert_eq!(runner.hub.run.data_src_map.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.vec.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.index_map.len(), 0);
    assert_eq!(runner.hub.run.fixed, true);

    #[cfg(unix)]
    assert_eq!(
        black_out_line_no_in_slice(&logger.lock().unwrap()),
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
            "SyncDataConn::pre_commit 1 panicked",
            "SyncDataConn::rollback 1",
            "SyncDataConn::rollback 2",
            "SyncDataConn::on_txn_failure 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: PreCommitFailure(errs::Err { reason = sabi::data_conn::DataConnError PanicInPreCommit(\"pre_commit panicked\"), file = src/data_conn.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::on_txn_failure 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: PreCommitFailure(errs::Err { reason = sabi::data_conn::DataConnError PanicInPreCommit(\"pre_commit panicked\"), file = src/data_conn.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }]",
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
            "SyncDataSrc::setup 1",
            "SyncDataSrc::setup 2",
            "SyncDataSrc::create_data_conn 1",
            "SyncDataConn::new 1",
            "SyncDataSrc::create_data_conn 2",
            "SyncDataConn::new 2",
            "Run the logic",
            "SyncDataConn::pre_commit 1 panicked",
            "SyncDataConn::rollback 1",
            "SyncDataConn::rollback 2",
            "SyncDataConn::on_txn_failure 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: PreCommitFailure(errs::Err { reason = sabi::data_conn::DataConnError PanicInPreCommit(\"pre_commit panicked\"), file = src\\data_conn.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::on_txn_failure 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: PreCommitFailure(errs::Err { reason = sabi::data_conn::DataConnError PanicInPreCommit(\"pre_commit panicked\"), file = src\\data_conn.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }]",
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
fn test_is_committed_in_commit_panic() {
    let logger = Arc::new(Mutex::new(Vec::<String>::new()));

    struct Abc;
    let mut runner = LogicRunner::new(DataHub::<Abc>::new());

    runner.uses(
        "foo",
        SyncDataSrc::new(1, logger.clone(), Fail::IsCommittedPanicked),
    );
    runner.uses("bar", SyncDataSrc::new(2, logger.clone(), Fail::None));

    assert_eq!(runner.hub.run.local_data_src_manager.vec_unready.len(), 2);
    assert_eq!(runner.hub.run.local_data_src_manager.vec_ready.len(), 0);
    assert_eq!(runner.hub.run.local_data_src_manager.local, true);
    assert_eq!(runner.hub.run.data_src_map.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.vec.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.index_map.len(), 0);
    assert_eq!(runner.hub.run.fixed, false);

    match panic::catch_unwind(panic::AssertUnwindSafe(|| {
        runner.txn(|data| {
            let _conn1 = data.get_data_conn::<SyncDataConn>("foo")?;
            let _conn2 = data.get_data_conn::<SyncDataConn>("bar")?;
            logger.lock().unwrap().push("Run the logic".to_string());
            Ok(())
        })
    })) {
        Err(payload) => {
            assert_eq!(
                *payload.downcast::<&str>().unwrap(),
                "is_committed panicked"
            );
        }
        _ => panic!(),
    }

    assert_eq!(runner.hub.run.local_data_src_manager.vec_unready.len(), 0);
    assert_eq!(runner.hub.run.local_data_src_manager.vec_ready.len(), 0);
    assert_eq!(runner.hub.run.local_data_src_manager.local, true);
    assert_eq!(runner.hub.run.data_src_map.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.vec.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.index_map.len(), 0);
    assert_eq!(runner.hub.run.fixed, true);

    #[cfg(unix)]
    assert_eq!(
        black_out_line_no_in_slice(&logger.lock().unwrap()),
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
            "SyncDataConn::rollback 1",
            "SyncDataConn::rollback 2",
            "SyncDataConn::on_txn_failure 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: CommitFailure(errs::Err { reason = sabi::data_conn::DataConnError PanicInIsCommitted(\"is_committed panicked\"), file = src/data_conn.rs, line = *** }), rollback: NoneByRolledBack(Err(errs::Err { reason = sabi::data_conn::DataConnError PanicInIsCommitted(\"is_committed panicked\"), file = src/data_conn.rs, line = *** })) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::on_txn_failure 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: CommitFailure(errs::Err { reason = sabi::data_conn::DataConnError PanicInIsCommitted(\"is_committed panicked\"), file = src/data_conn.rs, line = *** }), rollback: NoneByRolledBack(Err(errs::Err { reason = sabi::data_conn::DataConnError PanicInIsCommitted(\"is_committed panicked\"), file = src/data_conn.rs, line = *** })) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }]",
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
            "SyncDataSrc::setup 1",
            "SyncDataSrc::setup 2",
            "SyncDataSrc::create_data_conn 1",
            "SyncDataConn::new 1",
            "SyncDataSrc::create_data_conn 2",
            "SyncDataConn::new 2",
            "Run the logic",
            "SyncDataConn::pre_commit 1",
            "SyncDataConn::pre_commit 2",
            "SyncDataConn::rollback 1",
            "SyncDataConn::rollback 2",
            "SyncDataConn::on_txn_failure 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: CommitFailure(errs::Err { reason = sabi::data_conn::DataConnError PanicInIsCommitted(\"is_committed panicked\"), file = src\\data_conn.rs, line = *** }), rollback: NoneByRolledBack(Err(errs::Err { reason = sabi::data_conn::DataConnError PanicInIsCommitted(\"is_committed panicked\"), file = src\\data_conn.rs, line = *** })) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::on_txn_failure 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: CommitFailure(errs::Err { reason = sabi::data_conn::DataConnError PanicInIsCommitted(\"is_committed panicked\"), file = src\\data_conn.rs, line = *** }), rollback: NoneByRolledBack(Err(errs::Err { reason = sabi::data_conn::DataConnError PanicInIsCommitted(\"is_committed panicked\"), file = src\\data_conn.rs, line = *** })) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }]",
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
fn test_commit_panic() {
    let logger = Arc::new(Mutex::new(Vec::<String>::new()));

    struct Abc;
    let mut runner = LogicRunner::new(DataHub::<Abc>::new());

    runner.uses(
        "foo",
        SyncDataSrc::new(1, logger.clone(), Fail::CommitPanicked),
    );
    runner.uses("bar", SyncDataSrc::new(2, logger.clone(), Fail::None));

    assert_eq!(runner.hub.run.local_data_src_manager.vec_unready.len(), 2);
    assert_eq!(runner.hub.run.local_data_src_manager.vec_ready.len(), 0);
    assert_eq!(runner.hub.run.local_data_src_manager.local, true);
    assert_eq!(runner.hub.run.data_src_map.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.vec.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.index_map.len(), 0);
    assert_eq!(runner.hub.run.fixed, false);

    match panic::catch_unwind(panic::AssertUnwindSafe(|| {
        runner.txn(|data| {
            let _conn1 = data.get_data_conn::<SyncDataConn>("foo")?;
            let _conn2 = data.get_data_conn::<SyncDataConn>("bar")?;
            logger.lock().unwrap().push("Run the logic".to_string());
            Ok(())
        })
    })) {
        Err(payload) => {
            assert_eq!(*payload.downcast::<&str>().unwrap(), "commit panicked");
        }
        _ => panic!(),
    }

    assert_eq!(runner.hub.run.local_data_src_manager.vec_unready.len(), 0);
    assert_eq!(runner.hub.run.local_data_src_manager.vec_ready.len(), 0);
    assert_eq!(runner.hub.run.local_data_src_manager.local, true);
    assert_eq!(runner.hub.run.data_src_map.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.vec.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.index_map.len(), 0);
    assert_eq!(runner.hub.run.fixed, true);

    #[cfg(unix)]
    assert_eq!(
        black_out_line_no_in_slice(&logger.lock().unwrap()),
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
            "SyncDataConn::commit 1 panicked",
            "SyncDataConn::rollback 1",
            "SyncDataConn::rollback 2",
            "SyncDataConn::on_txn_failure 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: CommitFailure(errs::Err { reason = sabi::data_conn::DataConnError PanicInCommit(\"commit panicked\"), file = src/data_conn.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::on_txn_failure 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: CommitFailure(errs::Err { reason = sabi::data_conn::DataConnError PanicInCommit(\"commit panicked\"), file = src/data_conn.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }]",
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
            "SyncDataSrc::setup 1",
            "SyncDataSrc::setup 2",
            "SyncDataSrc::create_data_conn 1",
            "SyncDataConn::new 1",
            "SyncDataSrc::create_data_conn 2",
            "SyncDataConn::new 2",
            "Run the logic",
            "SyncDataConn::pre_commit 1",
            "SyncDataConn::pre_commit 2",
            "SyncDataConn::commit 1 panicked",
            "SyncDataConn::rollback 1",
            "SyncDataConn::rollback 2",
            "SyncDataConn::on_txn_failure 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: CommitFailure(errs::Err { reason = sabi::data_conn::DataConnError PanicInCommit(\"commit panicked\"), file = src\\data_conn.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::on_txn_failure 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: CommitFailure(errs::Err { reason = sabi::data_conn::DataConnError PanicInCommit(\"commit panicked\"), file = src\\data_conn.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack(Ok(())) }]",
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
fn test_post_commit_panic() {
    let logger = Arc::new(Mutex::new(Vec::<String>::new()));

    struct Abc;
    let mut runner = LogicRunner::new(DataHub::<Abc>::new());

    runner.uses(
        "foo",
        SyncDataSrc::new(1, logger.clone(), Fail::PostCommitPanicked),
    );
    runner.uses("bar", SyncDataSrc::new(2, logger.clone(), Fail::None));

    assert_eq!(runner.hub.run.local_data_src_manager.vec_unready.len(), 2);
    assert_eq!(runner.hub.run.local_data_src_manager.vec_ready.len(), 0);
    assert_eq!(runner.hub.run.local_data_src_manager.local, true);
    assert_eq!(runner.hub.run.data_src_map.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.vec.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.index_map.len(), 0);
    assert_eq!(runner.hub.run.fixed, false);

    match panic::catch_unwind(panic::AssertUnwindSafe(|| {
        runner.txn(|data| {
            let _conn1 = data.get_data_conn::<SyncDataConn>("foo")?;
            let _conn2 = data.get_data_conn::<SyncDataConn>("bar")?;
            logger.lock().unwrap().push("Run the logic".to_string());
            Ok(())
        })
    })) {
        Err(payload) => {
            assert_eq!(*payload.downcast::<&str>().unwrap(), "post_commit panicked");
        }
        _ => panic!(),
    }

    assert_eq!(runner.hub.run.local_data_src_manager.vec_unready.len(), 0);
    assert_eq!(runner.hub.run.local_data_src_manager.vec_ready.len(), 0);
    assert_eq!(runner.hub.run.local_data_src_manager.local, true);
    assert_eq!(runner.hub.run.data_src_map.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.vec.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.index_map.len(), 0);
    assert_eq!(runner.hub.run.fixed, true);

    #[cfg(unix)]
    assert_eq!(
        black_out_line_no_in_slice(&logger.lock().unwrap()),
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
            "SyncDataConn::post_commit 1 panicked",
            "SyncDataConn::post_commit 2",
            "SyncDataConn::on_txn_failure 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: PostCommitFailure(errs::Err { reason = sabi::data_conn::DataConnError PanicInPostCommit(\"post_commit panicked\"), file = src/data_conn.rs, line = *** }), rollback: NoneByNotRolledBack }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByCommitted, rollback: NoneByNotRolledBack }]",
            "SyncDataConn::on_txn_failure 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: PostCommitFailure(errs::Err { reason = sabi::data_conn::DataConnError PanicInPostCommit(\"post_commit panicked\"), file = src/data_conn.rs, line = *** }), rollback: NoneByNotRolledBack }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByCommitted, rollback: NoneByNotRolledBack }]",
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
            "SyncDataConn::post_commit 1 panicked",
            "SyncDataConn::post_commit 2",
            "SyncDataConn::on_txn_failure 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: PostCommitFailure(errs::Err { reason = sabi::data_conn::DataConnError PanicInPostCommit(\"post_commit panicked\"), file = src\\data_conn.rs, line = *** }), rollback: NoneByNotRolledBack }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByCommitted, rollback: NoneByNotRolledBack }]",
            "SyncDataConn::on_txn_failure 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: PostCommitFailure(errs::Err { reason = sabi::data_conn::DataConnError PanicInPostCommit(\"post_commit panicked\"), file = src\\data_conn.rs, line = *** }), rollback: NoneByNotRolledBack }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: NoneByCommitted, rollback: NoneByNotRolledBack }]",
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
fn test_rollback_panic() {
    let logger = Arc::new(Mutex::new(Vec::<String>::new()));

    struct Abc;
    let mut runner = LogicRunner::new(DataHub::<Abc>::new());

    runner.uses(
        "foo",
        SyncDataSrc::new(1, logger.clone(), Fail::RollbackPanicked),
    );
    runner.uses(
        "bar",
        SyncDataSrc::new(2, logger.clone(), Fail::RollbackPanicked),
    );

    assert_eq!(runner.hub.run.local_data_src_manager.vec_unready.len(), 2);
    assert_eq!(runner.hub.run.local_data_src_manager.vec_ready.len(), 0);
    assert_eq!(runner.hub.run.local_data_src_manager.local, true);
    assert_eq!(runner.hub.run.data_src_map.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.vec.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.index_map.len(), 0);
    assert_eq!(runner.hub.run.fixed, false);

    match panic::catch_unwind(panic::AssertUnwindSafe(|| {
        runner.txn(|data| {
            let _conn1 = data.get_data_conn::<SyncDataConn>("foo")?;
            let _conn2 = data.get_data_conn::<SyncDataConn>("bar")?;
            logger
                .lock()
                .unwrap()
                .push("Run the logic but error".to_string());
            Err(errs::Err::new("run logic error"))
        })
    })) {
        Err(payload) => {
            assert_eq!(*payload.downcast::<&str>().unwrap(), "rollback panicked");
        }
        _ => panic!(),
    }

    assert_eq!(runner.hub.run.local_data_src_manager.vec_unready.len(), 0);
    assert_eq!(runner.hub.run.local_data_src_manager.vec_ready.len(), 0);
    assert_eq!(runner.hub.run.local_data_src_manager.local, true);
    assert_eq!(runner.hub.run.data_src_map.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.vec.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.index_map.len(), 0);
    assert_eq!(runner.hub.run.fixed, true);

    #[cfg(unix)]
    assert_eq!(
        black_out_line_no_in_slice(&logger.lock().unwrap()),
        &[
            "SyncDataSrc::new 1",
            "SyncDataSrc::new 2",
            "SyncDataSrc::setup 1",
            "SyncDataSrc::setup 2",
            "SyncDataSrc::create_data_conn 1",
            "SyncDataConn::new 1",
            "SyncDataSrc::create_data_conn 2",
            "SyncDataConn::new 2",
            "Run the logic but error",
            "SyncDataConn::rollback 1 panicked",
            "SyncDataConn::rollback 2 panicked",
            "SyncDataConn::on_txn_failure 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = &str \"run logic error\", file = src/logic_runner/_test_panic.rs, line = *** } }] }, file = src/logic_runner.rs, line = *** }), rollback: RollbackFailure(errs::Err { reason = sabi::data_conn::DataConnError PanicInRollback(\"rollback panicked\"), file = src/data_conn.rs, line = *** }) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = &str \"run logic error\", file = src/logic_runner/_test_panic.rs, line = *** } }] }, file = src/logic_runner.rs, line = *** }), rollback: RollbackFailure(errs::Err { reason = sabi::data_conn::DataConnError PanicInRollback(\"rollback panicked\"), file = src/data_conn.rs, line = *** }) }]",
            "SyncDataConn::on_txn_failure 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = &str \"run logic error\", file = src/logic_runner/_test_panic.rs, line = *** } }] }, file = src/logic_runner.rs, line = *** }), rollback: RollbackFailure(errs::Err { reason = sabi::data_conn::DataConnError PanicInRollback(\"rollback panicked\"), file = src/data_conn.rs, line = *** }) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = &str \"run logic error\", file = src/logic_runner/_test_panic.rs, line = *** } }] }, file = src/logic_runner.rs, line = *** }), rollback: RollbackFailure(errs::Err { reason = sabi::data_conn::DataConnError PanicInRollback(\"rollback panicked\"), file = src/data_conn.rs, line = *** }) }]",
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
            "SyncDataSrc::setup 1",
            "SyncDataSrc::setup 2",
            "SyncDataSrc::create_data_conn 1",
            "SyncDataConn::new 1",
            "SyncDataSrc::create_data_conn 2",
            "SyncDataConn::new 2",
            "Run the logic but error",
            "SyncDataConn::rollback 1 panicked",
            "SyncDataConn::rollback 2 panicked",
            "SyncDataConn::on_txn_failure 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = &str \"run logic error\", file = src\\logic_runner\\_test_panic.rs, line = *** } }] }, file = src\\logic_runner.rs, line = *** }), rollback: RollbackFailure(errs::Err { reason = sabi::data_conn::DataConnError PanicInRollback(\"rollback panicked\"), file = src\\data_conn.rs, line = *** }) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = &str \"run logic error\", file = src\\logic_runner\\_test_panic.rs, line = *** } }] }, file = src\\logic_runner.rs, line = *** }), rollback: RollbackFailure(errs::Err { reason = sabi::data_conn::DataConnError PanicInRollback(\"rollback panicked\"), file = src\\data_conn.rs, line = *** }) }]",
            "SyncDataConn::on_txn_failure 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = &str \"run logic error\", file = src\\logic_runner\\_test_panic.rs, line = *** } }] }, file = src\\logic_runner.rs, line = *** }), rollback: RollbackFailure(errs::Err { reason = sabi::data_conn::DataConnError PanicInRollback(\"rollback panicked\"), file = src\\data_conn.rs, line = *** }) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = &str \"run logic error\", file = src\\logic_runner\\_test_panic.rs, line = *** } }] }, file = src\\logic_runner.rs, line = *** }), rollback: RollbackFailure(errs::Err { reason = sabi::data_conn::DataConnError PanicInRollback(\"rollback panicked\"), file = src\\data_conn.rs, line = *** }) }]",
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
fn test_is_committed_in_rollback_panic() {
    let logger = Arc::new(Mutex::new(Vec::<String>::new()));

    struct Abc;
    let mut runner = LogicRunner::new(DataHub::<Abc>::new());

    runner.uses(
        "foo",
        SyncDataSrc::new(1, logger.clone(), Fail::IsCommittedPanicked),
    );
    runner.uses("bar", SyncDataSrc::new(2, logger.clone(), Fail::None));

    assert_eq!(runner.hub.run.local_data_src_manager.vec_unready.len(), 2);
    assert_eq!(runner.hub.run.local_data_src_manager.vec_ready.len(), 0);
    assert_eq!(runner.hub.run.local_data_src_manager.local, true);
    assert_eq!(runner.hub.run.data_src_map.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.vec.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.index_map.len(), 0);
    assert_eq!(runner.hub.run.fixed, false);

    match panic::catch_unwind(panic::AssertUnwindSafe(|| {
        runner.txn(|data| {
            let _conn1 = data.get_data_conn::<SyncDataConn>("foo")?;
            let _conn2 = data.get_data_conn::<SyncDataConn>("bar")?;
            logger
                .lock()
                .unwrap()
                .push("Run the logic but failed".to_string());
            Err(errs::Err::new("logic failed"))
        })
    })) {
        Err(payload) => {
            assert_eq!(
                *payload.downcast::<&str>().unwrap(),
                "is_committed panicked"
            );
        }
        _ => panic!(),
    }

    assert_eq!(runner.hub.run.local_data_src_manager.vec_unready.len(), 0);
    assert_eq!(runner.hub.run.local_data_src_manager.vec_ready.len(), 0);
    assert_eq!(runner.hub.run.local_data_src_manager.local, true);
    assert_eq!(runner.hub.run.data_src_map.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.vec.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.index_map.len(), 0);
    assert_eq!(runner.hub.run.fixed, true);

    #[cfg(unix)]
    assert_eq!(
        black_out_line_no_in_slice(&logger.lock().unwrap()),
        &[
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
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = &str \"logic failed\", file = src/logic_runner/_test_panic.rs, line = *** } }] }, file = src/logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Err(errs::Err { reason = sabi::data_conn::DataConnError PanicInIsCommitted(\"is_committed panicked\"), file = src/data_conn.rs, line = *** })) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = &str \"logic failed\", file = src/logic_runner/_test_panic.rs, line = *** } }] }, file = src/logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::on_txn_failure 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = &str \"logic failed\", file = src/logic_runner/_test_panic.rs, line = *** } }] }, file = src/logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Err(errs::Err { reason = sabi::data_conn::DataConnError PanicInIsCommitted(\"is_committed panicked\"), file = src/data_conn.rs, line = *** })) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = &str \"logic failed\", file = src/logic_runner/_test_panic.rs, line = *** } }] }, file = src/logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }]",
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
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = &str \"logic failed\", file = src\\logic_runner\\_test_panic.rs, line = *** } }] }, file = src\\logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Err(errs::Err { reason = sabi::data_conn::DataConnError PanicInIsCommitted(\"is_committed panicked\"), file = src\\data_conn.rs, line = *** })) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = &str \"logic failed\", file = src\\logic_runner\\_test_panic.rs, line = *** } }] }, file = src\\logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }]",
            "SyncDataConn::on_txn_failure 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = &str \"logic failed\", file = src\\logic_runner\\_test_panic.rs, line = *** } }] }, file = src\\logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Err(errs::Err { reason = sabi::data_conn::DataConnError PanicInIsCommitted(\"is_committed panicked\"), file = src\\data_conn.rs, line = *** })) }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: LogicFailure(errs::Err { reason = sabi::data_hub::DataHubError FailToRunLogic { errors: [ErrEntry { index: 0, name: \"LogicRunner#txn(logic)\", err: errs::Err { reason = &str \"logic failed\", file = src\\logic_runner\\_test_panic.rs, line = *** } }] }, file = src\\logic_runner.rs, line = *** }), rollback: NoneByRolledBack(Ok(())) }]",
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
fn test_close_panic() {
    let logger = Arc::new(Mutex::new(Vec::<String>::new()));

    struct Abc;
    let mut runner = LogicRunner::new(DataHub::<Abc>::new());

    runner.uses(
        "foo",
        SyncDataSrc::new(1, logger.clone(), Fail::ClosePanicked),
    );
    runner.uses(
        "bar",
        SyncDataSrc::new(2, logger.clone(), Fail::ClosePanicked),
    );

    assert_eq!(runner.hub.run.local_data_src_manager.vec_unready.len(), 2);
    assert_eq!(runner.hub.run.local_data_src_manager.vec_ready.len(), 0);
    assert_eq!(runner.hub.run.local_data_src_manager.local, true);
    assert_eq!(runner.hub.run.data_src_map.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.vec.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.index_map.len(), 0);
    assert_eq!(runner.hub.run.fixed, false);

    match panic::catch_unwind(panic::AssertUnwindSafe(|| {
        runner.txn(|data| {
            let _conn1 = data.get_data_conn::<SyncDataConn>("foo")?;
            let _conn2 = data.get_data_conn::<SyncDataConn>("bar")?;
            logger.lock().unwrap().push("Run the logic".to_string());
            Ok(())
        })
    })) {
        Err(payload) => {
            assert_eq!(*payload.downcast::<&str>().unwrap(), "close panicked");
        }
        _ => panic!(),
    }

    assert_eq!(runner.hub.run.local_data_src_manager.vec_unready.len(), 0);
    assert_eq!(runner.hub.run.local_data_src_manager.vec_ready.len(), 0);
    assert_eq!(runner.hub.run.local_data_src_manager.local, true);
    assert_eq!(runner.hub.run.data_src_map.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.vec.len(), 0);
    assert_eq!(runner.hub.run.data_conn_manager.index_map.len(), 0);
    assert_eq!(runner.hub.run.fixed, true);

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
            "SyncDataConn::close 2 panicked",
            "SyncDataConn::drop 2",
            "SyncDataConn::close 1 panicked",
            "SyncDataConn::drop 1",
            "SyncDataSrc::close 2",
            "SyncDataSrc::drop 2",
            "SyncDataSrc::close 1",
            "SyncDataSrc::drop 1",
        ]
    );
}
