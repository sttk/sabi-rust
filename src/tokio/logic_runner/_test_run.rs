use crate::tokio::data_conn::_test_doubles::*;
use crate::tokio::data_src::_test_doubles::*;
use crate::tokio::*;

use std::panic::panic_any;
use std::sync::{Arc, Mutex};

#[tokio::test]
async fn test_run_with_no_data_src() {
    let logger = Arc::new(Mutex::new(Vec::<String>::new()));

    {
        struct Abc;
        let mut runner = LogicRunner::new(DataHub::<Abc>::new());

        assert!(runner
            .run_async(|_data| {
                let logger_clone = logger.clone();
                Box::pin(async move {
                    logger_clone
                        .lock()
                        .unwrap()
                        .push("Run the logic".to_string());
                    Ok(())
                })
            })
            .await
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

#[tokio::test]
async fn test_run_with_some_data_srcs() {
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
        assert!(runner
            .run_async(move |data| {
                let logger_clone2 = logger_clone.clone();
                Box::pin(async move {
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
        assert_eq!(runner.hub.run.data_conn_manager.vec.len(), 0);
        assert_eq!(runner.hub.run.data_conn_manager.index_map.len(), 0);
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

#[tokio::test]
async fn test_run_but_failed_to_begin() {
    let logger = Arc::new(Mutex::new(Vec::<String>::new()));

    {
        struct A;
        let mut runner = LogicRunner::new(DataHub::<A>::new());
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

        let logger_clone = logger.clone();

        if let Err(err) = runner
            .run_async(move |_| {
                let logger_clone2 = logger_clone.clone();
                Box::pin(async move {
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
    }

    assert_eq!(
        *logger.lock().unwrap(),
        &[
            "SyncDataSrc::new 1",
            "SyncDataSrc::new 2",
            "SyncDataSrc::new 3",
            "SyncDataSrc::setup_async 1",
            "SyncDataSrc::setup_async 2 failed",
            "SyncDataSrc::close 2",
            "SyncDataSrc::close 1",
            "SyncDataSrc::drop 3",
            "SyncDataSrc::drop 2",
            "SyncDataSrc::drop 1",
        ]
    );
}

#[tokio::test]
async fn test_run_but_failed_to_run_logic() {
    let logger = Arc::new(Mutex::new(Vec::<String>::new()));

    {
        struct A;
        let mut runner = LogicRunner::new(DataHub::<A>::new());
        runner.uses("foo", SyncDataSrc::new(1, logger.clone(), Fail::None));
        runner.uses("bar", SyncDataSrc::new(2, logger.clone(), Fail::None));

        let logger_clone = logger.clone();

        if let Err(err) = runner
            .run_async(|_| {
                let logger_clone2 = logger_clone.clone();
                Box::pin(async move {
                    logger_clone2
                        .lock()
                        .unwrap()
                        .push("Run the logic but failed".to_string());
                    Err(errs::Err::new("logic error".to_string()))
                })
            })
            .await
        {
            match err.reason::<DataHubError>() {
                Ok(DataHubError::FailToRunLogic { errors }) => {
                    assert_eq!(errors.len(), 1);
                    assert_eq!(errors[0].index, 0);
                    assert_eq!(errors[0].name, "LogicRunner#run_async(logic)".into());
                    match errors[0].err.reason::<String>() {
                        Ok(s) => assert_eq!(s, "logic error"),
                        _ => panic_any(errors[0].err.clone()),
                    }
                }
                _ => panic_any(err),
            }
        } else {
            panic!();
        }
    }

    assert_eq!(
        *logger.lock().unwrap(),
        &[
            "SyncDataSrc::new 1",
            "SyncDataSrc::new 2",
            "SyncDataSrc::setup_async 1",
            "SyncDataSrc::setup_async 2",
            "Run the logic but failed",
            "SyncDataSrc::close 2",
            "SyncDataSrc::drop 2",
            "SyncDataSrc::close 1",
            "SyncDataSrc::drop 1",
        ]
    );
}
