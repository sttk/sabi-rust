use super::_test_doubles::*;
use super::*;

use std::ptr;
use std::sync::{Arc, Mutex};

#[tokio::test]
async fn test_new_txn_failure_reports() {
    let logger = Arc::new(Mutex::new(Vec::new()));

    let mut manager = DataConnManager::new();

    let vec = manager.new_txn_failure_reports(&Ok(()));
    assert_eq!(vec.len(), 0);

    let conn = SyncDataConn::new(1, logger.clone(), Fail::None);
    let boxed = Box::new(DataConnContainer::new("foo", Box::new(conn)));
    let nnptr = ptr::NonNull::from(Box::leak(boxed)).cast::<DataConnContainer>();
    let ssnnptr = SendSyncNonNull::new(nnptr);
    match manager
        .get_or_add_async::<SyncDataConn, _>("foo".into(), async |_| Ok(ssnnptr))
        .await
    {
        Ok(cont) => assert_eq!(cont.cast::<DataConnContainer>(), nnptr.as_ptr()),
        Err(err) => panic!("{err:?}"),
    }

    let conn = AsyncDataConn::new(2, logger.clone(), Fail::None);
    let boxed = Box::new(DataConnContainer::new("bar", Box::new(conn)));
    let nnptr = ptr::NonNull::from(Box::leak(boxed)).cast::<DataConnContainer>();
    let ssnnptr = SendSyncNonNull::new(nnptr);
    match manager
        .get_or_add_async::<AsyncDataConn, _>("bar".into(), async |_| Ok(ssnnptr))
        .await
    {
        Ok(cont) => assert_eq!(cont.cast::<DataConnContainer>(), nnptr.as_ptr()),
        Err(err) => panic!("{err:?}"),
    }

    let vec = manager.new_txn_failure_reports(&Ok(()));
    assert_eq!(vec.len(), 2);

    let report = &vec[0];
    assert_eq!(report.data_conn_name, "foo".into());
    assert_eq!(
        report.data_conn_type,
        "sabi::tokio::data_conn::_test_doubles::SyncDataConn"
    );

    let report = &vec[1];
    assert_eq!(report.data_conn_name, "bar".into());
    assert_eq!(
        report.data_conn_type,
        "sabi::tokio::data_conn::_test_doubles::AsyncDataConn"
    );
}
