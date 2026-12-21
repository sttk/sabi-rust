use regex::Regex;
use std::borrow::Cow;

pub(crate) fn black_out_line_no_in_str<'a>(line: &'a str) -> Cow<'a, str> {
    let re = Regex::new(r" line = [0-9]+").unwrap();
    re.replace_all(line, " line = ***")
}

pub(crate) fn black_out_line_no_in_slice<'a>(lines: &'a [String]) -> Vec<Cow<'a, str>> {
    lines
        .iter()
        .map(|line| black_out_line_no_in_str(&line))
        .collect()
}

#[test]
fn test_in_str() {
    assert_eq!(
        black_out_line_no_in_str("errs::Err { reason = sabi::async_group::_test_doubles::Reasons BadString(\"a\"), file = src/async_group/_test_doubles.rs, line = 30 }"),
        "errs::Err { reason = sabi::async_group::_test_doubles::Reasons BadString(\"a\"), file = src/async_group/_test_doubles.rs, line = *** }",
      );
}

#[test]
fn test_in_slice() {
    let vec: Vec<String> = [
            "SyncDataConn::new 1",
            "AsyncDataConn::new 2",
            "SyncDataConn::pre_commit 1 failed",
            "SyncDataConn::rollback 1",
            "AsyncDataConn::rollback 2",
            "SyncDataConn::on_txn_failure 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: PreCommitFailure(errs::Err { reason = alloc::string::String \"zzz\", file = src/data_conn/_test_doubles.rs, line = 90 }), rollback: NoneByRolledBack }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::AsyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack }]",
            "AsyncDataConn::on_txn_failure 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: PreCommitFailure(errs::Err { reason = alloc::string::String \"zzz\", file = src/data_conn/_test_doubles.rs, line = 90 }), rollback: NoneByRolledBack }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::AsyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack }]",
            "AsyncDataConn::close 2",
            "AsyncDataConn::drop 2",
            "SyncDataConn::close 1",
            "SyncDataConn::drop 1",
        ].iter().map(|s|s.to_string()).collect();

    assert_eq!(
        black_out_line_no_in_slice(&vec),
        &[
            "SyncDataConn::new 1",
            "AsyncDataConn::new 2",
            "SyncDataConn::pre_commit 1 failed",
            "SyncDataConn::rollback 1",
            "AsyncDataConn::rollback 2",
            "SyncDataConn::on_txn_failure 1",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: PreCommitFailure(errs::Err { reason = alloc::string::String \"zzz\", file = src/data_conn/_test_doubles.rs, line = *** }), rollback: NoneByRolledBack }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::AsyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack }]",
            "AsyncDataConn::on_txn_failure 2",
            "TxnFailureReports=[TxnFailureReport { data_conn_name: \"foo\", data_conn_type: \"sabi::data_conn::_test_doubles::SyncDataConn\", cause: PreCommitFailure(errs::Err { reason = alloc::string::String \"zzz\", file = src/data_conn/_test_doubles.rs, line = *** }), rollback: NoneByRolledBack }, TxnFailureReport { data_conn_name: \"bar\", data_conn_type: \"sabi::data_conn::_test_doubles::AsyncDataConn\", cause: NoneByUncommitted, rollback: NoneByRolledBack }]",
            "AsyncDataConn::close 2",
            "AsyncDataConn::drop 2",
            "SyncDataConn::close 1",
            "SyncDataConn::drop 1",
        ],
    );
}
