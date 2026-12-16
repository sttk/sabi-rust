use super::*;
use std::any::{Any, TypeId};
use std::borrow::Cow;
use std::error::Error;
use std::sync::Arc;
use std::{io, panic};

#[test]
fn panic_macro_with_literal() {
    let payload = panic::catch_unwind(panic::AssertUnwindSafe(|| panic!("boom"))).unwrap_err();
    assert_eq!(panic_to_string(&payload), "boom");
}

#[test]
fn panic_macro_with_format() {
    let code = 42;
    let payload =
        panic::catch_unwind(panic::AssertUnwindSafe(move || panic!("code={code}"))).unwrap_err();
    assert_eq!(panic_to_string(&payload), "code=42");
}

fn assert_payload<T: Any + Send>(value: T, expected: &str) {
    let payload =
        panic::catch_unwind(panic::AssertUnwindSafe(|| panic::panic_any(value))).unwrap_err();
    assert_eq!(panic_to_string(&payload), expected);
}

#[test]
fn string_payloads() {
    assert_payload("str", "str");
    assert_payload(String::from("string"), "string");
    assert_payload(Box::<str>::from("box str"), "box str");
    assert_payload(Cow::Borrowed("borrowed"), "borrowed");
    assert_payload(Cow::<'static, str>::Owned("owned".to_string()), "owned");
    assert_payload(Arc::new("arc &str"), "arc &str");
    assert_payload(Arc::<str>::from("arc str"), "arc str");
    assert_payload(Arc::new(String::from("arc string")), "arc string");
}

#[test]
fn error_payloads() {
    let boxed: Box<dyn Error + Send + Sync> = "boxed error".into();
    assert_payload(boxed, "boxed error");
    assert_payload(io::Error::other("io error"), "io error");

    let err = errs::Err::new("error");
    assert_payload(err, "\"error\"");
}

#[test]
fn primitive_payloads() {
    assert_payload(-1_i32, "-1");
    assert_payload(-2_i64, "-2");
    assert_payload(3_u32, "3");
    assert_payload(4_u64, "4");
    assert_payload(5_usize, "5");
    assert_payload(true, "true");
    assert_payload('x', "x");
}

#[test]
fn unknown_payload() {
    struct Unknown;

    let expected = format!("Unknown panic payload ({:?})", TypeId::of::<Unknown>());
    assert_payload(Unknown, &expected);
}
