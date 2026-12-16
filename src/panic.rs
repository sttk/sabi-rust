// Copyright (C) 2026 Takayuki Sato. All Rights Reserved.
// This program is free software under MIT License.
// See the file LICENSE in this distribution for more details.

use std::{any::Any, borrow::Cow, error::Error, sync::Arc};

pub(crate) fn panic_to_string(payload: &Box<dyn Any + Send>) -> String {
    macro_rules! try_display {
        ($($t:ty),+ $(,)?) => {$(
            if let Some(v) = payload.downcast_ref::<$t>() {
                return v.to_string();
            }
        )+};
    }

    try_display!(
        // strings
        &str,
        String,
        Box<str>,
        Cow<'static, str>,
        Arc<&str>,
        Arc<str>,
        Arc<String>,
        // errors
        Box<dyn Error + Send + Sync>,
        std::io::Error,
        errs::Err,
        // numbers
        i32,
        i64,
        u32,
        u64,
        usize,
        bool,
        char,
    );

    format!("Unknown panic payload ({:?})", (**payload).type_id())
}

#[cfg_attr(coverage_nightly, coverage(off))]
#[cfg(test)]
mod _test;
