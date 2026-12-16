// Copyright (C) 2026 Takayuki Sato. All Rights Reserved.
// This program is free software under MIT License.
// See the file LICENSE in this distribution for more details.

use std::any;
use std::sync::Arc;

pub(crate) fn panic_to_string(payload: &Box<dyn any::Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        s.to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else if let Some(s) = payload.downcast_ref::<Arc<&str>>() {
        s.to_string()
    } else if let Some(s) = payload.downcast_ref::<Arc<str>>() {
        s.to_string()
    } else if let Some(s) = payload.downcast_ref::<Arc<String>>() {
        s.to_string()
    } else {
        "Unknown panic payload".to_string()
    }
}
