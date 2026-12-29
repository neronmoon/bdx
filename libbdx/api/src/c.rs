//! Five functions for C and whatever can call it; everything else is a name of a method and JSON.
use crate::{event, Api};
use serde_json::{json, Value};
use std::ffi::{c_char, CStr, CString};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[allow(non_camel_case_types)]
pub struct bdx_node { rt: tokio::runtime::Runtime, api: Arc<Api>, events: Mutex<tokio::sync::broadcast::Receiver<::bdx_node::social::Event>> }

fn give(s: String) -> *mut c_char { CString::new(s.replace('\0', "")).unwrap().into_raw() }
unsafe fn take(p: *const c_char) -> Result<Value, String> { if p.is_null() { return Ok(json!({})); } let s = CStr::from_ptr(p).to_str().map_err(|e| e.to_string())?; if s.trim().is_empty() { return Ok(json!({})); } serde_json::from_str(s).map_err(|e| e.to_string()) }

/// # Safety
/// config_json: a string; error: null or where to put a message, to be freed with bdx_free.
#[no_mangle]
pub unsafe extern "C" fn bdx_start(config_json: *const c_char, error: *mut *mut c_char) -> *mut bdx_node {
    let r = catch_unwind(AssertUnwindSafe(|| -> Result<bdx_node, String> {
        let c = take(config_json)?;
        let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().map_err(|e| e.to_string())?;
        let api = { let _in = rt.enter(); Api::start(&c).map_err(|e| format!("{e:#}"))? };
        let events = Mutex::new(api.node.social.events.subscribe());
        Ok(bdx_node { rt, api, events })
    })).unwrap_or_else(|_| Err("a failure inside".into()));
    match r { Ok(n) => Box::into_raw(Box::new(n)), Err(e) => { if !error.is_null() { *error = give(e); } std::ptr::null_mut() } }
}

/// The answer, or {"error": …}; to be freed with bdx_free. May be called from many threads at once.
/// # Safety
/// node: from bdx_start; the strings end with a zero.
#[no_mangle]
pub unsafe extern "C" fn bdx_call(node: *mut bdx_node, method: *const c_char, params_json: *const c_char) -> *mut c_char {
    let r = catch_unwind(AssertUnwindSafe(|| -> Result<Value, String> {
        let n = node.as_ref().ok_or("no node")?;
        if method.is_null() { return Err("no method".into()); }
        let m = CStr::from_ptr(method).to_str().map_err(|e| e.to_string())?;
        let p = take(params_json)?;
        n.rt.block_on(n.api.call(m, &p)).map_err(|e| format!("{e:#}"))
    })).unwrap_or_else(|_| Err("a failure inside".into()));
    give(r.unwrap_or_else(|e| json!({ "error": e })).to_string())
}

/// The next event of the subscriptions, or null when none came in this time; to be freed with bdx_free.
/// # Safety
/// node: from bdx_start.
#[no_mangle]
pub unsafe extern "C" fn bdx_next(node: *mut bdx_node, timeout_ms: u32) -> *mut c_char {
    catch_unwind(AssertUnwindSafe(|| {
        let Some(n) = node.as_ref() else { return std::ptr::null_mut() };
        let mut rx = n.events.lock().unwrap_or_else(|e| e.into_inner());
        n.rt.block_on(async { tokio::time::timeout(Duration::from_millis(timeout_ms as u64), async { loop { match rx.recv().await { Ok(e) => return give(event(&e).to_string()), Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {} Err(_) => return std::ptr::null_mut() } } }).await.unwrap_or(std::ptr::null_mut()) })
    })).unwrap_or(std::ptr::null_mut())
}

/// # Safety
/// s: from this library, once; null is allowed.
#[no_mangle]
pub unsafe extern "C" fn bdx_free(s: *mut c_char) { if !s.is_null() { drop(CString::from_raw(s)); } }

/// # Safety
/// node: from bdx_start, once, when no other call is running.
#[no_mangle]
pub unsafe extern "C" fn bdx_stop(node: *mut bdx_node) {
    if node.is_null() { return; }
    let n = Box::from_raw(node);
    let _ = catch_unwind(AssertUnwindSafe(move || { { let _in = n.rt.enter(); n.api.node.stop(); } let bdx_node { rt, api, .. } = *n; drop(api); rt.shutdown_timeout(Duration::from_secs(2)); }));
}
