//! Loopback workerd tests only: calls the `axonTrace(event, id)` global when admitted work is
//! polled, and again once it has been dropped. IDs count up from 1 in each isolate.
use std::cell::Cell;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use worker::js_sys::{global, Function, Reflect};
use worker::wasm_bindgen::{JsCast, JsValue};

thread_local! { static LAST_ID: Cell<u32> = const { Cell::new(0) }; }

pub(super) fn traced<F: Future>(work: F) -> impl Future<Output = F::Output> {
    let id = LAST_ID.get() + 1;
    LAST_ID.set(id);
    Traced {
        work: Box::pin(work),
        end: Dropped(id),
    }
}

struct Traced<F> {
    work: Pin<Box<F>>,
    /// Declared after `work`, so it drops once every destructor in `work` has returned.
    end: Dropped,
}
impl<F: Future> Future for Traced<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        report("polled", self.end.0);
        self.work.as_mut().poll(cx)
    }
}

struct Dropped(u32);
impl Drop for Dropped {
    fn drop(&mut self) {
        report("dropped", self.0);
    }
}

fn report(event: &str, id: u32) {
    if let Ok(trace) = Reflect::get(&global(), &"axonTrace".into()) {
        if let Some(trace) = trace.dyn_ref::<Function>() {
            let _ = trace.call2(&JsValue::NULL, &event.into(), &id.into());
        }
    }
}
