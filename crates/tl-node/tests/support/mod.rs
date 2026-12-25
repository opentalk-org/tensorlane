use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

pub fn ready<T>(future: impl Future<Output = T>) -> T {
    let mut cx = Context::from_waker(Waker::noop());
    let Poll::Ready(value) = pin!(future).poll(&mut cx) else { panic!("unexpected suspension") };
    value
}

#[derive(Clone, Default)]
pub struct Calls(Arc<Mutex<Vec<&'static str>>>);

impl Calls {
    pub fn record(&self, effect: &'static str) {
        self.0.lock().unwrap().push(effect);
    }

    pub fn expect(&self, effects: &[&str]) {
        assert_eq!(std::mem::take(&mut *self.0.lock().unwrap()), effects);
    }
}
