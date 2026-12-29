//! Pages of one node that overlap in some keys only.
use crate::values::{
    flight::Flights,
    tests::{Index, Repeat, Rows, job, operation, page},
};
use std::{
    pin::pin,
    sync::Arc,
    task::{Context, Poll, Waker},
};
use tl_core::Result;

#[test]
fn a_key_claimed_while_a_page_waited_is_followed_too() -> Result<()> {
    // Regression: the second page saw no leader of `q`, waited for `p`, and
    // then computed `q` beside the third page, which had started meanwhile.
    let (op, index, flights) = (operation(), Index::default(), Arc::new(Flights::default()));
    let binding = crate::invocation::Binding::new(&op)?;
    let [mut one, mut two, mut three] = [(); 3].map(|()| job(&op, &flights));
    let paused = || Repeat { pause: true, ..Repeat::default() };
    let (mut first, mut second, mut third) = (paused(), Repeat::default(), paused());
    let mut rows = [(); 3].map(|()| Rows::default());
    let [a, b, c] = &mut rows;
    {
        let mut a = pin!(one.run(&binding, page(&["p"]), &mut first, a, &index, 0));
        let mut b = pin!(two.run(&binding, page(&["p", "q"]), &mut second, b, &index, 0));
        let mut c = pin!(three.run(&binding, page(&["q"]), &mut third, c, &index, 0));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(a.as_mut().poll(&mut cx).is_pending(), "leads p");
        assert!(b.as_mut().poll(&mut cx).is_pending(), "follows p and claims nothing");
        assert!(c.as_mut().poll(&mut cx).is_pending(), "leads q");
        assert!(matches!(a.as_mut().poll(&mut cx), Poll::Ready(Ok(()))));
        assert!(b.as_mut().poll(&mut cx).is_pending(), "follows q as well");
        assert!(matches!(c.as_mut().poll(&mut cx), Poll::Ready(Ok(()))));
        assert!(matches!(b.as_mut().poll(&mut cx), Poll::Ready(Ok(()))));
    }
    assert_eq!((first.calls, third.calls), (vec!["p".to_owned()], vec!["q".to_owned()]));
    assert!(second.calls.is_empty(), "each key is computed once");
    assert_eq!(rows[1].0, ["pp", "qq"]);
    Ok(())
}
