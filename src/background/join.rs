use std::{
  future::Future,
  mem::replace,
  pin::Pin,
  task::{Context, Poll},
};

macro_rules! join {
  (@slot [$($count:tt)*] [$( ([$($skip:tt)*] $future:expr) )*]) => {{
    let slots = ( $( $crate::background::JoinSlot::new($future), )* );
    async {
      let mut slots = ( $(
        ::std::pin::pin!({
          let ( $($skip,)* slot, .. ) = slots;
          slot
        }),
      )* );
      ::std::future::poll_fn(|cx| {
        let mut done = true;
        $(
          let ( $($skip,)* slot, .. ) = &mut slots;
          done &= slot.as_mut().poll_done(cx);
        )*
        if !done {
          return ::std::task::Poll::Pending;
        }
        ::std::task::Poll::Ready(( $({
          let ( $($skip,)* slot, .. ) = &mut slots;
          slot.as_mut().take()
        },)* ))
      })
      .await
    }
  }};
  (@slot [$($skip:tt)*] [$($slots:tt)*] $future:expr, $($rest:tt)*) => {
    $crate::background::join!(@slot [$($skip)* _] [$($slots)* ([$($skip)*] $future)] $($rest)*)
  };
  ($($future:expr),+ $(,)?) => {
    $crate::background::join!(@slot [] [] $($future,)+)
  };
}
pub(crate) use join;

pub enum JoinSlot<F: Future> {
  Future(F),
  Done(F::Output),
  Pending,
}
impl<F: Future> JoinSlot<F> {
  pub const fn new(future: F) -> Self {
    Self::Future(future)
  }

  pub fn poll_done(self: Pin<&mut Self>, cx: &mut Context<'_>) -> bool {
    let this = unsafe { self.get_unchecked_mut() };
    let Self::Future(future) = this else {
      return true;
    };
    let Poll::Ready(output) = unsafe { Pin::new_unchecked(future) }.poll(cx) else {
      return false;
    };
    *this = Self::Done(output);
    true
  }

  pub fn take(self: Pin<&mut Self>) -> F::Output {
    let this = unsafe { self.get_unchecked_mut() };
    let Self::Done(_) = this else {
      panic!("joined future taken before it finished");
    };
    let Self::Done(output) = replace(this, Self::Pending) else {
      unreachable!();
    };
    output
  }
}
