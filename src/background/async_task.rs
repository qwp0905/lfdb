use std::{
  cell::UnsafeCell,
  convert::identity,
  future::Future,
  marker::PhantomData,
  mem::{ManuallyDrop, MaybeUninit},
  pin::Pin,
  ptr::NonNull,
  task::{Context, Poll, Waker},
};

use super::{Oneshot, TryWaitError, VPtr as VPtrRaw};

type VPtr = VPtrRaw<TaskVTable>;

struct TaskVTable {
  fulfill: unsafe fn(NonNull<()>, NonNull<()>),
  register: unsafe fn(NonNull<()>, NonNull<()>, NonNull<()>),
  drop_sender: unsafe fn(NonNull<()>),
  drop_receiver: unsafe fn(NonNull<()>),
  drop_in_place: unsafe fn(NonNull<()>),
}

struct TaskPayload<T, R, F> {
  function: UnsafeCell<ManuallyDrop<F>>,
  oneshot: Oneshot<R>,
  _marker: PhantomData<fn(T) -> R>,
}
impl<T, R, F> TaskPayload<T, R, F>
where
  F: FnOnce(T) -> R,
{
  const VTABLE: TaskVTable = TaskVTable {
    fulfill: Self::fulfill,
    register: Self::register,
    drop_sender: Self::drop_sender,
    drop_receiver: Self::drop_receiver,
    drop_in_place: Self::drop_in_place,
  };

  fn new(function: F) -> Self {
    Self {
      function: UnsafeCell::new(ManuallyDrop::new(function)),
      oneshot: Oneshot::new(),
      _marker: PhantomData,
    }
  }

  unsafe fn fulfill(ptr: NonNull<()>, value: NonNull<()>) {
    let this = VPtr::get_ref::<Self>(ptr);
    let func = unsafe { ManuallyDrop::take(&mut (*this.function.get())) };
    let value = unsafe { value.cast::<T>().read() };
    unsafe { this.oneshot.fulfill_and_wake(func(value)) };
  }
}
impl<T, R, F> TaskPayload<T, R, F> {
  unsafe fn drop_receiver(ptr: NonNull<()>) {
    let this = VPtr::get_ref::<Self>(ptr);
    this.oneshot.drop_receiver();
  }
  unsafe fn drop_sender(ptr: NonNull<()>) {
    let this = VPtr::get_ref::<Self>(ptr);
    this.oneshot.drop_sender();
  }
  unsafe fn register(ptr: NonNull<()>, value: NonNull<()>, waker: NonNull<()>) {
    let this = VPtr::get_ref::<Self>(ptr);
    let casted = value.cast::<Result<R, TryWaitError>>();
    let waker = unsafe { waker.cast().as_ref() };
    unsafe { casted.write(this.oneshot.register(waker)) };
  }
  unsafe fn drop_in_place(ptr: NonNull<()>) {
    let this = VPtr::get_ref::<Self>(ptr);
    unsafe { ManuallyDrop::drop(&mut (*this.function.get())) };
  }
}
// SAFETY: the two handles of a pair touch disjoint parts of the payload. Only the
// fulfiller takes `function`, only the receiver calls the receiver side of `oneshot`,
// and `oneshot` synchronizes the hand-off between them.
unsafe impl<T, R: Send, F: Send> Sync for TaskPayload<T, R, F> {}

struct TaskRefInner(ManuallyDrop<VPtr>);
impl TaskRefInner {
  unsafe fn fulfill<T>(&self, value: T) {
    let vtable = self.0.vtable();
    let ptr = self.0.erased();
    let value = ManuallyDrop::new(value);
    let value_ptr = NonNull::from_ref(&*value).cast();
    unsafe { (vtable.fulfill)(ptr, value_ptr) };
  }
  unsafe fn drop_in_place(&self) {
    let vtable = self.0.vtable();
    let ptr = self.0.erased();
    unsafe { (vtable.drop_in_place)(ptr) };
  }
  fn into_raw(this: Self) -> *mut () {
    let mut this = ManuallyDrop::new(this);
    VPtr::into_raw(unsafe { ManuallyDrop::take(&mut this.0) })
  }
}
impl Drop for TaskRefInner {
  fn drop(&mut self) {
    let vtable = self.0.vtable();
    let ptr = self.0.erased();
    unsafe { (vtable.drop_sender)(ptr) };
    unsafe { ManuallyDrop::drop(&mut self.0) };
  }
}

pub struct TaskFulfiller<T> {
  task: ManuallyDrop<TaskRefInner>,
  _marker: PhantomData<fn(T)>,
}
impl<T> TaskFulfiller<T> {
  const fn new(ptr: VPtr) -> Self {
    Self {
      task: ManuallyDrop::new(TaskRefInner(ManuallyDrop::new(ptr))),
      _marker: PhantomData,
    }
  }
  pub fn fulfill(self, value: T) {
    let mut this = ManuallyDrop::new(self);
    let inner = unsafe { ManuallyDrop::take(&mut this.task) };
    unsafe { inner.fulfill(value) };
  }

  pub fn into_raw(this: Self) -> *mut () {
    let mut this = ManuallyDrop::new(this);
    TaskRefInner::into_raw(unsafe { ManuallyDrop::take(&mut this.task) })
  }
  pub const unsafe fn from_raw(raw: *mut ()) -> Self {
    Self::new(unsafe { VPtr::from_raw(raw) })
  }
}
impl<T> Drop for TaskFulfiller<T> {
  fn drop(&mut self) {
    let inner = unsafe { ManuallyDrop::take(&mut self.task) };
    unsafe { inner.drop_in_place() };
  }
}

pub struct AsyncTask<R> {
  task: ManuallyDrop<VPtr>,
  _marker: PhantomData<R>,
}
impl<R> AsyncTask<R> {
  const fn new(task: VPtr) -> Self {
    Self {
      task: ManuallyDrop::new(task),
      _marker: PhantomData,
    }
  }

  pub unsafe fn register(&self, waker: &Waker) -> Result<R, TryWaitError> {
    let vtable = self.task.vtable();
    let ptr = self.task.erased();
    let mut result = MaybeUninit::<Result<R, TryWaitError>>::uninit();
    let result_ptr = unsafe { NonNull::new_unchecked(result.as_mut_ptr()) };
    let waker = NonNull::from_ref(waker);
    unsafe { (vtable.register)(ptr, result_ptr.cast(), waker.cast()) };
    unsafe { result.assume_init() }
  }

  pub fn into_raw(this: Self) -> *mut () {
    let mut this = ManuallyDrop::new(this);
    VPtr::into_raw(unsafe { ManuallyDrop::take(&mut this.task) })
  }
  pub const unsafe fn from_raw(raw: *mut ()) -> Self {
    Self::new(unsafe { VPtr::from_raw(raw) })
  }
}
impl<R> Drop for AsyncTask<R> {
  fn drop(&mut self) {
    let task = unsafe { ManuallyDrop::take(&mut self.task) };
    let vtable = task.vtable();
    let ptr = task.erased();
    unsafe { (vtable.drop_receiver)(ptr) };
  }
}

pub fn create_task<T: Send + 'static>() -> (TaskFulfiller<T>, AsyncTask<T>) {
  create_task_with(identity)
}

pub fn create_task_with<
  T: Send + 'static,
  R: Send + 'static,
  F: FnOnce(T) -> R + Send + 'static,
>(
  callback: F,
) -> (TaskFulfiller<T>, AsyncTask<R>) {
  let task = TaskPayload::new(callback);
  let (p1, p2) = VPtr::new_pair(task, &TaskPayload::<T, R, F>::VTABLE);
  (TaskFulfiller::new(p1), AsyncTask::new(p2))
}
impl<T> Unpin for AsyncTask<T> {}
impl<T> Future for AsyncTask<T> {
  type Output = T;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    match unsafe { self.register(cx.waker()) } {
      Ok(result) => Poll::Ready(result),
      Err(TryWaitError::Empty) => Poll::Pending,
      Err(TryWaitError::Disconnected) => panic!("sender disconnected."),
    }
  }
}

#[cfg(all(test, not(loom)))]
#[path = "tests/async_task.rs"]
mod tests;

#[cfg(all(test, loom))]
#[path = "tests/async_task_loom.rs"]
mod tests;
