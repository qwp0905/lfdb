use std::mem::transmute;

pub const unsafe fn create_static_ref<T: ?Sized>(v: &T) -> &'static T {
  unsafe { transmute::<&T, &'static T>(v) }
}
pub const unsafe fn create_static_mut<T: ?Sized>(v: &mut T) -> &'static mut T {
  unsafe { transmute::<&mut T, &'static mut T>(v) }
}
