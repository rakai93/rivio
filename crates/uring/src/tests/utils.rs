use std::{
    ffi::{CStr, c_void},
    fmt::Display,
};

use predicates_core::{
    Predicate,
    reflection::{Child, Parameter, PredicateReflection},
};
use rivio_liburing_sys::iovec;

use crate::utils::CStrDebug;

/// Creates a predicate that compares pointers for equality.
pub fn ptr_eq<T>(ptr: *mut T) -> PtrEq<T> {
    PtrEq(ptr)
}

/// Predicate that compares pointers.
///
/// This wrapper is needed because raw pointers are `!Send` and `!Sync`.
#[derive(derive_more::Display)]
#[display(bounds())]
#[display("{:p}", self.0)]
pub struct PtrEq<T>(*mut T);

// SAFETY: We never dereference the pointer, it is only used for comparison
unsafe impl<T> Send for PtrEq<T> {}
// SAFETY: We never dereference the pointer, it is only used for comparison
unsafe impl<T> Sync for PtrEq<T> {}

impl<T> PredicateReflection for PtrEq<T> {
    fn parameters<'a>(&'a self) -> Box<dyn Iterator<Item = Parameter<'a>> + 'a> {
        #[derive(derive_more::Display)]
        #[display(bounds())]
        #[display("{:p}", self.0)]
        #[repr(transparent)]
        struct PtrDisplay<'t, T>(&'t *mut T);

        impl<'t, T> PtrDisplay<'t, T> {
            fn new(ptr: &'t *mut T) -> &'t Self {
                // SAFETY: `#[repr(transparent)]`
                unsafe { &*(std::ptr::from_ref(ptr).cast()) }
            }
        }

        let params = std::vec![Parameter::new("ptr", PtrDisplay::new(&self.0))];
        Box::new(params.into_iter())
    }

    fn children<'a>(&'a self) -> Box<dyn Iterator<Item = Child<'a>> + 'a> {
        let params = std::vec![];
        Box::new(params.into_iter())
    }
}

impl<T> Predicate<*const T> for PtrEq<T> {
    fn eval(&self, variable: &*const T) -> bool {
        std::ptr::eq(self.0.cast(), *variable)
    }
}

impl<T> Predicate<*mut T> for PtrEq<T> {
    fn eval(&self, variable: &*mut T) -> bool {
        std::ptr::eq(self.0, *variable)
    }
}

/// Creates a predicate that compares C-strings for equality.
pub fn cstr_eq(cstr: &'static CStr) -> CstrEq {
    CstrEq(CStrDebug(cstr))
}

/// Predicate that compares C-strings.
#[derive(derive_more::Display)]
#[display("{}", self.0)]
pub struct CstrEq(CStrDebug<'static>);

impl PredicateReflection for CstrEq {
    fn parameters<'a>(&'a self) -> Box<dyn Iterator<Item = Parameter<'a>> + 'a> {
        let params = std::vec![Parameter::new("cstr", &self.0)];
        Box::new(params.into_iter())
    }

    fn children<'a>(&'a self) -> Box<dyn Iterator<Item = Child<'a>> + 'a> {
        let params = std::vec![];
        Box::new(params.into_iter())
    }
}

impl Predicate<CStr> for CstrEq {
    fn eval(&self, variable: &CStr) -> bool {
        *self.0.0 == *variable
    }
}

impl Predicate<*const i8> for CstrEq {
    fn eval(&self, variable: &*const i8) -> bool {
        // SAFETY: We trust the caller :)
        let cstr = unsafe { CStr::from_ptr(*variable) };
        *self.0.0 == *cstr
    }
}

/// Creates a predicate that compares iovecs for equality.
pub fn iovecs_eq(data: Vec<(*mut c_void, usize)>) -> IoVecsEq {
    IoVecsEq(IoVecsDisplay(data))
}

/// Predicate that compares iovecs.
#[derive(derive_more::Display)]
#[display("{}", self.0)]
pub struct IoVecsEq(IoVecsDisplay);

// SAFETY: We never dereference the pointer, it is only used for comparison
unsafe impl Send for IoVecsEq {}
// SAFETY: We never dereference the pointer, it is only used for comparison
unsafe impl Sync for IoVecsEq {}

impl PredicateReflection for IoVecsEq {
    fn parameters<'a>(&'a self) -> Box<dyn Iterator<Item = Parameter<'a>> + 'a> {
        let params = std::vec![Parameter::new("iovecs", &self.0)];
        Box::new(params.into_iter())
    }

    fn children<'a>(&'a self) -> Box<dyn Iterator<Item = Child<'a>> + 'a> {
        let params = std::vec![];
        Box::new(params.into_iter())
    }
}

impl Predicate<*const iovec> for IoVecsEq {
    fn eval(&self, variable: &*const iovec) -> bool {
        for (i, (ptr, len)) in self.0.0.iter().enumerate() {
            // SAFETY: We cannot know the length of the iovec list here, so we just try ;)
            let iovec = unsafe { &*variable.add(i) };
            if !std::ptr::eq(iovec.iov_base, *ptr) || iovec.iov_len != *len {
                return false;
            }
        }
        true
    }
}

/// Helper that adds a nice [`Display`] implementation to a [`Vec`] of iovecs.
#[repr(transparent)]
struct IoVecsDisplay(pub Vec<(*mut c_void, usize)>);

impl Display for IoVecsDisplay {
    #[inline]
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut iter = self.0.iter();
        let Some((ptr, len)) = iter.next() else {
            return write!(f, "<empty>");
        };
        write!(f, "({ptr:p}, {len})")?;
        for (ptr, len) in iter {
            write!(f, ", ({ptr:p}, {len})")?;
        }
        Ok(())
    }
}
