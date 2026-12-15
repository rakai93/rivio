//! Newtype wrapper that statically or dynamically guarantees a `usize` is a power of two.

use std::fmt;
use std::num::{NonZeroU8, NonZeroUsize};

/// A `usize` value guaranteed to be a power of two (i.e. exactly one bit set).
///
/// Internally stores `log2(value) + 1` in a [`NonZeroU8`], making the type just
/// one byte while preserving niche optimization for [`Option<PowerOfTwo>`].
///
/// The represented value is also non-zero by construction, so it is safe to use
/// in contexts that require non-zero divisors, alignments, or buffer sizes.
///
/// Obtain a value via [`PowerOfTwo::new`] (returns `None` for non-powers)
/// or [`PowerOfTwo::new_unchecked`] when the invariant is already known.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct PowerOfTwo(NonZeroU8);

impl PowerOfTwo {
    /// Represents the smallest power of two: 1.
    pub const ONE: PowerOfTwo = PowerOfTwo(NonZeroU8::MIN);

    /// Creates a new power of two wrapper.
    ///
    /// This method only returns [`Some`] if `n` is positive and a power of two.
    #[inline]
    pub const fn new(n: usize) -> Option<Self> {
        if n.is_power_of_two() {
            // SAFETY: We just checked that n is a power of two.
            Some(unsafe { Self::new_unchecked(n) })
        } else {
            None
        }
    }

    /// Creates a new power of two wrapper.
    ///
    /// # Safety
    ///
    /// The passed number must be positive and a power of two.
    #[inline]
    pub const unsafe fn new_unchecked(n: usize) -> Self {
        debug_assert!(n.is_power_of_two(), "not a power of two");
        // trailing_zeros() gives us the exponent (0 for n=1, 1 for n=2, etc.).
        // We store exponent + 1 so that the result fits in NonZeroU8.
        // The maximum exponent for usize is 63, so exponent + 1 = 64 fits in u8.
        #[expect(
            clippy::cast_possible_truncation,
            reason = "max exponent is 63 for usize"
        )]
        let exponent_plus_one = (n.trailing_zeros() + 1) as u8;
        // SAFETY: exponent_plus_one >= 1 because trailing_zeros() >= 0.
        unsafe { Self(NonZeroU8::new_unchecked(exponent_plus_one)) }
    }

    /// Returns the represented power-of-two value.
    #[inline]
    pub const fn get(self) -> usize {
        1usize << (self.0.get() - 1)
    }

    /// Returns the represented value as a [`NonZeroUsize`].
    #[inline]
    pub const fn as_non_zero(self) -> NonZeroUsize {
        // SAFETY: 1 << n is always non-zero for any n in [0, 63].
        unsafe { NonZeroUsize::new_unchecked(self.get()) }
    }
}

impl fmt::Debug for PowerOfTwo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.get())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[rstest::rstest]
    #[case::zero(0, None)]
    #[case::one(1, Some(1))]
    #[case::two(2, Some(2))]
    #[case::eight(8, Some(8))]
    #[case::nine(9, None)]
    #[test_log::test]
    fn test_power_of_two(#[case] input: usize, #[case] expected: Option<usize>) {
        let result = PowerOfTwo::new(input);
        assert_eq!(
            result.map(PowerOfTwo::get),
            expected,
            "PowerOfTwo::new({input}) should return {expected:?}"
        );
    }

    #[test_log::test]
    fn test_as_non_zero() {
        let p = PowerOfTwo::new(4).expect("4 is a power of two");
        assert_eq!(
            p.as_non_zero().get(),
            4,
            "as_non_zero().get() should return the original value"
        );
    }

    #[test_log::test]
    fn test_new_unchecked() {
        // SAFETY: 16 is a power of two
        let p = unsafe { PowerOfTwo::new_unchecked(16) };
        assert_eq!(p.get(), 16, "new_unchecked(16) should return 16");
    }

    #[test_log::test]
    fn test_debug_format() {
        let p = PowerOfTwo::new(8).expect("8 is a power of two");
        assert_eq!(
            format!("{p:?}"),
            "8",
            "debug format should show the raw number"
        );
    }

    #[test_log::test]
    fn test_ordering() {
        let a = PowerOfTwo::new(4).unwrap();
        let b = PowerOfTwo::new(16).unwrap();
        assert!(a < b, "4 should be less than 16");
        assert_eq!(a.max(b), b, "max(4, 16) should be 16");
    }

    #[test_log::test]
    fn test_option_niche() {
        // Option<PowerOfTwo> should be the same size as PowerOfTwo (1 byte)
        assert_eq!(
            std::mem::size_of::<Option<PowerOfTwo>>(),
            std::mem::size_of::<PowerOfTwo>(),
            "Option<PowerOfTwo> should use niche optimization"
        );
    }

    #[test_log::test]
    fn test_size() {
        assert_eq!(
            std::mem::size_of::<PowerOfTwo>(),
            1,
            "PowerOfTwo should be 1 byte"
        );
    }
}
