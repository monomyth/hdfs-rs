//! QJM epoch. A writer must present an epoch strictly above the last promise.
//!
//! The files Hadoop uses are `last-promised-epoch` and `last-writer-epoch`.
//! [`crate::Journal`] persists them. This comparison is the fencing rule.

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Epoch(u64);

impl Epoch {
    #[must_use]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }

    /// True when `self` is strictly newer than `previous`.
    #[must_use]
    pub const fn fences(self, previous: Self) -> bool {
        self.0 > previous.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_higher_epoch_fences() {
        let promised = Epoch::new(0);
        assert!(!Epoch::new(0).fences(promised));
        assert!(Epoch::new(1).fences(promised));
        assert!(!Epoch::new(1).fences(Epoch::new(1)));
        assert!(Epoch::new(2).fences(Epoch::new(1)));
    }
}
