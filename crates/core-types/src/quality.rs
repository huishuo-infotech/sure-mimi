//! OPC-aligned industrial data quality codes stored as compact `u16`.

use serde::{Deserialize, Serialize};
use std::fmt;

/// Compact 16-bit industrial quality code following OPC UA / classic SCADA semantics.
///
/// Top 2 bits encode major status:
/// - `0b11` (`0xC000`): Good
/// - `0b01` (`0x4000`): Uncertain
/// - `0b00` (`0x0000`): Bad
#[derive(Copy, Clone, Eq, PartialEq, Hash, Ord, PartialOrd, Serialize, Deserialize)]
#[repr(transparent)]
pub struct Quality(pub u16);

impl Quality {
    pub const GOOD: Self = Self(0xC000);
    pub const GOOD_LOCAL_OVERRIDE: Self = Self(0xC001);

    pub const UNCERTAIN: Self = Self(0x4000);
    pub const UNCERTAIN_INITIAL: Self = Self(0x4001);
    pub const UNCERTAIN_LAST_USABLE: Self = Self(0x4002);

    pub const BAD: Self = Self(0x0000);
    pub const BAD_COMM_FAILURE: Self = Self(0x0001);
    pub const BAD_CONFIG_ERROR: Self = Self(0x0002);
    pub const BAD_STALE: Self = Self(0x0003);
    pub const BAD_TYPE_MISMATCH: Self = Self(0x0004);

    #[inline(always)]
    pub const fn code(self) -> u16 {
        self.0
    }

    #[inline(always)]
    pub const fn is_good(self) -> bool {
        (self.0 & 0xC000) == 0xC000
    }

    #[inline(always)]
    pub const fn is_uncertain(self) -> bool {
        (self.0 & 0xC000) == 0x4000
    }

    #[inline(always)]
    pub const fn is_bad(self) -> bool {
        (self.0 & 0xC000) == 0x0000
    }
}

impl Default for Quality {
    #[inline(always)]
    fn default() -> Self {
        Self::UNCERTAIN_INITIAL
    }
}

impl fmt::Debug for Quality {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::GOOD => f.write_str("Good"),
            Self::GOOD_LOCAL_OVERRIDE => f.write_str("Good(LocalOverride)"),
            Self::UNCERTAIN => f.write_str("Uncertain"),
            Self::UNCERTAIN_INITIAL => f.write_str("Uncertain(Initial)"),
            Self::UNCERTAIN_LAST_USABLE => f.write_str("Uncertain(LastUsable)"),
            Self::BAD => f.write_str("Bad"),
            Self::BAD_COMM_FAILURE => f.write_str("Bad(CommFailure)"),
            Self::BAD_CONFIG_ERROR => f.write_str("Bad(ConfigError)"),
            Self::BAD_STALE => f.write_str("Bad(Stale)"),
            Self::BAD_TYPE_MISMATCH => f.write_str("Bad(TypeMismatch)"),
            Self(code) => write!(f, "Quality(0x{code:04X})"),
        }
    }
}

impl fmt::Display for Quality {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}
