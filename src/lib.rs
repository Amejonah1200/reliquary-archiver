/// Adds whatever `/metrics` is told to count, or nothing at all when the `metrics` feature isn't
/// built in. One gate here means the accounting lines never carry a `cfg` of their own.
#[cfg(feature = "metrics")]
macro_rules! counted {
    ($($count:tt)*) => { $($count)* };
}

#[cfg(not(feature = "metrics"))]
macro_rules! counted {
    ($($count:tt)*) => {};
}

pub mod export;
#[cfg(feature = "metrics")]
pub mod metrics;
