//! Latencies, kept as a histogram with buckets of constant relative width.
//!
//! Each power of two is split into 128 buckets, so a recorded value is known to within 0.8%,
//! from a nanosecond to centuries, in a fixed 58 KiB. Every task keeps its own and they're merged
//! at the end, so recording is a few instructions and touches nothing shared.

use std::time::Duration;

/// Buckets per power of two, as a power of two.
const SUB_BITS: u32 = 7;
const SUB: usize = 1 << SUB_BITS;
/// Enough buckets for every `u64`.
const BUCKETS: usize = (64 - SUB_BITS as usize + 1) * SUB;

#[derive(Clone)]
pub struct Histogram {
    counts: Box<[u64]>,
    count: u64,
    min: u64,
    max: u64,
}

impl Default for Histogram {
    fn default() -> Self {
        Histogram {
            counts: vec![0; BUCKETS].into_boxed_slice(),
            count: 0,
            min: u64::MAX,
            max: 0,
        }
    }
}

impl std::fmt::Debug for Histogram {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Histogram")
            .field("count", &self.count)
            .field("min", &self.min)
            .field("max", &self.max)
            .finish()
    }
}

/// The bucket a value falls in. Values under `SUB` have a bucket each; above that, a bucket
/// holds the values that share their top `SUB_BITS + 1` bits.
fn bucket(value: u64) -> usize {
    if value < SUB as u64 {
        return value as usize;
    }
    let exponent = 63 - value.leading_zeros();
    let shift = exponent - SUB_BITS;
    let mantissa = (value >> shift) as usize;
    (shift as usize + 1) * SUB + (mantissa - SUB)
}

/// The largest value that falls in `bucket`.
fn highest(bucket: usize) -> u64 {
    if bucket < SUB {
        return bucket as u64;
    }
    let shift = (bucket / SUB - 1) as u32;
    let mantissa = (SUB + bucket % SUB) as u64;
    // The last bucket's end is u64::MAX itself, which the shift would carry past.
    ((mantissa + 1) << shift)
        .wrapping_sub(1)
        .max(mantissa << shift)
}

impl Histogram {
    pub fn record(&mut self, value: Duration) {
        self.record_nanos(u64::try_from(value.as_nanos()).unwrap_or(u64::MAX));
    }

    pub fn record_nanos(&mut self, nanos: u64) {
        self.counts[bucket(nanos)] += 1;
        self.count += 1;
        self.min = self.min.min(nanos);
        self.max = self.max.max(nanos);
    }

    /// Adds everything `other` recorded.
    pub fn merge(&mut self, other: &Histogram) {
        for (mine, theirs) in self.counts.iter_mut().zip(other.counts.iter()) {
            *mine += theirs;
        }
        self.count += other.count;
        self.min = self.min.min(other.min);
        self.max = self.max.max(other.max);
    }

    pub fn count(&self) -> u64 {
        self.count
    }

    pub fn max(&self) -> Duration {
        Duration::from_nanos(self.max)
    }

    /// The value below which a fraction `q` of what was recorded falls (`q` = 0.99 for p99),
    /// rounded up to the end of its bucket and never past the largest value recorded. Zero
    /// when nothing was.
    pub fn quantile(&self, q: f64) -> Duration {
        if self.count == 0 {
            return Duration::ZERO;
        }
        let rank = ((q.clamp(0.0, 1.0) * self.count as f64).ceil() as u64).clamp(1, self.count);
        let mut seen = 0;
        for (index, &count) in self.counts.iter().enumerate() {
            seen += count;
            if seen >= rank {
                let value = highest(index).clamp(self.min, self.max);
                return Duration::from_nanos(value);
            }
        }
        Duration::from_nanos(self.max)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buckets_are_contiguous_and_cover_every_value() {
        assert_eq!(bucket(0), 0);
        assert_eq!(bucket(u64::MAX), BUCKETS - 1);
        let mut expected = 0;
        for index in 0..BUCKETS {
            // Each bucket starts just after the one before it ends.
            assert_eq!(bucket(expected), index, "start of bucket {index}");
            let end = highest(index);
            assert_eq!(bucket(end), index, "end of bucket {index}");
            if end == u64::MAX {
                assert_eq!(index, BUCKETS - 1);
                break;
            }
            expected = end + 1;
        }
    }

    #[test]
    fn a_bucket_is_narrower_than_one_percent_of_its_values() {
        for value in [200u64, 1_000, 12_345, 1 << 20, 987_654_321, u64::MAX / 3] {
            let end = highest(bucket(value));
            assert!(end >= value);
            assert!(
                (end - value) as f64 / value as f64 <= 1.0 / 128.0,
                "{value} rounds up to {end}"
            );
        }
    }

    #[test]
    fn small_values_are_exact() {
        let mut histogram = Histogram::default();
        for nanos in 1..=100 {
            histogram.record_nanos(nanos);
        }
        assert_eq!(histogram.count(), 100);
        assert_eq!(histogram.quantile(0.5), Duration::from_nanos(50));
        assert_eq!(histogram.quantile(0.99), Duration::from_nanos(99));
        assert_eq!(histogram.quantile(1.0), Duration::from_nanos(100));
        assert_eq!(histogram.quantile(0.0), Duration::from_nanos(1));
    }

    #[test]
    fn quantiles_of_a_uniform_spread_are_where_they_should_be() {
        let mut histogram = Histogram::default();
        // One to a hundred thousand microseconds.
        for micros in 1..=100_000u64 {
            histogram.record(Duration::from_micros(micros));
        }
        for (q, expected_micros) in [(0.5, 50_000.0), (0.99, 99_000.0), (0.999, 99_900.0)] {
            let got = histogram.quantile(q).as_secs_f64() * 1e6;
            let error = (got - expected_micros) / expected_micros;
            assert!(
                (0.0..=0.01).contains(&error),
                "p{q}: {got}µs, expected {expected_micros}µs"
            );
        }
    }

    #[test]
    fn a_quantile_never_passes_the_largest_value() {
        let mut histogram = Histogram::default();
        histogram.record_nanos(1_000_001);
        assert_eq!(histogram.quantile(0.5), Duration::from_nanos(1_000_001));
        assert_eq!(histogram.max(), Duration::from_nanos(1_000_001));
    }

    #[test]
    fn an_outlier_shows_only_in_the_tail() {
        let mut histogram = Histogram::default();
        for _ in 0..999 {
            histogram.record(Duration::from_micros(100));
        }
        histogram.record(Duration::from_secs(2));
        assert!(histogram.quantile(0.99) < Duration::from_micros(101));
        assert!(histogram.quantile(0.999) < Duration::from_micros(101));
        assert_eq!(histogram.quantile(0.9999), Duration::from_secs(2));
    }

    #[test]
    fn merging_is_the_same_as_recording_everything_in_one() {
        let mut one = Histogram::default();
        let mut a = Histogram::default();
        let mut b = Histogram::default();
        for i in 0..10_000u64 {
            let nanos = i * i % 7_919 * 1_000;
            one.record_nanos(nanos);
            if i % 3 == 0 {
                a.record_nanos(nanos);
            } else {
                b.record_nanos(nanos);
            }
        }
        a.merge(&b);
        assert_eq!(a.count(), one.count());
        for q in [0.0, 0.5, 0.9, 0.99, 0.999, 1.0] {
            assert_eq!(a.quantile(q), one.quantile(q));
        }
        assert_eq!(a.max(), one.max());
    }

    #[test]
    fn an_empty_histogram_says_zero() {
        let histogram = Histogram::default();
        assert_eq!(histogram.quantile(0.99), Duration::ZERO);
        assert_eq!(histogram.count(), 0);
    }
}
