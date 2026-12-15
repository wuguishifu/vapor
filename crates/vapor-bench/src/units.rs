//! Sizes, durations and rates: read from the command line and written into reports.

use std::time::Duration;

/// Reads a size: digits, then an optional unit. `k`, `m` and `g`, with or without `b` or `ib`
/// after them and in any case, are powers of 1024, since every size here is of memory.
pub fn parse_size(text: &str) -> Result<u64, String> {
    let text = text.trim();
    let digits = text.chars().take_while(char::is_ascii_digit).count();
    if digits == 0 {
        return Err(format!("{text:?} isn't a size: expected digits, e.g. 64kb"));
    }
    let number: u64 = text[..digits]
        .parse()
        .map_err(|_| format!("{text:?} is too large"))?;
    let unit: u64 = match text[digits..].to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "k" | "kb" | "kib" => 1 << 10,
        "m" | "mb" | "mib" => 1 << 20,
        "g" | "gb" | "gib" => 1 << 30,
        other => return Err(format!("{other:?} isn't a unit: use b, kb, mb or gb")),
    };
    number
        .checked_mul(unit)
        .ok_or_else(|| format!("{text:?} is too large"))
}

/// Reads a duration: a number, then `ms`, `s` or `m`. A bare number is seconds.
pub fn parse_duration(text: &str) -> Result<Duration, String> {
    let text = text.trim();
    let split = text
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .unwrap_or(text.len());
    let number: f64 = text[..split]
        .parse()
        .map_err(|_| format!("{text:?} isn't a duration, e.g. 10s"))?;
    let seconds = match &text[split..] {
        "ms" => number / 1000.0,
        "" | "s" => number,
        "m" => number * 60.0,
        other => return Err(format!("{other:?} isn't a unit: use ms, s or m")),
    };
    Duration::try_from_secs_f64(seconds).map_err(|_| format!("{text:?} is out of range"))
}

/// A duration that something is done again after, which can't be nothing: the loop that waits it
/// out would never get anywhere.
pub fn parse_interval(text: &str) -> Result<Duration, String> {
    match parse_duration(text)? {
        Duration::ZERO => Err("must be longer than 0".to_owned()),
        interval => Ok(interval),
    }
}

/// How many times a second something is done: a number that leaves a sensible time between one
/// and the next.
pub fn parse_rate(text: &str) -> Result<f64, String> {
    match text.trim().parse::<f64>() {
        Ok(rate) if (0.001..=1e6).contains(&rate) => Ok(rate),
        Ok(_) => Err("must be from 0.001 to 1000000 a second".to_owned()),
        Err(_) => Err(format!("{text:?} isn't a number")),
    }
}

/// A size the way the reports write it: `64 B`, `1 MiB`, `1.5 GiB`.
pub fn size(bytes: u64) -> String {
    const UNITS: [&str; 4] = ["B", "KiB", "MiB", "GiB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    if value.fract() == 0.0 {
        format!("{value} {}", UNITS[unit])
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}

/// Bytes per second, in MiB/s or GiB/s.
pub fn throughput(bytes: u64, elapsed: Duration) -> String {
    let per_second = bytes as f64 / elapsed.as_secs_f64().max(f64::MIN_POSITIVE);
    let mib = per_second / (1 << 20) as f64;
    if mib >= 1024.0 {
        format!("{:.2} GiB/s", mib / 1024.0)
    } else {
        format!("{mib:.0} MiB/s")
    }
}

/// Operations per second, with thousands separated so that columns of them read at a glance.
pub fn rate(per_second: f64) -> String {
    let whole = per_second.round() as u64;
    let digits = whole.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (i, digit) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(digit);
    }
    out
}

/// A latency in the unit that suits it, to three significant figures or so.
pub fn latency(value: Duration) -> String {
    let micros = value.as_secs_f64() * 1e6;
    if micros < 1000.0 {
        format!("{micros:.0} µs")
    } else if micros < 1e6 {
        let millis = micros / 1000.0;
        if millis < 10.0 {
            format!("{millis:.2} ms")
        } else {
            format!("{millis:.1} ms")
        }
    } else {
        format!("{:.2} s", micros / 1e6)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizes_are_read_in_powers_of_1024() {
        for (text, bytes) in [
            ("0", 0),
            ("64", 64),
            ("64b", 64),
            ("1k", 1024),
            ("1KB", 1024),
            ("1kib", 1024),
            ("1mb", 1 << 20),
            ("64MiB", 64 << 20),
            ("1gb", 1 << 30),
            ("2G", 2 << 30),
            (" 3mb ", 3 << 20),
        ] {
            assert_eq!(parse_size(text), Ok(bytes), "{text}");
        }
        for text in [
            "",
            "mb",
            "1.5mb",
            "1tb",
            "-1",
            "1 mb",
            "99999999999999999999gb",
        ] {
            assert!(parse_size(text).is_err(), "{text} was read");
        }
    }

    #[test]
    fn intervals_are_longer_than_nothing() {
        assert_eq!(parse_interval("10ms"), Ok(Duration::from_millis(10)));
        for text in ["0", "0s", "0ms", "0.0000000001s", "-1s", "soon"] {
            assert!(parse_interval(text).is_err(), "{text} was read");
        }
    }

    #[test]
    fn rates_are_numbers_that_can_be_kept_to() {
        for (text, rate) in [("50", 50.0), ("0.5", 0.5), ("0.001", 0.001), ("1e6", 1e6)] {
            assert_eq!(parse_rate(text), Ok(rate), "{text}");
        }
        for text in [
            "0", "-5", "nan", "inf", "-inf", "1e-300", "1e300", "", "fast",
        ] {
            assert!(parse_rate(text).is_err(), "{text} was read");
        }
    }

    #[test]
    fn durations_are_read_with_their_units() {
        assert_eq!(parse_duration("10"), Ok(Duration::from_secs(10)));
        assert_eq!(parse_duration("10s"), Ok(Duration::from_secs(10)));
        assert_eq!(parse_duration("250ms"), Ok(Duration::from_millis(250)));
        assert_eq!(parse_duration("1.5s"), Ok(Duration::from_millis(1500)));
        assert_eq!(parse_duration("2m"), Ok(Duration::from_secs(120)));
        for text in ["", "s", "10h", "ten", "-1s"] {
            assert!(parse_duration(text).is_err(), "{text} was read");
        }
    }

    #[test]
    fn sizes_are_written_in_the_largest_unit_that_fits() {
        assert_eq!(size(64), "64 B");
        assert_eq!(size(1024), "1 KiB");
        assert_eq!(size(1 << 20), "1 MiB");
        assert_eq!(size(64 << 20), "64 MiB");
        assert_eq!(size(3 << 29), "1.5 GiB");
        assert_eq!(size(4 << 30), "4 GiB");
    }

    #[test]
    fn rates_and_throughputs_are_readable() {
        assert_eq!(rate(0.4), "0");
        assert_eq!(rate(999.0), "999");
        assert_eq!(rate(1000.0), "1,000");
        assert_eq!(rate(1_234_567.8), "1,234,568");
        assert_eq!(throughput(512 << 20, Duration::from_secs(1)), "512 MiB/s");
        assert_eq!(throughput(3 << 30, Duration::from_secs(2)), "1.50 GiB/s");
    }

    #[test]
    fn latencies_are_written_in_the_unit_that_suits_them() {
        assert_eq!(latency(Duration::from_nanos(41_400)), "41 µs");
        assert_eq!(latency(Duration::from_micros(1_234)), "1.23 ms");
        assert_eq!(latency(Duration::from_micros(12_345)), "12.3 ms");
        assert_eq!(latency(Duration::from_millis(2_500)), "2.50 s");
    }
}
