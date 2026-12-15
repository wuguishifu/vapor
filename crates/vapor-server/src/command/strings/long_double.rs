//! `INCRBYFLOAT`'s arithmetic, as Redis on x86-64 does it.
//!
//! Redis reads both numbers into a C `long double` with `strtold`, adds them, and prints the sum
//! with `%.17Lf` before trimming trailing zeros. On x86-64 a `long double` is the x87 extended
//! format: a 64-bit significand with an explicit integer bit, and exponents down to 2^-16445.
//! An `f64` gives visibly different answers (`5000 + 1.1` prints as `5001.1` there, where Redis
//! prints `5001.10000000000000009`), so this works in that format instead, on every platform.
//!
//! Each of the three steps is exact and then rounded once, as the C library does it: parsing is
//! correctly rounded (glibc's `strtold` is), addition is the x87's round to nearest, ties to
//! even, and printing rounds the exact binary value to 17 decimals, ties to even. The exact
//! values are held in a small unsigned big integer. The inputs are at most 5 KiB long, so none
//! of this is ever more than a few thousand 64-bit words of work.

use std::cmp::Ordering;

/// The longest number Redis reads, plus one: its `MAX_LONG_DOUBLE_CHARS`.
const MAX_CHARS: usize = 5 * 1024;
/// The exponent of a significand's last bit in the smallest normal numbers and every subnormal
/// one: the x87's minimum exponent, less 63 for the bits of the significand.
const MIN_EXP: i64 = -16445;
/// The exponent of a significand's last bit in the largest numbers.
const MAX_EXP: i64 = 16320;

/// Why `INCRBYFLOAT` can't give an answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum FloatError {
    /// A number didn't read as one: `ERR value is not a valid float`.
    NotAFloat,
    /// The sum is infinite or not a number.
    NanOrInfinity,
}

/// What `INCRBYFLOAT` stores and replies with: `value + increment`, printed as Redis prints it.
/// A key that doesn't exist is `value: None`, which counts as 0.
///
/// The value is read first, as Redis reads it, though both give the same error.
pub(super) fn increment(value: Option<&[u8]>, increment: &[u8]) -> Result<String, FloatError> {
    let value = match value {
        Some(text) => parse(text).ok_or(FloatError::NotAFloat)?,
        None => Number::Finite(Extended::ZERO),
    };
    let increment = parse(increment).ok_or(FloatError::NotAFloat)?;
    match (value, increment) {
        (Number::Finite(a), Number::Finite(b)) => {
            let sum = add(a, b).ok_or(FloatError::NanOrInfinity)?;
            Ok(format(sum))
        }
        // Infinity plus anything is infinite, or not a number when the signs differ.
        _ => Err(FloatError::NanOrInfinity),
    }
}

/// A number as `strtold` reads it: NaN is refused before it gets this far.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Number {
    Finite(Extended),
    Infinite,
}

/// A finite x87 extended value: `(-1)^negative * significand * 2^exp`. A normal number has the
/// significand's top bit set and an exponent of at least [`MIN_EXP`]; a subnormal one has
/// [`MIN_EXP`] and a smaller significand.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Extended {
    negative: bool,
    significand: u64,
    exp: i64,
}

impl Extended {
    const ZERO: Extended = Extended {
        negative: false,
        significand: 0,
        exp: 0,
    };

    fn is_zero(self) -> bool {
        self.significand == 0
    }
}

/// Rounds `magnitude * 2^exp`, plus something less than one unit of `magnitude`'s last bit when
/// `sticky`, to the nearest x87 value, ties to even. `None` if it's too large: infinity.
///
/// A caller that passes `sticky` gives a magnitude of more than 65 bits, so that the bit the
/// rounding looks at is one of the magnitude's own.
fn round(negative: bool, magnitude: &Big, exp: i64, sticky: bool) -> Option<Extended> {
    if magnitude.is_zero() {
        return Some(Extended {
            negative,
            ..Extended::ZERO
        });
    }
    let bits = magnitude.bits() as i64;
    // Keep 64 bits, or fewer where the result is subnormal.
    let mut shift = bits - 64;
    if exp + shift < MIN_EXP {
        shift = MIN_EXP - exp;
    }
    debug_assert!(!sticky || shift > 0, "too few bits to round with");
    let (mut significand, half, rest) = if shift > 0 {
        let shift = shift as u64;
        (
            magnitude.shr(shift).low(),
            magnitude.bit(shift - 1),
            sticky || magnitude.any_below(shift - 1),
        )
    } else {
        (magnitude.low() << -shift, false, sticky)
    };
    let mut exp = exp + shift;
    if half && (rest || significand & 1 == 1) {
        significand = significand.wrapping_add(1);
        if significand == 0 {
            significand = 1 << 63;
            exp += 1;
        }
    }
    if exp > MAX_EXP {
        return None;
    }
    Some(Extended {
        negative,
        significand,
        exp: if significand == 0 { 0 } else { exp },
    })
}

/// `a + b`, rounded as the x87 rounds it. `None` if the sum overflows.
fn add(a: Extended, b: Extended) -> Option<Extended> {
    if b.is_zero() {
        // -0 + -0 is -0, and x + 0 is x.
        return Some(if a.is_zero() {
            Extended {
                negative: a.negative && b.negative,
                ..Extended::ZERO
            }
        } else {
            a
        });
    }
    if a.is_zero() {
        return Some(b);
    }
    // The exact sum, on the grid of the smaller of the two last bits.
    let exp = a.exp.min(b.exp);
    let ma = Big::from(a.significand).shl((a.exp - exp) as u64);
    let mb = Big::from(b.significand).shl((b.exp - exp) as u64);
    if a.negative == b.negative {
        return round(a.negative, &ma.add(&mb), exp, false);
    }
    match ma.cmp(&mb) {
        // Rounding to nearest, x - x is +0.
        Ordering::Equal => Some(Extended::ZERO),
        Ordering::Greater => round(a.negative, &ma.sub(&mb), exp, false),
        Ordering::Less => round(b.negative, &mb.sub(&ma), exp, false),
    }
}

/// `x` as Redis prints a `long double` for people (`ld2string` with `LD_STR_HUMAN`): `%.17Lf`,
/// then without trailing zeros, without a trailing point, and with `-0` as `0`.
fn format(x: Extended) -> String {
    let mut scaled = Big::from(x.significand);
    scaled.mul_small(100_000_000_000_000_000); // 10^17
    let digits = if x.exp >= 0 {
        scaled.shl(x.exp as u64)
    } else {
        let shift = x.exp.unsigned_abs();
        let mut whole = scaled.shr(shift);
        let half = scaled.bit(shift - 1);
        if half && (scaled.any_below(shift - 1) || whole.low() & 1 == 1) {
            whole.add_small(1);
        }
        whole
    };
    let mut digits = digits.to_decimal();
    if digits.len() < 18 {
        digits.insert_str(0, &"0".repeat(18 - digits.len()));
    }
    let point = digits.len() - 17;
    let mut text = String::with_capacity(digits.len() + 2);
    if x.negative {
        text.push('-');
    }
    text.push_str(&digits[..point]);
    let fraction = digits[point..].trim_end_matches('0');
    if !fraction.is_empty() {
        text.push('.');
        text.push_str(fraction);
    }
    if text == "-0" {
        text.remove(0);
    }
    text
}

/// Reads a number as Redis's `string2ld` does: `strtold` in the C locale, which has to take the
/// whole text, where the text doesn't start with a space, isn't NaN, and neither overflows nor
/// underflows to zero. `strtold` takes decimal and hexadecimal numbers and `inf`, `infinity` and
/// `nan` in any case, each with an optional sign.
fn parse(text: &[u8]) -> Option<Number> {
    if text.is_empty() || text.len() >= MAX_CHARS {
        return None;
    }
    let (negative, rest) = match text {
        [b'-', rest @ ..] => (true, rest),
        [b'+', rest @ ..] => (false, rest),
        _ => (false, text),
    };
    if rest.eq_ignore_ascii_case(b"inf") || rest.eq_ignore_ascii_case(b"infinity") {
        return Some(Number::Infinite);
    }
    let finite = match rest {
        [b'0', b'x' | b'X', hex @ ..] => parse_hex(negative, hex)?,
        _ => parse_decimal(negative, rest)?,
    };
    Some(Number::Finite(finite))
}

/// Splits `text` into a mantissa of `digit`s with at most one point, and an exponent introduced
/// by one of `marks`. `None` unless that's all there is and the mantissa has a digit.
fn split_number(
    text: &[u8],
    digit: fn(&u8) -> bool,
    marks: [u8; 2],
) -> Option<(&[u8], &[u8], i64)> {
    let whole_len = text.iter().take_while(|byte| digit(byte)).count();
    let (whole, rest) = text.split_at(whole_len);
    let (fraction, rest) = match rest {
        [b'.', rest @ ..] => {
            let len = rest.iter().take_while(|byte| digit(byte)).count();
            rest.split_at(len)
        }
        _ => (&[][..], rest),
    };
    if whole.is_empty() && fraction.is_empty() {
        return None;
    }
    let exponent = match rest {
        [] => 0,
        [mark, exponent @ ..] if marks.contains(mark) => parse_exponent(exponent)?,
        _ => return None,
    };
    Some((whole, fraction, exponent))
}

/// An exponent's decimal digits, with an optional sign, saturated far beyond any that matters.
fn parse_exponent(text: &[u8]) -> Option<i64> {
    let (negative, digits) = match text {
        [b'-', rest @ ..] => (true, rest),
        [b'+', rest @ ..] => (false, rest),
        _ => (false, text),
    };
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let value = digits.iter().fold(0i64, |value, digit| {
        (value * 10 + i64::from(digit - b'0')).min(1 << 40)
    });
    Some(if negative { -value } else { value })
}

/// A decimal number, correctly rounded. `None` if it isn't one, or overflows, or is too small
/// to be anything but zero when it isn't zero.
fn parse_decimal(negative: bool, text: &[u8]) -> Option<Extended> {
    let (whole, fraction, exponent) = split_number(text, u8::is_ascii_digit, [b'e', b'E'])?;
    // The digits from the first that isn't zero, and the power of ten of the last one.
    let mut digits: Vec<u8> = whole.iter().chain(fraction).copied().collect();
    let leading = digits.iter().take_while(|&&digit| digit == b'0').count();
    digits.drain(..leading);
    let mut exp10 = exponent - fraction.len() as i64;
    while digits.last() == Some(&b'0') {
        digits.pop();
        exp10 += 1;
    }
    if digits.is_empty() {
        return Some(Extended {
            negative,
            ..Extended::ZERO
        });
    }
    // The value is at least 10^(len - 1 + exp10) and less than 10^(len + exp10). The largest
    // finite value is about 1.19e4932, and anything under half the smallest subnormal one,
    // about 1.8e-4951, rounds to zero.
    let magnitude = digits.len() as i64 + exp10;
    if magnitude > 4933 || magnitude <= -4951 {
        return None;
    }
    let mut value = Big::default();
    for chunk in digits.chunks(19) {
        let chunk_value = chunk
            .iter()
            .fold(0u64, |value, digit| value * 10 + u64::from(digit - b'0'));
        value.mul_small(10u64.pow(chunk.len() as u32));
        value.add_small(chunk_value);
    }
    let rounded = if exp10 >= 0 {
        value.mul_pow10(exp10 as u64);
        round(negative, &value, 0, false)?
    } else {
        // value / 10^n, with enough bits shifted in first that the quotient has well over the
        // 64 that are kept. Dividing in steps loses nothing: floor(floor(x / a) / b) is
        // floor(x / ab), and any remainder along the way is something below the last bit.
        let n = exp10.unsigned_abs();
        let shift = (n * 3322).div_ceil(1000) + 68;
        let shift = shift.saturating_sub(value.bits());
        let mut quotient = value.shl(shift);
        let mut sticky = false;
        let mut left = n;
        while left > 0 {
            let step = left.min(19);
            sticky |= quotient.div_small(10u64.pow(step as u32)) != 0;
            left -= step;
        }
        round(negative, &quotient, -(shift as i64), sticky)?
    };
    // A number that isn't zero but rounds to zero underflowed, which `strtold` reports and
    // Redis refuses.
    (!rounded.is_zero()).then_some(rounded)
}

/// A hexadecimal number after its `0x`, such as `1.8p3`, rounded to the nearest. `None` if it
/// isn't one, or overflows, or underflows to zero.
fn parse_hex(negative: bool, text: &[u8]) -> Option<Extended> {
    let (whole, fraction, exponent) = split_number(text, u8::is_ascii_hexdigit, [b'p', b'P'])?;
    let mut value = Big::default();
    for digit in whole.iter().chain(fraction) {
        let digit = (*digit as char).to_digit(16).expect("a hex digit");
        value.mul_small(16);
        value.add_small(u64::from(digit));
    }
    if value.is_zero() {
        return Some(Extended {
            negative,
            ..Extended::ZERO
        });
    }
    let exp = exponent - 4 * fraction.len() as i64;
    // Bounds well outside the range, so the shifts below stay small.
    let top = value.bits() as i64 + exp;
    if !(-16500..=16400).contains(&top) {
        return None;
    }
    let rounded = round(negative, &value, exp, false)?;
    (!rounded.is_zero()).then_some(rounded)
}

/// An unsigned integer of any size, as little-endian 64-bit words with no zero word at the top.
/// Just what the conversions above need.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Big(Vec<u64>);

impl From<u64> for Big {
    fn from(value: u64) -> Big {
        let mut big = Big(vec![value]);
        big.trim();
        big
    }
}

impl Big {
    fn trim(&mut self) {
        while self.0.last() == Some(&0) {
            self.0.pop();
        }
    }

    fn is_zero(&self) -> bool {
        self.0.is_empty()
    }

    /// The lowest 64 bits.
    fn low(&self) -> u64 {
        self.0.first().copied().unwrap_or(0)
    }

    /// How many bits it takes, to its highest set bit.
    fn bits(&self) -> u64 {
        match self.0.last() {
            None => 0,
            Some(top) => 64 * self.0.len() as u64 - u64::from(top.leading_zeros()),
        }
    }

    fn bit(&self, index: u64) -> bool {
        let word = (index / 64) as usize;
        self.0
            .get(word)
            .is_some_and(|word| word >> (index % 64) & 1 == 1)
    }

    /// Whether any bit below `index` is set.
    fn any_below(&self, index: u64) -> bool {
        let words = (index / 64) as usize;
        let within = self.0.iter().take(words).any(|&word| word != 0);
        let bits = index % 64;
        within
            || (bits > 0
                && self
                    .0
                    .get(words)
                    .is_some_and(|word| word & ((1 << bits) - 1) != 0))
    }

    fn shl(&self, shift: u64) -> Big {
        if self.is_zero() {
            return Big::default();
        }
        let words = (shift / 64) as usize;
        let bits = shift % 64;
        let mut out = vec![0; words];
        out.reserve(self.0.len() + 1);
        if bits == 0 {
            out.extend_from_slice(&self.0);
        } else {
            let mut carry = 0;
            for &word in &self.0 {
                out.push(word << bits | carry);
                carry = word >> (64 - bits);
            }
            out.push(carry);
        }
        let mut big = Big(out);
        big.trim();
        big
    }

    fn shr(&self, shift: u64) -> Big {
        let words = (shift / 64) as usize;
        if words >= self.0.len() {
            return Big::default();
        }
        let bits = shift % 64;
        let source = &self.0[words..];
        let out = if bits == 0 {
            source.to_vec()
        } else {
            (0..source.len())
                .map(|i| {
                    let high = source.get(i + 1).map_or(0, |next| next << (64 - bits));
                    source[i] >> bits | high
                })
                .collect()
        };
        let mut big = Big(out);
        big.trim();
        big
    }

    fn mul_small(&mut self, factor: u64) {
        let mut carry = 0u128;
        for word in &mut self.0 {
            let product = u128::from(*word) * u128::from(factor) + carry;
            *word = product as u64;
            carry = product >> 64;
        }
        if carry != 0 {
            self.0.push(carry as u64);
        }
        self.trim();
    }

    /// Multiplies by 10^n.
    fn mul_pow10(&mut self, mut n: u64) {
        while n > 0 {
            let step = n.min(19);
            self.mul_small(10u64.pow(step as u32));
            n -= step;
        }
    }

    fn add_small(&mut self, mut addend: u64) {
        for word in &mut self.0 {
            if addend == 0 {
                return;
            }
            let (sum, overflow) = word.overflowing_add(addend);
            *word = sum;
            addend = u64::from(overflow);
        }
        if addend != 0 {
            self.0.push(addend);
        }
    }

    /// Divides in place and returns the remainder. `divisor` isn't 0.
    fn div_small(&mut self, divisor: u64) -> u64 {
        let mut remainder = 0u128;
        for word in self.0.iter_mut().rev() {
            let current = remainder << 64 | u128::from(*word);
            *word = (current / u128::from(divisor)) as u64;
            remainder = current % u128::from(divisor);
        }
        self.trim();
        remainder as u64
    }

    fn add(&self, other: &Big) -> Big {
        let (long, short) = if self.0.len() >= other.0.len() {
            (self, other)
        } else {
            (other, self)
        };
        let mut out = Vec::with_capacity(long.0.len() + 1);
        let mut carry = false;
        for (i, &word) in long.0.iter().enumerate() {
            let (sum, first) = word.overflowing_add(short.0.get(i).copied().unwrap_or(0));
            let (sum, second) = sum.overflowing_add(u64::from(carry));
            out.push(sum);
            carry = first || second;
        }
        if carry {
            out.push(1);
        }
        Big(out)
    }

    /// `self - other`, where `other` is no greater.
    fn sub(&self, other: &Big) -> Big {
        let mut out = Vec::with_capacity(self.0.len());
        let mut borrow = false;
        for (i, &word) in self.0.iter().enumerate() {
            let (difference, first) = word.overflowing_sub(other.0.get(i).copied().unwrap_or(0));
            let (difference, second) = difference.overflowing_sub(u64::from(borrow));
            out.push(difference);
            borrow = first || second;
        }
        debug_assert!(!borrow, "subtracted a larger number");
        let mut big = Big(out);
        big.trim();
        big
    }

    fn cmp(&self, other: &Big) -> Ordering {
        self.0
            .len()
            .cmp(&other.0.len())
            .then_with(|| self.0.iter().rev().cmp(other.0.iter().rev()))
    }

    fn to_decimal(&self) -> String {
        const STEP: u64 = 10_000_000_000_000_000_000; // 10^19
        let mut rest = self.clone();
        let mut groups = Vec::new();
        while !rest.is_zero() {
            groups.push(rest.div_small(STEP));
        }
        let Some((first, others)) = groups.split_last() else {
            return "0".to_owned();
        };
        let mut text = first.to_string();
        for group in others.iter().rev() {
            text.push_str(&format!("{group:019}"));
        }
        text
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn incr(value: Option<&str>, by: &str) -> Result<String, FloatError> {
        increment(value.map(str::as_bytes), by.as_bytes())
    }

    #[track_caller]
    fn check(value: Option<&str>, by: &str, expected: &str) {
        assert_eq!(
            incr(value, by).as_deref(),
            Ok(expected),
            "{value:?} + {by:?}"
        );
    }

    // Every expected answer here is what Redis 7.4 on x86-64 replies. Those marked differ on
    // arm64, whose `long double` is 128 bits wide.

    #[test]
    fn sums_print_as_redis_prints_them() {
        check(None, "10.5", "10.5");
        check(Some("10.5"), "0.1", "10.6");
        check(Some("5.0e3"), "2.0e2", "5200");
        check(Some("1.5"), "-1.5", "0");
        check(Some("1"), "1e-20", "1");
        check(Some("-1"), "1e-20", "-1");
        check(None, "0.1", "0.1");
        check(None, "1.1", "1.1");
        check(None, "1e17", "100000000000000000");
        check(None, "1e20", "100000000000000000000");
        check(None, "0.30000000000000000004", "0.3");
        check(None, "3.0000000000000000000001", "3");
        check(None, "2.5e-17", "0.00000000000000002");
        check(None, "0.000000000000000015", "0.00000000000000002");
        check(None, "-0.000000000000000015", "-0.00000000000000002");
        check(None, "0.000000000000000005", "0");
        check(
            None,
            "1.23456789012345678901234567890e-5",
            "0.00001234567890123",
        );
    }

    #[test]
    fn sums_have_x87_precision() {
        // arm64: 5001.1
        check(Some("5.0e3"), "1.1", "5001.10000000000000009");
        // arm64: 1000000000000000000.09999999999999998
        check(
            Some("1000000000000000000"),
            "0.1",
            "1000000000000000000.125",
        );
        // arm64: 123456789.123456789
        check(None, "123456789.123456789", "123456789.12345678899873747");
        // arm64: 12345678901234567890.5
        check(None, "12345678901234567890.5", "12345678901234567890");
        // arm64: 1000000000000000000000000000000
        check(None, "1e30", "1000000000000000000024696061952");
        // arm64: 99999999999999999999999999.5
        check(
            None,
            "99999999999999999999999999.5",
            "100000000000000000000000000",
        );
    }

    #[test]
    fn sums_of_all_sizes() {
        // A sample of 900 random and hard cases checked against Redis on x86-64.
        for (value, by, expected) in [
            (
                "38629880965784113195.247530151542738677",
                "1230156682395.1521911",
                "38629882195940795592",
            ),
            (
                "727062179473666137.17482144350526720241",
                "9361505434388978196",
                "10088567613862644333",
            ),
            (
                "-4657651576214667603",
                "584.601571670",
                "-4657651576214667018.5",
            ),
            (
                "81134.749456393508",
                "-4205007542808447208",
                "-4205007542808366073.25",
            ),
            (
                "9.999e-9",
                "10728.0000000576815177813",
                "10728.00000006768051719",
            ),
            (
                "0",
                "49016796649472460.66977308621",
                "49016796649472460.66796875",
            ),
            (
                "1e-4940",
                "1.000000000000000050000000000000000000e-2",
                "0.01",
            ),
            (
                "1e-4940",
                "856707578592208695081635.15351420996522150732133657140775171",
                "856707578592208695066624",
            ),
            (
                "0.5",
                "9.16345052244070691825093980765121726761751158116481e-4900",
                "0.5",
            ),
            ("-1", "0xFED170cd7EB312eE.E6AC6fb4Ac32p-16264", "-1"),
            ("0", "0xcf5fBD.1dfd9AcD9bA9fE8B9F9p-14740", "0"),
        ] {
            check(Some(value), by, expected);
        }
        assert_eq!(
            incr(
                Some("-1e4000"),
                "3.4853038118373068255116263536489170e-4952"
            ),
            Err(FloatError::NotAFloat)
        );
    }

    #[test]
    fn printing_rounds_ties_to_even() {
        // 2^-18 and 3 * 2^-18 end in a 5 at the 18th decimal.
        check(None, "0.000003814697265625", "0.00000381469726562");
        check(None, "0.000011444091796875", "0.00001144409179688");
    }

    #[test]
    fn zero_has_no_sign() {
        check(Some("0"), "-0", "0");
        check(Some("-0"), "0", "0");
        check(None, "-0.0", "0");
        check(None, "0e99999", "0");
        check(Some("-0"), "-0", "0");
    }

    #[test]
    fn what_strtold_reads() {
        check(None, ".5", "0.5");
        check(None, "5.", "5");
        check(None, "+.5e1", "5");
        check(None, "0x10", "16");
        check(None, "0x1.8p1", "3");
        check(None, "0X.8P1", "1");
        check(None, "007", "7");
        check(None, "1E+2", "100");
        check(None, "1e0000000000000000000000000000002", "100");
        for text in [
            "", ".", "e5", "1e", "1e+", "0x", "0x1p", "0x.p1", "0xg", " 1", "1 ", "\t1", "1.5x",
            "--1", "+-1", "1..5", "1,5", "nan", "NaN", "-nan", "nan(1)", "infinit", "infx",
            "1\x002", "0b1", "1_000",
        ] {
            assert_eq!(
                incr(None, text),
                Err(FloatError::NotAFloat),
                "{text:?} isn't a number"
            );
            assert_eq!(
                incr(Some(text), "1"),
                Err(FloatError::NotAFloat),
                "{text:?} isn't a number"
            );
        }
        let long = format!("0.{}", "1".repeat(MAX_CHARS - 3));
        check(None, &long, "0.11111111111111111");
        let longer = format!("0.{}", "1".repeat(MAX_CHARS - 2));
        assert_eq!(incr(None, &longer), Err(FloatError::NotAFloat));
    }

    #[test]
    fn infinity_is_read_but_never_the_answer() {
        for text in ["inf", "-inf", "INF", "infinity", "-Infinity", "+inf"] {
            assert_eq!(incr(None, text), Err(FloatError::NanOrInfinity), "{text:?}");
            assert_eq!(
                incr(Some(text), "1"),
                Err(FloatError::NanOrInfinity),
                "{text:?}"
            );
        }
        assert_eq!(incr(Some("inf"), "-inf"), Err(FloatError::NanOrInfinity));
        assert_eq!(
            incr(Some("1e4932"), "1e4932"),
            Err(FloatError::NanOrInfinity)
        );
    }

    #[test]
    fn the_ends_of_the_range() {
        // Too large, and too small to be anything but zero, are refused as not numbers.
        for text in [
            "1e4933",
            "1e-5000",
            "1e-4951",
            "0x1p-16446",
            "0x1p-16447",
            "0x1.ffffffffffffffffp16383",
            "0x1p16384",
            "1e99999999999999999999",
            "1e-99999999999999999999",
        ] {
            assert_eq!(incr(None, text), Err(FloatError::NotAFloat), "{text:?}");
        }
        // The smallest subnormal number rounds to zero at 17 decimals, but it's a number.
        check(None, "0x1p-16445", "0");
        check(None, "1e-4950", "0");

        // The largest finite value. Redis prints all 4933 of its digits.
        let largest = incr(None, "0x1.fffffffffffffffep16383").unwrap();
        assert_eq!(largest.len(), 4933);
        assert!(largest.starts_with("118973149535723176502126385303097020516906332229462420"));
        assert!(largest.ends_with("444156604419552086811989770240"));
        // Adding 1 to it changes nothing, and parsing its decimal form gets it back.
        let near = incr(Some("1.18973149535723176502e+4932"), "1").unwrap();
        assert_eq!(near, largest);
        assert_eq!(incr(Some(&largest), "0").unwrap(), largest);
    }

    #[test]
    fn decimal_reading_is_correctly_rounded() {
        // Halfway between two x87 values near 1: 1 + 2^-64. Ties go to even, which is 1.
        // Just above it rounds up, to 1 + 2^-63, which prints as 1.0000000000000000001 at
        // 19 decimals but as 1 at 17.
        let tie = parse(b"1.0000000000000000000542101086242752217003726400434970855712890625");
        let one = parse(b"1");
        assert_eq!(tie, one);
        let above = parse(b"1.00000000000000000005421010862427522170037264004349708557128906251");
        assert_ne!(above, one);
        assert_eq!(
            above,
            Some(Number::Finite(Extended {
                negative: false,
                significand: (1 << 63) + 1,
                exp: -63,
            }))
        );
        assert_eq!(parse(b"0.1"), parse(b"0x1.999999999999999ap-4"));
    }

    #[test]
    fn big_integers() {
        let big = Big::from(u64::MAX).shl(100);
        assert_eq!(big.bits(), 164);
        assert!(big.bit(100) && big.bit(163) && !big.bit(99) && !big.bit(164));
        assert!(big.any_below(101) && !big.any_below(100));
        assert_eq!(big.shr(100), Big::from(u64::MAX));
        assert_eq!(big.shr(164), Big::default());
        let sum = big.add(&Big::from(1));
        assert_eq!(sum.sub(&big), Big::from(1));
        assert_eq!(sum.cmp(&big), Ordering::Greater);
        let mut n = Big::from(1);
        n.mul_pow10(40);
        assert_eq!(n.to_decimal(), format!("1{}", "0".repeat(40)));
        assert_eq!(n.div_small(7), 10u64.pow(40 % 6) % 7);
        assert_eq!(Big::default().to_decimal(), "0");
    }
}
