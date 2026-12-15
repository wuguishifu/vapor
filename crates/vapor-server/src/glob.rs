//! Redis's glob patterns, as `KEYS`, `SCAN ... MATCH`, `CONFIG GET` and `COMMAND LIST` match them.

/// Whether `text` matches `pattern`, exactly as Redis's `stringmatchlen` decides it:
///
/// - `*` matches any run of bytes, `?` any one byte;
/// - `[abc]` matches one byte of a set, `[a-z]` one of a range, and `[^...]` one that isn't;
/// - `\` makes the next byte literal.
///
/// With `nocase`, ASCII letters match in either case.
///
/// Its odd corners are Redis's too: a `[` with no `]` takes the rest of the pattern as its set,
/// a `\` at the very end matches a backslash, and no pattern but the empty one matches empty
/// text, not even `*` (Redis's `KEYS *` finds an empty key because it never asks).
pub fn glob_match(pattern: &[u8], text: &[u8], nocase: bool) -> bool {
    let mut skip_longer = false;
    matches(pattern, text, nocase, &mut skip_longer, 0)
}

/// How deep `*`s may nest before a pattern is given up on, as in Redis. It bounds the stack, and
/// together with `skip_longer` it bounds the time a hostile pattern can take.
const MAX_NESTING: usize = 1000;

fn matches(
    mut pattern: &[u8],
    mut text: &[u8],
    nocase: bool,
    skip_longer: &mut bool,
    nesting: usize,
) -> bool {
    if nesting > MAX_NESTING {
        return false;
    }
    let same = |a: u8, b: u8| {
        if nocase {
            a.eq_ignore_ascii_case(&b)
        } else {
            a == b
        }
    };
    while !pattern.is_empty() && !text.is_empty() {
        match pattern[0] {
            b'*' => {
                while pattern.len() > 1 && pattern[1] == b'*' {
                    pattern = &pattern[1..];
                }
                if pattern.len() == 1 {
                    return true;
                }
                while !text.is_empty() {
                    if matches(&pattern[1..], text, nocase, skip_longer, nesting + 1) {
                        return true;
                    }
                    if *skip_longer {
                        return false;
                    }
                    text = &text[1..];
                }
                // The rest of the pattern matches nowhere in the rest of the text. An earlier
                // `*` taking more of the text would only leave less of it to match against, so
                // there's no point in trying.
                *skip_longer = true;
                return false;
            }
            b'?' => text = &text[1..],
            b'[' => {
                pattern = &pattern[1..];
                let negate = pattern.first() == Some(&b'^');
                if negate {
                    pattern = &pattern[1..];
                }
                let byte = text[0];
                let mut found = false;
                // Ends with `pattern` at the closing bracket, or empty if there isn't one.
                loop {
                    match pattern {
                        [] | [b']', ..] => break,
                        [b'\\', escaped, ..] => {
                            found |= *escaped == byte;
                            pattern = &pattern[2..];
                        }
                        [low, b'-', high, ..] => {
                            let (mut low, mut high) = (*low.min(high), *low.max(high));
                            let mut byte = byte;
                            if nocase {
                                low = low.to_ascii_lowercase();
                                high = high.to_ascii_lowercase();
                                byte = byte.to_ascii_lowercase();
                            }
                            found |= (low..=high).contains(&byte);
                            pattern = &pattern[3..];
                        }
                        [literal, ..] => {
                            found |= same(*literal, byte);
                            pattern = &pattern[1..];
                        }
                    }
                }
                if found == negate {
                    return false;
                }
                text = &text[1..];
            }
            byte => {
                let literal = match (byte, pattern.get(1)) {
                    (b'\\', Some(escaped)) => {
                        pattern = &pattern[1..];
                        *escaped
                    }
                    _ => byte,
                };
                if !same(literal, text[0]) {
                    return false;
                }
                text = &text[1..];
            }
        }
        // Past what was just matched: one byte, or a set's closing bracket (a set that never
        // closed has already used the pattern up).
        pattern = pattern.get(1..).unwrap_or_default();
        if text.is_empty() {
            // Whatever is left of the pattern has to match nothing, which only `*`s do.
            while pattern.first() == Some(&b'*') {
                pattern = &pattern[1..];
            }
            break;
        }
    }
    pattern.is_empty() && text.is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[track_caller]
    fn check(pattern: &str, text: &str, expected: bool) {
        assert_eq!(
            glob_match(pattern.as_bytes(), text.as_bytes(), false),
            expected,
            "{pattern:?} against {text:?}"
        );
    }

    #[test]
    fn literals() {
        check("", "", true);
        check("", "a", false);
        check("a", "", false);
        check("abc", "abc", true);
        check("abc", "abd", false);
        check("abc", "ab", false);
        check("ab", "abc", false);
    }

    #[test]
    fn stars_and_question_marks() {
        check("*", "anything", true);
        check("**", "anything", true);
        check("a*", "a", true);
        check("a*", "abc", true);
        check("a*", "ba", false);
        check("*a", "ba", true);
        check("*a", "ab", false);
        check("a*c", "abc", true);
        check("a*c", "ac", true);
        check("a*c", "abcd", false);
        check("a*b*c", "aXbYc", true);
        check("a*b*c", "aXbY", false);
        check("?", "a", true);
        check("?", "", false);
        check("?", "ab", false);
        check("a?c", "abc", true);
        check("a?c", "ac", false);
        check("h?llo", "hello", true);
        check("h*llo", "heeeello", true);
        check("maxmemory*", "maxmemory-policy", true);
        check("*max*", "proto-max-bulk-len", true);
        check("a***", "a", true);
        check("a*?", "a", false);
        check("a*?", "ab", true);
    }

    #[test]
    fn sets() {
        check("h[ae]llo", "hello", true);
        check("h[ae]llo", "hallo", true);
        check("h[ae]llo", "hillo", false);
        check("h[^e]llo", "hallo", true);
        check("h[^e]llo", "hello", false);
        check("h[a-b]llo", "hallo", true);
        check("h[a-b]llo", "hbllo", true);
        check("h[a-b]llo", "hcllo", false);
        // A range written backwards is the same range.
        check("h[b-a]llo", "hallo", true);
        check("[a-c][x-z]", "bz", true);
        check("[a-c][x-z]", "dz", false);
        check("[\\]]", "]", true);
        check("[\\-]", "-", true);
        check("[a\\-z]", "m", false);
        check("x[abc]", "x", false);
        check("[abc]x", "b", false);
        check("[abc]", "b", true);
        check("[abc]*", "b", true);
    }

    #[test]
    fn escapes() {
        check("\\*", "*", true);
        check("\\*", "a", false);
        check("a\\?c", "a?c", true);
        check("a\\?c", "abc", false);
        check("\\\\", "\\", true);
        // A backslash with nothing after it is a backslash.
        check("a\\", "a\\", true);
    }

    #[test]
    fn redis_s_odd_corners() {
        // A set that never closes takes the rest of the pattern.
        check("[abc", "a", true);
        check("[abc", "d", false);
        check("[", "a", false);
        check("[^", "a", true);
        // Empty text matches the empty pattern and nothing else.
        check("*", "", false);
        check("**", "", false);
        check("?*", "", false);
    }

    #[test]
    fn case() {
        assert!(glob_match(b"MAXMEMORY", b"maxmemory", true));
        assert!(glob_match(b"max*", b"MaxMemory", true));
        assert!(glob_match(b"[A-C]x", b"bX", true));
        assert!(!glob_match(b"MAXMEMORY", b"maxmemory", false));
        assert!(!glob_match(b"[A-C]", b"b", false));
    }

    #[test]
    fn a_hostile_pattern_gives_up_quickly() {
        let pattern = "a*".repeat(50_000);
        let text = "a".repeat(50_000);
        // It matches or it doesn't: what matters is that this returns.
        let _ = glob_match(pattern.as_bytes(), text.as_bytes(), false);
        let pattern = format!("{}b", "*a".repeat(40));
        assert!(!glob_match(pattern.as_bytes(), text.as_bytes(), false));
    }

    /// `SCAN ... MATCH` runs this under a shard's lock, so no pattern may cost more than a few
    /// passes over a key per `*`. Without giving up early once the rest of a pattern has failed
    /// everywhere, each of these would take time exponential in the number of `*`s.
    #[test]
    fn a_match_costs_at_most_a_pass_over_the_key_per_star() {
        let key = "a".repeat(100_000);
        let started = std::time::Instant::now();
        for pattern in [
            "a*a*a*a*b",
            "*a*a*a*a*a*a*a*a*a*a*b",
            "a*?*?*?*?*?*b",
            "*[a]*[a]*[a]*c",
        ] {
            assert!(!glob_match(pattern.as_bytes(), key.as_bytes(), false));
        }
        // Exponential would be hours. Linear is milliseconds, even in a debug build.
        assert!(started.elapsed() < std::time::Duration::from_secs(5));
    }
}
