//! RF-008: best-effort redaction of task output.
//! See specs/RF-008-logs-and-dashboard.md, section Redaction.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;

use rustflow_observability::{LineRedactor, MAX_LINE_BYTES, MIN_SECRET_BYTES, REDACTED, Redactor};

fn red(rules: &Redactor, line: &str) -> String {
    String::from_utf8(rules.redact(line.as_bytes())).unwrap()
}

fn none() -> Redactor {
    Redactor::new(Vec::<String>::new())
}

#[test]
fn the_marker_and_limits_are_as_specified() {
    assert_eq!(REDACTED, b"[REDACTED]");
    assert_eq!(MIN_SECRET_BYTES, 4);
    assert_eq!(MAX_LINE_BYTES, 64 * 1024);
}

#[test]
fn known_values_are_replaced_everywhere_longest_first() {
    let rules = Redactor::new(["hunter2pw", "hunter2pw-extended"]);
    assert_eq!(
        red(&rules, "a hunter2pw b hunter2pw-extended c\n"),
        "a [REDACTED] b [REDACTED] c\n"
    );
    assert_eq!(red(&rules, "hunter2pwhunter2pw"), "[REDACTED][REDACTED]");
    assert_eq!(red(&rules, "nothing here\n"), "nothing here\n");
}

#[test]
fn values_shorter_than_the_minimum_and_empty_values_are_not_used() {
    let rules = Redactor::new(["abc", "", "abcd"]);
    assert_eq!(red(&rules, "abc abcd"), "abc [REDACTED]");
    assert_eq!(rules.longest_secret(), 4);
}

#[test]
fn bearer_credentials_are_replaced_in_any_case() {
    let rules = none();
    assert_eq!(
        red(&rules, "Authorization: Bearer abcDEF123._~+/=-xyz\n"),
        "Authorization: Bearer [REDACTED]\n"
    );
    assert_eq!(
        red(&rules, "curl -H 'bearer   0123456789'"),
        "curl -H 'bearer   [REDACTED]'"
    );
    // Too short to be a credential, or no space after the word.
    assert_eq!(red(&rules, "Bearer short"), "Bearer short");
    assert_eq!(red(&rules, "Bearer:abcdefghij"), "Bearer:abcdefghij");
}

#[test]
fn passwords_in_urls_are_replaced() {
    let rules = none();
    assert_eq!(
        red(&rules, "connecting to postgres://etl:s3cr3t!@db:5432/x\n"),
        "connecting to postgres://etl:[REDACTED]@db:5432/x\n"
    );
    // No password part, or a path before any @, is left alone.
    assert_eq!(
        red(&rules, "https://example.com/a@b"),
        "https://example.com/a@b"
    );
    assert_eq!(
        red(&rules, "https://user@example.com/"),
        "https://user@example.com/"
    );
}

#[test]
fn sensitive_assignments_are_replaced_in_common_forms() {
    let rules = none();
    assert_eq!(
        red(&rules, "DB_PASSWORD=pa55 next"),
        "DB_PASSWORD=[REDACTED] next"
    );
    assert_eq!(red(&rules, "api_key: abc123"), "api_key: [REDACTED]");
    assert_eq!(
        red(&rules, r#"{"accessToken": "tok-1", "user": "bob"}"#),
        r#"{"accessToken": "[REDACTED]", "user": "bob"}"#
    );
    assert_eq!(
        red(&rules, "{'client_secret': 'x y z'}"),
        "{'client_secret': '[REDACTED]'}"
    );
    assert_eq!(
        red(&rules, "GET /cb?code=1&token=zzz&state=2"),
        "GET /cb?code=1&token=[REDACTED]&state=2"
    );
    assert_eq!(
        red(&rules, "PRIVATE_KEY=k1;CREDENTIALS=c2,x"),
        "PRIVATE_KEY=[REDACTED];CREDENTIALS=[REDACTED],x"
    );
    assert_eq!(red(&rules, "passwd = hunter"), "passwd = [REDACTED]");
    assert_eq!(red(&rules, "x-apikey:val"), "x-apikey:[REDACTED]");
}

#[test]
fn ordinary_text_and_empty_values_are_left_alone() {
    let rules = none();
    for line in [
        "the password policy changed\n",
        "token=\n",
        "secret: \"\"\n",
        "tokens are counted in total\n",
        "no secrets here at all",
    ] {
        assert_eq!(red(&rules, line), line);
    }
}

#[test]
fn non_utf8_bytes_are_kept_and_ascii_patterns_still_match() {
    let rules = Redactor::new(["s3cr3tv"]);
    let mut line = vec![0xff, 0xfe, b' '];
    line.extend_from_slice(b"token=abc s3cr3tv \xc3");
    let out = rules.redact(&line);
    let mut want = vec![0xff, 0xfe, b' '];
    want.extend_from_slice(b"token=[REDACTED] [REDACTED] \xc3");
    assert_eq!(out, want);
}

#[test]
fn the_line_redactor_holds_bytes_until_the_line_ends() {
    let rules = Arc::new(Redactor::new(["topsecret"]));
    let mut lr = LineRedactor::new(rules);
    assert_eq!(lr.push(b"value is top"), b"");
    assert_eq!(
        lr.push(b"secret and more\nnext "),
        b"value is [REDACTED] and more\n"
    );
    assert_eq!(
        lr.push(b"line password=pw\nrest"),
        b"next line password=[REDACTED]\n"
    );
    assert_eq!(lr.finish(), b"rest");
    assert_eq!(lr.finish(), b"");
}

#[test]
fn a_long_line_is_stored_in_pieces_and_a_known_value_across_pieces_is_caught() {
    let secret = "LONGSECRETVALUE";
    let rules = Arc::new(Redactor::new([secret]));
    let mut lr = LineRedactor::new(rules);
    // Place the secret so that it straddles the 64 KiB boundary.
    let mut first = vec![b'a'; MAX_LINE_BYTES - 5];
    first.extend_from_slice(&secret.as_bytes()[..5]);
    let mut stored = lr.push(&first);
    assert!(!stored.is_empty(), "a full piece is released");
    assert!(stored.len() <= MAX_LINE_BYTES);
    stored.extend(lr.push(&secret.as_bytes()[5..]));
    stored.extend(lr.push(b" tail\n"));
    stored.extend(lr.finish());
    let text = String::from_utf8(stored).unwrap();
    assert!(!text.contains(secret), "secret leaked across the boundary");
    assert!(text.ends_with("[REDACTED] tail\n"));
    assert_eq!(text.len(), MAX_LINE_BYTES - 5 + "[REDACTED] tail\n".len());
}

#[test]
fn many_lines_in_one_push_are_each_redacted() {
    let rules = Arc::new(Redactor::new(["abcd1234"]));
    let mut lr = LineRedactor::new(rules);
    let out = lr.push(b"1 abcd1234\n2 token=t\n3 ok\n");
    assert_eq!(out, b"1 [REDACTED]\n2 token=[REDACTED]\n3 ok\n");
}

#[test]
fn hostile_input_is_handled_in_bounded_time() {
    let rules = Redactor::new(["aaaaaaaaab"]);
    let line = "token".repeat(20_000) + &"a".repeat(100_000);
    let started = std::time::Instant::now();
    let _ = rules.redact(line.as_bytes());
    assert!(
        started.elapsed() < std::time::Duration::from_secs(2),
        "took {:?}",
        started.elapsed()
    );
}

// Review findings on PR #21: each case below leaked before the fix.

#[test]
fn a_known_value_inside_a_key_word_does_not_hide_the_assignment() {
    let rules = Redactor::new(["secret", "pass"]);
    let out = red(&rules, "client_secret=XYZ123 password=hunter2\n");
    assert!(!out.contains("XYZ123"), "{out}");
    assert!(!out.contains("hunter2"), "{out}");
}

#[test]
fn overlapping_known_values_are_replaced_as_one() {
    let rules = Redactor::new(["abcd1234", "1234wxyz"]);
    assert_eq!(red(&rules, "x abcd1234wxyz y"), "x [REDACTED] y");
}

#[test]
fn a_url_password_containing_at_is_replaced_whole() {
    let rules = none();
    assert_eq!(
        red(&rules, "postgres://user:p@ss@db:5432/x\n"),
        "postgres://user:[REDACTED]@db:5432/x\n"
    );
}

#[test]
fn unterminated_and_escaped_quoted_values_are_replaced() {
    let rules = none();
    assert_eq!(
        red(&rules, "password=\"hunter2\n"),
        "password=\"[REDACTED]\n"
    );
    assert_eq!(
        red(&rules, r#"{"password": "ab\"cd", "u": 1}"#),
        r#"{"password": "[REDACTED]", "u": 1}"#
    );
}

#[test]
fn assignments_inside_escaped_json_are_replaced() {
    let rules = none();
    assert_eq!(
        red(&rules, r#"{"body":"{\"password\":\"hunter2\",\"u\":1}"}"#),
        r#"{"body":"{\"password\":\"[REDACTED]\",\"u\":1}"}"#
    );
}

#[test]
fn tabs_count_as_blanks_around_separators() {
    let rules = none();
    assert_eq!(red(&rules, "Bearer\tabcdefghij"), "Bearer\t[REDACTED]");
    assert_eq!(red(&rules, "PASSWORD\t=\tx1"), "PASSWORD\t=\t[REDACTED]");
}

#[test]
fn output_without_newlines_pushed_in_small_pieces_stays_fast() {
    let rules = Arc::new(Redactor::new(["topsecret"]));
    let mut lr = LineRedactor::new(rules);
    let started = std::time::Instant::now();
    let mut stored = 0;
    for _ in 0..(1024 * 1024) {
        stored += lr.push(b"x").len();
    }
    stored += lr.finish().len();
    assert_eq!(stored, 1024 * 1024);
    assert!(
        started.elapsed() < std::time::Duration::from_secs(5),
        "took {:?}",
        started.elapsed()
    );
}

// Second review pass on PR #21.

#[test]
fn many_quoted_values_in_one_long_line_stay_fast() {
    let rules = Redactor::default();
    let line = "password=\"a\" ".repeat(80_000) + &"token:'a',".repeat(80_000);
    let started = std::time::Instant::now();
    let out = rules.redact(line.as_bytes());
    assert!(
        started.elapsed() < std::time::Duration::from_secs(2),
        "took {:?}",
        started.elapsed()
    );
    assert!(!String::from_utf8_lossy(&out).contains("=\"a\""));
}

#[test]
fn overlapping_known_values_across_a_piece_boundary_are_caught() {
    let rules = Arc::new(Redactor::new(["abcdef", "defghijklm"]));
    let mut lr = LineRedactor::new(rules);
    // "defghijklm" crosses the cut that "abcdef" alone would choose.
    for shift in 0..12 {
        let mut line = vec![b'x'; MAX_LINE_BYTES - 9 - shift];
        line.extend_from_slice(b"abcdefghijklm");
        // No newline yet, so the line is released in pieces.
        let mut stored = lr.push(&line);
        stored.extend(lr.push(b" tail\n"));
        stored.extend(lr.finish());
        let text = String::from_utf8(stored).unwrap();
        assert!(!text.contains("ghijklm"), "shift {shift} leaked");
        assert!(text.ends_with("[REDACTED] tail\n"), "shift {shift}");
    }
}

#[test]
fn an_escaped_quote_inside_escaped_json_does_not_end_the_value() {
    let rules = none();
    assert_eq!(
        red(&rules, r#"{"body":"{\"password\":\"a\\\"leak\",\"u\":1}"}"#),
        r#"{"body":"{\"password\":\"[REDACTED]\",\"u\":1}"}"#
    );
}

#[test]
fn url_passwords_with_quote_characters_are_replaced() {
    let rules = none();
    // Quotes and angle brackets are legal in a password, so they do not end
    // it; when an @ follows in nearby text, more is replaced, never less.
    assert_eq!(
        red(&rules, "postgres://u:pa'ss@db/x"),
        "postgres://u:[REDACTED]@db/x"
    );
    assert_eq!(
        red(&rules, "postgres://u:pa<ss@db/x"),
        "postgres://u:[REDACTED]@db/x"
    );
    let out = red(&rules, r#"{"url":"postgres://u:pw@h","mail":"x@y.com"}"#);
    assert!(!out.contains("pw@"), "{out}");
    assert!(out.contains("[REDACTED]@y.com"), "{out}");
}

#[test]
fn a_carriage_return_does_not_end_a_quoted_value() {
    let rules = none();
    assert_eq!(
        red(&rules, "password=\"ab\rcd\" x"),
        "password=\"[REDACTED]\" x"
    );
}

// Third review pass on PR #21.

#[test]
fn a_backslash_before_the_newline_keeps_the_lines_apart() {
    let rules = Arc::new(Redactor::default());
    let mut lr = LineRedactor::new(rules);
    assert_eq!(
        lr.push(b"password=\"abc\\\nnext line\n"),
        b"password=\"[REDACTED]\nnext line\n"
    );
}

#[test]
fn an_escaped_backslash_before_the_closing_escaped_quote_ends_the_value() {
    let rules = none();
    assert_eq!(
        red(
            &rules,
            r#"{"b":"{\"password\":\"a\\\\\",\"user\":\"bob\"}"}"#
        ),
        r#"{"b":"{\"password\":\"[REDACTED]\",\"user\":\"bob\"}"}"#
    );
}
