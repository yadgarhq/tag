//! Normalisation (plans/the-tag-module.md, "Normalisation (in `tag`, before any
//! lookup)"), tested on the pure functions. The service tests
//! (`tests/service.rs`) hold the same rules at the RPC boundary, where the
//! criteria also require that `tag-db` is not called.

use yadgar_tag::normalise::{normalise, normalise_all, Refusal, MAX_LEN, MAX_TAGS};

fn strings(items: &[&str]) -> Vec<String> {
    items.iter().map(|s| s.to_string()).collect()
}

#[test]
fn a_name_is_trimmed_and_lowercased() {
    assert_eq!(normalise(" Decision ").unwrap(), "decision");
}

/// The trim removes Unicode white space, not only ASCII spaces: a no-break
/// space (U+00A0) and a tab.
#[test]
fn the_trim_removes_unicode_white_space() {
    assert_eq!(normalise("\u{00a0}Ledger-698\t").unwrap(), "ledger-698");
}

/// The charset is `[a-z0-9.:-]`. ADR-1624: "No underscore is allowed", and
/// proto v4.0.0 documents the same set.
#[test]
fn the_charset_is_lowercase_digits_dot_colon_and_hyphen() {
    for ok in ["decision", "ledger-698", "a.b:c-9", "0"] {
        assert_eq!(normalise(ok).unwrap(), ok, "{ok:?}");
    }
    for bad in ["a_b", "_x", "a b", "ü", "a/b", "a#b", "decision\u{200b}"] {
        assert!(
            matches!(normalise(bad), Err(Refusal::Charset(_))),
            "{bad:?} must be refused for the charset"
        );
    }
}

#[test]
fn an_empty_name_is_refused() {
    for bad in ["", "   ", "\u{00a0}\t"] {
        assert!(
            matches!(normalise(bad), Err(Refusal::Empty(_))),
            "{bad:?} must be refused as empty"
        );
    }
}

/// The length counts AFTER normalisation, so surrounding white space does not
/// count against it.
#[test]
fn sixty_four_characters_pass_and_sixty_five_do_not() {
    assert_eq!(MAX_LEN, 64);
    let sixty_four = "a".repeat(64);
    assert_eq!(normalise(&format!("  {sixty_four}  ")).unwrap(), sixty_four);
    assert!(matches!(
        normalise(&"a".repeat(65)),
        Err(Refusal::TooLong(_))
    ));
}

/// A refusal names the tag as submitted, so the caller can find it.
#[test]
fn a_refusal_names_the_tag() {
    let refusal = normalise("a b").unwrap_err();
    assert!(refusal.to_string().contains("a b"), "{refusal}");
}

/// Entries that normalise to one name collapse: one entry per distinct name, in
/// first-occurrence order, carrying the first spelling sent.
#[test]
fn duplicates_collapse_to_the_first_spelling_in_first_occurrence_order() {
    let all = normalise_all(&strings(&["Foo", "bar", "foo", " BAR", "baz"])).unwrap();
    let names: Vec<&str> = all.iter().map(|e| e.name.as_str()).collect();
    let submitted: Vec<&str> = all.iter().map(|e| e.submitted.as_str()).collect();
    assert_eq!(names, ["foo", "bar", "baz"]);
    assert_eq!(submitted, ["Foo", "bar", "baz"]);
}

/// The 32-entry limit counts entries BEFORE the collapse.
#[test]
fn the_limit_counts_entries_before_the_collapse() {
    assert_eq!(MAX_TAGS, 32);
    let thirty_three = vec!["a".to_string(); 33];
    assert!(matches!(
        normalise_all(&thirty_three),
        Err(Refusal::TooMany(33))
    ));
    let thirty_two: Vec<String> = (1..=32).map(|n| format!("t{n}")).collect();
    assert_eq!(normalise_all(&thirty_two).unwrap().len(), 32);
}

/// One invalid entry refuses the whole request, naming it.
#[test]
fn one_invalid_entry_refuses_the_whole_list() {
    let refusal = normalise_all(&strings(&["ok", "a b"])).unwrap_err();
    assert!(matches!(refusal, Refusal::Charset(_)));
    assert!(refusal.to_string().contains("a b"), "{refusal}");
}

/// NFC runs first. A decomposed `é` (e + U+0301) composes to U+00E9; both are
/// outside the ASCII charset, so the observable effect today is only that the
/// refusal is the charset one, not a panic or an accepted name.
#[test]
fn nfc_runs_before_the_charset_check() {
    assert!(matches!(
        normalise("cafe\u{0301}"),
        Err(Refusal::Charset(_))
    ));
}

/// A refusal echoes at most 64 characters of the spelling, then `…`, so a
/// huge tag cannot produce an oversized `grpc-message`.
#[test]
fn a_refusal_caps_the_spelling_it_echoes() {
    let huge = format!("{} b", "a".repeat(100 * 1024));
    for refusal in [
        normalise(&huge).unwrap_err(),
        normalise(&"a".repeat(100 * 1024)).unwrap_err(),
        normalise(&format!("{}  ", " ".repeat(100 * 1024))).unwrap_err(),
    ] {
        let message = refusal.to_string();
        assert!(message.len() < 512, "{} bytes: {message}", message.len());
    }
    let message = normalise(&huge).unwrap_err().to_string();
    assert!(
        message.contains(&format!("{}…", "a".repeat(64))),
        "{message}"
    );
    // A short spelling is echoed whole, with no ellipsis.
    let short = normalise("a b").unwrap_err().to_string();
    assert!(short.contains("\"a b\"") && !short.contains('…'), "{short}");
}
