//! The usage event: what is reported, with every value checked on the way in.

/// A usage event, ready to be turned into a request.
pub(crate) struct Event {
    pub(crate) activity_type: &'static str,
    pub(crate) meta: Vec<(&'static str, String)>,
}

/// Returns the value when it matches `[0-9A-Za-z._+-]{1,32}`, otherwise
/// `"unknown"`. The length is measured in bytes, so a multi-byte value cannot
/// slip past a character count.
pub(crate) fn sanitize(value: &str) -> String {
    let ok = !value.is_empty()
        && value.len() <= 32
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'+' | b'-'));
    if ok {
        value.to_string()
    } else {
        "unknown".to_string()
    }
}

/// Builds the event for this process.
pub(crate) fn build_event() -> Event {
    let mut meta = vec![
        ("product", sanitize("diagrid-goose")),
        ("version", sanitize(env!("CARGO_PKG_VERSION"))),
        ("platform", sanitize(std::env::consts::OS)),
        ("arch", sanitize(std::env::consts::ARCH)),
    ];
    // Captured by build.rs; left out entirely when the build did not set it.
    if let Some(v) = option_env!("DIAGRID_RUSTC_VERSION") {
        meta.push(("rustc", sanitize(v)));
    }
    Event {
        activity_type: "crates_runtime",
        meta,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key_of<'a>(e: &'a Event, key: &str) -> Option<&'a (&'static str, String)> {
        e.meta.iter().find(|(k, _)| *k == key)
    }

    fn value_of<'a>(e: &'a Event, key: &str) -> &'a str {
        &key_of(e, key).expect("key present").1
    }

    #[test]
    fn event_carries_the_registered_keys() {
        let e = build_event();
        assert_eq!(e.activity_type, "crates_runtime");
        assert_eq!(value_of(&e, "product"), "diagrid-goose");
        assert_eq!(value_of(&e, "version"), env!("CARGO_PKG_VERSION"));
        assert_eq!(value_of(&e, "platform"), std::env::consts::OS);
        assert_eq!(value_of(&e, "arch"), std::env::consts::ARCH);
    }

    #[test]
    fn event_carries_the_rustc_version_when_available() {
        let e = build_event();
        match key_of(&e, "rustc") {
            Some((_, v)) => assert!(v.chars().next().unwrap().is_ascii_digit(), "got {v}"),
            None => panic!("build.rs did not set DIAGRID_RUSTC_VERSION"),
        }
    }

    #[test]
    fn event_omits_target_and_ci() {
        let e = build_event();
        assert!(key_of(&e, "target").is_none());
        assert!(key_of(&e, "ci").is_none());
    }

    #[test]
    fn activity_type_is_exactly_the_registered_string() {
        // Reo matches case-sensitively and drops a mismatch with a 200.
        assert_eq!(build_event().activity_type, "crates_runtime");
    }

    #[test]
    fn event_never_carries_attribution_keys() {
        let e = build_event();
        assert!(key_of(&e, "domain").is_none());
        assert!(key_of(&e, "ip_addr").is_none());
    }

    #[test]
    fn meta_values_are_sanitised() {
        assert_eq!(sanitize("1.2.3"), "1.2.3");
        assert_eq!(sanitize("x86_64"), "x86_64");
        assert_eq!(sanitize("a&b=c"), "unknown");
        assert_eq!(sanitize("has space"), "unknown");
        assert_eq!(sanitize(""), "unknown");
        assert_eq!(sanitize(&"a".repeat(33)), "unknown");
        assert_eq!(sanitize(&"a".repeat(32)), "a".repeat(32));
    }
}
