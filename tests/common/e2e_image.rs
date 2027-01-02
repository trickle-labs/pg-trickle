//! Docker image references shared by the E2E harnesses.

pub fn parse(reference: &str) -> (String, String) {
    // A colon before the last slash belongs to the registry, not the tag.
    let (name, tag) = reference
        .rsplit_once(':')
        .filter(|(_, suffix)| !suffix.contains('/'))
        .unwrap_or((reference, "latest"));
    (name.to_owned(), tag.to_owned())
}

pub fn configured() -> (String, String) {
    match std::env::var("PGS_E2E_IMAGE") {
        Ok(value) if !value.is_empty() => parse(&value),
        _ => parse("pg_trickle_e2e:latest"),
    }
}
