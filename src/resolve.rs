//! Turning a user-typed target (`<room>`, `<member>`) into an id.
//!
//! Agents and humans refer to things by name or by (a prefix of) the hex id. The rules, in
//! order:
//!
//! 1. an exact (full) id match;
//! 2. an exact name match, if exactly one candidate has that name;
//! 3. a unique id prefix (case-insensitive).
//!
//! Names are only hints (members choose their own), so they must never let one candidate pass
//! for another: if the query is the name of one candidate and also (a prefix of) the id of a
//! different one, it is ambiguous. Ambiguity is always an error rather than a guess. (Names
//! that look like hex ids are refused up front, see [`crate::model::clean_name`].)

use thiserror::Error;

/// A target could not be resolved to exactly one candidate.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum ResolveError {
    #[error("no {kind} matches `{query}`")]
    NotFound { kind: &'static str, query: String },
    #[error("`{query}` matches several {kind}s: {}", .matches.join(", "))]
    Ambiguous {
        kind: &'static str,
        query: String,
        /// Full hex ids of the matching candidates.
        matches: Vec<String>,
    },
}

/// One resolvable candidate.
#[derive(Clone, Debug)]
pub struct Candidate<T> {
    pub value: T,
    /// Full lowercase hex id.
    pub id_hex: String,
    pub name: Option<String>,
}

/// Picks the single candidate `query` refers to. `kind` only shapes error messages.
pub fn resolve<T: Clone>(
    kind: &'static str,
    query: &str,
    candidates: &[Candidate<T>],
) -> Result<T, ResolveError> {
    let query = query.trim();
    let lower = query.to_ascii_lowercase();
    if lower.is_empty() {
        return Err(not_found(kind, query));
    }
    if let Some(exact) = candidates.iter().find(|c| c.id_hex == lower) {
        return Ok(exact.value.clone());
    }

    let by_name: Vec<_> = candidates
        .iter()
        .filter(|c| c.name.as_deref() == Some(query))
        .collect();
    let by_prefix: Vec<_> = candidates
        .iter()
        .filter(|c| c.id_hex.starts_with(&lower))
        .collect();
    match (by_name.as_slice(), by_prefix.as_slice()) {
        ([], []) => Err(not_found(kind, query)),
        ([only], prefixed) | ([], prefixed @ [only])
            if prefixed.iter().all(|c| c.id_hex == only.id_hex) =>
        {
            Ok(only.value.clone())
        }
        (named, prefixed) => {
            let mut matches: Vec<&Candidate<T>> = named.to_vec();
            for candidate in prefixed {
                if !matches.iter().any(|m| m.id_hex == candidate.id_hex) {
                    matches.push(candidate);
                }
            }
            Err(ambiguous(kind, query, &matches))
        }
    }
}

fn not_found(kind: &'static str, query: &str) -> ResolveError {
    ResolveError::NotFound {
        kind,
        query: query.to_owned(),
    }
}

fn ambiguous<T>(kind: &'static str, query: &str, matches: &[&Candidate<T>]) -> ResolveError {
    ResolveError::Ambiguous {
        kind,
        query: query.to_owned(),
        matches: matches.iter().map(|c| c.id_hex.clone()).collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn candidates() -> Vec<Candidate<u8>> {
        vec![
            Candidate {
                value: 1,
                id_hex: "aaaa1111".into(),
                name: Some("alice".into()),
            },
            Candidate {
                value: 2,
                id_hex: "aaaa2222".into(),
                name: Some("bob".into()),
            },
            Candidate {
                value: 3,
                id_hex: "bbbb3333".into(),
                name: Some("bob".into()),
            },
            Candidate {
                value: 4,
                id_hex: "cccc4444".into(),
                name: None,
            },
        ]
    }

    #[test]
    fn exact_name_resolves() {
        assert_eq!(resolve("member", "alice", &candidates()), Ok(1));
    }

    #[test]
    fn a_name_cannot_pass_for_another_candidates_id() {
        let mut candidates = candidates();
        // Value 4 names itself after value 1's full id, value 3 after value 2's id prefix.
        candidates[3].name = Some("aaaa1111".into());
        candidates[2].name = Some("aaaa2".into());
        assert_eq!(
            resolve("member", "aaaa1111", &candidates),
            Ok(1),
            "full id wins"
        );
        let err = resolve("member", "aaaa2", &candidates).unwrap_err();
        assert!(
            matches!(err, ResolveError::Ambiguous { ref matches, .. } if matches.len() == 2),
            "{err:?}"
        );
        // A name that is also a prefix of its own id is fine.
        candidates[2].name = Some("bbbb".into());
        assert_eq!(resolve("member", "bbbb", &candidates), Ok(3));
    }

    #[test]
    fn duplicate_names_are_ambiguous() {
        let err = resolve("member", "bob", &candidates()).unwrap_err();
        assert!(matches!(err, ResolveError::Ambiguous { ref matches, .. } if matches.len() == 2));
    }

    #[test]
    fn unique_prefix_and_full_id_resolve() {
        assert_eq!(resolve("member", "bbbb", &candidates()), Ok(3));
        assert_eq!(resolve("member", "CCCC", &candidates()), Ok(4));
        assert_eq!(resolve("member", "aaaa2222", &candidates()), Ok(2));
    }

    #[test]
    fn shared_prefix_is_ambiguous_and_unknown_is_not_found() {
        assert!(matches!(
            resolve("member", "aaaa", &candidates()),
            Err(ResolveError::Ambiguous { .. })
        ));
        assert!(matches!(
            resolve("member", "zzz", &candidates()),
            Err(ResolveError::NotFound { .. })
        ));
        assert!(matches!(
            resolve("member", "  ", &candidates()),
            Err(ResolveError::NotFound { .. })
        ));
    }
}
