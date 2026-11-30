//! LiteLLM migration identities and compatibility rules for previously released SQL.
use std::{collections::BTreeSet, sync::LazyLock};

use serde::Deserialize;
use sha2::{Digest, Sha256};

const LEGACY_BASELINE: &str = "0_init";
const RELEASED: &str = include_str!("../data/released_migration_checksums.txt");

/// Index state that must be verified before an interrupted concurrent build can finish.
#[derive(Clone, Copy, Deserialize)]
pub(crate) struct MigrationIndex {
    migration: &'static str,
    checksum: &'static str,
    pub name: &'static str,
    pub table: &'static str,
    pub definition: &'static str,
    pub predicate: Option<&'static str>,
}

static INDEXES: LazyLock<Vec<MigrationIndex>> = LazyLock::new(|| {
    serde_json::from_str(include_str!("../data/replayable_indexes.json"))
        .expect("valid packaged concurrent index definitions")
});

pub(crate) fn replayable_index(name: &str, checksum: &str) -> Option<MigrationIndex> {
    INDEXES
        .iter()
        .copied()
        .find(|index| index.migration == name && index.checksum == checksum)
}

pub fn pending_names(bundled: &[String], finished: &[String]) -> Vec<String> {
    let finished: BTreeSet<_> = finished.iter().collect();
    bundled
        .iter()
        .collect::<BTreeSet<_>>()
        .difference(&finished)
        .map(|name| (*name).clone())
        .collect()
}

pub fn unrecognized_history(bundled: &[String], active: &[String]) -> Vec<String> {
    pending_names(active, bundled)
        .into_iter()
        .filter(|name| name != LEGACY_BASELINE)
        .collect()
}

fn timestamp(name: &str) -> &str {
    match name.split_once('_') {
        Some((prefix, _)) if prefix.len() == 14 && prefix.bytes().all(|b| b.is_ascii_digit()) => {
            prefix
        }
        _ => "",
    }
}

pub fn newer_than_build(bundled: &[String], finished: &[String]) -> Vec<String> {
    let latest = bundled
        .iter()
        .map(|name| timestamp(name))
        .max()
        .unwrap_or("");
    let mut newer: Vec<_> = finished
        .iter()
        .filter(|name| timestamp(name) > latest)
        .cloned()
        .collect();
    newer.sort_unstable();
    newer
}

pub fn superseded_checksum(name: &str, checksum: &str) -> bool {
    matches!(
        (name, checksum),
        (
            "20260226120000_add_spend_log_tool_index",
            "019ae3e4e71f35763d6d515e1d463d97e75b8c50e7637c842e4e16ce59009a4b"
        )
    )
}

pub fn matches_migration_checksum(name: &str, source: &[u8], checksum: &str) -> bool {
    if hex::encode(Sha256::digest(source)) == checksum {
        return true;
    }
    let mut lf = Sha256::new();
    let mut crlf = Sha256::new();
    for line in source.split_inclusive(|&b| b == b'\n') {
        if let Some(body) = line.strip_suffix(b"\n") {
            let body = body.strip_suffix(b"\r").unwrap_or(body);
            lf.update(body);
            lf.update(b"\n");
            crlf.update(body);
            crlf.update(b"\r\n");
        } else {
            lf.update(line);
            crlf.update(line);
        }
    }
    let variants = [hex::encode(lf.finalize()), hex::encode(crlf.finalize())];
    variants.iter().any(|hash| hash == checksum)
        || RELEASED
            .lines()
            .find_map(|row| {
                let (file, hashes) = row.split_once('\t')?;
                (file == name).then(|| {
                    hashes.split('\t').any(|hash| hash == checksum)
                        && hashes
                            .split('\t')
                            .any(|hash| variants.iter().any(|variant| variant == hash))
                })
            })
            .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    #[rstest]
    #[case::same_timestamp_and_backport(&["020_a", "020_b", "010_c"], &["020_a", "030_future"], &["010_c", "020_b"])]
    #[case::up_to_date(&["020_a"], &["020_a", "030_future"], &[])]
    fn plans_each_missing_full_name_in_order(
        #[case] bundled: &[&str],
        #[case] finished: &[&str],
        #[case] expected: &[&str],
    ) {
        let owned = |names: &[&str]| {
            names
                .iter()
                .map(|name| name.to_string())
                .collect::<Vec<_>>()
        };
        assert_eq!(pending_names(&owned(bundled), &owned(finished)), expected);
    }

    #[rstest]
    #[case::line_endings(b"SELECT 1;\r\n", true)]
    #[case::changed_sql(b"SELECT 2;\n", false)]
    fn checks_the_contents_of_the_script(#[case] source: &[u8], #[case] accepted: bool) {
        let recorded = hex::encode(Sha256::digest(b"SELECT 1;\n"));
        assert_eq!(
            matches_migration_checksum("custom", source, &recorded),
            accepted
        );
    }
}
