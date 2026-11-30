//! Opens migration connections from the resolved PostgreSQL target and keeps credentials out of history.
use litellm_redaction::{REDACTED, SecretRedactor};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
const URL_PASSWORD: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');
use regex::RegexBuilder;
use std::{borrow::Cow, env, ffi::CString, ptr, sync::LazyLock, time::Instant};
use url::Url;

use crate::session::Endpoint;
pub(crate) use crate::session::{DbError, Rows, Session};
use crate::{Error, WriterRoute, libpq};

static REDACTOR: LazyLock<SecretRedactor> = LazyLock::new(|| SecretRedactor::new(8));

pub(crate) fn redact(database_url: &str, detail: &str) -> String {
    let mut secrets = Vec::new();
    for url in [
        Some(database_url.to_owned()),
        env::var("DATABASE_URL").ok(),
        env::var("DIRECT_URL").ok(),
    ]
    .into_iter()
    .flatten()
    {
        secrets.extend(dsn_secrets(&url));
        let Some((_, rest)) = url.split_once("://") else {
            continue;
        };
        let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
        let (authority, suffix) = rest.split_at(end);
        let user = authority.rfind('@').map_or("", |i| &authority[..=i]);
        let Ok(url) = Url::parse(&format!("postgresql://{user}localhost{suffix}")) else {
            continue;
        };
        let raw = url.password().into_iter().chain(
            url.query()
                .into_iter()
                .flat_map(|q| q.split('&'))
                .filter_map(|pair| {
                    let (k, v) = pair.split_once('=')?;
                    let key = percent_decode_str(k).decode_utf8_lossy();
                    (key.eq_ignore_ascii_case("password")
                        || key.eq_ignore_ascii_case("sslpassword"))
                    .then_some(v)
                }),
        );
        for value in raw.filter(|v| !v.is_empty()) {
            secrets.push(value.to_owned());
            for decoded in [value.to_owned(), value.replace('+', " ")] {
                let decoded = percent_decode_str(&decoded).decode_utf8_lossy();
                secrets.push(utf8_percent_encode(&decoded, URL_PASSWORD).to_string());
                secrets.push(decoded.into_owned());
            }
        }
    }
    secrets.extend(
        ["PGPASSWORD", "PGSSLPASSWORD"]
            .into_iter()
            .filter_map(|k| env::var(k).ok())
            .filter(|v| !v.is_empty()),
    );
    secrets.sort_unstable_by_key(|s| std::cmp::Reverse(s.len()));
    secrets.dedup();
    let mut text = Cow::Borrowed(detail);
    if !secrets.is_empty() {
        let pattern = secrets
            .iter()
            .map(|s| regex::escape(s))
            .collect::<Vec<_>>()
            .join("|");
        let Ok(regex) = RegexBuilder::new(&pattern).case_insensitive(true).build() else {
            return REDACTED.into();
        };
        let word = |b: &u8| b.is_ascii_alphanumeric() || *b == b'_';
        let mut cleaned = String::new();
        let mut end = 0;
        for matched in regex.find_iter(detail).filter(|m| {
            !detail.as_bytes()[..m.start()].last().is_some_and(word)
                && !detail.as_bytes()[m.end()..].first().is_some_and(word)
        }) {
            cleaned.push_str(&detail[end..matched.start()]);
            cleaned.push_str(REDACTED);
            end = matched.end();
        }
        if end > 0 {
            cleaned.push_str(&detail[end..]);
            text = Cow::Owned(cleaned);
        }
    }
    REDACTOR.redact(&text)
}

fn dsn_secrets(dsn: &str) -> Vec<String> {
    let (Ok(api), Ok(dsn)) = (libpq::get(), CString::new(dsn)) else {
        return Vec::new();
    };
    let options = unsafe { (api.PQconninfoParse)(dsn.as_ptr(), ptr::null_mut()) };
    unsafe { libpq::selected_options(api, options, |_, secret| secret) }
        .into_iter()
        .map(|(_, v)| v)
        .filter(|v| !v.is_empty())
        .collect()
}

/// Reconnects to the selected endpoint and verifies both sessions see the same lock.
pub(crate) struct SelectedTarget {
    endpoint: Endpoint,
    witness: String,
}

fn claim(conn: &mut Session, url: &str, witness: &str) -> Result<bool, Error> {
    let result = conn
        .exec(
            "SELECT 1 WHERE pg_try_advisory_xact_lock($1)",
            &[Some(witness)],
        )
        .map_err(|err| crate::db_error(url, &err))?;
    Ok(!result.rows.is_empty())
}

impl SelectedTarget {
    pub(super) fn pin(&self, url: &str, conn: &mut Session) -> Result<(), Error> {
        if claim(conn, url, &self.witness)? {
            return Ok(());
        }
        Err(Error::Connection(
            "Could not identify the locked PostgreSQL target".into(),
        ))
    }

    pub(super) fn writer(
        &self,
        url: &str,
        route: &WriterRoute,
        deadline: Instant,
    ) -> Result<Session, Error> {
        let mut path = String::new();
        for ch in route.search_path.chars() {
            if ch.is_ascii_whitespace() || ch == '\\' {
                path.push('\\');
            }
            path.push(ch);
        }
        let options = format!("{} -csearch_path={path}", self.endpoint.options);
        let params = [
            ("host", self.endpoint.host.as_str()),
            ("hostaddr", self.endpoint.address.as_str()),
            ("port", self.endpoint.port.as_str()),
            ("application_name", route.application_name.as_str()),
            ("options", options.as_str()),
        ];
        let mut writer = match Session::open(url, &params, deadline) {
            Err(Error::Connection(message))
                if message
                    .to_ascii_lowercase()
                    .contains("unsupported startup parameter") =>
            {
                Session::open(url, &params[..4], deadline)?
            }
            other => other?,
        };
        if claim(&mut writer, url, &self.witness)? {
            return Err(Error::Connection(
                "Migration writer and coordinator reached different PostgreSQL targets".into(),
            ));
        }
        Ok(writer)
    }
}

fn check_required_options() -> Result<(), Error> {
    let api = libpq::get()?;
    for (setting, probe, exact) in [
        (
            "PGCHANNELBINDING",
            c"channel_binding=require",
            Some("require"),
        ),
        ("PGGSSENCMODE", c"gssencmode=require", Some("require")),
        ("PGREQUIREAUTH", c"require_auth=scram-sha-256", None),
    ] {
        let Some(value) = env::var_os(setting) else {
            continue;
        };
        if value.is_empty() || exact.is_some_and(|v| value != v) {
            continue;
        }
        // Older clients ignore environment variables for connection options they don't recognize.
        let options = unsafe { (api.PQconninfoParse)(probe.as_ptr(), ptr::null_mut()) };
        if options.is_null() {
            return Err(Error::Connection(format!(
                "The installed PostgreSQL libpq cannot enforce {setting}"
            )));
        }
        unsafe {
            (api.PQconninfoFree)(options);
        }
    }
    Ok(())
}

pub(super) fn connect(url: &str, deadline: Instant) -> Result<(Session, SelectedTarget), Error> {
    if url.split_once("://").is_some_and(|(scheme, _)| {
        scheme.chars().all(|c| c.is_ascii_alphanumeric())
            && !matches!(scheme, "postgres" | "postgresql")
    }) {
        return Err(Error::Connection(
            "Expected a PostgreSQL connection string".into(),
        ));
    }
    check_required_options()?;
    let session = Session::open(url, &[], deadline)?;
    let endpoint = session.endpoint();
    Ok((
        session,
        SelectedTarget {
            endpoint,
            witness: (uuid::Uuid::new_v4().as_u128() as i64 | i64::MIN).to_string(),
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    #[rstest]
    #[case::host_list("postgres://user:db%40pass@one:5500,two:6500/db", "db@pass")]
    #[case::userinfo("postgres://john:s%40mple-Private@localhost/db", "s@mple-Private")]
    #[case::encoded_key("postgres://localhost/db?%73slpassword=key%2Fprivate", "KEY/private")]
    #[case::alternate_escape("postgres://localhost/db?password=secret+one", "secret%20one")]
    #[case::keyword_dsn(r"host=db password='complex\'secret word'", "complex'secret word")]
    fn redacts_password_variants_in_ledger_diagnostics(#[case] url: &str, #[case] echoed: &str) {
        assert_eq!(
            redact(url, &format!("error at '{echoed}'")),
            "error at 'REDACTED'"
        );
    }
}
