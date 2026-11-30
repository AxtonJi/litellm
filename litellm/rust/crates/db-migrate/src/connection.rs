//! Opens migration connections from the resolved PostgreSQL target and keeps credentials out of history.
use std::{borrow::Cow, env, fs, sync::LazyLock, time::Duration};

use litellm_redaction::{REDACTED, SecretRedactor};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
const URL_PASSWORD: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');
#[cfg(not(feature = "fips"))]
use pkcs8::{EncryptedPrivateKeyInfo, LineEnding, SecretDocument};
use regex::RegexBuilder;
use sqlx::{
    ConnectOptions, Connection, PgConnection,
    postgres::{PgConnectOptions, PgSslMode},
};
use url::Url;
use zeroize::Zeroizing;

use crate::Error;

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
        let Ok(url) = crate::targets::parse_url(&url) else {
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
    if let Ok(password) = env::var("PGPASSWORD")
        && !password.is_empty()
    {
        secrets.push(password);
    }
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

fn parameter(url: &Url, key: &str, env_key: &str) -> Option<String> {
    url.query_pairs()
        .filter(|(k, _)| k == key)
        .last()
        .map(|(_, v)| v.into_owned())
        .or_else(|| env::var(env_key).ok())
}

fn decrypted_key(path: &str, password: &str) -> Result<Option<Zeroizing<String>>, Error> {
    let key = Zeroizing::new(
        fs::read_to_string(path)
            .map_err(|_| Error::Connection("Cannot read the PostgreSQL client key".into()))?,
    );
    if !key.starts_with("-----BEGIN ENCRYPTED PRIVATE KEY-----") {
        return Ok(None);
    }
    let invalid = || Error::Connection("Cannot decrypt the PostgreSQL client key".into());
    #[cfg(not(feature = "fips"))]
    {
        let (_, encoded) = SecretDocument::from_pem(&key).map_err(|_| invalid())?;
        let key = EncryptedPrivateKeyInfo::try_from(encoded.as_bytes())
            .map_err(|_| invalid())?
            .decrypt(password)
            .map_err(|_| invalid())?;
        Ok(Some(
            key.to_pem("PRIVATE KEY", LineEnding::LF)
                .map_err(|_| invalid())?,
        ))
    }
    #[cfg(feature = "fips")]
    {
        let key = openssl::pkey::PKey::private_key_from_pem_passphrase(
            key.as_bytes(),
            password.as_bytes(),
        )
        .map_err(|_| invalid())?;
        let pem = key.private_key_to_pem_pkcs8().map_err(|_| invalid())?;
        Ok(Some(Zeroizing::new(
            String::from_utf8(pem).map_err(|_| invalid())?,
        )))
    }
}

fn options(url: &Url) -> Result<PgConnectOptions, Error> {
    if !matches!(url.scheme(), "postgres" | "postgresql") {
        return Err(Error::Connection(
            "Expected a PostgreSQL connection URL".into(),
        ));
    }
    // SQLx logs unknown query parameter values, which can include client key passwords.
    let mut clean = url.clone();
    clean.set_query(None);
    let params = url.query_pairs().filter(|(k, _)| {
        matches!(
            k.as_ref(),
            "host"
                | "hostaddr"
                | "port"
                | "user"
                | "dbname"
                | "password"
                | "options"
                | "sslmode"
                | "sslcert"
                | "sslrootcert"
                | "sslkey"
                | "application_name"
        )
    });
    clean.query_pairs_mut().extend_pairs(params);
    let mut options: PgConnectOptions = clean
        .as_str()
        .parse()
        .map_err(|_| Error::Connection("Invalid PostgreSQL connection options".into()))?;
    if parameter(url, "require_auth", "PGREQUIREAUTH").is_some_and(|methods| !methods.is_empty()) {
        return Err(Error::Connection("The migration connection specifies required PostgreSQL authentication methods, which SQLx cannot enforce".into()));
    }
    if parameter(url, "channel_binding", "PGCHANNELBINDING").as_deref() == Some("require") {
        return Err(Error::Connection(
            "The migration connection requires SCRAM channel binding, which SQLx does not support"
                .into(),
        ));
    }
    if parameter(url, "gssencmode", "PGGSSENCMODE").is_some_and(|v| v == "require") {
        return Err(Error::Connection(
            "The migration connection requires GSS encryption, which SQLx does not support".into(),
        ));
    }
    let root = parameter(url, "sslrootcert", "PGSSLROOTCERT");
    if root.as_deref() == Some("system") {
        if parameter(url, "sslmode", "PGSSLMODE").is_some_and(|mode| mode != "verify-full") {
            return Err(Error::Connection(
                "sslrootcert=system requires sslmode=verify-full".into(),
            ));
        }
        options = options
            .ssl_root_cert_from_pem(Vec::new())
            .ssl_mode(PgSslMode::VerifyFull);
    } else if root.is_some() && matches!(options.get_ssl_mode(), PgSslMode::Require) {
        options = options.ssl_mode(PgSslMode::VerifyCa);
    }
    if !matches!(options.get_ssl_mode(), PgSslMode::Disable)
        && let Some(path) = parameter(url, "sslkey", "PGSSLKEY")
        && let Some(password) = parameter(url, "sslpassword", "PGSSLPASSWORD")
        && let Some(key) = decrypted_key(&path, &password)?
    {
        options = options.ssl_client_key_from_pem(key.as_bytes());
    }
    Ok(options
        .statement_cache_capacity(0)
        .extra_float_digits(None)
        .disable_statement_logging())
}

async fn open(options: &PgConnectOptions) -> Result<PgConnection, sqlx::Error> {
    let open = async {
        match PgConnection::connect_with(options).await {
            Err(sqlx::Error::Database(err))
                if matches!(options.get_ssl_mode(), PgSslMode::Allow)
                    && err.code().as_deref() == Some("28000") =>
            {
                PgConnection::connect_with(&options.clone().ssl_mode(PgSslMode::Require)).await
            }
            result => result,
        }
    };
    tokio::time::timeout(Duration::from_secs(10), open)
        .await
        .unwrap_or_else(|_| Err(sqlx::Error::Io(std::io::ErrorKind::TimedOut.into())))
}

fn classify(url: &str, options: &PgConnectOptions, err: &sqlx::Error) -> Error {
    let detail = redact(url, &err.to_string());
    match err.as_database_error().and_then(|e| e.code()).as_deref() {
        Some("3D000") => Error::MissingDatabase(
            options
                .get_database()
                .unwrap_or(options.get_username())
                .into(),
        ),
        Some("28P01") => Error::Connection(format!("P1000: {detail}")),
        None if matches!(err, sqlx::Error::Io(e) if matches!(e.kind(), std::io::ErrorKind::ConnectionRefused | std::io::ErrorKind::TimedOut | std::io::ErrorKind::NotFound | std::io::ErrorKind::HostUnreachable | std::io::ErrorKind::NetworkUnreachable) || e.to_string().contains("failed to lookup address")) => {
            Error::Connection(format!("P1001: Can't reach database server. {detail}"))
        }
        _ => Error::Connection(detail),
    }
}

/// The coordinator's chosen endpoint and the proof a second connection reaches its database.
pub(super) struct SelectedTarget {
    options: PgConnectOptions,
    condition: Option<&'static str>,
    witness: Option<i64>,
}

const STANDBY: &str = "pg_is_in_recovery()";

fn conditions(attribute: Option<&str>) -> Result<&'static [Option<&'static str>], Error> {
    match attribute {
        Some("read-write") => Ok(&[Some("current_setting('transaction_read_only') = 'off'")]),
        Some("read-only") => Ok(&[Some("current_setting('transaction_read_only') = 'on'")]),
        Some("primary") => Ok(&[Some("NOT pg_is_in_recovery()")]),
        Some("standby") => Ok(&[Some(STANDBY)]),
        Some("prefer-standby") => Ok(&[Some(STANDBY), None]),
        None | Some("any") => Ok(&[None]),
        _ => Err(Error::Connection(
            "Invalid PostgreSQL target_session_attrs".into(),
        )),
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "the condition comes from the six closed libpq target attributes"
)]
async fn acceptable(conn: &mut PgConnection, condition: Option<&str>) -> Result<bool, sqlx::Error> {
    match condition {
        Some(condition) => {
            sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT {condition}")))
                .persistent(false)
                .fetch_one(conn)
                .await
        }
        None => Ok(true),
    }
}

fn wrong_target() -> Error {
    Error::Connection("PostgreSQL target does not match target_session_attrs".into())
}

async fn claim_witness(conn: &mut PgConnection, key: i64) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar!(
        r#"SELECT pg_try_advisory_xact_lock($1) AS "acquired!""#,
        key
    )
    .persistent(false)
    .fetch_one(conn)
    .await
}

impl SelectedTarget {
    pub(super) async fn pin(&self, url: &str, conn: &mut PgConnection) -> Result<(), Error> {
        if let Some(key) = self.witness
            && !claim_witness(conn, key)
                .await
                .map_err(|err| classify(url, &self.options, &err))?
        {
            return Err(Error::Connection(
                "Could not identify the locked PostgreSQL target".into(),
            ));
        }
        Ok(())
    }

    pub(super) async fn writer(
        &self,
        url: &str,
        route: &crate::WriterRoute,
    ) -> Result<PgConnection, Error> {
        let base = self
            .options
            .clone()
            .application_name(&route.application_name);
        let routed = base.clone().options([("search_path", &route.search_path)]);
        let result = match open(&routed).await {
            Err(sqlx::Error::Database(ref e))
                if e.message()
                    .to_ascii_lowercase()
                    .contains("startup parameter") =>
            {
                open(&base).await
            }
            other => other,
        };
        let db = |err: sqlx::Error| classify(url, &base, &err);
        let mut conn = result.map_err(db)?;
        if !acceptable(&mut conn, self.condition).await.map_err(db)? {
            return Err(wrong_target());
        }
        if let Some(key) = self.witness
            && claim_witness(&mut conn, key).await.map_err(db)?
        {
            return Err(Error::Connection(
                "Migration writer and coordinator reached different PostgreSQL targets".into(),
            ));
        }
        Ok(conn)
    }
}

pub(super) async fn connect(database_url: &str) -> Result<(PgConnection, SelectedTarget), Error> {
    let url = crate::targets::parse_url(database_url)?;
    let url = match parameter(&url, "service", "PGSERVICE").filter(|name| !name.is_empty()) {
        Some(name) => crate::service::expand(url, &name)?,
        None => url,
    };
    let passes =
        conditions(parameter(&url, "target_session_attrs", "PGTARGETSESSIONATTRS").as_deref())?;
    let targets = crate::targets::candidates(url)?;
    let mut last = wrong_target();
    for &condition in passes {
        for target in &targets {
            let base = options(target)?;
            let mut conn = match open(&base).await {
                Ok(conn) => conn,
                Err(err) => {
                    let fatal = err
                        .as_database_error()
                        .and_then(|e| e.code())
                        .is_some_and(|s| s.starts_with("28") || s == "3D000");
                    last = classify(database_url, &base, &err);
                    if fatal {
                        return Err(last);
                    }
                    continue;
                }
            };
            match acceptable(&mut conn, condition).await {
                Ok(true) => {
                    let witness = (targets.len() > 1)
                        .then(|| uuid::Uuid::new_v4().as_u128() as i64 | i64::MIN);
                    return Ok((
                        conn,
                        SelectedTarget {
                            options: base,
                            condition,
                            witness,
                        },
                    ));
                }
                Ok(false) => last = wrong_target(),
                Err(err) => last = classify(database_url, &base, &err),
            }
        }
    }
    Err(last)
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
    fn redacts_password_variants_in_ledger_diagnostics(#[case] url: &str, #[case] echoed: &str) {
        assert_eq!(
            redact(url, &format!("error at '{echoed}'")),
            "error at 'REDACTED'"
        );
    }

    #[rstest]
    #[case::authentication_method("require_auth=scram-sha-256")]
    #[case::channel_binding("channel_binding=require")]
    #[case::gss_encryption("gssencmode=require")]
    fn refuses_authentication_requirements_the_driver_cannot_negotiate(#[case] required: &str) {
        let url = Url::parse(&format!("postgresql://localhost/app?{required}")).unwrap();
        assert!(options(&url).is_err());
    }

    #[rstest]
    fn refuses_an_unrelated_url_scheme_before_opening_postgres() {
        assert!(options(&Url::parse("mysql://localhost/app").unwrap()).is_err());
    }
}
