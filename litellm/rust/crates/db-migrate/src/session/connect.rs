//! Drives the PostgreSQL handshake and enforces connection deadlines across a host list.

use super::{
    DbError, POLL_OK, POLL_READING, POLL_WRITING, Session, cstring, discard_notice, string,
};
use crate::{Error, libpq};
use std::{
    io,
    ptr::{self, NonNull},
    time::{Duration, Instant},
};

const CONNECTION_BAD: std::ffi::c_int = 1;

/// The connected endpoint plus its startup options for the migration writer.
#[derive(PartialEq, Eq)]
pub(crate) struct Endpoint {
    pub host: String,
    pub address: String,
    pub port: String,
    pub options: String,
}

// PQconnectPoll ignores connect_timeout. On a stalled handshake, retry libpq's resolved list without that endpoint.
fn remaining_targets(
    settings: [Option<&str>; 3],
    endpoint: &Endpoint,
) -> Option<Vec<(&'static str, String)>> {
    let lists = settings.map(|s| s.unwrap_or_default().split(',').collect::<Vec<_>>());
    let count = lists[0].len().max(lists[1].len());
    if count < 2 {
        return None;
    }
    let item = |list: usize, i: usize| {
        lists[list]
            .get(i)
            .or_else(|| lists[list].first())
            .copied()
            .unwrap_or_default()
    };
    let index = (0..count).find(|&i| {
        let (host, address, port) = (item(0, i), item(1, i), item(2, i));
        (host.is_empty() || host == endpoint.host)
            && (address.is_empty() || address == endpoint.address || address == endpoint.host)
            && (port.is_empty() || port == endpoint.port)
    })?;
    Some(
        ["host", "hostaddr", "port"]
            .into_iter()
            .zip(lists)
            .filter(|(_, list)| list.len() == count)
            .map(|(key, list)| {
                (
                    key,
                    list.into_iter()
                        .enumerate()
                        .filter_map(|(i, v)| (i != index).then_some(v))
                        .collect::<Vec<_>>()
                        .join(","),
                )
            })
            .collect(),
    )
}

impl Session {
    pub(crate) fn open(
        dsn: &str,
        overrides: &[(&str, &str)],
        deadline: Instant,
    ) -> Result<Self, Error> {
        let mut remaining = Vec::<(&str, String)>::new();
        loop {
            let params = overrides
                .iter()
                .copied()
                .chain(remaining.iter().map(|(k, v)| (*k, v.as_str())))
                .collect::<Vec<_>>();
            let session = Self::begin_connect(dsn, &params, deadline)?;
            let settings = unsafe {
                libpq::selected_options(
                    session.api,
                    (session.api.PQconninfo)(session.handle.as_ptr()),
                    |key, _| matches!(key, b"host" | b"hostaddr" | b"port" | b"connect_timeout"),
                )
            };
            let value = |name: &str| {
                settings
                    .iter()
                    .find(|(k, _)| k == name)
                    .map(|(_, v)| v.as_str())
            };
            let seconds = value("connect_timeout")
                .unwrap_or("10")
                .parse::<i32>()
                .map_err(|_| Error::Connection("Invalid PostgreSQL connect_timeout".into()))?;
            let timeout = (seconds > 0).then(|| Duration::from_secs(seconds.max(2) as u64));
            let mut endpoint = session.endpoint();
            let host_deadline = || timeout.map_or(deadline, |t| (Instant::now() + t).min(deadline));
            let mut end = host_deadline();
            let mut state = POLL_WRITING;
            loop {
                if let Err(err) =
                    session.wait(state == POLL_READING, state == POLL_WRITING, Some(end))
                {
                    if err.kind() != io::ErrorKind::TimedOut {
                        return Err(session.connect_error(dsn));
                    }
                    if end == deadline {
                        return Err(Error::Timeout);
                    }
                    remaining = remaining_targets(
                        [value("host"), value("hostaddr"), value("port")],
                        &endpoint,
                    )
                    .ok_or_else(|| {
                        Error::Connection("P1001: PostgreSQL connection timed out".into())
                    })?;
                    break;
                }
                state = unsafe { (session.api.PQconnectPoll)(session.handle.as_ptr()) };
                match state {
                    POLL_OK => {
                        if unsafe { (session.api.PQsetnonblocking)(session.handle.as_ptr(), 1) }
                            != 0
                        {
                            return Err(session.connect_error(dsn));
                        }
                        return Ok(session);
                    }
                    POLL_READING | POLL_WRITING => {
                        let next = session.endpoint();
                        if next != endpoint {
                            end = host_deadline();
                            endpoint = next;
                        }
                    }
                    _ => return Err(session.connect_error(dsn)),
                }
            }
        }
    }

    fn begin_connect(
        dsn: &str,
        overrides: &[(&str, &str)],
        deadline: Instant,
    ) -> Result<Self, Error> {
        if Instant::now() >= deadline {
            return Err(Error::Timeout);
        }
        let api = libpq::get()?;
        // The array API skips empty values. Encode them in the DSN to clear a previous host list.
        let mut expanded = dsn.to_owned();
        for (key, _) in overrides.iter().filter(|(_, value)| value.is_empty()) {
            if expanded.starts_with("postgresql://") || expanded.starts_with("postgres://") {
                expanded.push(if expanded.contains('?') { '&' } else { '?' });
                expanded.push_str(key);
                expanded.push('=');
            } else {
                expanded.push(' ');
                expanded.push_str(key);
                expanded.push_str("=''");
            }
        }
        let pairs = [("dbname", expanded.as_str())]
            .into_iter()
            .chain(
                overrides
                    .iter()
                    .copied()
                    .filter(|(_, value)| !value.is_empty()),
            )
            .map(|(k, v)| Ok((cstring(k)?, cstring(v)?)))
            .collect::<Result<Vec<_>, DbError>>()
            .map_err(|err| Error::Connection(err.detail))?;
        let pointers = |key| {
            pairs
                .iter()
                .map(|(k, v)| if key { k.as_ptr() } else { v.as_ptr() })
                .chain(std::iter::once(ptr::null()))
                .collect::<Vec<_>>()
        };
        let handle = NonNull::new(unsafe {
            (api.PQconnectStartParams)(pointers(true).as_ptr(), pointers(false).as_ptr(), 1)
        })
        .ok_or_else(|| Error::Connection("Could not allocate a PostgreSQL connection".into()))?;
        let session = Self {
            api,
            handle,
            deadline: Some(deadline),
            usable: true,
        };
        unsafe {
            (api.PQsetNoticeProcessor)(handle.as_ptr(), Some(discard_notice), ptr::null_mut());
        }
        if unsafe { (api.PQstatus)(handle.as_ptr()) } == CONNECTION_BAD {
            return Err(session.connect_error(dsn));
        }
        Ok(session)
    }

    fn connect_error(&self, url: &str) -> Error {
        let db = string(unsafe { (self.api.PQdb)(self.handle.as_ptr()) });
        let detail = self.error().detail;
        if !db.is_empty() && detail.contains(&format!("database \"{db}\" does not exist")) {
            return Error::MissingDatabase(db);
        }
        let clean = crate::connection::redact(url, &detail);
        let reasons = || {
            detail.lines().map(|line| {
                line.split_once(" failed: ")
                    .map_or(line, |(_, reason)| reason)
                    .trim_start()
            })
        };
        if reasons().any(|line| {
            line.strip_prefix("FATAL:").is_some_and(|message| {
                message
                    .trim_start()
                    .starts_with("password authentication failed")
            })
        }) {
            return Error::Connection(format!("P1000: {clean}"));
        }
        let unreachable = [
            "Connection refused",
            "could not translate host name",
            "No route to host",
            "Network is unreachable",
            "timeout expired",
            "No such file or directory",
        ];
        if reasons().any(|reason| unreachable.iter().any(|prefix| reason.starts_with(prefix)))
            && !reasons().any(|reason| {
                reason.starts_with("FATAL:")
                    || reason.contains("certificate")
                    || reason.starts_with("SSL")
            })
        {
            return Error::Connection(format!("P1001: Can't reach database server. {clean}"));
        }
        Error::Connection(clean)
    }

    pub(crate) fn endpoint(&self) -> Endpoint {
        let conn = self.handle.as_ptr();
        unsafe {
            Endpoint {
                host: string((self.api.PQhost)(conn)),
                address: self
                    .api
                    .PQhostaddr
                    .map(|address| string(address(conn)))
                    .unwrap_or_default(),
                port: string((self.api.PQport)(conn)),
                options: string((self.api.PQoptions)(conn)),
            }
        }
    }
}
