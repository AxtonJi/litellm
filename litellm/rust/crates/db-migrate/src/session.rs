//! Owns one libpq connection and drives its nonblocking protocol up to the migration deadline.

use std::{
    ffi::{CStr, CString, c_char, c_int, c_void},
    io,
    ptr::{self, NonNull},
    time::{Duration, Instant},
};

mod connect;
use crate::libpq::Libpq;
pub(crate) use connect::Endpoint;

const POLL_READING: c_int = 1;
const POLL_WRITING: c_int = 2;
const POLL_OK: c_int = 3;

/// The server supplies a SQLSTATE only when it has reported the command's outcome.
pub(crate) struct DbError {
    pub sqlstate: Option<String>,
    pub detail: String,
    timed_out: bool,
}

impl DbError {
    pub(crate) fn is_timeout(&self) -> bool {
        self.timed_out
    }
    fn timeout() -> Self {
        Self {
            timed_out: true,
            ..Self::client("SQL migration deploy timed out")
        }
    }

    fn client(message: impl Into<String>) -> Self {
        Self {
            sqlstate: None,
            detail: message.into(),
            timed_out: false,
        }
    }
}

#[derive(Default)]
pub(crate) struct Rows {
    pub rows: Vec<Vec<Option<String>>>,
    pub affected: u64,
}

fn string(value: *const c_char) -> String {
    if value.is_null() {
        return String::new();
    }
    unsafe { CStr::from_ptr(value) }
        .to_string_lossy()
        .into_owned()
}

fn cstring(value: &str) -> Result<CString, DbError> {
    CString::new(value).map_err(|_| DbError::client("PostgreSQL input contains a NUL byte"))
}

fn socket_ready(fd: c_int, read: bool, write: bool, deadline: Option<Instant>) -> io::Result<()> {
    if fd < 0 {
        return Err(io::ErrorKind::NotConnected.into());
    }
    loop {
        let timeout = match deadline {
            Some(end) => {
                let left = end
                    .checked_duration_since(Instant::now())
                    .ok_or(io::ErrorKind::TimedOut)?;
                left.as_millis().saturating_add(1).min(c_int::MAX as u128) as c_int
            }
            None => -1,
        };
        #[cfg(unix)]
        let status = {
            let mut pollfd = libc::pollfd {
                fd,
                events: (if read { libc::POLLIN } else { 0 })
                    | (if write { libc::POLLOUT } else { 0 }),
                revents: 0,
            };
            unsafe { libc::poll(&mut pollfd, 1, timeout) }
        };
        #[cfg(windows)]
        let status = {
            use windows_sys::Win32::Networking::WinSock::{
                POLLRDNORM, POLLWRNORM, WSAPOLLFD, WSAPoll,
            };
            let mut pollfd = WSAPOLLFD {
                fd: fd as usize,
                events: (if read { POLLRDNORM } else { 0 }) | (if write { POLLWRNORM } else { 0 }),
                revents: 0,
            };
            unsafe { WSAPoll(&mut pollfd, 1, timeout) }
        };
        if status > 0 {
            return Ok(());
        }
        if status == 0 {
            return Err(io::ErrorKind::TimedOut.into());
        }
        #[cfg(unix)]
        let err = io::Error::last_os_error();
        #[cfg(windows)]
        let err = io::Error::from_raw_os_error(unsafe {
            windows_sys::Win32::Networking::WinSock::WSAGetLastError()
        });
        if err.kind() != io::ErrorKind::Interrupted {
            return Err(err);
        }
    }
}

/// One handle owns its PGconn until Drop, including partially connected sessions.
pub(crate) struct Session {
    api: &'static Libpq,
    handle: NonNull<c_void>,
    deadline: Option<Instant>,
    usable: bool,
}

impl Drop for Session {
    fn drop(&mut self) {
        unsafe {
            (self.api.PQfinish)(self.handle.as_ptr());
        }
    }
}

unsafe extern "C" fn discard_notice(_: *mut c_void, _: *const c_char) {}

impl Session {
    fn wait(&self, read: bool, write: bool, deadline: Option<Instant>) -> io::Result<()> {
        socket_ready(
            unsafe { (self.api.PQsocket)(self.handle.as_ptr()) },
            read,
            write,
            deadline,
        )
    }

    fn error(&self) -> DbError {
        DbError::client(
            string(unsafe { (self.api.PQerrorMessage)(self.handle.as_ptr()) }).trim_end(),
        )
    }

    pub(crate) fn set_deadline(&mut self, deadline: Option<Instant>) {
        self.deadline = deadline;
    }

    pub(crate) fn batch(&mut self, sql: &str) -> Result<(), DbError> {
        self.batch_with_cancel(sql, || {})
    }

    pub(crate) fn batch_with_cancel(
        &mut self,
        sql: &str,
        fallback: impl FnOnce(),
    ) -> Result<(), DbError> {
        self.query(sql, &[], false, fallback).map(|_| ())
    }

    pub(crate) fn exec(&mut self, sql: &str, args: &[Option<&str>]) -> Result<Rows, DbError> {
        self.query(sql, args, true, || {})
    }

    fn start(&self) -> Result<(), DbError> {
        if !self.usable {
            return Err(DbError::client("Migration connection is no longer usable"));
        }
        if self.deadline.is_some_and(|end| Instant::now() >= end) {
            return Err(DbError::timeout());
        }
        Ok(())
    }

    fn query(
        &mut self,
        sql: &str,
        args: &[Option<&str>],
        capture: bool,
        fallback: impl FnOnce(),
    ) -> Result<Rows, DbError> {
        self.start()?;
        let command = cstring(sql)?;
        let sent = if args.is_empty() {
            unsafe { (self.api.PQsendQuery)(self.handle.as_ptr(), command.as_ptr()) }
        } else {
            let values = args
                .iter()
                .map(|v| v.map(cstring).transpose())
                .collect::<Result<Vec<_>, _>>()?;
            let pointers = values
                .iter()
                .map(|v| v.as_ref().map_or(ptr::null(), |s| s.as_ptr()))
                .collect::<Vec<_>>();
            unsafe {
                (self.api.PQsendQueryParams)(
                    self.handle.as_ptr(),
                    command.as_ptr(),
                    pointers.len() as c_int,
                    ptr::null(),
                    pointers.as_ptr(),
                    ptr::null(),
                    ptr::null(),
                    0,
                )
            }
        };
        self.response(sent, capture, fallback)
    }

    pub(crate) fn prepare_single(&mut self, sql: &str) -> Result<(), DbError> {
        self.start()?;
        let command = cstring(sql)?;
        let sent = unsafe {
            (self.api.PQsendPrepare)(
                self.handle.as_ptr(),
                c"".as_ptr(),
                command.as_ptr(),
                0,
                ptr::null(),
            )
        };
        self.response(sent, false, || {}).map(|_| ())
    }

    fn response(
        &mut self,
        sent: c_int,
        capture: bool,
        fallback: impl FnOnce(),
    ) -> Result<Rows, DbError> {
        if sent == 0 {
            return Err(self.error());
        }
        let conn = self.handle.as_ptr();
        let mut deadline = self.deadline;
        let mut fallback = Some(fallback);
        let mut last = Ok(Rows::default());
        loop {
            let flush = unsafe { (self.api.PQflush)(conn) };
            if flush < 0 {
                return Err(self.error());
            }
            if flush == 0 && unsafe { (self.api.PQisBusy)(conn) } == 0 {
                let Some(result) = NonNull::new(unsafe { (self.api.PQgetResult)(conn) }) else {
                    if unsafe { (self.api.PQstatus)(conn) } != 0 {
                        return Err(self.error());
                    }
                    return last;
                };
                let result = ResultHandle(self.api, result);
                if last.is_ok() {
                    last = result.decode(capture);
                }
                if result.is_copy() {
                    self.usable = false;
                    return Err(DbError::client(
                        "COPY streaming is unsupported in a migration",
                    ));
                }
                continue;
            }
            if let Err(err) = self.wait(true, flush != 0, deadline) {
                if err.kind() == io::ErrorKind::TimedOut
                    && let Some(fallback) = fallback.take()
                {
                    let end = Instant::now() + Duration::from_secs(3);
                    if !self.cancel(end) {
                        fallback();
                    }
                    // A server-side timeout can win the race with the cancel request.
                    deadline = Some(end);
                    continue;
                }
                self.usable = false;
                return Err(if err.kind() == io::ErrorKind::TimedOut {
                    DbError::timeout()
                } else {
                    DbError::client(err.to_string())
                });
            }
            if unsafe { (self.api.PQconsumeInput)(conn) } == 0 {
                return Err(self.error());
            }
        }
    }

    fn cancel(&self, end: Instant) -> bool {
        let (Some(create), Some(start), Some(poll), Some(socket), Some(finish)) = (
            self.api.PQcancelCreate,
            self.api.PQcancelStart,
            self.api.PQcancelPoll,
            self.api.PQcancelSocket,
            self.api.PQcancelFinish,
        ) else {
            return false;
        };
        let Some(cancel) = NonNull::new(unsafe { create(self.handle.as_ptr()) }) else {
            return false;
        };
        let conn = cancel.as_ptr();
        let sent = if unsafe { start(conn) } == 1 {
            loop {
                match unsafe { poll(conn) } {
                    POLL_OK => break true,
                    state @ (POLL_READING | POLL_WRITING)
                        if socket_ready(
                            unsafe { socket(conn) },
                            state == POLL_READING,
                            state == POLL_WRITING,
                            Some(end),
                        )
                        .is_ok() => {}
                    _ => break false,
                }
            }
        } else {
            false
        };
        unsafe {
            finish(conn);
        }
        sent
    }
}

struct ResultHandle(&'static Libpq, NonNull<c_void>);

impl Drop for ResultHandle {
    fn drop(&mut self) {
        unsafe {
            (self.0.PQclear)(self.1.as_ptr());
        }
    }
}

impl ResultHandle {
    fn is_copy(&self) -> bool {
        matches!(
            unsafe { (self.0.PQresultStatus)(self.1.as_ptr()) },
            3 | 4 | 8
        )
    }

    fn decode(&self, capture: bool) -> Result<Rows, DbError> {
        let api = self.0;
        let result = self.1.as_ptr();
        let status = unsafe { (api.PQresultStatus)(result) };
        if !matches!(status, 0..=2) {
            let field =
                |code: u8| string(unsafe { (api.PQresultErrorField)(result, i32::from(code)) });
            let state = field(b'C');
            let primary = field(b'M');
            let extra = field(b'D');
            return Err(DbError {
                timed_out: false,
                sqlstate: (!state.is_empty()).then_some(state),
                detail: if extra.is_empty() {
                    primary
                } else {
                    format!("{primary}\nDETAIL:  {extra}")
                },
            });
        }
        if !capture {
            return Ok(Rows::default());
        }
        let affected = string(unsafe { (api.PQcmdTuples)(result) })
            .parse()
            .unwrap_or(0);
        let columns = unsafe { (api.PQnfields)(result) };
        let rows = (0..unsafe { (api.PQntuples)(result) })
            .map(|row| {
                (0..columns)
                    .map(|col| {
                        (unsafe { (api.PQgetisnull)(result, row, col) } == 0)
                            .then(|| string(unsafe { (api.PQgetvalue)(result, row, col) }))
                    })
                    .collect()
            })
            .collect();
        Ok(Rows { rows, affected })
    }
}
