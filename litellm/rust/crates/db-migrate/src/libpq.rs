//! Loads the PostgreSQL client selected by the host, including its authentication and TLS providers.

use std::{
    ffi::{CStr, c_char, c_int, c_uint, c_void},
    path::Path,
    sync::OnceLock,
};

use libloading::Library;

use crate::Error;

type Handle = *mut c_void;
type ReadHandle = *const c_void;
type Text = *const c_char;
type Strings = *const Text;
type NoticeProcessor = Option<unsafe extern "C" fn(Handle, Text)>;

/// The null-terminated option array returned by PQconninfoParse in libpq-fe.h.
#[repr(C)]
pub(crate) struct PQconninfoOption {
    pub keyword: *mut c_char,
    envvar: *mut c_char,
    compiled: *mut c_char,
    pub val: *mut c_char,
    label: *mut c_char,
    pub dispchar: *mut c_char,
    dispsize: c_int,
}

macro_rules! bindings {
    ($($name:ident($($arg:ty),*) $(-> $ret:ty)?;)* @optional $($opt:ident($($oparg:ty),*) $(-> $opret:ty)?;)*) => {
        /// Function pointers from libpq-fe.h, valid for the lifetime of their library.
        #[expect(non_snake_case, reason = "field names and symbols share the PostgreSQL C ABI")]
        pub(crate) struct Libpq {
            $(pub $name: unsafe extern "C" fn($($arg),*) $(-> $ret)?,)*
            $(pub $opt: Option<unsafe extern "C" fn($($oparg),*) $(-> $opret)?>,)*
            _library: Library,
        }

        impl Libpq {
            fn load(path: &Path) -> Result<Self, libloading::Error> {
                // The host selects an installed libpq; all signatures match libpq-fe.h.
                unsafe {
                    let library = open(path)?;
                    Ok(Self {
                        $($name: *library.get(concat!(stringify!($name), "\0").as_bytes())?,)*
                        $($opt: library.get(concat!(stringify!($opt), "\0").as_bytes()).ok().map(|sym| *sym),)*
                        _library: library,
                    })
                }
            }
        }
    };
}

bindings! {
    PQlibVersion() -> c_int;
    PQconnectStartParams(Strings, Strings, c_int) -> Handle;
    PQconnectPoll(Handle) -> c_int;
    PQstatus(ReadHandle) -> c_int;
    PQsetnonblocking(Handle, c_int) -> c_int;
    PQsocket(ReadHandle) -> c_int;
    PQfinish(Handle);
    PQerrorMessage(ReadHandle) -> *mut c_char;
    PQdb(ReadHandle) -> *mut c_char;
    PQhost(ReadHandle) -> *mut c_char;
    PQport(ReadHandle) -> *mut c_char;
    PQoptions(ReadHandle) -> *mut c_char;
    PQsetNoticeProcessor(Handle, NoticeProcessor, Handle) -> NoticeProcessor;
    PQsendQuery(Handle, Text) -> c_int;
    PQsendQueryParams(Handle, Text, c_int, *const c_uint, Strings, *const c_int, *const c_int, c_int) -> c_int;
    PQsendPrepare(Handle, Text, Text, c_int, *const c_uint) -> c_int;
    PQflush(Handle) -> c_int;
    PQconsumeInput(Handle) -> c_int;
    PQisBusy(Handle) -> c_int;
    PQgetResult(Handle) -> Handle;
    PQresultStatus(ReadHandle) -> c_int;
    PQresultErrorField(ReadHandle, c_int) -> *mut c_char;
    PQclear(Handle);
    PQntuples(ReadHandle) -> c_int;
    PQnfields(ReadHandle) -> c_int;
    PQgetisnull(ReadHandle, c_int, c_int) -> c_int;
    PQgetvalue(ReadHandle, c_int, c_int) -> *mut c_char;
    PQcmdTuples(Handle) -> *mut c_char;
    PQconninfo(Handle) -> *mut PQconninfoOption;
    PQconninfoParse(Text, *mut *mut c_char) -> *mut PQconninfoOption;
    PQconninfoFree(*mut PQconninfoOption);
    @optional
    PQhostaddr(ReadHandle) -> *mut c_char;
    PQcancelCreate(Handle) -> Handle;
    PQcancelStart(Handle) -> c_int;
    PQcancelPoll(Handle) -> c_int;
    PQcancelSocket(ReadHandle) -> c_int;
    PQcancelFinish(Handle);
}

/// Owns the option allocation returned by PQconninfo or PQconninfoParse.
struct Options<'a>(&'a Libpq, *mut PQconninfoOption);

impl Drop for Options<'_> {
    fn drop(&mut self) {
        unsafe { (self.0.PQconninfoFree)(self.1) };
    }
}

/// Consumes a null-terminated option array allocated by this libpq.
pub(crate) unsafe fn selected_options(
    api: &Libpq,
    options: *mut PQconninfoOption,
    select: impl Fn(&[u8], bool) -> bool,
) -> Vec<(String, String)> {
    if options.is_null() {
        return Vec::new();
    }
    let owned = Options(api, options);
    let mut current = owned.1;
    let mut selected = Vec::new();
    unsafe {
        while !(*current).keyword.is_null() {
            let option = &*current;
            let key = CStr::from_ptr(option.keyword);
            let masked =
                !option.dispchar.is_null() && CStr::from_ptr(option.dispchar).to_bytes() == b"*";
            if !option.val.is_null() && select(key.to_bytes(), masked) {
                let value = CStr::from_ptr(option.val);
                selected.push((
                    key.to_string_lossy().into_owned(),
                    value.to_string_lossy().into_owned(),
                ));
            }
            current = current.add(1);
        }
    }
    selected
}

#[cfg(not(windows))]
unsafe fn open(path: &Path) -> Result<Library, libloading::Error> {
    unsafe { Library::new(path) }
}

#[cfg(windows)]
unsafe fn open(path: &Path) -> Result<Library, libloading::Error> {
    use libloading::os::windows::{
        LOAD_LIBRARY_SEARCH_DEFAULT_DIRS, LOAD_LIBRARY_SEARCH_DLL_LOAD_DIR, Library as WinLibrary,
    };
    let flags = if path.is_absolute() {
        LOAD_LIBRARY_SEARCH_DEFAULT_DIRS | LOAD_LIBRARY_SEARCH_DLL_LOAD_DIR
    } else {
        LOAD_LIBRARY_SEARCH_DEFAULT_DIRS
    };
    unsafe { WinLibrary::load_with_flags(path, flags).map(Into::into) }
}

static LIBPQ: OnceLock<Libpq> = OnceLock::new();

/// Select the host's installed libpq before opening the first migration connection.
///
/// # Safety
/// The library at `path` must expose the PostgreSQL libpq C ABI.
pub unsafe fn initialize_libpq(path: &Path) -> Result<i32, Error> {
    let lib = loaded(|| {
        Libpq::load(path)
            .map_err(|e| Error::Connection(format!("Unable to load PostgreSQL libpq: {e}")))
    })?;
    Ok(unsafe { (lib.PQlibVersion)() })
}

pub(crate) fn get() -> Result<&'static Libpq, Error> {
    loaded(system_libpq)
}

fn loaded(load: impl FnOnce() -> Result<Libpq, Error>) -> Result<&'static Libpq, Error> {
    if let Some(lib) = LIBPQ.get() {
        return Ok(lib);
    }
    let lib = load()?;
    Ok(LIBPQ.get_or_init(|| lib))
}

fn system_libpq() -> Result<Libpq, Error> {
    #[cfg(target_os = "macos")]
    const NAME: &str = "libpq.5.dylib";
    #[cfg(windows)]
    const NAME: &str = "libpq.dll";
    #[cfg(all(not(windows), not(target_os = "macos")))]
    const NAME: &str = "libpq.so.5";

    Libpq::load(Path::new(NAME))
        .or_else(|original| {
            let config = std::process::Command::new("pg_config")
                .arg(if cfg!(windows) {
                    "--bindir"
                } else {
                    "--libdir"
                })
                .output()
                .ok()
                .filter(|output| output.status.success());
            let directory = config
                .as_ref()
                .and_then(|out| std::str::from_utf8(&out.stdout).ok())
                .map(str::trim)
                .map(Path::new);
            if let Some(dir) = directory.filter(|dir| dir.is_absolute()) {
                Libpq::load(&dir.join(NAME))
            } else {
                Err(original)
            }
        })
        .map_err(|e| Error::Connection(format!("Unable to load system PostgreSQL libpq: {e}")))
}
