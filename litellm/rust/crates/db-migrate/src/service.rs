//! Resolves a named PostgreSQL service before handing the URL to SQLx.
use std::{
    env, fs, io,
    path::{Path, PathBuf},
};

use url::Url;

use crate::Error;

fn service_file(text: &str, name: &str) -> Result<Option<Vec<(String, String)>>, Error> {
    let mut entries = Vec::new();
    let mut selected = false;
    for line in text
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
    {
        if let Some(section) = line.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
            if selected {
                break;
            }
            selected = section == name;
        } else if selected {
            let (key, value) = line
                .split_once('=')
                .ok_or_else(|| Error::Connection("Invalid PostgreSQL service setting".into()))?;
            entries.push((key.trim().to_owned(), value.trim().to_owned()));
        }
    }
    Ok(selected.then_some(entries))
}

fn paths() -> impl Iterator<Item = PathBuf> {
    let user = env::var_os("PGSERVICEFILE").map(PathBuf::from).or_else(|| {
        if cfg!(windows) {
            env::var_os("APPDATA").map(|dir| Path::new(&dir).join("postgresql/.pg_service.conf"))
        } else {
            env::home_dir().map(|dir| dir.join(".pg_service.conf"))
        }
    });
    let system = env::var_os("PGSYSCONFDIR").map(PathBuf::from).or_else(|| {
        std::process::Command::new("pg_config")
            .arg("--sysconfdir")
            .output()
            .ok()
            .filter(|out| out.status.success())
            .and_then(|out| String::from_utf8(out.stdout).ok())
            .map(|out| PathBuf::from(out.trim()))
    });
    user.into_iter()
        .chain(system.map(|d| d.join("pg_service.conf")))
}

pub(crate) fn expand(mut url: Url, name: &str) -> Result<Url, Error> {
    for file in paths() {
        let contents = match fs::read_to_string(file) {
            Ok(contents) => contents,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(_) => {
                return Err(Error::Connection(
                    "Could not read the PostgreSQL service file".into(),
                ));
            }
        };
        if let Some(settings) = service_file(&contents, name)? {
            let defaults: Vec<_> = settings
                .into_iter()
                .filter(|(key, _)| {
                    !url.query_pairs()
                        .any(|(present, _)| present == key.as_str())
                        && match key.as_str() {
                            "user" => url.username().is_empty(),
                            "password" => url.password().is_none(),
                            "host" => url.host_str().is_none(),
                            "port" => url.port().is_none(),
                            "dbname" => url.path().trim_matches('/').is_empty(),
                            _ => true,
                        }
                })
                .collect();
            url.query_pairs_mut().extend_pairs(defaults);
            return Ok(url);
        }
    }
    Err(Error::Connection(
        "PostgreSQL connection service definition not found".into(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    #[rstest]
    fn reads_only_the_named_service() {
        let text = "[reader]\nhost=wrong-host\n\n[writer]\n# selected\nport=6543\noptions=-c timezone=UTC\n[another]\nport=1";
        assert_eq!(
            service_file(text, "writer").unwrap().unwrap(),
            [
                ("port".into(), "6543".into()),
                ("options".into(), "-c timezone=UTC".into())
            ]
        );
        assert!(service_file(text, "unknown").unwrap().is_none());
    }
}
