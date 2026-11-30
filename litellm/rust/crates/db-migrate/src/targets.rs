//! Expands libpq host and port lists into ordered, single-host URLs for SQLx.
use std::env;

use percent_encoding::percent_decode_str;
use url::Url;

use crate::Error;

fn invalid() -> Error {
    Error::Connection("Invalid PostgreSQL host or port list".into())
}

fn query(url: &Url, key: &str) -> Option<String> {
    url.query_pairs()
        .filter(|(k, _)| k == key)
        .last()
        .map(|(_, v)| v.into_owned())
}

fn hostname(url: &Url) -> Result<String, Error> {
    let host = url
        .host_str()
        .unwrap_or_default()
        .trim_start_matches('[')
        .trim_end_matches(']');
    percent_decode_str(host)
        .decode_utf8()
        .map(|s| s.into_owned())
        .map_err(|_| invalid())
}

pub(super) fn parse_url(input: &str) -> Result<Url, Error> {
    let (scheme, rest) = input.split_once("://").ok_or_else(invalid)?;
    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, suffix) = rest.split_at(end);
    let (user, hosts) = authority
        .rsplit_once('@')
        .map_or(("", authority), |(user, hosts)| {
            (&authority[..user.len() + 1], hosts)
        });
    if !hosts.contains(',') {
        return Url::parse(input).map_err(|_| Error::Connection("Invalid PostgreSQL URL".into()));
    }
    let endpoints = hosts
        .split(',')
        .map(|endpoint| Url::parse(&format!("postgresql://{endpoint}/")).map_err(|_| invalid()))
        .collect::<Result<Vec<_>, _>>()?;
    let names = endpoints
        .iter()
        .map(hostname)
        .collect::<Result<Vec<_>, _>>()?
        .join(",");
    let mut url =
        Url::parse(&format!("{scheme}://{user}localhost{suffix}")).map_err(|_| invalid())?;
    if query(&url, "host").is_none() {
        url.query_pairs_mut().append_pair("host", &names);
    }
    if query(&url, "port").is_none() && endpoints.iter().any(|u| u.port().is_some()) {
        let ports = endpoints
            .iter()
            .map(|u| u.port().map(|p| p.to_string()).unwrap_or_default())
            .collect::<Vec<_>>()
            .join(",");
        url.query_pairs_mut().append_pair("port", &ports);
    }
    Ok(url)
}

pub(super) fn candidates(url: Url) -> Result<Vec<Url>, Error> {
    let hosts = query(&url, "host")
        .or_else(|| url.host_str().and_then(|_| hostname(&url).ok()))
        .or_else(|| env::var("PGHOST").ok());
    let addresses = query(&url, "hostaddr").or_else(|| env::var("PGHOSTADDR").ok());
    let ports = query(&url, "port")
        .or_else(|| url.port().map(|p| p.to_string()))
        .or_else(|| env::var("PGPORT").ok());
    if ![&hosts, &addresses, &ports]
        .into_iter()
        .flatten()
        .any(|v| v.contains(','))
    {
        return Ok(vec![url]);
    }
    let parts = |s: &Option<String>| {
        s.iter()
            .flat_map(|v| v.split(',').map(str::to_owned))
            .collect::<Vec<_>>()
    };
    let (hosts, addresses, ports) = (parts(&hosts), parts(&addresses), parts(&ports));
    let count = hosts.len().max(addresses.len()).max(1);
    if (!hosts.is_empty() && hosts.len() != count)
        || (!addresses.is_empty() && addresses.len() != count)
        || (ports.len() > 1 && ports.len() != count)
    {
        return Err(invalid());
    }
    let mut base = url.clone();
    base.set_host(Some("localhost")).map_err(|_| invalid())?;
    base.set_port(None).map_err(|_| invalid())?;
    base.set_query(None);
    base.query_pairs_mut().extend_pairs(
        url.query_pairs()
            .filter(|(k, _)| !matches!(k.as_ref(), "host" | "hostaddr" | "port")),
    );
    (0..count)
        .map(|i| {
            let mut next = base.clone();
            let host = hosts.get(i).filter(|v| !v.is_empty());
            let addr = addresses.get(i).filter(|v| !v.is_empty());
            let port = ports
                .get(i)
                .or(ports.first())
                .filter(|v| !v.is_empty())
                .map_or(Ok(5432), |v| v.parse::<u16>().map_err(|_| invalid()))?;
            let mut params = next.query_pairs_mut();
            if let Some(host) = host {
                params.append_pair("host", host);
            } else if addr.is_none() && !cfg!(windows) {
                params.append_pair("host", "/tmp");
            }
            if let Some(addr) = addr {
                params.append_pair("hostaddr", addr);
            }
            params.append_pair("port", &port.to_string());
            drop(params);
            Ok(next)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;
    use sqlx::postgres::PgConnectOptions;

    #[rstest]
    #[case::authority("postgres://u:p%2Cw@[::1]:5433,example.net/db", vec![("::1",5433),("example.net",5432)])]
    #[case::query("postgres://u:p@first/db?host=first,second&port=6432", vec![("first",6432),("second",6432)])]
    #[case::port_override("postgres://u@first:5432,second:5433/db?port=6543,6544", vec![("first",6543),("second",6544)])]
    fn retains_order_and_pairs_ports(#[case] input: &str, #[case] expected: Vec<(&str, u16)>) {
        let options = candidates(parse_url(input).unwrap())
            .unwrap()
            .into_iter()
            .map(|url| url.as_str().parse::<PgConnectOptions>().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            options
                .iter()
                .map(|o| (o.get_host(), o.get_port()))
                .collect::<Vec<_>>(),
            expected
        );
    }

    #[rstest]
    fn rejects_a_port_count_that_cannot_be_mapped_to_hosts() {
        assert!(
            candidates(parse_url("postgres://u@localhost/db?host=a,b&port=1,2,3").unwrap())
                .is_err()
        );
    }
}
