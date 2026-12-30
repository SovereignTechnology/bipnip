//! `bipnip-webhost --dist <bipnip-web dist dir> [--listen ADDR:PORT] [--insecure-listen]
//!                 [--allow-host HOST:PORT]… [--tor-dir DIR | --no-tor] [--agent-socket PATH]`
//!
//! Serves `dist/basic.html`, `dist/pro.html` and `dist/static/`, and proxies
//! `/<mainnet|testnet>/<alias>/…` to the coordinator's onion (from `dist/static/federation.json`)
//! over Tor. Defaults: listen `127.0.0.1:12596`; allowed hosts `127.0.0.1:<port>` and
//! `localhost:<port>`. Binding a wildcard address requires naming the allowed hosts.
//!
//! The host speaks plain HTTP, so it listens on loopback or on a tailnet address and refuses any
//! other. `--insecure-listen` lifts that, for a network whose every user may read and change the
//! page ([`bipnip_webhost::listen`]).
//!
//! `--agent-socket` names an agent's web door (its `[web] socket`): a paired page's requests go
//! there (`POST /agent/call`). `--no-tor` starts no Tor client: the coordinator routes answer 503,
//! and the host serves the UI and the agent alone.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use bipnip_webhost::agent::AgentLink;
use bipnip_webhost::app::{AppState, router};
use bipnip_webhost::connector::{Connector, Tor};
use bipnip_webhost::federation::Coordinators;
use bipnip_webhost::listen;
use bipnip_webhost::security::Allowed;

struct Args {
    dist: PathBuf,
    listen: SocketAddr,
    insecure_listen: bool,
    allow_hosts: Vec<String>,
    tor_dir: PathBuf,
    no_tor: bool,
    agent_socket: Option<PathBuf>,
}

fn usage() -> ! {
    eprintln!(
        "usage: bipnip-webhost --dist DIR [--listen ADDR:PORT] [--insecure-listen] \
         [--allow-host HOST:PORT]... [--tor-dir DIR | --no-tor] [--agent-socket PATH]"
    );
    std::process::exit(2);
}

fn parse_args() -> Args {
    let mut dist = None;
    let mut listen: SocketAddr = SocketAddr::from(([127, 0, 0, 1], 12596));
    let mut insecure_listen = false;
    let mut allow_hosts = Vec::new();
    let mut tor_dir = None;
    let mut no_tor = false;
    let mut agent_socket = None;
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        let mut value = || it.next().unwrap_or_else(|| usage());
        match flag.as_str() {
            "--dist" => dist = Some(PathBuf::from(value())),
            "--listen" => listen = value().parse().unwrap_or_else(|_| usage()),
            "--insecure-listen" => insecure_listen = true,
            "--allow-host" => allow_hosts.push(value()),
            "--tor-dir" => tor_dir = Some(PathBuf::from(value())),
            "--no-tor" => no_tor = true,
            "--agent-socket" => agent_socket = Some(PathBuf::from(value())),
            _ => usage(),
        }
    }
    if no_tor && tor_dir.is_some() {
        usage();
    }
    let tor_dir = tor_dir.unwrap_or_else(|| {
        let base = std::env::var_os("XDG_DATA_HOME")
            .map(PathBuf::from)
            .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".local/share")))
            .unwrap_or_else(|| PathBuf::from("."));
        base.join("bipnip-webhost/tor")
    });
    Args {
        dist: dist.unwrap_or_else(|| usage()),
        listen,
        insecure_listen,
        allow_hosts,
        tor_dir,
        no_tor,
        agent_socket,
    }
}

fn fail(msg: String) -> ! {
    eprintln!("bipnip-webhost: {msg}");
    std::process::exit(1);
}

/// The hosts we answer to when no `--allow-host` names any: the address we listen on and
/// `localhost`. Browsers put an IPv6 address in brackets, and so does `SocketAddr`.
fn default_hosts(listen: SocketAddr) -> Vec<String> {
    vec![listen.to_string(), format!("localhost:{}", listen.port())]
}

#[tokio::main]
async fn main() {
    let args = parse_args();
    // First, before anything is read or started: nothing else matters if we may not listen.
    match listen::check(args.listen, args.insecure_listen) {
        Ok(None) => {}
        Ok(Some(warning)) => eprintln!("bipnip-webhost: {warning}"),
        Err(why) => fail(why),
    }
    let dist = std::fs::canonicalize(&args.dist)
        .unwrap_or_else(|e| fail(format!("dist {}: {e}", args.dist.display())));
    let read = |name: &str| {
        std::fs::read_to_string(dist.join(name)).unwrap_or_else(|e| {
            fail(format!(
                "{name}: {e} (build bipnip-web with `npm run build:bipnip`)"
            ))
        })
    };
    let basic = read("basic.html");
    let pro = read("pro.html");
    let coordinators = Coordinators::from_federation_json(&read("static/federation.json"))
        .unwrap_or_else(|e| fail(e));
    let static_dir = std::fs::canonicalize(dist.join("static"))
        .unwrap_or_else(|e| fail(format!("dist/static: {e}")));

    let allow_hosts = if !args.allow_hosts.is_empty() {
        args.allow_hosts
    } else if args.listen.ip().is_unspecified() {
        fail("listening on a wildcard address needs --allow-host for each name clients use".into())
    } else {
        default_hosts(args.listen)
    };

    let connector: Option<Arc<dyn Connector>> = if args.no_tor {
        eprintln!("bipnip-webhost: no Tor (--no-tor): coordinator routes answer 503");
        None
    } else {
        eprintln!(
            "bipnip-webhost: bootstrapping Tor in {}",
            args.tor_dir.display()
        );
        std::fs::create_dir_all(&args.tor_dir)
            .unwrap_or_else(|e| fail(format!("tor dir {}: {e}", args.tor_dir.display())));
        let tor = Tor::bootstrap(&args.tor_dir)
            .await
            .unwrap_or_else(|e| fail(e));
        Some(Arc::new(tor))
    };
    if let Some(socket) = &args.agent_socket {
        eprintln!(
            "bipnip-webhost: paired pages' requests go to the agent at {}",
            socket.display()
        );
    }

    let state = Arc::new(AppState {
        static_dir,
        basic,
        pro,
        coordinators,
        allowed: Allowed::new(allow_hosts.clone()),
        connector,
        agent: args.agent_socket.clone().map(AgentLink::new),
    });
    let listener = tokio::net::TcpListener::bind(args.listen)
        .await
        .unwrap_or_else(|e| fail(format!("listen {}: {e}", args.listen)));
    eprintln!(
        "bipnip-webhost: serving {} for {} ({} coordinator routes over Tor)",
        dist.display(),
        allow_hosts
            .iter()
            .map(|h| format!("http://{h}"))
            .collect::<Vec<_>>()
            .join(", "),
        state.coordinators.len()
    );
    let shutdown = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    if let Err(e) = axum::serve(listener, router(state))
        .with_graceful_shutdown(shutdown)
        .await
    {
        fail(format!("serve: {e}"));
    }
}

#[cfg(test)]
mod tests {
    use axum::http::{HeaderMap, HeaderValue, header};

    use super::*;

    #[test]
    fn a_browser_reaches_the_host_by_the_address_it_listens_on() {
        for listen in [
            "127.0.0.1:12596",
            "100.64.0.3:12596",
            "[::1]:12596",
            "[fd7a:115c:a1e0::3]:12596",
        ] {
            let allowed = Allowed::new(default_hosts(listen.parse().expect("address")));
            for (host, ours) in [
                (listen, true),
                ("localhost:12596", true),
                ("evil.example:12596", false),
            ] {
                let mut headers = HeaderMap::new();
                headers.insert(header::HOST, HeaderValue::from_static(host));
                assert_eq!(allowed.host_ok(&headers), ours, "{host} at {listen}");
            }
        }
    }
}
