mod relay;

use std::{env, path::Path, process::ExitCode};

#[cfg(unix)]
const TOKEN_LIMIT: u64 = 16 * 1024;

#[cfg(unix)]
fn read_token(path: &Path) -> Result<String, &'static str> {
    use std::{
        fs::OpenOptions,
        io::Read,
        os::unix::fs::{MetadataExt, OpenOptionsExt},
    };

    if !path.is_absolute() {
        return Err("bearer token file path must be absolute");
    }
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .map_err(|_| "cannot open bearer token file")?;
    let metadata = file
        .metadata()
        .map_err(|_| "cannot inspect bearer token file")?;
    // SAFETY: getuid takes no arguments and returns the process's real user ID.
    let uid = unsafe { libc::getuid() };
    if !metadata.is_file() || metadata.uid() != uid || metadata.mode() & 0o7777 != 0o600 {
        return Err("bearer token file must be a user-owned regular file with mode 0600");
    }
    let mut text = String::new();
    file.take(TOKEN_LIMIT + 1)
        .read_to_string(&mut text)
        .map_err(|_| "cannot read bearer token file")?;
    let token = text.trim_end_matches(['\r', '\n']);
    if text.len() as u64 > TOKEN_LIMIT
        || token.is_empty()
        || !token.bytes().all(|b| b.is_ascii_graphic())
    {
        return Err("invalid bearer token file");
    }
    Ok(token.to_owned())
}

#[cfg(not(unix))]
fn read_token(_path: &Path) -> Result<String, &'static str> {
    Err("bearer token file permission checks require a Unix platform")
}

fn config() -> Result<(reqwest::Url, String), &'static str> {
    let address = env::var("MAYHEM_MCP_URL").map_err(|_| "MAYHEM_MCP_URL is required")?;
    let url = reqwest::Url::parse(&address).map_err(|_| "invalid MCP endpoint")?;
    let loopback = url.host_str().is_some_and(|host| {
        host == "localhost"
            || host
                .trim_matches(['[', ']'])
                .parse::<std::net::IpAddr>()
                .is_ok_and(|address| address.is_loopback())
    });
    if !(url.scheme() == "https" || url.scheme() == "http" && loopback)
        || !url.has_host()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.path() != "/mcp"
    {
        return Err("expected an HTTPS or loopback HTTP /mcp endpoint");
    }
    let path =
        env::var_os("MAYHEM_BEARER_TOKEN_FILE").ok_or("MAYHEM_BEARER_TOKEN_FILE is required")?;
    Ok((url, read_token(Path::new(&path))?))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let result = async {
        let (url, token) = config()?;
        rustls::crypto::ring::default_provider()
            .install_default()
            .map_err(|_| "could not configure TLS provider")?;
        relay::run(url.as_str(), &token).await
    }
    .await;
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("mayhem-adapter-stdio: {message}");
            ExitCode::FAILURE
        }
    }
}
