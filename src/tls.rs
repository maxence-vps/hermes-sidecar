//! TLS settings shared by every HTTP client of the sidecar.

/// A client builder that trusts only the Mozilla roots built into the binary
/// (`webpki-root-certs`). Every HTTP client starts from here.
///
/// Without it, reqwest's `rustls` feature verifies through the platform: on Linux that loads the
/// system CA store as soon as the client is built, and fails ("No CA certificates were loaded from
/// the system") on an image without a CA bundle, such as `debian:*-slim`. macOS always has a store,
/// so this only shows on Linux. `clippy.toml` forbids building a client any other way.
#[allow(clippy::disallowed_methods)]
pub fn client_builder() -> reqwest::ClientBuilder {
    let roots = webpki_root_certs::TLS_SERVER_ROOT_CERTS
        .iter()
        .filter_map(|cert| reqwest::Certificate::from_der(cert).ok());
    reqwest::Client::builder().tls_certs_only(roots)
}

#[cfg(test)]
mod tests {
    #[test]
    fn loads_the_built_in_roots() {
        let usable = webpki_root_certs::TLS_SERVER_ROOT_CERTS
            .iter()
            .filter(|cert| reqwest::Certificate::from_der(cert).is_ok())
            .count();
        assert!(usable > 100, "only {usable} built-in roots");
        assert!(super::client_builder().build().is_ok());
    }
}
