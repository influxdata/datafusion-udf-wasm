//! Interfaces for HTTP interactions of the guest.

use std::{
    future::Future,
    io::ErrorKind,
    sync::{Arc, LazyLock},
    time::Duration,
};

use datafusion_common::{DataFusionError, error::Result as DataFusionResult};
use http_body_util::BodyExt;
use hyper::body::Frame;
use tokio::runtime::Handle;
use wasmtime_wasi_http::{
    DEFAULT_FORBIDDEN_HEADERS, Error as WasiHttpError, ForbiddenHeaderFilter, RequestOptions,
    WasiHttpCtxView, WasiHttpHooks, WasiHttpView,
    p2::body::{HyperIncomingBody, HyperOutgoingBody},
};

pub use config::HttpConfig;
pub use ipnet::IpNet;
pub use tls::TlsClientConfig;
pub use types::{HttpConnectionMode, HttpMethod, HttpPort};
pub use validator::{
    AllowCertainHttpRequests, AllowHttpEndpoint, AllowHttpHost, HttpRequestRejected,
    HttpRequestValidator, RejectAllHttpRequests,
};

use crate::{
    http::dns::{ResolvedIpRejected, ResolvedPortNotZero, ResolverWrapper},
    state::WasmStateImpl,
};

mod config;
mod dns;
mod tls;
mod types;
mod validator;

impl WasiHttpView for WasmStateImpl {
    fn http(&mut self) -> WasiHttpCtxView<'_> {
        WasiHttpCtxView {
            ctx: &mut self.wasi_http_ctx,
            table: &mut self.resource_table,
            hooks: &mut self.wasi_http_hooks,
        }
    }
}

/// Implements [`WasiHttpHooks`].
#[derive(Debug)]
pub(crate) struct WasiHttpHooksImpl {
    /// HTTP request validator.
    http_validator: Arc<dyn HttpRequestValidator>,

    /// Handle to tokio I/O runtime.
    io_rt: Handle,

    /// HTTP client.
    ///
    /// This may cache connections and TLS state.
    client: reqwest::Client,
}

impl WasiHttpHooksImpl {
    /// Set up data structures.
    pub(crate) fn new(config: HttpConfig, io_rt: Handle) -> DataFusionResult<Self> {
        let HttpConfig {
            pool_max_idle_per_host,
            resolver,
            validator,
            tls_config,
        } = config;

        // https://github.com/seanmonstar/reqwest/issues/2924
        if rustls::crypto::CryptoProvider::get_default().is_none() {
            let _ = crypto_provider().install_default();
        }

        let client_builder = reqwest::Client::builder()
            // disable response body compression (the guest shall do that)
            .no_brotli()
            .no_deflate()
            .no_gzip()
            .no_zstd()
            // disable redirect handling (the guest shall do that)
            .redirect(reqwest::redirect::Policy::none())
            // disable proxy
            // TODO: allow overrides
            .no_proxy()
            // set up DNS
            .dns_resolver(ResolverWrapper::new(resolver, Arc::clone(&validator)))
            // connection pool setup
            .pool_max_idle_per_host(pool_max_idle_per_host);

        // TLS setup
        let TlsClientConfig {
            ca_certs,
            exclude_bundled_ca_certs,
            version_min,
        } = tls_config;
        let client_builder = client_builder
            .tls_backend_rustls()
            .tls_version_min(version_min);
        let client_builder = if exclude_bundled_ca_certs {
            client_builder.tls_certs_only(ca_certs.iter().cloned())
        } else {
            client_builder.tls_certs_merge(ca_certs.iter().cloned())
        };

        // done
        let client = client_builder
            .build()
            .map_err(|e| DataFusionError::External(Box::new(e)))?;

        Ok(Self {
            http_validator: validator,
            io_rt,
            client,
        })
    }
}

impl WasiHttpHooks for WasiHttpHooksImpl {
    fn send_request(
        &mut self,
        mut request: hyper::Request<HyperOutgoingBody>,
        options: Option<RequestOptions>,
        _response_completion: Box<dyn Future<Output = wasmtime_wasi_http::Result<()>> + Send>,
    ) -> Box<
        dyn Future<
                Output = wasmtime_wasi_http::Result<(
                    hyper::Response<HyperIncomingBody>,
                    Box<dyn Future<Output = wasmtime_wasi_http::Result<()>> + Send>,
                )>,
            > + Send,
    > {
        let response = {
            let _guard = self.io_rt.enter();

            // Python `requests` sends this so we allow it but later drop it from the actual request.
            request.headers_mut().remove(hyper::header::CONNECTION);

            // technically we could return an error straight away, but `urllib3` doesn't handle that super well, so we
            // create a future and validate the error in there (before actually starting the request of course)

            let validator = Arc::clone(&self.http_validator);
            let client = self.client.clone();
            wasmtime_wasi::runtime::spawn(async move {
                let mode = HttpConnectionMode::from_use_tls(
                    request.uri().scheme() != Some(&http::uri::Scheme::HTTP),
                );
                validator
                    .validate(&request, mode)
                    .map_err(|_| WasiHttpError::HttpRequestDenied)?;

                log::debug!(
                    "UDF HTTP request: {} {} ({mode:?})",
                    request.method().as_str(),
                    request.uri(),
                );

                send_request(&client, request, options).await
            })
        };

        Box::new(async move {
            let response = response.await?;
            let response_completion: Box<
                dyn Future<Output = wasmtime_wasi_http::Result<()>> + Send,
            > = Box::new(async { Ok(()) });
            Ok((response, response_completion))
        })
    }

    fn forbidden_header_filter(&mut self) -> ForbiddenHeaderFilter {
        static DEFAULT: LazyLock<ForbiddenHeaderFilter> = LazyLock::new(|| {
            Arc::new(|name| {
                // Python `requests` sends this so we allow it but later drop it from the actual request.
                if name == hyper::header::CONNECTION {
                    return false;
                }

                DEFAULT_FORBIDDEN_HEADERS.contains(name)
            })
        });

        DEFAULT.clone()
    }
}

/// Send HTTP request.
async fn send_request(
    client: &reqwest::Client,
    request: hyper::Request<HyperOutgoingBody>,
    options: Option<RequestOptions>,
) -> Result<hyper::Response<HyperIncomingBody>, WasiHttpError> {
    let RequestOptions {
        connect_timeout,
        first_byte_timeout,
        between_bytes_timeout,
    } = options.unwrap_or_default();
    let connect_timeout = connect_timeout.unwrap_or(Duration::from_secs(600));
    let first_byte_timeout = first_byte_timeout.unwrap_or(Duration::from_secs(600));
    let between_bytes_timeout = between_bytes_timeout.unwrap_or(Duration::from_secs(600));

    // "connections" are a rather low-level concept and technically opaque to the guest. We are free to cache
    // connections and TLS state. Hence we just use it to cap the "first byte timeout" and don't really apply it to
    // connections.
    let first_byte_timeout = first_byte_timeout.min(connect_timeout);

    let resp = tokio::time::timeout(first_byte_timeout, assemble_request(client, request).send())
        .await
        .map_err(|_| WasiHttpError::ConnectionReadTimeout)?
        .map_err(map_reqwest_err)?;

    assemble_response(resp, between_bytes_timeout)
}

/// Build outgoing request object.
fn assemble_request(
    client: &reqwest::Client,
    request: hyper::Request<HyperOutgoingBody>,
) -> reqwest::RequestBuilder {
    let (parts, body) = request.into_parts();
    let http::request::Parts {
        method,
        uri,
        version,
        headers,
        ..
    } = parts;

    client
        .request(method, uri.to_string())
        .version(version)
        .headers(headers)
        .body(reqwest::Body::wrap_stream(body.into_data_stream()))
}

/// Build incoming response object.
fn assemble_response(
    resp: reqwest::Response,
    between_bytes_timeout: Duration,
) -> Result<hyper::Response<HyperIncomingBody>, WasiHttpError> {
    let mut builder = hyper::Response::builder()
        .status(resp.status())
        .version(resp.version());

    *builder.headers_mut().ok_or_else(|| {
        WasiHttpError::InternalError(Some("cannot assemble response".to_owned()))
    })? = resp.headers().clone();

    builder
        .body(
            http_body_util::StreamBody::new(futures_util::stream::try_unfold(
                resp,
                move |mut resp| async move {
                    let maybe_chunk = tokio::time::timeout(between_bytes_timeout, resp.chunk())
                        .await
                        .map_err(|_| WasiHttpError::ConnectionReadTimeout)?
                        .map_err(map_reqwest_err)?;
                    Ok(maybe_chunk.map(|chunk| (Frame::data(chunk), resp)))
                },
            ))
            .boxed_unsync(),
        )
        .map_err(|e| WasiHttpError::InternalError(Some(e.to_string())))
}

/// TLS crypto provider for outgoing HTTP requests.
///
/// The host installs this provider as the process default if the application did not install one.
/// It uses `aws-lc-rs` and offers the hybrid post-quantum key exchange `X25519MLKEM768` first.
/// The classical groups stay available as a fallback for servers without post-quantum support.
fn crypto_provider() -> rustls::crypto::CryptoProvider {
    rustls::crypto::aws_lc_rs::default_provider()
}

/// Map [`reqwest::Error`] to [`WasiHttpError`].
fn map_reqwest_err(e: reqwest::Error) -> WasiHttpError {
    // known "internal" case
    if let Some(e) = extract_error_type::<ResolvedPortNotZero>(&e) {
        return WasiHttpError::InternalError(Some(e.to_string()));
    }
    if extract_error_type::<ResolvedIpRejected>(&e).is_some() {
        return WasiHttpError::HttpRequestDenied;
    }

    // try to find an IO error first, since this is potentially the most low-level information
    if let Some(e) = extract_error_type::<std::io::Error>(&e) {
        match e.kind() {
            ErrorKind::ConnectionRefused => {
                return WasiHttpError::ConnectionRefused;
            }
            ErrorKind::ConnectionReset => {
                return WasiHttpError::ConnectionTerminated;
            }
            ErrorKind::NotConnected => {
                return WasiHttpError::DestinationUnavailable;
            }
            ErrorKind::TimedOut => {
                return WasiHttpError::ConnectionTimeout;
            }
            _ => {}
        }
    }

    // check rustls for TLS-related errors
    if let Some(e) = extract_error_type::<rustls::Error>(&e) {
        match e {
            rustls::Error::NoCertificatesPresented | rustls::Error::InvalidCertificate(_) => {
                return WasiHttpError::TlsCertificateError;
            }
            _ => {
                return WasiHttpError::TlsProtocolError;
            }
        }
    }

    // hyper might have some hints for us
    if let Some(e) = extract_error_type::<hyper::Error>(&e) {
        if e.is_incomplete_message() {
            return WasiHttpError::HttpResponseIncomplete;
        } else if e.is_parse() {
            return WasiHttpError::HttpProtocolError;
        } else if e.is_timeout() {
            return WasiHttpError::ConnectionTimeout;
        }
    }

    // catch-all for connection-style errors
    //
    // This also includes DNS, see https://github.com/seanmonstar/reqwest/issues/1501
    if e.is_connect() {
        return WasiHttpError::DestinationUnavailable;
    }

    // cannot really extract anything meaningful, fall back to "internal error" ("internal" as in "in our stack", not
    // as in "internal server error")
    WasiHttpError::InternalError(Some(e.to_string()))
}

/// Extract concrete error type from error chain.
fn extract_error_type<'a, E>(e: &'a (dyn std::error::Error + 'static)) -> Option<&'a E>
where
    E: std::error::Error + 'static,
{
    let mut current = e;

    loop {
        if let Some(concrete) = current.downcast_ref::<E>() {
            return Some(concrete);
        }

        let next = if let Some(io_err) = current.downcast_ref::<std::io::Error>() {
            // `std::io::Error` is a special snowflake and directly jumps over the contained error when
            // `std::error::Error::source` is called
            io_err
                .get_ref()
                .map(|e| e as &(dyn std::error::Error + 'static))
        } else {
            current.source()
        };

        match next {
            Some(next) => {
                current = next;
            }
            None => {
                return None;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use rustls::NamedGroup;

    use super::*;

    #[test]
    fn test_crypto_provider_prefers_post_quantum() {
        let groups = crypto_provider()
            .kx_groups
            .iter()
            .map(|group| group.name())
            .collect::<Vec<_>>();
        assert_eq!(groups.first(), Some(&NamedGroup::X25519MLKEM768));
        assert!(groups.contains(&NamedGroup::X25519));
    }
}
