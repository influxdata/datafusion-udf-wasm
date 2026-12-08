//! State handling of guests.

use std::sync::Arc;

use tokio::runtime::Handle;
use wasmtime_wasi::{ResourceTable, WasiCtx, WasiCtxView, WasiView, p2::pipe::MemoryOutputPipe};
use wasmtime_wasi_http::{
    DEFAULT_FORBIDDEN_HEADERS, ForbiddenHeaderFilter, WasiBody, WasiHttpCtx, WasiHttpHooks,
    default_send_request, p2::bindings::http::types::ErrorCode as HttpErrorCode,
};

use crate::{HttpRequestValidator, ignore_debug::IgnoreDebug, limiter::Limiter, vfs::VfsState};

/// State of the WASM payload.
#[derive(Debug)]
pub(crate) struct WasmStateImpl {
    /// Virtual filesystem for the WASM payload.
    ///
    /// This filesystem is provided to the payload in memory with read-write support.
    pub(crate) vfs_state: VfsState,

    /// Resource limiter.
    pub(crate) limiter: Limiter,

    /// A limited buffer for stderr.
    ///
    /// This is especially useful for when the payload crashes.
    pub(crate) stderr: MemoryOutputPipe,

    /// WASI context.
    pub(crate) wasi_ctx: IgnoreDebug<WasiCtx>,

    /// WASI HTTP context.
    pub(crate) wasi_http_ctx: WasiHttpCtx,

    /// Resource tables.
    pub(crate) resource_table: ResourceTable,

    /// Hooks for [`WasiHttpCtxView`]
    pub(crate) wasi_hooks: WasiStateHooks,
}

/// An implementor of [`WasiHttpHooks`] for [`WasmStateImpl`]'s impl of [`WasiHttpView`]
#[derive(Debug)]
pub(crate) struct WasiStateHooks {
    /// HTTP request validator.
    pub(crate) http_validator: Arc<dyn HttpRequestValidator>,

    /// Handle to tokio I/O runtime.
    pub(crate) io_rt: Handle,
}

impl WasiHttpHooks for WasiStateHooks {
    fn forbidden_header_filter(&mut self) -> ForbiddenHeaderFilter {
        Arc::new(|name| {
            // Python `requests` sends this so we allow it but later drop it from the actual request.
            if name == hyper::header::CONNECTION {
                return false;
            }

            DEFAULT_FORBIDDEN_HEADERS.contains(name)
        })
    }

    fn send_request(
        &mut self,
        mut request: http::Request<wasmtime_wasi_http::WasiBody>,
        options: Option<wasmtime_wasi_http::RequestOptions>,
        fut: Box<
            dyn Future<Output = wasmtime_wasi_http::Result<(), wasmtime_wasi_http::Error>> + Send,
        >,
    ) -> Box<
        dyn Future<
                Output = wasmtime_wasi_http::Result<(
                    http::Response<wasmtime_wasi_http::WasiBody>,
                    Box<
                        dyn Future<
                                Output = wasmtime_wasi_http::Result<(), wasmtime_wasi_http::Error>,
                            > + Send,
                    >,
                )>,
            > + Send,
    > {
        // I think we don't need to use `fut` at all. The docs say that "`fut` will be used to
        // communicate a response processing error, if any. For example, if the response body is
        // consumed via wasi:http/types.response#consume-body, a result will be sent on fut.". The
        // default impl of this function also just uses `default_send_request` in this same way to
        // process the request and also ignores `fut`. So I think this is correct.
        _ = fut;

        let _guard = self.io_rt.enter();

        // Python `requests` sends this so we allow it but later drop it from the actual request.
        request.headers_mut().remove(hyper::header::CONNECTION);

        // technically we could return an error straight away, but `urllib3` doesn't handle that super well, so we
        // create a future and validate the error in there (before actually starting the request of course)

        let validator = Arc::clone(&self.http_validator);
        Box::new(wasmtime_wasi::runtime::spawn(async move {
            validator
                .validate(
                    &request,
                    request
                        .uri()
                        .scheme()
                        .is_some_and(|s| *s == http::uri::Scheme::HTTPS),
                )
                .map_err(|_| HttpErrorCode::HttpRequestDenied)?;

            log::debug!(
                "UDF HTTP request: {} {}",
                request.method().as_str(),
                request.uri(),
            );

            default_send_request(request, options)
                .await
                .map(|(response, io)| {
                    // `io` drives the connection after the response headers arrive (for example, it reads the
                    // body). `wasmtime-wasi-http` spawns it on the runtime of the caller, which is not the I/O
                    // runtime. Hence we spawn it here: this task runs on the I/O runtime, so the new task does too.
                    // Wasmtime drops the handle when the guest drops the response body, and that aborts the task.
                    let io = wasmtime_wasi::runtime::spawn(io);
                    (
                        response.map(WasiBody::new),
                        Box::new(io) as Box<dyn Future<Output = _> + Send>,
                    )
                })
        })) as _
    }
}

impl WasiView for WasmStateImpl {
    fn ctx(&mut self) -> WasiCtxView<'_> {
        WasiCtxView {
            ctx: &mut self.wasi_ctx,
            table: &mut self.resource_table,
        }
    }
}
