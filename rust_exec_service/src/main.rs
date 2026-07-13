mod binance;

use binance::{BinanceClient, CancelOrderRequest as BinanceCancelReq, PlaceOrderRequest as BinancePlaceReq};
use dashmap::{DashMap, mapref::entry::Entry};
use std::net::SocketAddr;
use std::sync::Arc;
use tonic::{transport::Server, Request, Response, Status};
use tracing::{error, info, warn};

pub mod exec {
    tonic::include_proto!("exec.v1");
}

use exec::execution_service_server::{ExecutionService, ExecutionServiceServer};
use exec::{
    CancelOrderRequest, CancelOrderResponse, ExecuteOrderRequest, ExecuteOrderResponse, HealthRequest,
    HealthResponse,
};

#[derive(Clone)]
enum IdempotencyState {
    Pending,
    Done(ExecuteOrderResponse),
}

#[derive(Clone, Default)]
struct ExecutionState {
    idempotency: Arc<DashMap<String, (std::time::Instant, IdempotencyState)>>,
}

#[derive(Clone)]
struct ExecutionSvc {
    state: ExecutionState,
    binance: BinanceClient,
}

#[tonic::async_trait]
impl ExecutionService for ExecutionSvc {
    async fn health(&self, _request: Request<HealthRequest>) -> Result<Response<HealthResponse>, Status> {
        Ok(Response::new(HealthResponse {
            ok: true,
            version: env!("CARGO_PKG_VERSION").to_string(),
        }))
    }

    async fn execute_order(
        &self,
        request: Request<ExecuteOrderRequest>,
    ) -> Result<Response<ExecuteOrderResponse>, Status> {
        let req = request.into_inner();

        if req.symbol.is_empty() || req.side.is_empty() || req.qty <= 0.0 {
            return Err(Status::invalid_argument("symbol/side/qty are required"));
        }

        if !req.idempotency_key.is_empty() {
            // Atomic check-and-set via entry() — eliminates TOCTOU race where two concurrent
            // requests with the same key could both pass the "not found" check and both place orders.
            match self.state.idempotency.entry(req.idempotency_key.clone()) {
                Entry::Occupied(e) => match &e.get().1 {
                    IdempotencyState::Done(resp) => return Ok(Response::new(resp.clone())),
                    IdempotencyState::Pending => {
                        return Err(Status::already_exists("Duplicate request in progress"));
                    }
                },
                Entry::Vacant(e) => {
                    e.insert((std::time::Instant::now(), IdempotencyState::Pending));
                }
            }
        }

        info!(
            symbol = %req.symbol,
            side = %req.side,
            qty = req.qty,
            order_type = %req.order_type,
            client_order_id = %req.client_order_id,
            "routing execute_order to binance"
        );

        let position_side = req.meta.get("positionSide").map(|s| s.as_str());

        let order_type = if req.order_type.is_empty() { "MARKET" } else { &req.order_type };
        let client_order_id = if req.client_order_id.is_empty() { None } else { Some(req.client_order_id.as_str()) };

        let mut binance_req = BinancePlaceReq {
            symbol: &req.symbol.split(':').next().unwrap_or("").replace("/", ""), // normalize ADA/USDT:USDT -> ADAUSDT
            side: &req.side,
            position_side,
            order_type,
            quantity: req.qty,
            new_client_order_id: client_order_id,
            price: if req.price > 0.0 && order_type != "MARKET" { Some(req.price) } else { None },
            timestamp: 0, // will be set in place_order
        };

        match self.binance.place_order(&mut binance_req).await {
            Ok(binance_resp) => {
                let resp = ExecuteOrderResponse {
                    accepted: true,
                    status: binance_resp.status,
                    exchange_order_id: binance_resp.order_id.to_string(),
                    message: "Order placed successfully".to_string(),
                };

                if !req.idempotency_key.is_empty() {
                    self.state.idempotency.insert(req.idempotency_key, (std::time::Instant::now(), IdempotencyState::Done(resp.clone())));
                }

                Ok(Response::new(resp))
            }
            Err(e) => {
                if !req.idempotency_key.is_empty() {
                    self.state.idempotency.remove(&req.idempotency_key);
                }
                error!("Binance place_order error: {}", e);
                // Return Internal server error with the message to Python
                Err(Status::internal(format!("Exchange Error: {}", e)))
            }
        }
    }

    async fn cancel_order(
        &self,
        request: Request<CancelOrderRequest>,
    ) -> Result<Response<CancelOrderResponse>, Status> {
        let req = request.into_inner();
        if req.symbol.is_empty() || req.exchange_order_id.is_empty() {
            return Err(Status::invalid_argument("symbol and exchange_order_id are required"));
        }

        warn!(
            symbol = %req.symbol,
            exchange_order_id = %req.exchange_order_id,
            reason = %req.reason,
            "routing cancel_order to binance"
        );

        let order_id = req.exchange_order_id.parse::<i64>().unwrap_or(0);
        let orig_client_id = if order_id == 0 { Some(req.exchange_order_id.as_str()) } else { None };

        let mut binance_req = BinanceCancelReq {
            symbol: &req.symbol.split(':').next().unwrap_or("").replace("/", ""),
            order_id: if order_id > 0 { Some(order_id) } else { None },
            orig_client_order_id: orig_client_id,
            timestamp: 0,
        };

        match self.binance.cancel_order(&mut binance_req).await {
            Ok(binance_resp) => {
                Ok(Response::new(CancelOrderResponse {
                    accepted: true,
                    status: binance_resp.status,
                    message: "Order cancelled successfully".to_string(),
                }))
            }
            Err(e) => {
                error!("Binance cancel_order error: {}", e);
                Err(Status::internal(format!("Exchange Error: {}", e)))
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            std::env::var("RUST_LOG").unwrap_or_else(|_| "info,rust_exec_service=debug".to_string()),
        )
        .init();

    let addr: SocketAddr = std::env::var("EXEC_GRPC_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:50051".to_string())
        .parse()?;

    // Read Binance keys
    let api_key = std::env::var("API_KEY").unwrap_or_else(|_| std::env::var("BINANCE_API_KEY").unwrap_or_else(|_| "".to_string()));
    let api_secret = std::env::var("API_SECRET").unwrap_or_else(|_| std::env::var("BINANCE_API_SECRET").unwrap_or_else(|_| "".to_string()));
    let base_url = std::env::var("BINANCE_BASE_URL").unwrap_or_else(|_| "https://fapi.binance.com".to_string());

    if api_key.is_empty() || api_secret.is_empty() {
        warn!("API_KEY or API_SECRET is empty. Live trading will fail!");
    } else {
        info!("Loaded Binance credentials. Base URL: {}", base_url);
    }

    let binance = BinanceClient::new(api_key, api_secret, base_url);

    let svc = ExecutionSvc {
        state: ExecutionState::default(),
        binance,
    };

    // Spawn background task to periodically clean up old idempotency keys to prevent memory leak
    let idempotency_clone = svc.state.idempotency.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(tokio::time::Duration::from_secs(600)).await;
            let now = std::time::Instant::now();
            let mut keys_to_remove = Vec::new();
            for r in idempotency_clone.iter() {
                let (insert_time, _) = r.value();
                if now.duration_since(*insert_time) > tokio::time::Duration::from_secs(900) {
                    keys_to_remove.push(r.key().clone());
                }
            }
            if !keys_to_remove.is_empty() {
                info!("Idempotency GC: removing {} expired keys", keys_to_remove.len());
                for k in keys_to_remove {
                    idempotency_clone.remove(&k);
                }
            }
        }
    });

    info!(%addr, "starting execution service");

    Server::builder()
        .add_service(ExecutionServiceServer::new(svc))
        .serve_with_shutdown(addr, async {
            let _ = tokio::signal::ctrl_c().await;
            info!("shutdown signal received");
        })
        .await?;

    Ok(())
}
