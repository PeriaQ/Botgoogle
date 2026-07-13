import asyncio
import os
import sys
import time
import threading
from typing import Any, Dict, Optional

_WARNED: set[str] = set()

# ─── FIX-1: Persistent gRPC channel ─────────────────────────────────────────
# Previously a new channel was created and closed for every single order call,
# adding TCP + HTTP/2 handshake overhead (~30-80ms) on every trade.
# Now we keep one channel per addr, reusing the HTTP/2 connection pool.
_channel_lock = threading.Lock()
_channel_cache: Dict[str, Any] = {}   # addr -> grpc.Channel


def _get_or_create_channel(addr: str, grpc_mod: Any) -> Any:
    """Return a cached gRPC channel for addr, creating one if needed."""
    with _channel_lock:
        ch = _channel_cache.get(addr)
        if ch is not None:
            # grpc channel connectivity states: IDLE=0, CONNECTING=1, READY=2,
            # TRANSIENT_FAILURE=3, SHUTDOWN=4 — reuse anything that is not SHUTDOWN
            try:
                state = ch.connectivity_state(try_to_connect=False)
                if state < 4:  # not SHUTDOWN
                    return ch
            except Exception:
                pass
        # Create fresh channel (or replace shutdown one)
        ch = grpc_mod.insecure_channel(
            addr,
            options=[
                ("grpc.keepalive_time_ms", 30_000),        # send ping every 30s
                ("grpc.keepalive_timeout_ms", 5_000),      # wait 5s for pong
                ("grpc.keepalive_permit_without_calls", 1),
                ("grpc.initial_reconnect_backoff_ms", 100),
                ("grpc.max_reconnect_backoff_ms", 2_000),
            ],
        )
        _channel_cache[addr] = ch
        return ch


def _warn_once(logger, key: str, msg: str) -> None:
    if key in _WARNED:
        return
    _WARNED.add(key)
    try:
        logger.warning(msg)
    except Exception:
        pass


def _load_grpc_stubs(logger):
    # Try explicit path first, then common candidates.
    candidates = []
    env_dir = os.getenv("RUST_EXEC_PY_PROTO_DIR", "").strip()
    if env_dir:
        candidates.append(env_dir)
    candidates.extend(
        [
            "/home/ubuntu/bot/rust_exec_service/python_gen",
            "/home/ubuntu/bot/rust_exec_service",
            "/home/ubuntu/bot",
        ]
    )
    for p in candidates:
        if p and p not in sys.path and os.path.isdir(p):
            sys.path.insert(0, p)

    try:
        import execution_pb2  # type: ignore
        import execution_pb2_grpc  # type: ignore
        return execution_pb2, execution_pb2_grpc
    except Exception:
        _warn_once(
            logger,
            "rust_exec_stubs_missing",
            "Rust shadow disabled: execution_pb2/execution_pb2_grpc not found. Generate Python stubs from proto first.",
        )
        return None, None


# ─── FIX-2: gRPC retry on UNAVAILABLE ────────────────────────────────────────
# If the Rust service just restarted, the first call may hit UNAVAILABLE.
# We do up to 2 quick retries (100ms gap) before falling through to REST fallback.
_GRPC_RETRY_COUNT = 2
_GRPC_RETRY_DELAY = 0.10  # seconds


def _sync_execute_order(
    req: Dict[str, Any],
    addr: str,
    timeout_sec: float,
    logger,
) -> Optional[Dict[str, Any]]:
    try:
        import grpc  # type: ignore
    except Exception:
        _warn_once(
            logger,
            "rust_exec_grpc_missing",
            "Rust shadow disabled: grpcio not installed (pip install grpcio grpcio-tools).",
        )
        return None

    execution_pb2, execution_pb2_grpc = _load_grpc_stubs(logger)
    if not execution_pb2 or not execution_pb2_grpc:
        return None

    # FIX-1: Use persistent channel — no TCP/HTTP2 handshake per call
    channel = _get_or_create_channel(addr, grpc)
    stub = execution_pb2_grpc.ExecutionServiceStub(channel)

    request = execution_pb2.ExecuteOrderRequest(
        idempotency_key=str(req.get("idempotency_key") or ""),
        symbol=str(req.get("symbol") or ""),
        side=str(req.get("side") or ""),
        qty=float(req.get("qty") or 0.0),
        order_type=str(req.get("order_type") or "MARKET"),
        price=float(req.get("price") or 0.0),
        stop_loss=float(req.get("stop_loss") or 0.0),
        take_profit=float(req.get("take_profit") or 0.0),
        client_order_id=str(req.get("client_order_id") or ""),
        meta={k: str(v) for k, v in (req.get("meta") or {}).items()},
    )

    last_err: BaseException | None = None
    for attempt in range(1 + _GRPC_RETRY_COUNT):
        try:
            resp = stub.ExecuteOrder(request, timeout=timeout_sec)
            return {
                "accepted": bool(resp.accepted),
                "status": str(resp.status),
                "exchange_order_id": str(resp.exchange_order_id),
                "message": str(resp.message),
            }
        except Exception as e:
            last_err = e
            err_str = str(e)
            # FIX-2: Retry only on transient connectivity errors, not on business logic rejections
            is_transient = (
                "UNAVAILABLE" in err_str
                or "StatusCode.UNAVAILABLE" in err_str
                or "failed to connect" in err_str.lower()
            )
            if is_transient and attempt < _GRPC_RETRY_COUNT:
                logger.warning(
                    "Rust gRPC UNAVAILABLE (attempt %d/%d), retrying in %.0fms: %s",
                    attempt + 1,
                    1 + _GRPC_RETRY_COUNT,
                    _GRPC_RETRY_DELAY * 1000,
                    e,
                )
                # Invalidate cached channel so next attempt reconnects cleanly
                with _channel_lock:
                    _channel_cache.pop(addr, None)
                channel = _get_or_create_channel(addr, grpc)
                stub = execution_pb2_grpc.ExecutionServiceStub(channel)
                time.sleep(_GRPC_RETRY_DELAY)
                continue
            break  # non-transient or retries exhausted

    logger.error("Rust gRPC call failed after %d attempt(s): %s", attempt + 1, last_err)
    return None


async def rust_exec_shadow_execute(
    req: Dict[str, Any],
    *,
    addr: str,
    timeout_sec: float,
    logger,
) -> Optional[Dict[str, Any]]:
    t0 = time.time()
    result = await asyncio.to_thread(_sync_execute_order, req, addr, timeout_sec, logger)
    if result is not None:
        try:
            logger.info(
                "Rust EXEC %s %s qty=%.6f accepted=%s status=%s oid=%s %.1fms",
                req.get("symbol", "?"),
                req.get("side", "?"),
                float(req.get("qty") or 0.0),
                result.get("accepted"),
                result.get("status"),
                result.get("exchange_order_id", ""),
                (time.time() - t0) * 1000.0,
            )
        except Exception:
            pass
    return result
