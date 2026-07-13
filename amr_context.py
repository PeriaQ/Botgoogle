import time
import asyncio
from typing import Dict, Any, Optional, Set
from asyncio import Semaphore
import os

try:
    from regime_detector_v2 import RegimeDetector
    from exit_logic_v3 import ExitLevels
    from risk_manager_v3 import PositionManager, RiskManager
except ImportError as e:
    pass # Let the main bot handle import failures gracefully

class AmrBotContext:
    """Thread-safe context containing all state for AMR v10.
    Replaces 30+ global _amr_xxx variables from v9.
    """
    def __init__(self):
        # Dependencies / Managers
        self.position_manager = PositionManager()
        self.risk_manager = RiskManager(float(os.getenv("DEPOSIT_USD", "1000")))
        self.scoring_eng: Optional[Any] = None

        # Process State
        self.process_start_time = time.time()
        self.daily_reset_time = 0.0
        self.scan_counter = 0

        # Memory / Caches
        self.signal_cache: Dict[str, Dict] = {}
        self.regime_detectors: Dict[str, RegimeDetector] = {}
        self.toxic_symbol_cache: Set[str] = set()
        self.toxic_symbol_cache_ts = 0.0
        self.runtime_unsupported_symbols: Set[str] = set()
        self.persistent_cooldowns: Dict[str, Dict[str, Any]] = {}
        
        # Locks & Concurrency
        self.ws_restart_event: Optional[asyncio.Event] = None
        self.open_trade_lock = asyncio.Lock()
        self.scan_locks: Dict[str, Semaphore] = {}
        self.scanning: Dict[str, bool] = {}

        # Trade Tracking & Exit Levels
        self.exit_levels: Dict[str, ExitLevels] = {}
        self.last_entry_time: Dict[str, float] = {}
        self.trailing_sl: Dict[str, float] = {}
        self.trailing_activated: Dict[str, bool] = {}
        self.trailing_gear_log_state: Dict[str, tuple] = {}
        
        # Position Info
        self.entry_price: Dict[str, float] = {}
        self.entry_atr: Dict[str, float] = {}
        self.entry_side: Dict[str, str] = {}
        self.prev_positions: Set[str] = set()
        self.open_position_rest_refresh_ts: Dict[str, float] = {}
        
        # Auditing & Logging Summaries
        self.block_log_summary: Dict[str, int] = {}
        self.block_log_last_flush = 0.0
        self.audit_mismatch_counts: Dict[str, int] = {}
        self.consecutive_symbol_losses: Dict[str, int] = {}
        self.audit_reconcile_ts = 0.0
        self.scan_reject_summary: Dict[str, int] = {}

    def get_scan_lock(self, symbol: str) -> Semaphore:
        if symbol not in self.scan_locks:
            self.scan_locks[symbol] = Semaphore(1)
        return self.scan_locks[symbol]
