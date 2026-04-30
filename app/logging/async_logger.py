import os
import csv
import time
import threading
import asyncio
import atexit
import signal
from datetime import datetime
from typing import Optional, List, Dict, Any
from dataclasses import dataclass, asdict, field
from collections import deque
from queue import Queue, Empty
import logging

from config import settings

logger = logging.getLogger(__name__)


@dataclass
class LogEntry:
    timestamp: float
    request_id: str
    user_id: int
    api_key: str
    tier: str
    endpoint: str
    method: str
    status_code: int
    response_time_ms: float
    amount_charged: float
    rate_limit_allowed: bool
    billing_status: str
    error_message: Optional[str] = None
    extra: Dict[str, Any] = field(default_factory=dict)


class AsyncCSVLogger:
    def __init__(
        self,
        log_dir: str = None,
        buffer_size: int = None,
        flush_interval: float = None
    ):
        self.log_dir = log_dir or settings.LOG_DIR
        self.buffer_size = buffer_size or settings.LOG_BUFFER_SIZE
        self.flush_interval = flush_interval or settings.LOG_FLUSH_INTERVAL
        
        self._buffer: deque = deque()
        self._lock = threading.Lock()
        self._flush_lock = threading.Lock()
        
        self._flush_thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()
        
        self._current_file: Optional[str] = None
        self._current_date: Optional[str] = None
        
        self._stats = {
            "total_logged": 0,
            "total_flushed": 0,
            "dropped_entries": 0,
            "flush_count": 0,
            "last_flush_time": 0
        }
        
        self._initialize_log_directory()
        self._start_background_thread()
        self._register_shutdown_hooks()
    
    def _initialize_log_directory(self):
        if not os.path.exists(self.log_dir):
            os.makedirs(self.log_dir, exist_ok=True)
            logger.info(f"Created log directory: {self.log_dir}")
    
    def _get_current_file(self) -> str:
        today = datetime.now().strftime("%Y-%m-%d")
        if today != self._current_date or self._current_file is None:
            self._current_date = today
            self._current_file = os.path.join(self.log_dir, f"gateway_{today}.csv")
        return self._current_file
    
    def _ensure_csv_header(self, file_path: str):
        file_exists = os.path.exists(file_path)
        if not file_exists:
            with open(file_path, 'w', newline='', encoding='utf-8') as f:
                writer = csv.writer(f)
                writer.writerow([
                    'timestamp', 'datetime', 'request_id', 'user_id', 'api_key', 
                    'tier', 'endpoint', 'method', 'status_code', 'response_time_ms',
                    'amount_charged', 'rate_limit_allowed', 'billing_status',
                    'error_message', 'extra'
                ])
    
    def _convert_entry_to_row(self, entry: LogEntry) -> list:
        dt = datetime.fromtimestamp(entry.timestamp)
        return [
            entry.timestamp,
            dt.isoformat(),
            entry.request_id,
            entry.user_id,
            entry.api_key,
            entry.tier,
            entry.endpoint,
            entry.method,
            entry.status_code,
            entry.response_time_ms,
            entry.amount_charged,
            entry.rate_limit_allowed,
            entry.billing_status,
            entry.error_message or '',
            str(entry.extra) if entry.extra else ''
        ]
    
    def log(self, entry: LogEntry):
        with self._lock:
            if len(self._buffer) >= self.buffer_size:
                try:
                    self._buffer.popleft()
                    self._stats["dropped_entries"] += 1
                    logger.warning("Log buffer full, dropping oldest entry")
                except IndexError:
                    pass
            
            self._buffer.append(entry)
            self._stats["total_logged"] += 1
    
    def log_request(
        self,
        request_id: str,
        user_id: int,
        api_key: str,
        tier: str,
        endpoint: str,
        method: str,
        status_code: int,
        response_time_ms: float,
        amount_charged: float = 0.0,
        rate_limit_allowed: bool = True,
        billing_status: str = "success",
        error_message: Optional[str] = None,
        extra: Optional[Dict[str, Any]] = None
    ):
        entry = LogEntry(
            timestamp=time.time(),
            request_id=request_id,
            user_id=user_id,
            api_key=api_key,
            tier=tier,
            endpoint=endpoint,
            method=method,
            status_code=status_code,
            response_time_ms=response_time_ms,
            amount_charged=amount_charged,
            rate_limit_allowed=rate_limit_allowed,
            billing_status=billing_status,
            error_message=error_message,
            extra=extra or {}
        )
        self.log(entry)
    
    def _flush_buffer(self):
        with self._flush_lock:
            if not self._buffer:
                return
            
            with self._lock:
                entries_to_flush = list(self._buffer)
                self._buffer.clear()
            
            if not entries_to_flush:
                return
            
            try:
                file_path = self._get_current_file()
                self._ensure_csv_header(file_path)
                
                with open(file_path, 'a', newline='', encoding='utf-8') as f:
                    writer = csv.writer(f)
                    for entry in entries_to_flush:
                        writer.writerow(self._convert_entry_to_row(entry))
                
                self._stats["total_flushed"] += len(entries_to_flush)
                self._stats["flush_count"] += 1
                self._stats["last_flush_time"] = time.time()
                
                logger.debug(f"Flushed {len(entries_to_flush)} log entries to {file_path}")
                
            except Exception as e:
                logger.error(f"Error flushing log buffer: {str(e)}")
                with self._lock:
                    for entry in reversed(entries_to_flush):
                        if len(self._buffer) < self.buffer_size:
                            self._buffer.appendleft(entry)
    
    def _start_background_thread(self):
        self._stop_event.clear()
        self._flush_thread = threading.Thread(
            target=self._background_flush_loop,
            daemon=True,
            name="AsyncLogger-Flush"
        )
        self._flush_thread.start()
        logger.info("Started background log flush thread")
    
    def _background_flush_loop(self):
        while not self._stop_event.is_set():
            self._stop_event.wait(self.flush_interval)
            
            with self._lock:
                buffer_size = len(self._buffer)
            
            if buffer_size > 0:
                self._flush_buffer()
    
    def flush(self, force: bool = True):
        self._flush_buffer()
    
    def shutdown(self):
        logger.info("Shutting down async logger...")
        
        self._stop_event.set()
        
        if self._flush_thread and self._flush_thread.is_alive():
            self._flush_thread.join(timeout=5.0)
        
        self._flush_buffer()
        
        logger.info(f"Async logger shutdown complete. Stats: {self._stats}")
    
    def _register_shutdown_hooks(self):
        atexit.register(self.shutdown)
        
        def signal_handler(signum, frame):
            self.shutdown()
        
        try:
            signal.signal(signal.SIGINT, signal_handler)
            signal.signal(signal.SIGTERM, signal_handler)
        except Exception:
            pass
    
    def get_stats(self) -> Dict[str, Any]:
        with self._lock:
            buffer_used = len(self._buffer)
        
        return {
            **self._stats,
            "buffer_size": self.buffer_size,
            "buffer_used": buffer_used,
            "buffer_available": self.buffer_size - buffer_used,
            "current_file": self._current_file,
            "flush_interval": self.flush_interval
        }


class AsyncLoggerManager:
    _instance: Optional[AsyncCSVLogger] = None
    _lock = threading.Lock()
    
    @classmethod
    def get_instance(cls) -> AsyncCSVLogger:
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    cls._instance = AsyncCSVLogger()
        return cls._instance
    
    @classmethod
    def shutdown(cls):
        if cls._instance:
            cls._instance.shutdown()


global_async_logger = AsyncLoggerManager.get_instance()


def log_request(
    request_id: str,
    user_id: int,
    api_key: str,
    tier: str,
    endpoint: str,
    method: str,
    status_code: int,
    response_time_ms: float,
    amount_charged: float = 0.0,
    rate_limit_allowed: bool = True,
    billing_status: str = "success",
    error_message: Optional[str] = None,
    extra: Optional[Dict[str, Any]] = None
):
    global_async_logger.log_request(
        request_id=request_id,
        user_id=user_id,
        api_key=api_key,
        tier=tier,
        endpoint=endpoint,
        method=method,
        status_code=status_code,
        response_time_ms=response_time_ms,
        amount_charged=amount_charged,
        rate_limit_allowed=rate_limit_allowed,
        billing_status=billing_status,
        error_message=error_message,
        extra=extra
    )
