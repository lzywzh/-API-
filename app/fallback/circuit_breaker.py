import time
import threading
from datetime import datetime, timedelta
from typing import Optional, Dict, Any, Callable, TypeVar, List
from dataclasses import dataclass, field
from enum import Enum
import logging
import functools

from sqlalchemy.orm import Session
from sqlalchemy import select, update, delete, and_

from app.models.database import FallbackLog, RateLimitSnapshot
from app.core.rate_limiter import global_user_rate_limiter
from config import settings

T = TypeVar('T')
logger = logging.getLogger(__name__)


class CircuitState(str, Enum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class FallbackMode(str, Enum):
    REJECT = "reject"
    DEGRADE = "degrade"
    CACHE = "cache"
    QUEUE = "queue"


@dataclass
class CircuitBreakerConfig:
    failure_threshold: int = 5
    recovery_timeout: int = 30
    success_threshold: int = 3
    failure_window_seconds: int = 60


@dataclass
class FailureRecord:
    timestamp: float
    error_type: str
    message: str


@dataclass
class CircuitBreakerState:
    state: CircuitState = CircuitState.CLOSED
    failure_count: int = 0
    success_count: int = 0
    last_failure_time: float = 0
    open_time: float = 0
    failures: List[FailureRecord] = field(default_factory=list)


class CircuitBreaker:
    def __init__(self, name: str, config: Optional[CircuitBreakerConfig] = None):
        self.name = name
        self.config = config or CircuitBreakerConfig(
            failure_threshold=settings.CIRCUIT_BREAKER_FAILURE_THRESHOLD,
            recovery_timeout=settings.CIRCUIT_BREAKER_RECOVERY_TIMEOUT
        )
        self._state = CircuitBreakerState()
        self._lock = threading.RLock()

    def _cleanup_old_failures(self, current_time: float):
        cutoff_time = current_time - self.config.failure_window_seconds
        self._state.failures = [
            f for f in self._state.failures 
            if f.timestamp > cutoff_time
        ]
        self._state.failure_count = len(self._state.failures)

    def _can_transition_to_half_open(self, current_time: float) -> bool:
        if self._state.state != CircuitState.OPEN:
            return False
        
        time_since_open = current_time - self._state.open_time
        return time_since_open >= self.config.recovery_timeout

    def record_success(self):
        with self._lock:
            current_time = time.time()
            
            if self._state.state == CircuitState.HALF_OPEN:
                self._state.success_count += 1
                if self._state.success_count >= self.config.success_threshold:
                    self._state.state = CircuitState.CLOSED
                    self._state.failure_count = 0
                    self._state.success_count = 0
                    self._state.failures.clear()
                    logger.info(f"Circuit breaker '{self.name}' transitioned to CLOSED")
            
            elif self._state.state == CircuitState.CLOSED:
                pass

    def record_failure(self, error_type: str = "unknown", message: str = ""):
        with self._lock:
            current_time = time.time()
            self._cleanup_old_failures(current_time)
            
            failure = FailureRecord(
                timestamp=current_time,
                error_type=error_type,
                message=message
            )
            self._state.failures.append(failure)
            self._state.failure_count = len(self._state.failures)
            self._state.last_failure_time = current_time
            
            if self._state.state == CircuitState.CLOSED:
                if self._state.failure_count >= self.config.failure_threshold:
                    self._state.state = CircuitState.OPEN
                    self._state.open_time = current_time
                    logger.warning(
                        f"Circuit breaker '{self.name}' OPENED after {self._state.failure_count} failures"
                    )
            
            elif self._state.state == CircuitState.HALF_OPEN:
                self._state.state = CircuitState.OPEN
                self._state.open_time = current_time
                self._state.success_count = 0
                logger.warning(
                    f"Circuit breaker '{self.name}' re-opened from HALF_OPEN"
                )

    def can_execute(self) -> bool:
        with self._lock:
            current_time = time.time()
            
            if self._state.state == CircuitState.CLOSED:
                return True
            
            if self._state.state == CircuitState.OPEN:
                if self._can_transition_to_half_open(current_time):
                    self._state.state = CircuitState.HALF_OPEN
                    self._state.success_count = 0
                    logger.info(f"Circuit breaker '{self.name}' transitioned to HALF_OPEN")
                    return True
                return False
            
            if self._state.state == CircuitState.HALF_OPEN:
                return True
            
            return True

    def get_state(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "name": self.name,
                "state": self._state.state.value,
                "failure_count": self._state.failure_count,
                "success_count": self._state.success_count,
                "last_failure_time": self._state.last_failure_time,
                "open_time": self._state.open_time,
                "config": {
                    "failure_threshold": self.config.failure_threshold,
                    "recovery_timeout": self.config.recovery_timeout,
                    "success_threshold": self.config.success_threshold,
                    "failure_window_seconds": self.config.failure_window_seconds
                }
            }

    def reset(self):
        with self._lock:
            self._state = CircuitBreakerState()
            logger.info(f"Circuit breaker '{self.name}' reset to CLOSED")


class CircuitBreakerManager:
    def __init__(self):
        self._circuit_breakers: Dict[str, CircuitBreaker] = {}
        self._lock = threading.RLock()
        self._default_config = CircuitBreakerConfig(
            failure_threshold=settings.CIRCUIT_BREAKER_FAILURE_THRESHOLD,
            recovery_timeout=settings.CIRCUIT_BREAKER_RECOVERY_TIMEOUT
        )

    def get(self, name: str, config: Optional[CircuitBreakerConfig] = None) -> CircuitBreaker:
        with self._lock:
            if name not in self._circuit_breakers:
                cb_config = config or self._default_config
                self._circuit_breakers[name] = CircuitBreaker(name, cb_config)
            return self._circuit_breakers[name]

    def get_all_states(self) -> List[Dict[str, Any]]:
        with self._lock:
            return [cb.get_state() for cb in self._circuit_breakers.values()]

    def reset_all(self):
        with self._lock:
            for cb in self._circuit_breakers.values():
                cb.reset()


global_circuit_breaker_manager = CircuitBreakerManager()


def with_circuit_breaker(
    name: str,
    fallback_function: Optional[Callable[..., Any]] = None,
    fallback_mode: FallbackMode = FallbackMode.REJECT
):
    def decorator(func: Callable[..., T]) -> Callable[..., T]:
        @functools.wraps(func)
        def wrapper(*args, **kwargs) -> T:
            cb = global_circuit_breaker_manager.get(name)
            
            if not cb.can_execute():
                if fallback_function:
                    logger.warning(f"Circuit breaker '{name}' is OPEN, using fallback")
                    return fallback_function(*args, **kwargs)
                else:
                    raise RuntimeError(f"Service '{name}' is unavailable (circuit breaker OPEN)")
            
            try:
                result = func(*args, **kwargs)
                cb.record_success()
                return result
            except Exception as e:
                cb.record_failure(error_type=type(e).__name__, message=str(e))
                raise
        
        return wrapper
    return decorator


class RateLimitPersistenceManager:
    def __init__(self):
        self._snapshot_interval = 60.0
        self._last_snapshot_time = 0.0
        self._lock = threading.Lock()

    def save_snapshot(self, db: Session, user_id: int):
        snapshot = global_user_rate_limiter.get_snapshot_for_persistence(user_id)
        if not snapshot:
            return False
        
        try:
            stmt = select(RateLimitSnapshot).where(
                RateLimitSnapshot.user_id == user_id
            )
            existing = db.execute(stmt).scalar_one_or_none()
            
            if existing:
                existing.tokens = snapshot["tokens"]
                existing.last_update = datetime.fromtimestamp(snapshot["last_update"] / 1000)
            else:
                new_snapshot = RateLimitSnapshot(
                    user_id=user_id,
                    tokens=snapshot["tokens"],
                    last_update=datetime.fromtimestamp(snapshot["last_update"] / 1000)
                )
                db.add(new_snapshot)
            
            db.commit()
            logger.debug(f"Saved rate limit snapshot for user {user_id}")
            return True
            
        except Exception as e:
            db.rollback()
            logger.error(f"Error saving rate limit snapshot: {str(e)}")
            return False

    def restore_snapshot(self, db: Session, user_id: int) -> bool:
        try:
            stmt = select(RateLimitSnapshot).where(
                RateLimitSnapshot.user_id == user_id
            )
            snapshot = db.execute(stmt).scalar_one_or_none()
            
            if not snapshot:
                return False
            
            snapshot_data = {
                "user_id": snapshot.user_id,
                "tier": "free",
                "tokens": snapshot.tokens,
                "last_update": snapshot.last_update.timestamp() * 1000,
                "max_tokens": 100,
                "refill_rate_per_ms": 0.01
            }
            
            global_user_rate_limiter.restore_from_persistence(snapshot_data)
            logger.info(f"Restored rate limit snapshot for user {user_id}")
            return True
            
        except Exception as e:
            logger.error(f"Error restoring rate limit snapshot: {str(e)}")
            return False

    def save_all_snapshots(self, db: Session):
        logger.info("Saving all rate limit snapshots...")
        count = 0
        
        user_ids = set()
        for key in global_user_rate_limiter._limiter._buckets.keys():
            if key.startswith("user:"):
                try:
                    user_id = int(key.split(":")[1])
                    user_ids.add(user_id)
                except (ValueError, IndexError):
                    pass
        
        for user_id in user_ids:
            if self.save_snapshot(db, user_id):
                count += 1
        
        logger.info(f"Saved {count} rate limit snapshots")
        return count

    def restore_all_snapshots(self, db: Session):
        logger.info("Restoring all rate limit snapshots...")
        count = 0
        
        try:
            stmt = select(RateLimitSnapshot)
            snapshots = db.execute(stmt).scalars().all()
            
            for snapshot in snapshots:
                if self.restore_snapshot(db, snapshot.user_id):
                    count += 1
            
            logger.info(f"Restored {count} rate limit snapshots")
        except Exception as e:
            logger.error(f"Error restoring snapshots: {str(e)}")
        
        return count


class FallbackManager:
    def __init__(self):
        self._persistence_manager = RateLimitPersistenceManager()
        self._emergency_mode = False
        self._lock = threading.Lock()

    def log_fallback_event(
        self, 
        db: Session, 
        event_type: str, 
        message: str,
        recovered: bool = False
    ):
        try:
            log = FallbackLog(
                event_type=event_type,
                message=message,
                recovered=recovered
            )
            db.add(log)
            db.commit()
            logger.warning(f"Fallback event: {event_type} - {message}")
            return True
        except Exception as e:
            logger.error(f"Error logging fallback event: {str(e)}")
            return False

    def enter_emergency_mode(self, db: Session, reason: str):
        with self._lock:
            if self._emergency_mode:
                return
            
            self._emergency_mode = True
            self.log_fallback_event(db, "EMERGENCY_MODE_START", reason)
            logger.critical(f"Entering emergency mode: {reason}")

    def exit_emergency_mode(self, db: Session, reason: str):
        with self._lock:
            if not self._emergency_mode:
                return
            
            self._emergency_mode = False
            self.log_fallback_event(db, "EMERGENCY_MODE_END", reason, recovered=True)
            logger.info(f"Exiting emergency mode: {reason}")

    def is_emergency_mode(self) -> bool:
        with self._lock:
            return self._emergency_mode

    def perform_emergency_shutdown(self, db: Session):
        self._persistence_manager.save_all_snapshots(db)
        self.enter_emergency_mode(db, "Emergency shutdown initiated")

    def perform_recovery(self, db: Session):
        self._persistence_manager.restore_all_snapshots(db)
        global_circuit_breaker_manager.reset_all()
        self.exit_emergency_mode(db, "Recovery complete")

    @property
    def persistence(self) -> RateLimitPersistenceManager:
        return self._persistence_manager


global_fallback_manager = FallbackManager()
