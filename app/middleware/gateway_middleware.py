import time
import uuid
import asyncio
from typing import Optional, Dict, Any, Callable
from contextvars import ContextVar
from dataclasses import dataclass

from fastapi import Request, Response, HTTPException, status
from fastapi.responses import JSONResponse
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.types import ASGIApp
import logging

from app.models.database import get_db, User
from app.core.rate_limiter import global_async_user_rate_limiter
from app.core.billing import global_async_billing_state_machine, BillingStatus
from app.logging.async_logger import log_request
from app.fallback.circuit_breaker import global_fallback_manager
from config import settings, UserTierConfig

logger = logging.getLogger(__name__)

request_id_var: ContextVar[str] = ContextVar("request_id", default="")


@dataclass
class GatewayState:
    request_id: str
    user_id: Optional[int] = None
    api_key: Optional[str] = None
    tier: Optional[str] = None
    rate_limit_allowed: bool = True
    rate_limit_info: Optional[Dict[str, Any]] = None
    billing_allowed: bool = True
    billing_info: Optional[Dict[str, Any]] = None
    start_time: float = 0.0
    endpoint: str = ""
    method: str = ""
    status_code: int = 200
    error_message: Optional[str] = None


class GatewayMiddleware(BaseHTTPMiddleware):
    def __init__(
        self, 
        app: ASGIApp,
        excluded_paths: Optional[list] = None
    ):
        super().__init__(app)
        self.excluded_paths = excluded_paths or [
            "/health",
            "/docs",
            "/openapi.json",
            "/metrics"
        ]

    def _should_exclude(self, path: str) -> bool:
        for excluded in self.excluded_paths:
            if path.startswith(excluded):
                return True
        return False

    def _extract_api_key(self, request: Request) -> Optional[str]:
        api_key = request.headers.get("X-API-Key")
        if api_key:
            return api_key
        
        api_key = request.query_params.get("api_key")
        if api_key:
            return api_key
        
        return None

    async def _get_user_by_api_key(self, db, api_key: str) -> Optional[User]:
        return await global_async_billing_state_machine.get_user_by_api_key(db, api_key)

    async def _check_rate_limit(self, user_id: int, tier: str) -> tuple:
        await global_async_user_rate_limiter.configure_user(user_id, tier)
        return await global_async_user_rate_limiter.check_rate_limit(user_id)

    async def _check_billing(self, db, user_id: int) -> tuple:
        return await global_async_billing_state_machine.can_process_request(db, user_id)

    def _generate_rate_limit_headers(self, rate_limit_info: Dict[str, Any]) -> Dict[str, str]:
        if not rate_limit_info:
            return {}
        
        return {
            "X-RateLimit-Limit": str(rate_limit_info.get("rate_limit_per_second", 0)),
            "X-RateLimit-Remaining": str(int(rate_limit_info.get("remaining_tokens", 0))),
            "X-RateLimit-Reset": str(int(time.time() + 1)),
            "X-Burst-Capacity": str(rate_limit_info.get("burst_capacity", 0))
        }

    def _generate_billing_headers(self, billing_info: Dict[str, Any]) -> Dict[str, str]:
        if not billing_info:
            return {}
        
        return {
            "X-Billing-Tier": billing_info.get("tier", "free"),
            "X-Billing-Balance": str(billing_info.get("balance", 0.0)),
            "X-Billing-Daily-Requests": str(billing_info.get("daily_requests", 0)),
            "X-Billing-Daily-Quota": str(billing_info.get("daily_quota", 0))
        }

    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        request_id = str(uuid.uuid4())
        request_id_var.set(request_id)
        
        state = GatewayState(
            request_id=request_id,
            start_time=time.time(),
            endpoint=request.url.path,
            method=request.method
        )
        
        if self._should_exclude(request.url.path):
            try:
                response = await call_next(request)
                return response
            except Exception as e:
                logger.error(f"Error in excluded path: {str(e)}")
                return JSONResponse(
                    status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                    content={"error": "Internal Server Error"}
                )
        
        db_gen = get_db()
        db = next(db_gen)
        
        try:
            if global_fallback_manager.is_emergency_mode():
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail="Service in emergency mode, please try again later"
                )
            
            api_key = self._extract_api_key(request)
            if not api_key:
                raise HTTPException(
                    status_code=status.HTTP_401_UNAUTHORIZED,
                    detail="API Key required"
                )
            
            state.api_key = api_key
            
            user = await self._get_user_by_api_key(db, api_key)
            if not user:
                raise HTTPException(
                    status_code=status.HTTP_401_UNAUTHORIZED,
                    detail="Invalid API Key"
                )
            
            if not user.is_active:
                raise HTTPException(
                    status_code=status.HTTP_403_FORBIDDEN,
                    detail="Account is deactivated"
                )
            
            state.user_id = user.id
            tier_str = user.tier.value if hasattr(user.tier, 'value') else str(user.tier)
            state.tier = tier_str
            
            rate_limit_allowed, rate_limit_info = await self._check_rate_limit(user.id, tier_str)
            state.rate_limit_allowed = rate_limit_allowed
            state.rate_limit_info = rate_limit_info
            
            if not rate_limit_allowed:
                raise HTTPException(
                    status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                    detail="Rate limit exceeded",
                    headers=self._generate_rate_limit_headers(rate_limit_info)
                )
            
            billing_allowed, billing_info = await self._check_billing(db, user.id)
            state.billing_allowed = billing_allowed
            state.billing_info = billing_info
            
            if not billing_allowed:
                reason = billing_info.get("reason", "unknown")
                if reason == "daily_quota_exceeded":
                    raise HTTPException(
                        status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                        detail=billing_info.get("message", "Daily quota exceeded")
                    )
                elif reason == "insufficient_balance":
                    raise HTTPException(
                        status_code=status.HTTP_402_PAYMENT_REQUIRED,
                        detail=billing_info.get("message", "Insufficient balance")
                    )
                else:
                    raise HTTPException(
                        status_code=status.HTTP_403_FORBIDDEN,
                        detail=billing_info.get("message", "Request not allowed")
                    )
            
            charge_success, charge_info = await global_async_billing_state_machine.process_charge(
                db, user.id, request.url.path, request_id
            )
            
            if not charge_success:
                charge_status = charge_info.get("status")
                if charge_status == BillingStatus.RETRY:
                    raise HTTPException(
                        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                        detail="Temporary service issue, please retry"
                    )
                else:
                    raise HTTPException(
                        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                        detail="Billing error"
                    )
            
            state.billing_info = charge_info
            
            try:
                response = await call_next(request)
                state.status_code = response.status_code
                
                rate_headers = self._generate_rate_limit_headers(rate_limit_info)
                billing_headers = self._generate_billing_headers(billing_info)
                
                for key, value in {**rate_headers, **billing_headers}.items():
                    response.headers[key] = value
                
                return response
                
            except HTTPException as http_exc:
                state.status_code = http_exc.status_code
                state.error_message = http_exc.detail
                
                await global_async_billing_state_machine.refund_charge(db, request_id)
                
                raise http_exc
                
            except Exception as exc:
                state.status_code = status.HTTP_500_INTERNAL_SERVER_ERROR
                state.error_message = str(exc)
                
                await global_async_billing_state_machine.refund_charge(db, request_id)
                
                raise
                
        except HTTPException as http_exc:
            response = JSONResponse(
                status_code=http_exc.status_code,
                content={
                    "error": http_exc.detail,
                    "request_id": request_id
                }
            )
            
            if http_exc.headers:
                for key, value in http_exc.headers.items():
                    response.headers[key] = value
            
            return response
            
        finally:
            try:
                end_time = time.time()
                response_time_ms = (end_time - state.start_time) * 1000
                
                amount_charged = 0.0
                billing_status = "success"
                
                if state.billing_info:
                    amount_charged = state.billing_info.get("amount_charged", 0.0)
                    if state.error_message:
                        billing_status = "failed"
                
                log_request(
                    request_id=state.request_id,
                    user_id=state.user_id or 0,
                    api_key=state.api_key or "",
                    tier=state.tier or "unknown",
                    endpoint=state.endpoint,
                    method=state.method,
                    status_code=state.status_code,
                    response_time_ms=response_time_ms,
                    amount_charged=amount_charged,
                    rate_limit_allowed=state.rate_limit_allowed,
                    billing_status=billing_status,
                    error_message=state.error_message
                )
                
            except Exception as log_exc:
                logger.error(f"Error logging request: {str(log_exc)}")
            
            try:
                db.close()
            except Exception:
                pass
