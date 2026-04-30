import asyncio
from fastapi import APIRouter, Depends, HTTPException, status, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from typing import Optional, Dict, Any, List
from datetime import datetime, date
import uuid

from sqlalchemy.orm import Session
from sqlalchemy import select

from app.models.database import get_db, User, Transaction, UserTier
from app.core.rate_limiter import global_async_user_rate_limiter
from app.core.billing import global_async_billing_state_machine
from app.logging.async_logger import global_async_logger
from app.fallback.circuit_breaker import (
    global_fallback_manager, 
    global_circuit_breaker_manager,
    CircuitBreakerConfig
)
from config import UserTierConfig

router = APIRouter()


class UserCreateRequest(BaseModel):
    api_key: str
    tier: str = "free"
    initial_balance: float = 0.0


class UserUpdateTierRequest(BaseModel):
    tier: str


class UserAddBalanceRequest(BaseModel):
    amount: float


class UserResponse(BaseModel):
    user_id: int
    api_key: str
    tier: str
    balance: float
    daily_requests: int
    daily_quota: int
    cost_per_request: float
    is_active: bool
    created_at: datetime


class RateLimitResponse(BaseModel):
    user_id: int
    tier: str
    rate_limit_per_second: int
    burst_capacity: int
    remaining_tokens: float
    max_tokens: float
    refill_rate_per_ms: float


class TransactionResponse(BaseModel):
    id: int
    request_id: str
    amount: float
    tier: str
    endpoint: str
    status: str
    timestamp: datetime


@router.get("/health")
async def health_check():
    return {
        "status": "healthy",
        "timestamp": datetime.utcnow().isoformat(),
        "emergency_mode": global_fallback_manager.is_emergency_mode()
    }


@router.get("/metrics")
async def get_metrics():
    rate_limiter_stats = await global_async_user_rate_limiter._limiter.get_stats()
    return {
        "logger": global_async_logger.get_stats(),
        "circuit_breakers": global_circuit_breaker_manager.get_all_states(),
        "rate_limiter": {
            "stats": rate_limiter_stats
        }
    }


@router.post("/users", response_model=UserResponse, status_code=status.HTTP_201_CREATED)
async def create_user(
    request: UserCreateRequest,
    db: Session = Depends(get_db)
):
    success, result = await global_async_billing_state_machine.create_user(
        db=db,
        api_key=request.api_key,
        tier=request.tier,
        initial_balance=request.initial_balance
    )
    
    if not success:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=result.get("message", "Failed to create user")
        )
    
    tier_config = UserTierConfig.get_config(request.tier)
    
    return UserResponse(
        user_id=result["user_id"],
        api_key=result["api_key"],
        tier=result["tier"],
        balance=result["balance"],
        daily_requests=0,
        daily_quota=tier_config["daily_quota"],
        cost_per_request=tier_config["cost_per_request"],
        is_active=True,
        created_at=result["created_at"]
    )


@router.get("/users/{user_id}", response_model=UserResponse)
async def get_user(
    user_id: int,
    db: Session = Depends(get_db)
):
    state = await global_async_billing_state_machine.get_user_state(db, user_id)
    
    if not state:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="User not found"
        )
    
    tier_str = state.tier.value if hasattr(state.tier, 'value') else str(state.tier)
    
    return UserResponse(
        user_id=state.user_id,
        api_key=state.api_key,
        tier=tier_str,
        balance=state.balance,
        daily_requests=state.daily_requests,
        daily_quota=state.daily_quota,
        cost_per_request=state.cost_per_request,
        is_active=state.is_active,
        created_at=datetime.utcnow()
    )


@router.put("/users/{user_id}/tier")
async def update_user_tier(
    user_id: int,
    request: UserUpdateTierRequest,
    db: Session = Depends(get_db)
):
    success, result = await global_async_billing_state_machine.update_user_tier(
        db=db,
        user_id=user_id,
        new_tier=request.tier
    )
    
    if not success:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=result.get("message", "Failed to update tier")
        )
    
    return result


@router.post("/users/{user_id}/balance")
async def add_balance(
    user_id: int,
    request: UserAddBalanceRequest,
    db: Session = Depends(get_db)
):
    success, result = await global_async_billing_state_machine.add_balance(
        db=db,
        user_id=user_id,
        amount=request.amount
    )
    
    if not success:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=result.get("message", "Failed to add balance")
        )
    
    return result


@router.get("/users/{user_id}/rate-limit", response_model=RateLimitResponse)
async def get_rate_limit_status(
    user_id: int,
    db: Session = Depends(get_db)
):
    state = await global_async_billing_state_machine.get_user_state(db, user_id)
    if not state:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="User not found"
        )
    
    tier_str = state.tier.value if hasattr(state.tier, 'value') else str(state.tier)
    await global_async_user_rate_limiter.configure_user(user_id, tier_str)
    
    stats = await global_async_user_rate_limiter.get_user_stats(user_id)
    if not stats:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Rate limit stats not found"
        )
    
    return RateLimitResponse(
        user_id=stats["user_id"],
        tier=stats["name"],
        rate_limit_per_second=stats["rate_limit_per_second"],
        burst_capacity=stats["burst_capacity"],
        remaining_tokens=stats["tokens"],
        max_tokens=stats["max_tokens"],
        refill_rate_per_ms=stats["refill_rate_per_ms"]
    )


@router.get("/users/{user_id}/transactions", response_model=List[TransactionResponse])
async def get_user_transactions(
    user_id: int,
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    db: Session = Depends(get_db)
):
    stmt = select(Transaction).where(
        Transaction.user_id == user_id
    ).order_by(
        Transaction.timestamp.desc()
    ).offset(offset).limit(limit)
    
    transactions = await asyncio.to_thread(
        lambda: db.execute(stmt).scalars().all()
    )
    
    return [
        TransactionResponse(
            id=t.id,
            request_id=t.request_id,
            amount=t.amount,
            tier=t.tier,
            endpoint=t.endpoint,
            status=t.status,
            timestamp=t.timestamp
        )
        for t in transactions
    ]


@router.post("/admin/emergency-mode/enable")
async def enable_emergency_mode(
    reason: str = "Manual trigger",
    db: Session = Depends(get_db)
):
    global_fallback_manager.enter_emergency_mode(db, reason)
    return {
        "status": "emergency_mode_enabled",
        "reason": reason,
        "timestamp": datetime.utcnow().isoformat()
    }


@router.post("/admin/emergency-mode/disable")
async def disable_emergency_mode(
    reason: str = "Manual recovery",
    db: Session = Depends(get_db)
):
    global_fallback_manager.exit_emergency_mode(db, reason)
    return {
        "status": "emergency_mode_disabled",
        "reason": reason,
        "timestamp": datetime.utcnow().isoformat()
    }


@router.post("/admin/save-snapshots")
async def save_rate_limit_snapshots(
    db: Session = Depends(get_db)
):
    count = await asyncio.to_thread(
        global_fallback_manager.persistence.save_all_snapshots, db
    )
    return {
        "status": "snapshots_saved",
        "count": count,
        "timestamp": datetime.utcnow().isoformat()
    }


@router.post("/admin/restore-snapshots")
async def restore_rate_limit_snapshots(
    db: Session = Depends(get_db)
):
    count = await asyncio.to_thread(
        global_fallback_manager.persistence.restore_all_snapshots, db
    )
    return {
        "status": "snapshots_restored",
        "count": count,
        "timestamp": datetime.utcnow().isoformat()
    }


@router.get("/admin/circuit-breakers")
async def get_circuit_breakers():
    return {
        "circuit_breakers": global_circuit_breaker_manager.get_all_states()
    }


@router.post("/admin/circuit-breakers/{name}/reset")
async def reset_circuit_breaker(name: str):
    cb = global_circuit_breaker_manager.get(name)
    cb.reset()
    return {
        "status": "reset",
        "circuit_breaker": name,
        "timestamp": datetime.utcnow().isoformat()
    }


@router.post("/admin/circuit-breakers/reset-all")
async def reset_all_circuit_breakers():
    global_circuit_breaker_manager.reset_all()
    return {
        "status": "all_reset",
        "timestamp": datetime.utcnow().isoformat()
    }


@router.post("/flush-logs")
async def flush_logs():
    global_async_logger.flush()
    return {
        "status": "logs_flushed",
        "stats": global_async_logger.get_stats(),
        "timestamp": datetime.utcnow().isoformat()
    }


@router.get("/example/protected")
async def protected_endpoint():
    return {
        "message": "This is a protected endpoint",
        "request_id": str(uuid.uuid4()),
        "timestamp": datetime.utcnow().isoformat()
    }


@router.get("/example/fast")
async def fast_endpoint():
    return {
        "message": "Fast response",
        "timestamp": datetime.utcnow().isoformat()
    }
