import asyncio
import uuid
from datetime import datetime, date
from typing import Optional, Tuple, Dict, Any
from dataclasses import dataclass
from enum import Enum
import logging

from sqlalchemy.orm import Session
from sqlalchemy import update, select

from app.models.database import User, Transaction, UserTier
from app.core.concurrency import (
    global_async_rw_lock,
    global_async_simple_lock,
    global_sync_cache
)
from config import UserTierConfig

logger = logging.getLogger(__name__)


class BillingStatus(str, Enum):
    PENDING = "pending"
    SUCCESS = "success"
    FAILED = "failed"
    REFUNDED = "refunded"
    RETRY = "retry"


@dataclass
class BillingState:
    user_id: int
    api_key: str
    tier: UserTier
    balance: float
    daily_requests: int
    daily_quota: int
    cost_per_request: float
    is_active: bool


class AsyncBillingStateMachine:
    def __init__(self):
        self._local_cache = global_sync_cache

    def _get_daily_quota(self, tier: str) -> int:
        config = UserTierConfig.get_config(tier)
        return config["daily_quota"]

    def _get_cost_per_request(self, tier: str) -> float:
        config = UserTierConfig.get_config(tier)
        return config["cost_per_request"]

    def _check_and_reset_daily_quota(self, user: User) -> User:
        today = date.today()
        last_reset = user.last_reset_date.date() if user.last_reset_date else date.min
        
        if last_reset < today:
            user.daily_requests = 0
            user.last_reset_date = datetime.utcnow()
        
        return user

    def _load_user_state_sync(self, db: Session, user_id: int) -> Optional[BillingState]:
        stmt = select(User).where(User.id == user_id)
        user = db.execute(stmt).scalar_one_or_none()
        
        if not user:
            return None
        
        user = self._check_and_reset_daily_quota(user)
        
        tier_str = user.tier.value if hasattr(user.tier, 'value') else str(user.tier)
        state = BillingState(
            user_id=user.id,
            api_key=user.api_key,
            tier=user.tier,
            balance=user.balance,
            daily_requests=user.daily_requests,
            daily_quota=self._get_daily_quota(tier_str),
            cost_per_request=self._get_cost_per_request(tier_str),
            is_active=user.is_active
        )
        
        self._local_cache.set(f"billing:{user_id}", state)
        
        return state

    def _get_user_by_api_key_sync(self, db: Session, api_key: str) -> Optional[User]:
        stmt = select(User).where(User.api_key == api_key)
        return db.execute(stmt).scalar_one_or_none()

    async def get_user_by_api_key(self, db: Session, api_key: str) -> Optional[User]:
        return await asyncio.to_thread(
            self._get_user_by_api_key_sync, db, api_key
        )

    async def get_user_state(self, db: Session, user_id: int) -> Optional[BillingState]:
        cached = self._local_cache.get(f"billing:{user_id}")
        if cached:
            return cached
        
        return await asyncio.to_thread(
            self._load_user_state_sync, db, user_id
        )

    async def can_process_request(self, db: Session, user_id: int) -> Tuple[bool, dict]:
        async with global_async_rw_lock.read_lock(user_id):
            state = await self.get_user_state(db, user_id)
            
            if not state:
                return False, {"reason": "user_not_found", "message": "用户不存在"}
            
            if not state.is_active:
                return False, {"reason": "user_inactive", "message": "用户账户已停用"}
            
            if state.daily_requests >= state.daily_quota:
                return False, {
                    "reason": "daily_quota_exceeded",
                    "message": "每日配额已用尽",
                    "daily_requests": state.daily_requests,
                    "daily_quota": state.daily_quota
                }
            
            if state.cost_per_request > 0 and state.balance < state.cost_per_request:
                return False, {
                    "reason": "insufficient_balance",
                    "message": "余额不足",
                    "balance": state.balance,
                    "required": state.cost_per_request
                }
            
            tier_str = state.tier.value if hasattr(state.tier, 'value') else str(state.tier)
            return True, {
                "user_id": state.user_id,
                "tier": tier_str,
                "balance": state.balance,
                "daily_requests": state.daily_requests,
                "daily_quota": state.daily_quota,
                "cost_per_request": state.cost_per_request
            }

    def _process_charge_sync(
        self,
        db: Session,
        user_id: int,
        endpoint: str,
        request_id: str,
        cached_state: Optional[BillingState]
    ) -> Tuple[bool, dict]:
        state = cached_state
        
        if not state:
            stmt = select(User).where(User.id == user_id)
            user = db.execute(stmt).scalar_one_or_none()
            if not user:
                return False, {"status": BillingStatus.FAILED, "reason": "user_not_found"}
            
            user = self._check_and_reset_daily_quota(user)
            tier_str = user.tier.value if hasattr(user.tier, 'value') else str(user.tier)
            state = BillingState(
                user_id=user.id,
                api_key=user.api_key,
                tier=user.tier,
                balance=user.balance,
                daily_requests=user.daily_requests,
                daily_quota=self._get_daily_quota(tier_str),
                cost_per_request=self._get_cost_per_request(tier_str),
                is_active=user.is_active
            )
        
        if not state.is_active:
            return False, {"status": BillingStatus.FAILED, "reason": "user_inactive"}
        
        if state.daily_requests >= state.daily_quota:
            return False, {"status": BillingStatus.FAILED, "reason": "daily_quota_exceeded"}
        
        if state.cost_per_request > 0 and state.balance < state.cost_per_request:
            return False, {"status": BillingStatus.FAILED, "reason": "insufficient_balance"}
        
        cost = state.cost_per_request
        new_balance = state.balance - cost
        new_daily_requests = state.daily_requests + 1
        
        try:
            stmt = update(User).where(
                User.id == user_id,
                User.balance == state.balance,
                User.daily_requests == state.daily_requests
            ).values(
                balance=new_balance,
                daily_requests=new_daily_requests
            )
            
            result = db.execute(stmt)
            
            if result.rowcount == 0:
                db.rollback()
                logger.warning(f"Concurrent update conflict for user {user_id}")
                self._local_cache.pop(f"billing:{user_id}", None)
                return False, {"status": BillingStatus.RETRY, "reason": "concurrency_conflict"}
            
            tier_str = state.tier.value if hasattr(state.tier, 'value') else str(state.tier)
            transaction = Transaction(
                user_id=user_id,
                request_id=request_id,
                amount=cost,
                tier=tier_str,
                endpoint=endpoint,
                status=BillingStatus.SUCCESS.value
            )
            db.add(transaction)
            db.commit()
            
            updated_state = BillingState(
                user_id=state.user_id,
                api_key=state.api_key,
                tier=state.tier,
                balance=new_balance,
                daily_requests=new_daily_requests,
                daily_quota=state.daily_quota,
                cost_per_request=state.cost_per_request,
                is_active=state.is_active
            )
            self._local_cache.set(f"billing:{user_id}", updated_state)
            
            return True, {
                "status": BillingStatus.SUCCESS,
                "request_id": request_id,
                "amount_charged": cost,
                "new_balance": new_balance,
                "daily_requests": new_daily_requests,
                "tier": tier_str
            }
            
        except Exception as e:
            db.rollback()
            logger.error(f"Error processing charge for user {user_id}: {str(e)}")
            self._local_cache.pop(f"billing:{user_id}", None)
            return False, {"status": BillingStatus.FAILED, "reason": "database_error", "error": str(e)}

    async def process_charge(
        self, 
        db: Session, 
        user_id: int, 
        endpoint: str,
        request_id: Optional[str] = None
    ) -> Tuple[bool, dict]:
        if request_id is None:
            request_id = str(uuid.uuid4())
        
        cached_state = self._local_cache.get(f"billing:{user_id}")
        
        async with global_async_rw_lock.write_lock(user_id):
            return await asyncio.to_thread(
                self._process_charge_sync,
                db, user_id, endpoint, request_id, cached_state
            )

    def _refund_charge_sync(self, db: Session, request_id: str) -> Tuple[bool, dict]:
        stmt = select(Transaction).where(
            Transaction.request_id == request_id,
            Transaction.status == BillingStatus.SUCCESS.value
        )
        transaction = db.execute(stmt).scalar_one_or_none()
        
        if not transaction:
            return False, {"status": BillingStatus.FAILED, "reason": "transaction_not_found"}
        
        user_id = transaction.user_id
        
        try:
            stmt_user = select(User).where(User.id == user_id)
            user = db.execute(stmt_user).scalar_one_or_none()
            
            if not user:
                return False, {"status": BillingStatus.FAILED, "reason": "user_not_found"}
            
            amount_to_refund = transaction.amount
            user.balance += amount_to_refund
            user.daily_requests = max(0, user.daily_requests - 1)
            
            transaction.status = BillingStatus.REFUNDED.value
            transaction.retry_count += 1
            
            db.commit()
            
            self._local_cache.pop(f"billing:{user_id}", None)
            
            return True, {
                "status": BillingStatus.REFUNDED,
                "request_id": request_id,
                "amount_refunded": amount_to_refund,
                "new_balance": user.balance
            }
            
        except Exception as e:
            db.rollback()
            logger.error(f"Error processing refund for request {request_id}: {str(e)}")
            return False, {"status": BillingStatus.FAILED, "reason": "database_error", "error": str(e)}

    async def refund_charge(self, db: Session, request_id: str) -> Tuple[bool, dict]:
        stmt = select(Transaction).where(
            Transaction.request_id == request_id,
            Transaction.status == BillingStatus.SUCCESS.value
        )
        
        transaction = await asyncio.to_thread(
            lambda: db.execute(stmt).scalar_one_or_none()
        )
        
        if not transaction:
            return False, {"status": BillingStatus.FAILED, "reason": "transaction_not_found"}
        
        user_id = transaction.user_id
        
        async with global_async_rw_lock.write_lock(user_id):
            return await asyncio.to_thread(
                self._refund_charge_sync, db, request_id
            )

    def _update_user_tier_sync(self, db: Session, user_id: int, new_tier: str) -> Tuple[bool, dict]:
        valid_tiers = [t.value for t in UserTier]
        if new_tier not in valid_tiers:
            return False, {"reason": "invalid_tier", "message": f"无效的用户层级: {new_tier}"}
        
        try:
            stmt = select(User).where(User.id == user_id)
            user = db.execute(stmt).scalar_one_or_none()
            
            if not user:
                return False, {"reason": "user_not_found"}
            
            old_tier = user.tier
            user.tier = UserTier(new_tier)
            
            db.commit()
            
            self._local_cache.pop(f"billing:{user_id}", None)
            
            old_tier_str = old_tier.value if hasattr(old_tier, 'value') else str(old_tier)
            return True, {
                "user_id": user_id,
                "old_tier": old_tier_str,
                "new_tier": new_tier,
                "daily_quota": self._get_daily_quota(new_tier),
                "cost_per_request": self._get_cost_per_request(new_tier)
            }
            
        except Exception as e:
            db.rollback()
            logger.error(f"Error updating user tier for user {user_id}: {str(e)}")
            return False, {"reason": "database_error", "error": str(e)}

    async def update_user_tier(self, db: Session, user_id: int, new_tier: str) -> Tuple[bool, dict]:
        async with global_async_rw_lock.write_lock(user_id):
            return await asyncio.to_thread(
                self._update_user_tier_sync, db, user_id, new_tier
            )

    def _add_balance_sync(self, db: Session, user_id: int, amount: float) -> Tuple[bool, dict]:
        if amount <= 0:
            return False, {"reason": "invalid_amount", "message": "充值金额必须大于0"}
        
        try:
            stmt = select(User).where(User.id == user_id)
            user = db.execute(stmt).scalar_one_or_none()
            
            if not user:
                return False, {"reason": "user_not_found"}
            
            old_balance = user.balance
            user.balance += amount
            
            db.commit()
            
            self._local_cache.pop(f"billing:{user_id}", None)
            
            return True, {
                "user_id": user_id,
                "old_balance": old_balance,
                "amount_added": amount,
                "new_balance": user.balance
            }
            
        except Exception as e:
            db.rollback()
            logger.error(f"Error adding balance for user {user_id}: {str(e)}")
            return False, {"reason": "database_error", "error": str(e)}

    async def add_balance(self, db: Session, user_id: int, amount: float) -> Tuple[bool, dict]:
        async with global_async_rw_lock.write_lock(user_id):
            return await asyncio.to_thread(
                self._add_balance_sync, db, user_id, amount
            )

    def _create_user_sync(
        self,
        db: Session,
        api_key: str,
        tier: str,
        initial_balance: float
    ) -> Tuple[bool, dict]:
        valid_tiers = [t.value for t in UserTier]
        if tier not in valid_tiers:
            return False, {"reason": "invalid_tier", "message": f"无效的用户层级: {tier}"}
        
        existing = self._get_user_by_api_key_sync(db, api_key)
        if existing:
            return False, {"reason": "api_key_exists", "message": "API Key 已存在"}
        
        try:
            user = User(
                api_key=api_key,
                tier=UserTier(tier),
                balance=initial_balance,
                daily_requests=0,
                is_active=True
            )
            db.add(user)
            db.commit()
            db.refresh(user)
            
            tier_str = user.tier.value if hasattr(user.tier, 'value') else str(user.tier)
            return True, {
                "user_id": user.id,
                "api_key": user.api_key,
                "tier": tier_str,
                "balance": user.balance,
                "created_at": user.created_at
            }
            
        except Exception as e:
            db.rollback()
            logger.error(f"Error creating user: {str(e)}")
            return False, {"reason": "database_error", "error": str(e)}

    async def create_user(
        self, 
        db: Session, 
        api_key: str, 
        tier: str = "free",
        initial_balance: float = 0.0
    ) -> Tuple[bool, dict]:
        return await asyncio.to_thread(
            self._create_user_sync, db, api_key, tier, initial_balance
        )

    def clear_cache(self):
        for key in list(self._local_cache._cache.keys()):
            if key.startswith("billing:"):
                self._local_cache.pop(key, None)


global_async_billing_state_machine = AsyncBillingStateMachine()
