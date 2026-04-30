import logging
import sys
import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse
from fastapi.middleware.cors import CORSMiddleware

from config import settings
from app.models.database import init_db, get_db
from app.middleware.gateway_middleware import GatewayMiddleware
from app.routes.gateway_routes import router as gateway_router
from app.logging.async_logger import AsyncLoggerManager
from app.fallback.circuit_breaker import global_fallback_manager, global_circuit_breaker_manager


logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    stream=sys.stdout
)
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Starting API Gateway...")
    
    try:
        init_db()
        logger.info("Database initialized successfully")
    except Exception as e:
        logger.error(f"Failed to initialize database: {str(e)}")
        raise
    
    try:
        db_gen = get_db()
        db = next(db_gen)
        try:
            await asyncio.to_thread(
                global_fallback_manager.persistence.restore_all_snapshots, db
            )
            logger.info("Rate limit snapshots restored")
        finally:
            db.close()
    except Exception as e:
        logger.warning(f"Failed to restore rate limit snapshots: {str(e)}")
    
    logger.info("API Gateway started successfully")
    
    yield
    
    logger.info("Shutting down API Gateway...")
    
    try:
        db_gen = get_db()
        db = next(db_gen)
        try:
            await asyncio.to_thread(
                global_fallback_manager.persistence.save_all_snapshots, db
            )
            logger.info("Rate limit snapshots saved")
        finally:
            db.close()
    except Exception as e:
        logger.error(f"Failed to save rate limit snapshots: {str(e)}")
    
    try:
        AsyncLoggerManager.shutdown()
        logger.info("Logger shutdown complete")
    except Exception as e:
        logger.error(f"Logger shutdown error: {str(e)}")
    
    logger.info("API Gateway shutdown complete")


app = FastAPI(
    title=settings.API_TITLE,
    version=settings.API_VERSION,
    lifespan=lifespan,
    description="高并发 API 限流与计费网关系统 - 支持令牌桶算法、多用户层级、并发控制、降级策略"
)


app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


app.add_middleware(GatewayMiddleware)


app.include_router(gateway_router, prefix="")


@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception):
    logger.error(f"Unhandled exception: {str(exc)}", exc_info=True)
    
    return JSONResponse(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        content={
            "error": "Internal Server Error",
            "message": "An unexpected error occurred",
            "request_id": request.state.__dict__.get("request_id", "unknown")
        }
    )


@app.get("/")
async def root():
    return {
        "name": settings.API_TITLE,
        "version": settings.API_VERSION,
        "status": "running",
        "docs": "/docs",
        "health": "/health"
    }


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        reload=True,
        log_level="info"
    )
