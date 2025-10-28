import os
import redis.asyncio as redis
import uvicorn
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from contextlib import asynccontextmanager

# --- Configuration ---
REDIS_HOST = os.environ.get("REDIS_HOST")
REDIS_PORT = int(os.environ.get("REDIS_PORT", 6379))
HIGH_TRAFFIC_THRESHOLD = 10000  # Example alert threshold

# --- Redis Connection Pool ---
# We use an async connection pool
redis_pool = None

@asynccontextmanager
async def lifespan(app: FastAPI):
    # On startup, initialize the Redis connection pool
    global redis_pool
    print(f"Connecting to Redis at {REDIS_HOST}:{REDIS_PORT} with SSL...")
    try:
        redis_pool = redis.ConnectionPool(
            host=REDIS_HOST, 
            port=REDIS_PORT, 
            decode_responses=True,
            ssl=True,  # ElastiCache requires SSL
            ssl_cert_reqs=None # Don't validate certs (simplifies connection)
        )
        # Test connection
        r = redis.Redis(connection_pool=redis_pool)
        await r.ping()
        print("Redis connection successful.")
        yield
    except Exception as e:
        print(f"Failed to connect to Redis: {e}")
        # In a real app, you might want to exit or retry
        yield
    finally:
        # On shutdown, close the pool
        if redis_pool:
            await redis_pool.disconnect()
            print("Redis connection pool closed.")

app = FastAPI(
    title="Real-Time Metrics API",
    description="Serves aggregated metrics and alerts from the Redis serving layer.",
    lifespan=lifespan
)

# --- Models ---
class MetricResponse(BaseModel):
    key: str
    value: int | None
    error: str | None = None

class AlertResponse(BaseModel):
    alert_name: str
    is_active: bool
    current_value: int | None = None
    threshold: int
    
# --- Helper Function ---
async def get_redis_connection():
    if not redis_pool:
        raise HTTPException(status_code=503, detail="Redis connection not available")
    return redis.Redis(connection_pool=redis_pool)

# --- API Endpoints ---

@app.get("/", summary="Health check endpoint")
async def read_root():
    return {"status": "ok", "message": "Metrics API is running"}

@app.get("/api/v1/metrics/{key_pattern}", response_model=list[MetricResponse], summary="Get metrics by key pattern")
async def get_metrics_by_pattern(key_pattern: str):
    """
    Retrieves all keys matching a pattern from Redis.
    Example: `page_views:*`
    
    This can be slow if the pattern matches many keys. Use with caution.
    """
    r = await get_redis_connection()
    try:
        keys = await r.keys(key_pattern)
        if not keys:
            return []
        
        # Use a pipeline to get all values in one round trip
        pipeline = r.pipeline()
        for key in keys:
            pipeline.get(key)
        values = await pipeline.execute()
        
        response = []
        for key, value in zip(keys, values):
            response.append(MetricResponse(
                key=key,
                value=int(value) if value is not None else None
            ))
        return response
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Redis error: {e}")

@app.get("/api/v1/metric/{key}", response_model=MetricResponse, summary="Get a single metric by exact key")
async def get_metric_by_key(key: str):
    """
    Retrieves the value for a single, exact metric key.
    """
    r = await get_redis_connection()
    try:
        value = await r.get(key)
        if value is None:
            return MetricResponse(key=key, value=None, error="Key not found")
        return MetricResponse(key=key, value=int(value))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Redis error: {e}")


@app.get("/api/v1/alerts/high_traffic", response_model=AlertResponse, summary="Check for high traffic alerts")
async def check_high_traffic_alert():
    """
    Checks if any 60-second sliding window for '/home' page views
    has exceeded the HIGH_TRAFFIC_THRESHOLD.
    
    This is a simple example; a real alert system would scan all relevant keys
    or use a pre-aggregated "max" key.
    """
    r = await get_redis_connection()
    
    # This key pattern matches the keys set by the Kafka Streams app
    key_pattern = "page_views:/home:*" 
    
    try:
        keys = await r.keys(key_pattern)
        if not keys:
            return AlertResponse(
                alert_name="high_traffic_home",
                is_active=False,
                current_value=0,
                threshold=HIGH_TRAFFIC_THRESHOLD
            )

        pipeline = r.pipeline()
        for key in keys:
            pipeline.get(key)
        values = await pipeline.execute()
        
        # Find the max value across all active windows
        current_max = 0
        for value in values:
            if value is not None and int(value) > current_max:
                current_max = int(value)
                
        is_active = current_max > HIGH_TRAFFIC_THRESHOLD
        
        return AlertResponse(
            alert_name="high_traffic_home",
            is_active=is_active,
            current_value=current_max,
            threshold=HIGH_TRAFFIC_THRESHOLD
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Redis error: {e}")


if __name__ == "__main__":
    # Note: FastAPI runs on port 8000 inside the container.
    # The ALB routes traffic from port 80/443 to this.
    uvicorn.run(app, host="0.0.0.0", port=8000)
