from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field
from datetime import datetime
from typing import List
from dotenv import load_dotenv
from asyncio import Queue
import asyncio
import os
import motor.motor_asyncio
import aiomysql
import logging
import orjson as json
from fastapi.responses import ORJSONResponse

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("dual-writer")
load_dotenv("config.env")

# config
MONGO_URI = os.getenv("MONGO_URI")
MYSQL_HOST = os.getenv("MYSQL_HOST")
MYSQL_USER = os.getenv("MYSQL_USER")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD")
MYSQL_PORT = int(os.getenv("MYSQL_PORT", 3306))
MYSQL_DB = os.getenv("MYSQL_DATABASE")


mysql_queue = Queue(maxsize=50_000)
BATCH_SIZE = 500

class DataPayload(BaseModel):
    name: str = Field(..., max_length=255)
    payload: dict = Field(...)

class BulkPayload(BaseModel):
    items: List[DataPayload] = Field(..., max_items=1000)


# In main.py
async def mysql_bulk_insert(cur, mongo_ids, names, payloads, timestamps):
    
    # Original line:
    # list(zip(mongo_ids, names, [json.dumps(p) for p in payloads], timestamps))

    # CORRECTED LINE: Use .decode('utf-8') on the orjson output
    data_for_batch = list(zip(
        mongo_ids, 
        names, 
        [json.dumps(p).decode('utf-8') for p in payloads], # Fixes the binary/JSON mismatch
        timestamps
    ))
    
    await cur.executemany("""
        INSERT IGNORE INTO backup_table (mongo_id, name, payload, ts_utc)
        VALUES (%s, %s, %s, %s)
    """, data_for_batch)

async def retry_with_backoff(func, *args, retries=5, base_delay=0.1):
    for attempt in range(retries):
        try:
            return await func(*args)
        except Exception as e:
            if attempt == retries - 1:
                logger.error(f"Final retry failed: {e}")
                raise
            await asyncio.sleep(base_delay * (2 ** attempt))


async def mysql_worker(app):
    logger.info("MySQL worker started")
    batch = []
    
    while True:
        try:
            # 1. Wait for first item (blocking OK for worker)
            item = await mysql_queue.get()
            batch.append(item)
            
            # 2. Collect up to BATCH_SIZE (non-blocking)
            while len(batch) < BATCH_SIZE:
                try:
                    item = mysql_queue.get_nowait()
                    batch.append(item)
                except:
                    break
            
            # 3. Bulk flush
            mongo_ids = [x["mongo_id"] for x in batch]
            names = [x["name"] for x in batch]
            payloads = [x["payload"] for x in batch]
            timestamps = [x["timestamp"] for x in batch]
            
            async with app.state.mysql_pool.acquire() as conn:
                async with conn.cursor() as cur:
                    await retry_with_backoff(
                        mysql_bulk_insert, cur, 
                        mongo_ids, names, payloads, timestamps
                    )
            
            # 4. Mark ALL done
            for _ in batch:
                mysql_queue.task_done()
            
            logger.debug(f"Flushed {len(batch)} records")
            batch.clear()
            
        except Exception as e:
            logger.error(f"Worker error: {e}")
            await asyncio.sleep(1)

# FastAPI app
app = FastAPI(title="Dual-Write API v3.0", default_response_class=ORJSONResponse)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"], allow_credentials=True,
    allow_methods=["*"], allow_headers=["*"]
)

@app.on_event("startup")
async def startup():
    # MongoDB
    app.state.mongo_client = motor.motor_asyncio.AsyncIOMotorClient(
        MONGO_URI, maxPoolSize=200, minPoolSize=20
    )
    app.state.mongo_collection = app.state.mongo_client["primary_db"]["records"]
    
    # MySQL pool
    app.state.mysql_pool = await aiomysql.create_pool(
        host=MYSQL_HOST, user=MYSQL_USER, password=MYSQL_PASSWORD,
        port=MYSQL_PORT, db=MYSQL_DB, 
        minsize=20, maxsize=100, autocommit=True
    )
    
 
    app.state.worker_task = asyncio.create_task(mysql_worker(app))
    logger.info("All systems online")

@app.on_event("shutdown")
async def shutdown():
    # Drain queue
    await mysql_queue.join()
    app.state.worker_task.cancel()
    app.state.mysql_pool.close()
    await app.state.mongo_client.close()
    logger.info("🔌 Graceful shutdown complete")


@app.post("/save")
async def save_single(data: DataPayload):
    timestamp = datetime.utcnow()
    
    # Mongo (primary, fast)
    res = await app.state.mongo_collection.insert_one({
        "name": data.name, "payload": data.payload, "ts_utc": timestamp
    })
    
    
    try:
        await mysql_queue.put({
            "mongo_id": str(res.inserted_id),
            "name": data.name,
            "payload": data.payload,
            "timestamp": timestamp
        })
    except:
        logger.warning("Queue full - dropping MySQL backup")
    
    return {"status": "ok", "mongo_id": str(res.inserted_id)}

@app.post("/save/bulk")
async def save_bulk(data: BulkPayload):
    if not data.items:
        raise HTTPException(400, "Empty batch")
    
    timestamp = datetime.utcnow()
    docs = [{"name": item.name, "payload": item.payload, "ts_utc": timestamp} 
            for item in data.items]
    
    res = await app.state.mongo_collection.insert_many(docs)
    mongo_ids = [str(oid) for oid in res.inserted_ids]
    
    for i, oid in enumerate(mongo_ids):
        try:
            await mysql_queue.put({
                "mongo_id": oid,
                "name": data.items[i].name,
                "payload": data.items[i].payload,
                "timestamp": timestamp
            })
        except:
            logger.warning("Queue full - dropping backup")
    
    return {"status": "ok", "inserted": len(mongo_ids)}

@app.get("/health")
async def health():
    return {
        "status": "healthy",
        "queue_size": mysql_queue.qsize(),
        "queue_full": mysql_queue.full()
    }

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=8000, log_level="info")
