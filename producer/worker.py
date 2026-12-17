import asyncio
import json
import logging
import math
import os
import random
import time
from datetime import datetime, timezone
from uuid import uuid4

from aiohttp import web
from aiokafka import AIOKafkaProducer
from redis.asyncio import Redis

RATE = int(os.getenv("EVENTS_PER_SECOND", "100"))
if not 1 <= RATE <= 10000:
    raise ValueError("EVENTS_PER_SECOND must be between 1 and 10000")
BROKER, RAW = "kafka:9092", "raw-events"
REDIS = "redis://redis:6379/0"
QUEUE, ACTIVE = "sg:chaos", "sg:active"
REGIONS = ["north", "south", "east", "west"]
log = logging.getLogger("streamguard.generator")
logging.basicConfig(level=logging.INFO)


def event():
    entity = random.randrange(120)
    return {
        "event_id": uuid4().hex,
        "entity_id": f"shop-{entity:03d}",
        "timestamp": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "amount": round(max(20, min(1800, random.gauss(900, 200))), 2),
        "region": REGIONS[entity % 4],
        "currency": "INR",
        "channel": random.choices(["upi", "wallet", "card"], weights=[6, 1, 3])[0],
    }


def mutate(item, kind, index):
    if kind == "schema_drift":
        item["txn_amount"] = item.pop("amount")
    elif kind == "corrupted_types":
        item["amount"] = f"{item['amount']:.2f}" if index % 4 != 3 else "unknown"
    elif kind == "anomaly_spike":
        item["amount"] = 75000 + index
    elif kind is None:
        if index % 1801 == 0:
            item["timestamp"] = 0
        elif index % 89 == 0 and index > 1000:
            del item["region"]
        elif index % 47 == 0:
            item["timestamp"] = int(time.time() * 1000)
        elif index % 137 == 0:
            item["amount"] = str(item["amount"])
    else:
        raise ValueError("Unknown fault")
    return item


class Generator:
    def __init__(self):
        self.redis = Redis.from_url(REDIS, decode_responses=True,
                                    socket_timeout=5, socket_connect_timeout=5)
        self.sent = 0
        self.last_ack = None

    async def health(self, request):
        healthy = self.last_ack is not None and time.monotonic() - self.last_ack < 15
        return web.json_response({"ready": healthy, "sent": self.sent, "rate": RATE},
                                 status=200 if healthy else 503)

    async def run(self):
        while True:
            producer = AIOKafkaProducer(bootstrap_servers=BROKER, acks="all",
                                        enable_idempotence=True, linger_ms=5,
                                        max_batch_size=65536, compression_type="gzip")
            try:
                await producer.start()
                await self.generate(producer)
            except Exception:
                log.exception("Generator failed, reconnecting")
            finally:
                try:
                    await asyncio.wait_for(producer.stop(), 10)
                except TimeoutError:
                    log.warning("Kafka close timed out")
            await asyncio.sleep(2)

    async def generate(self, producer):
        command, original = None, None
        batch = min(500, max(1, RATE // 10))
        deadline = time.monotonic()
        while True:
            if command is None and self.sent >= 40:
                raw = await self.redis.lindex(QUEUE, 0)
                if raw:
                    command = json.loads(raw)
                    progress = 0
                    original = event()
                    await self.redis.set(ACTIVE, raw, ex=30 + command["count"] // RATE)
            if command:
                count = min(batch, command["count"] - progress)
                interval = count / RATE
            else:
                now = time.monotonic()
                # Overlapping demand cycles vary load around the configured target.
                factor = 1 + 0.16 * math.sin(now * 0.47) + 0.08 * math.sin(now * 1.6)
                count = max(1, round(batch * (factor + random.uniform(-0.08, 0.08))))
                interval = batch / RATE
            kind = command["kind"] if command else None
            headers = [("fault-id", command["id"].encode())] if command else []
            futures = []
            async with asyncio.timeout(25):
                for i in range(count):
                    index = progress + i if command else self.sent + i + 1
                    item = original if kind == "duplicate_storm" else mutate(event(), kind, index)
                    data = json.dumps(item, separators=(",", ":")).encode()
                    futures.append(await producer.send(RAW, data, key=item["event_id"].encode(),
                                                       headers=headers))
                await asyncio.gather(*futures)
            self.sent += count
            self.last_ack = time.monotonic()
            if command:
                progress += count
                if progress >= command["count"]:
                    await self.redis.eval("""
                        if redis.call('LINDEX',KEYS[1],0) == ARGV[1] then
                            redis.call('LPOP',KEYS[1])
                            redis.call('DEL',KEYS[2])
                        end
                        return 1
                    """, 2, QUEUE, ACTIVE, raw)
                    command = None
            deadline = max(deadline + interval, time.monotonic())
            await asyncio.sleep(max(0, deadline - time.monotonic()))

    async def lifecycle(self, app):
        task = asyncio.create_task(self.run())
        try:
            yield
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            await self.redis.aclose()


if __name__ == "__main__":
    generator = Generator()
    app = web.Application()
    app.cleanup_ctx.append(generator.lifecycle)
    app.router.add_get("/health", generator.health)
    web.run_app(app, host="0.0.0.0", port=8100, access_log=None)
