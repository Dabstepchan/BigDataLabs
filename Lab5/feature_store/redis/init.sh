#!/bin/sh
set -e

REDIS_HOST="${REDIS_HOST:-redis}"
REDIS_PORT="${REDIS_PORT:-6379}"
SEED_FILE="${SEED_FILE:-/app/data/seed_features.json}"

echo "Waiting for Redis at ${REDIS_HOST}:${REDIS_PORT}..."
python3 - <<'PY'
import json, os, time, redis

host = os.environ.get("REDIS_HOST", "redis")
port = int(os.environ.get("REDIS_PORT", "6379"))
seed_file = os.environ.get("SEED_FILE", "/app/data/seed_features.json")

r = redis.Redis(host=host, port=port, decode_responses=True)
for _ in range(30):
    try:
        if r.ping():
            break
    except Exception:
        time.sleep(1)

with open(seed_file, "r", encoding="utf-8") as f:
    seed = json.load(f)

pipe = r.pipeline(transaction=False)
pipe.hset("meta:priors", mapping={
    "global_cart_rate": str(seed["meta"]["global_cart_rate"]),
    "global_avg_price": str(seed["meta"]["global_avg_price"]),
    "prior_views": str(seed["meta"]["prior_views"]),
})
for uid, feats in seed["users"].items():
    pipe.hset(f"user:{uid}", mapping={k: str(v) for k, v in feats.items()})
for pid, feats in seed["products"].items():
    pipe.hset(f"product:{pid}", mapping={k: str(v) for k, v in feats.items()})
pipe.set("catalog:top_products", json.dumps(seed["top_products"], ensure_ascii=False))
pipe.execute()

print(f"Redis seeded: {len(seed['users'])} users, {len(seed['products'])} products, {len(seed['top_products'])} top items")
PY
