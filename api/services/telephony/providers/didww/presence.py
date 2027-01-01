"""Short endpoint leases for placement only. DB ownership fences live calls."""

import json
from dataclasses import asdict

TTL = 10

# Check-and-renew, including the maintenance switch, in one Redis operation.
RENEW = """
local old = redis.call('GET', KEYS[1])
if old and cjson.decode(old).owner ~= ARGV[1] then return 0 end
local value = cjson.decode(ARGV[2])
local paused = redis.call('EXISTS', KEYS[2])
if paused == 1 then value.draining = true end
redis.call('SET', KEYS[1], cjson.encode(value), 'EX', ARGV[3])
return paused == 1 and 2 or 1
"""


def key(config, endpoint):
    return f"sip:didww:{config.mode}:{endpoint.id}"


async def renew(redis, config, endpoint, owner, capacity, draining):
    name = key(config, endpoint)
    value = json.dumps(
        {
            "owner": owner,
            "endpoint": asdict(endpoint),
            "capacity": capacity,
            "draining": draining,
            "prefix": config.prefix,
            "inbound": config.inbound,
            "outbound": config.outbound,
        }
    )
    return await redis.eval(RENEW, 2, name, name + ":drain", owner, value, TTL)


async def available(redis, config):
    names = [key(config, e) for e in config.endpoints]
    rows = await redis.mget(names + [name + ":drain" for name in names])
    live = {}
    for i, endpoint in enumerate(config.endpoints):
        if not rows[i] or rows[len(names) + i]:
            continue
        row = json.loads(rows[i])
        if (
            not row["draining"]
            and row["endpoint"] == asdict(endpoint)
            and row.get("prefix") == config.prefix
            and row.get("inbound") == config.inbound
            and row.get("outbound") == config.outbound
            and 1 <= row["capacity"] <= 32
        ):
            live[endpoint.id] = row
    return live
