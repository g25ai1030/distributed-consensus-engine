import asyncio
import json
import logging
import random
import time
import os

logging.basicConfig(level=logging.INFO, format='%(asctime)s - CLIENT - %(levelname)s - %(message)s')
logger = logging.getLogger("Client")

NODES = [
    ("node1", 5001), ("node2", 5002), ("node3", 5003),
    ("node4", 5004), ("node5", 5005)
]

async def send_transaction(host, port, transaction):
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port), timeout=3.0)
        message = {"type": "TRANSACTION", "transaction": transaction}
        data = json.dumps(message).encode()
        writer.write(len(data).to_bytes(4, 'big') + data)
        await writer.drain()
        writer.close()
        await writer.wait_closed()
        logger.info(f"✅ Sent transaction '{transaction}' to {host}:{port}")
        return True
    except Exception as e:
        logger.warning(f"❌ Failed to send to {host}:{port} — {e}")
        return False

async def run_client():
    tx_count = 0
    while True:
        tx_count += 1
        transaction = f"TX_{tx_count}_amount_{random.randint(100, 9999)}"
        # Send to a random node (leader will handle it)
        host, port = random.choice(NODES)
        await send_transaction(host, port, transaction)
        await asyncio.sleep(2)

if __name__ == "__main__":
    logger.info("Client starting — submitting transactions every 2 seconds...")
    asyncio.run(run_client())