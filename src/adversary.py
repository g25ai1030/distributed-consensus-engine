import asyncio
import json
import logging
import os
import random
from node import Node

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')

class AdversaryNode(Node):
    """
    A malicious Byzantine node that:
    - Drops messages randomly
    - Sends conflicting transactions to different peers
    - Forges commit messages
    """
    def __init__(self, node_id, host, port, peers):
        super().__init__(node_id, host, port, peers)
        self.logger = logging.getLogger(f"ADVERSARY-{node_id}")
        self.logger.warning("⚠️  Adversary node initialized — Byzantine faults active!")

    async def broadcast(self, message):
        mtype = message.get("type", "")
        for i, (host, port) in enumerate(self.peers):
            evil_msg = message.copy()
            if mtype == "PBFT_PREPARE":
                if i % 2 == 0:
                    evil_msg["transaction"] = message["transaction"]
                else:
                    evil_msg["transaction"] = f"FORGED_TX_{random.randint(1000,9999)}"
                self.logger.warning(f"⚠️  Equivocating PREPARE to {host}:{port} → {evil_msg['transaction']}")
            elif mtype == "PBFT_COMMIT":
                if random.random() < 0.5:
                    self.logger.warning(f"⚠️  Suppressing COMMIT to {host}:{port}")
                    continue
            elif "PAXOS" in mtype:
                if random.random() < 0.3:
                    self.logger.warning(f"⚠️  Dropping {mtype} to {host}:{port}")
                    continue
            await self.send_message(host, port, evil_msg)

    async def handle_message(self, msg):
        if random.random() < 0.2:
            self.logger.warning(f"⚠️  Ignoring incoming {msg.get('type')} message")
            return
        await super().handle_message(msg)


if __name__ == "__main__":
    node_id = int(os.getenv("NODE_ID", "6"))
    port = int(os.getenv("PORT", "5006"))
    all_peers = [
        ("node1", 5001), ("node2", 5002), ("node3", 5003),
        ("node4", 5004), ("node5", 5005)
    ]
    peers = [(h, p) for h, p in all_peers if p != port]
    node = AdversaryNode(node_id=node_id, host="0.0.0.0", port=port, peers=peers)
    asyncio.run(node.run())