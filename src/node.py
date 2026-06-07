import asyncio
import json
import logging
import os
import time
import base64
from crypto_utils import generate_key_pair, sign_message, verify_message, serialize_public_key, deserialize_public_key

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')

class Node:
    def __init__(self, node_id, host, port, peers):
        self.node_id = node_id
        self.host = host
        self.port = port
        self.peers = peers  # list of (host, port)
        self.mode = os.getenv("MODE", "A")  # A=Paxos, B=PBFT

        # State
        self.role = "follower"  # leader or follower
        self.leader_id = None
        self.ledger = []
        self.logical_clock = 0

        # Paxos state
        self.paxos_promise_count = 0
        self.paxos_accepted = {}
        self.paxos_proposal_id = 0

        # PBFT state
        self.pbft_prepare_count = {}
        self.pbft_commit_count = {}
        self.pbft_committed = set()

        # Heartbeat
        self.last_heartbeat = time.time()
        self.heartbeat_timeout = 5.0

        # Crypto keys
        self.private_key, self.public_key = generate_key_pair()
        self.public_keys = {}  # node_id -> public_key

        self.logger = logging.getLogger(f"Node-{node_id}")

    # ─── Logical Clock ───────────────────────────────────────────
    def tick(self, received=None):
        if received:
            self.logical_clock = max(self.logical_clock, received) + 1
        else:
            self.logical_clock += 1
        return self.logical_clock

    # ─── Networking ──────────────────────────────────────────────
    async def send_message(self, host, port, message):
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(host, port), timeout=2.0)
            data = json.dumps(message).encode()
            writer.write(len(data).to_bytes(4, 'big') + data)
            await writer.drain()
            writer.close()
            await writer.wait_closed()
        except Exception as e:
            self.logger.warning(f"Failed to send to {host}:{port} — {e}")

    async def broadcast(self, message):
        tasks = [self.send_message(h, p, message) for h, p in self.peers]
        await asyncio.gather(*tasks, return_exceptions=True)

    async def handle_connection(self, reader, writer):
        try:
            raw_len = await reader.read(4)
            if not raw_len:
                return
            length = int.from_bytes(raw_len, 'big')
            data = await reader.read(length)
            message = json.loads(data.decode())
            await self.handle_message(message)
        except Exception as e:
            self.logger.error(f"Connection error: {e}")
        finally:
            writer.close()

    # ─── Leader Election (Bully Style) ───────────────────────────
    async def start_election(self):
        self.logger.info("Starting leader election...")
        self.tick()
        msg = {"type": "ELECTION", "node_id": self.node_id, "clock": self.logical_clock}
        await self.broadcast(msg)
        await asyncio.sleep(2)
        # If no higher node responded, become leader
        if self.role != "leader":
            await self.become_leader()

    async def become_leader(self):
        self.role = "leader"
        self.leader_id = self.node_id
        self.logger.info(f"Node {self.node_id} became LEADER")
        msg = {"type": "LEADER_ANNOUNCE", "node_id": self.node_id, "clock": self.tick()}
        await self.broadcast(msg)

    async def send_heartbeats(self):
        while True:
            if self.role == "leader":
                msg = {"type": "HEARTBEAT", "node_id": self.node_id, "clock": self.tick()}
                await self.broadcast(msg)
            await asyncio.sleep(2)

    async def check_leader_alive(self):
        while True:
            await asyncio.sleep(3)
            if self.role != "leader":
                if time.time() - self.last_heartbeat > self.heartbeat_timeout:
                    self.logger.warning("Leader timeout! Starting election...")
                    await self.start_election()

    # ─── Paxos (Mode A) ──────────────────────────────────────────
    async def paxos_propose(self, transaction):
        self.paxos_proposal_id += 1
        proposal_id = f"{self.node_id}-{self.paxos_proposal_id}"
        self.logger.info(f"[PAXOS] Proposing: {transaction} with ID {proposal_id}")
        self.paxos_promise_count = 0
        msg = {"type": "PAXOS_PREPARE", "proposal_id": proposal_id,
               "transaction": transaction, "clock": self.tick()}
        await self.broadcast(msg)

    async def paxos_accept(self, proposal_id, transaction):
        self.logger.info(f"[PAXOS] Sending ACCEPT for {proposal_id}")
        msg = {"type": "PAXOS_ACCEPT", "proposal_id": proposal_id,
               "transaction": transaction, "clock": self.tick()}
        await self.broadcast(msg)

    async def paxos_commit(self, transaction):
        self.ledger.append(transaction)
        self.logger.info(f"[PAXOS] ✅ Committed: {transaction} | Ledger size: {len(self.ledger)}")
        self.save_ledger()

    # ─── PBFT (Mode B) ───────────────────────────────────────────
    async def pbft_pre_prepare(self, transaction):
        sig = sign_message(self.private_key, {"tx": transaction})
        sig_b64 = base64.b64encode(sig).decode()
        seq = len(self.ledger) + 1
        self.logger.info(f"[PBFT] PRE-PREPARE seq={seq}: {transaction}")
        msg = {"type": "PBFT_PRE_PREPARE", "seq": seq, "transaction": transaction,
               "node_id": self.node_id, "signature": sig_b64, "clock": self.tick()}
        await self.broadcast(msg)

    async def pbft_prepare(self, seq, transaction):
        sig = sign_message(self.private_key, {"seq": seq, "tx": transaction})
        sig_b64 = base64.b64encode(sig).decode()
        self.logger.info(f"[PBFT] PREPARE seq={seq}")
        msg = {"type": "PBFT_PREPARE", "seq": seq, "transaction": transaction,
               "node_id": self.node_id, "signature": sig_b64, "clock": self.tick()}
        await self.broadcast(msg)

    async def pbft_commit(self, seq, transaction):
        sig = sign_message(self.private_key, {"seq": seq, "tx": transaction})
        sig_b64 = base64.b64encode(sig).decode()
        self.logger.info(f"[PBFT] COMMIT seq={seq}")
        msg = {"type": "PBFT_COMMIT", "seq": seq, "transaction": transaction,
               "node_id": self.node_id, "signature": sig_b64, "clock": self.tick()}
        await self.broadcast(msg)

    # ─── Message Handler ─────────────────────────────────────────
    async def handle_message(self, msg):
        mtype = msg.get("type")
        self.tick(msg.get("clock", 0))

        if mtype == "HEARTBEAT":
            self.last_heartbeat = time.time()
            self.leader_id = msg["node_id"]

        elif mtype == "ELECTION":
            if msg["node_id"] < self.node_id:
                await self.become_leader()

        elif mtype == "LEADER_ANNOUNCE":
            self.role = "follower"
            self.leader_id = msg["node_id"]
            self.logger.info(f"Acknowledged leader: Node {self.leader_id}")

        elif mtype == "TRANSACTION" and self.role == "leader":
            tx = msg["transaction"]
            if self.mode == "A":
                await self.paxos_propose(tx)
            else:
                await self.pbft_pre_prepare(tx)

        elif mtype == "PAXOS_PREPARE":
            self.logger.info(f"[PAXOS] PROMISE for {msg['proposal_id']}")
            resp = {"type": "PAXOS_PROMISE", "proposal_id": msg["proposal_id"],
                    "transaction": msg["transaction"], "clock": self.tick()}
            await self.send_message(*self.peers[0], resp)

        elif mtype == "PAXOS_PROMISE":
            self.paxos_promise_count += 1
            if self.paxos_promise_count >= (len(self.peers) // 2 + 1):
                await self.paxos_accept(msg["proposal_id"], msg["transaction"])

        elif mtype == "PAXOS_ACCEPT":
            self.logger.info(f"[PAXOS] ACCEPTED {msg['proposal_id']}")
            resp = {"type": "PAXOS_ACCEPTED", "proposal_id": msg["proposal_id"],
                    "transaction": msg["transaction"], "clock": self.tick()}
            await self.send_message(*self.peers[0], resp)

        elif mtype == "PAXOS_ACCEPTED":
            pid = msg["proposal_id"]
            self.paxos_accepted[pid] = self.paxos_accepted.get(pid, 0) + 1
            if self.paxos_accepted[pid] >= (len(self.peers) // 2 + 1):
                await self.paxos_commit(msg["transaction"])

        elif mtype == "PBFT_PRE_PREPARE":
            await self.pbft_prepare(msg["seq"], msg["transaction"])

        elif mtype == "PBFT_PREPARE":
            seq = msg["seq"]
            self.pbft_prepare_count[seq] = self.pbft_prepare_count.get(seq, 0) + 1
            if self.pbft_prepare_count[seq] >= (len(self.peers) // 2 + 1):
                await self.pbft_commit(seq, msg["transaction"])

        elif mtype == "PBFT_COMMIT":
            seq = msg["seq"]
            if seq in self.pbft_committed:
                return
            self.pbft_commit_count[seq] = self.pbft_commit_count.get(seq, 0) + 1
            if self.pbft_commit_count[seq] >= (len(self.peers) // 2 + 1):
                self.pbft_committed.add(seq)
                self.ledger.append(msg["transaction"])
                self.logger.info(f"[PBFT] ✅ Committed seq={seq}: {msg['transaction']}")
                self.save_ledger()

    # ─── Ledger ──────────────────────────────────────────────────
    def save_ledger(self):
        os.makedirs("data", exist_ok=True)
        with open(f"data/ledger_{self.node_id}.json", "w") as f:
            json.dump(self.ledger, f, indent=2)

    # ─── Main ────────────────────────────────────────────────────
    async def run(self):
        server = await asyncio.start_server(self.handle_connection, self.host, self.port)
        self.logger.info(f"Node {self.node_id} listening on {self.host}:{self.port} | Mode: {self.mode}")
        await asyncio.sleep(2)
        await self.start_election()
        asyncio.create_task(self.send_heartbeats())
        asyncio.create_task(self.check_leader_alive())
        async with server:
            await server.serve_forever()


if __name__ == "__main__":
    node_id = int(os.getenv("NODE_ID", "1"))
    port = int(os.getenv("PORT", "5000"))
    all_peers = [
        ("node1", 5001), ("node2", 5002), ("node3", 5003),
        ("node4", 5004), ("node5", 5005)
    ]
    peers = [(h, p) for h, p in all_peers if p != port]
    node = Node(node_id=node_id, host="0.0.0.0", port=port, peers=peers)
    asyncio.run(node.run())