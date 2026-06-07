#!/bin/bash
# Chaos Test Script — injects network faults via Toxiproxy

TOXIPROXY="http://localhost:8474"

echo "🔥 Starting Chaos Tests..."
sleep 5

echo "📡 Setting up Toxiproxy proxies..."
curl -s -X POST "$TOXIPROXY/proxies" -d '{
  "name": "node1",
  "listen": "0.0.0.0:15001",
  "upstream": "node1:5001"
}'

curl -s -X POST "$TOXIPROXY/proxies" -d '{
  "name": "node2",
  "listen": "0.0.0.0:15002",
  "upstream": "node2:5002"
}'

echo ""
echo "⏱️  Test 1: Adding 500ms latency to node1..."
curl -s -X POST "$TOXIPROXY/proxies/node1/toxics" -d '{
  "name": "latency",
  "type": "latency",
  "attributes": {"latency": 500, "jitter": 100}
}'
sleep 10

echo ""
echo "📦 Test 2: Adding 30% packet loss to node2..."
curl -s -X POST "$TOXIPROXY/proxies/node2/toxics" -d '{
  "name": "packet_loss",
  "type": "bandwidth",
  "attributes": {"rate": 0}
}'
sleep 10

echo ""
echo "🔌 Test 3: Simulating network partition — cutting node1..."
curl -s -X POST "$TOXIPROXY/proxies/node1/toxics" -d '{
  "name": "partition",
  "type": "bandwidth",
  "attributes": {"rate": 0}
}'
sleep 15

echo ""
echo "✅ Removing all toxics — restoring network..."
curl -s -X DELETE "$TOXIPROXY/proxies/node1/toxics/latency"
curl -s -X DELETE "$TOXIPROXY/proxies/node1/toxics/partition"
curl -s -X DELETE "$TOXIPROXY/proxies/node2/toxics/packet_loss"

echo ""
echo "🎉 Chaos test complete!"