#!/bin/bash
set -e

echo "🚀 Starting KVDB Test Suite"

echo "📦 Building project..."
make build

echo "🧪 Running unit tests..."
make test

echo "📊 Running benchmarks..."
make benchmark

echo "🔧 Testing single server..."
mkdir -p test_data
./bin/server \
    -node-id=test \
    -address=:8080 \
    -data-dir=./test_data \
    -max-memory=256MB \
    -enable-metrics=true &

SERVER_PID=$!
sleep 3

echo "📝 Testing basic operations..."
./bin/client -address=localhost:8080 -batch << 'EOF'
PUT test_key test_value
GET test_key
DELETE test_key
STATS
EOF

echo "📈 Running mini benchmark..."
./bin/client -address=localhost:8080 -batch << 'EOF'
BENCHMARK 1000 bench_key_ 64
EOF

echo "🧹 Cleaning up..."
kill $SERVER_PID
wait $SERVER_PID 2>/dev/null || true
rm -rf test_data

echo "✅ All tests passed!"
echo ""
echo "🎯 Quick Start Commands:"
echo "  make run-server     # Start single server"
echo "  make run-client     # Start interactive client"
echo "  make docker-up      # Start 3-node cluster"
echo "  make load-test      # Run performance test"
echo ""
echo "📚 For more information, see README.md"