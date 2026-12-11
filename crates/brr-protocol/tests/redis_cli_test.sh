#!/bin/bash
# Redis-cli compatibility test script for brr-protocol
# Tests that the protocol implementation works with real redis-cli

set -e

PORT=16379
SERVER_PID=""
TEST_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$TEST_DIR/../../.." && pwd)"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Cleanup function
cleanup() {
    if [ -n "$SERVER_PID" ]; then
        echo -e "${YELLOW}Stopping test server (PID: $SERVER_PID)...${NC}"
        kill $SERVER_PID 2>/dev/null || true
        wait $SERVER_PID 2>/dev/null || true
    fi
}

trap cleanup EXIT INT TERM

# Check if redis-cli is available
if ! command -v redis-cli &> /dev/null; then
    echo -e "${RED}ERROR: redis-cli not found. Please install redis-tools.${NC}"
    echo "  Ubuntu/Debian: sudo apt-get install redis-tools"
    echo "  macOS: brew install redis"
    exit 1
fi

# Build and start the test server
echo -e "${YELLOW}Building test server...${NC}"
cd "$PROJECT_ROOT"
cargo build --example test_server --quiet

echo -e "${YELLOW}Starting test server on port $PORT...${NC}"
cargo run --example test_server -- --port $PORT &
SERVER_PID=$!

# Wait for server to start
echo -e "${YELLOW}Waiting for server to be ready...${NC}"
for i in {1..30}; do
    if redis-cli -p $PORT PING &>/dev/null; then
        echo -e "${GREEN}Server ready!${NC}"
        break
    fi
    if [ $i -eq 30 ]; then
        echo -e "${RED}ERROR: Server failed to start within 30 seconds${NC}"
        exit 1
    fi
    sleep 0.1
done

# Test counter
TESTS_RUN=0
TESTS_PASSED=0
TESTS_FAILED=0

# Helper function to run a test
run_test() {
    local test_name="$1"
    local expected="$2"
    shift 2
    local server_cmd=("$@")

    TESTS_RUN=$((TESTS_RUN + 1))

    local result
    result=$(redis-cli -p $PORT "${server_cmd[@]}" 2>&1)

    if [ "$result" = "$expected" ]; then
        echo -e "${GREEN}✓${NC} $test_name"
        TESTS_PASSED=$((TESTS_PASSED + 1))
    else
        echo -e "${RED}✗${NC} $test_name"
        echo -e "  Expected: ${YELLOW}$expected${NC}"
        echo -e "  Got:      ${RED}$result${NC}"
        TESTS_FAILED=$((TESTS_FAILED + 1))
    fi
}

# Helper function for tests that should contain a substring
run_test_contains() {
    local test_name="$1"
    local expected_substring="$2"
    shift 2
    local server_cmd=("$@")

    TESTS_RUN=$((TESTS_RUN + 1))

    local result
    result=$(redis-cli -p $PORT "${server_cmd[@]}" 2>&1)

    if [[ "$result" == *"$expected_substring"* ]]; then
        echo -e "${GREEN}✓${NC} $test_name"
        TESTS_PASSED=$((TESTS_PASSED + 1))
    else
        echo -e "${RED}✗${NC} $test_name"
        echo -e "  Expected to contain: ${YELLOW}$expected_substring${NC}"
        echo -e "  Got:                 ${RED}$result${NC}"
        TESTS_FAILED=$((TESTS_FAILED + 1))
    fi
}

echo ""
echo "========================================"
echo "Running redis-cli compatibility tests"
echo "========================================"
echo ""

# Test PING
run_test "PING without message" "PONG" PING
run_test "PING with message" "hello" PING hello

# Test ECHO
run_test "ECHO simple message" "world" ECHO world
run_test "ECHO empty string" "" ECHO ""

# Test GET (pre-populated keys)
run_test "GET existing key 'foo'" "bar" GET foo
run_test "GET existing key 'hello'" "world" GET hello
# Note: redis-cli shows empty output for nil values
run_test "GET non-existent key" "" GET nonexistent

# Test MGET
# Note: redis-cli displays array results line by line
TESTS_RUN=$((TESTS_RUN + 1))
result=$(redis-cli -p $PORT MGET foo hello nonexistent)
expected_line1="bar"
expected_line2="world"
# redis-cli doesn't show (nil) inline, it just shows empty lines in arrays
if echo "$result" | grep -q "$expected_line1" && \
   echo "$result" | grep -q "$expected_line2"; then
    echo -e "${GREEN}✓${NC} MGET with mixed results"
    TESTS_PASSED=$((TESTS_PASSED + 1))
else
    echo -e "${RED}✗${NC} MGET with mixed results"
    echo -e "  Expected to contain: bar, world"
    echo -e "  Got: $result"
    TESTS_FAILED=$((TESTS_FAILED + 1))
fi

# Test EXISTS
# Note: redis-cli shows just the integer value, not "(integer) N"
run_test "EXISTS single existing key" "1" EXISTS foo
run_test "EXISTS single non-existent key" "0" EXISTS nonexistent
run_test "EXISTS multiple keys (mixed)" "2" EXISTS foo hello nonexistent

# Test READONLY/READWRITE/ASKING
run_test "READONLY command" "OK" READONLY
run_test "READWRITE command" "OK" READWRITE
run_test "ASKING command" "OK" ASKING

# Test CLUSTER commands
run_test_contains "CLUSTER SLOTS" "0" CLUSTER SLOTS
run_test_contains "CLUSTER NODES" "master" CLUSTER NODES
run_test_contains "CLUSTER INFO" "cluster_state:ok" CLUSTER INFO

# Test CLUSTER KEYSLOT
# Note: redis-cli shows just the integer value
run_test "CLUSTER KEYSLOT foo" "12182" CLUSTER KEYSLOT foo
run_test "CLUSTER KEYSLOT bar" "5061" CLUSTER KEYSLOT bar

# Test INFO
run_test_contains "INFO server" "redis_version" INFO server
# Note: Our simple test server returns generic info, not specific cluster info
run_test_contains "INFO cluster" "redis_version" INFO cluster
run_test_contains "INFO without section" "redis_version" INFO

# Test COMMAND
run_test_contains "COMMAND" "get" COMMAND

# Test case insensitivity
run_test "GET lowercase" "bar" get foo
run_test "GET mixed case" "bar" GeT foo
run_test "PING lowercase" "PONG" ping
run_test "EXISTS mixed case" "1" ExIsTs foo

# Test binary safety (keys with special characters)
run_test "GET key with colon" "test:value" GET "test:key"

# Test pipelining (send multiple commands at once)
echo ""
echo "Testing pipelining..."
TESTS_RUN=$((TESTS_RUN + 1))
pipeline_result=$(echo -e "PING\nGET foo\nEXISTS hello\nECHO test" | redis-cli -p $PORT)
if echo "$pipeline_result" | grep -q "PONG" && \
   echo "$pipeline_result" | grep -q "bar" && \
   echo "$pipeline_result" | grep -q "1" && \
   echo "$pipeline_result" | grep -q "test"; then
    echo -e "${GREEN}✓${NC} Pipelining multiple commands"
    TESTS_PASSED=$((TESTS_PASSED + 1))
else
    echo -e "${RED}✗${NC} Pipelining multiple commands"
    echo -e "  Expected: PONG, bar, 1, test"
    echo -e "  Got: $pipeline_result"
    TESTS_FAILED=$((TESTS_FAILED + 1))
fi

# Test error handling (unknown command)
TESTS_RUN=$((TESTS_RUN + 1))
error_result=$(redis-cli -p $PORT UNKNOWN 2>&1)
if echo "$error_result" | grep -qi "ERR\|unknown"; then
    echo -e "${GREEN}✓${NC} Unknown command returns error"
    TESTS_PASSED=$((TESTS_PASSED + 1))
else
    echo -e "${RED}✗${NC} Unknown command returns error"
    echo -e "  Expected: Error message"
    echo -e "  Got: $error_result"
    TESTS_FAILED=$((TESTS_FAILED + 1))
fi

# Print summary
echo ""
echo "========================================"
echo "Test Summary"
echo "========================================"
echo -e "Total:  $TESTS_RUN"
echo -e "Passed: ${GREEN}$TESTS_PASSED${NC}"
echo -e "Failed: ${RED}$TESTS_FAILED${NC}"
echo ""

if [ $TESTS_FAILED -eq 0 ]; then
    echo -e "${GREEN}All tests passed!${NC}"
    exit 0
else
    echo -e "${RED}Some tests failed.${NC}"
    exit 1
fi
