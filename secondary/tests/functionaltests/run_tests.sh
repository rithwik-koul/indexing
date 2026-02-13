#!/bin/bash

# Test runner script that properly sets up environment for metakv connectivity
# Run from the functionaltests directory

set -e

# Get the absolute path to this script's directory
SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"

# From functionaltests, Server root is 9 directories up  
SERVER_ROOT="$( cd "$SCRIPT_DIR/../../../../../../../.." && pwd )"

echo "Script directory: $SCRIPT_DIR"
echo "Server root: $SERVER_ROOT"

# Verify we found the right directory
if [ ! -f "$SERVER_ROOT/ns_server/cluster_run" ]; then
    echo "ERROR: Cannot find ns_server/cluster_run in $SERVER_ROOT"
    echo "This script should be run from: goproj/src/github.com/couchbase/indexing/secondary/tests/functionaltests/"
    exit 1
fi

cd "$SERVER_ROOT"

# Set up CGO flags for compilation
export CGO_CFLAGS="-I${SERVER_ROOT}/sigar/include -I${SERVER_ROOT}/build/tlm/deps/zstd-cpp.exploded/include -I${SERVER_ROOT}/forestdb/include -I${SERVER_ROOT}/magma/include -I${SERVER_ROOT}/platform/include -I${SERVER_ROOT}/build/platform/include"
export CGO_LDFLAGS="-L${SERVER_ROOT}/install/lib -L${SERVER_ROOT}/build/sigar/src -L${SERVER_ROOT}/build/tlm/deps/zstd-cpp.exploded/lib -L${SERVER_ROOT}/build/forestdb -L${SERVER_ROOT}/build/magma -L${SERVER_ROOT}/build/platform -Wl,-rpath,${SERVER_ROOT}/install/lib"

# Set up GOPATH
export GOPATH="${SERVER_ROOT}/goproj"

# CRITICAL: Set CBAUTH_REVRPC_URL before running tests
# This must be set BEFORE the test binary starts, as metakv reads it during package initialization
export CBAUTH_REVRPC_URL="http://Administrator:asdasd@127.0.0.1:9000/_cbauth"

echo "CBAUTH_REVRPC_URL: $CBAUTH_REVRPC_URL"
echo ""

# Navigate to test directory
cd "$SCRIPT_DIR"

# Run tests with provided arguments
if [ $# -eq 0 ]; then
    echo "=== Running all filter tests with proper metakv configuration ==="
    go test -vet=off -v -timeout 120m -run "^Test.*Filter|^TestPerformance|^TestEdgeCase|^TestIntegration|^TestCompare"
else
    echo "=== Running tests: $@ ==="
    go test -vet=off -v -timeout 120m "$@"
fi
