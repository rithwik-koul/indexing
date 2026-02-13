# Metakv Connection Fix

## Problem

Tests were failing with errors like:
```
MetakvGet: Failed to fetch /indexing/info/versionToken: 
Get "/_metakv/indexing/info/versionToken": missing port in address
```

## Root Cause

The `metakv` package reads `CBAUTH_REVRPC_URL` environment variable during **package initialization** (before `TestMain()` runs). If this variable is not set before the test binary starts, metakv initializes with an empty/malformed URL.

### Code Flow:
1. Test binary starts
2. `metakv` package loaded → `initDefaultStore()` executes → reads `CBAUTH_REVRPC_URL` (line 80 in metakv.go)
3. `TestMain()` executes → calls `cbauth.InternalRetryDefaultInit()` (too late!)
4. Tests try to use metakv → connection failures due to malformed URL

### Where It's Configured:

**Go side** ([metakv.go](http://localhost/goproj/src/github.com/couchbase/cbauth/metakv/metakv.go#L75-L89)):
```go
func initDefaultStore() *store {
    authURL := os.Getenv("CBAUTH_REVRPC_URL")  // Reads at package init
    u, err := url.Parse(authURL)
    if err == nil {
        u.Path = "/_metakv"
        // ...
    }
    return &store{url: u, client: &c}
}
```

**Erlang side** ([ns_ports_setup.erl](http://localhost/ns_server/apps/ns_server/src/ns_ports_setup.erl#L234-L256)):
```erlang
build_cbauth_revrpc_url(Config, RPCServiceStr) ->
    RestPort = service_ports:get_port(rest_port, Config),
    User = mochiweb_util:quote_plus(ns_config_auth:get_user(special)),
    Password = mochiweb_util:quote_plus(
                 ns_config_auth:get_password(node(), Config, special)),
    misc:local_url(RestPort, RPCServiceStr, [{user_info, {User, Password}}]).
```

Constructs: `http://User:Password@127.0.0.1:9000/RPCService`

## Solution

### Option 1: Use the Test Runner Script (Recommended)

```bash
cd /Users/rithwik.koul/Desktop/Couchbase/Server
./goproj/src/github.com/couchbase/indexing/secondary/tests/functionaltests/run_tests.sh

# Run specific test:
./run_tests.sh -run TestBloomFilter_SingleFieldEquality -skipsetup

# Run all filter tests:
./run_tests.sh  # (runs all filter tests by default)
```

### Option 2: Manual Export

```bash
cd /Users/rithwik.koul/Desktop/Couchbase/Server

export CBAUTH_REVRPC_URL="http://Administrator:asdasd@127.0.0.1:9000/_cbauth"

export CGO_CFLAGS="-I${PWD}/sigar/include -I${PWD}/build/tlm/deps/zstd-cpp.exploded/include -I${PWD}/forestdb/include -I${PWD}/magma/include -I${PWD}/platform/include -I${PWD}/build/platform/include"
export CGO_LDFLAGS="-L${PWD}/install/lib -L${PWD}/build/sigar/src -L${PWD}/build/tlm/deps/zstd-cpp.exploded/lib -L${PWD}/build/forestdb -L${PWD}/build/magma -L${PWD}/build/platform -Wl,-rpath,${PWD}/install/lib"

cd goproj/src/github.com/couchbase/indexing/secondary/tests/functionaltests
go test -vet=off -v -timeout 120m -run "TestBloomFilter_SingleFieldEquality" -skipsetup
```

## Why `-skipsetup` Often Works

When running with `-skipsetup`, tests skip the `DropAllSecondaryIndexes()` call which heavily uses metakv. The cluster processes (indexer, etc.) already have `CBAUTH_REVRPC_URL` set in their environment, so they work fine - but the test binary itself still needs it for any metakv operations.

## Testing the Fix

```bash
# Start cluster
cd /Users/rithwik.koul/Desktop/Couchbase/Server
./ns_server/cluster_run --nodes=4 &
sleep 30  # Wait for cluster to be ready

# Run tests with the fix
./goproj/src/github.com/couchbase/indexing/secondary/tests/functionaltests/run_tests.sh -skipsetup
```
