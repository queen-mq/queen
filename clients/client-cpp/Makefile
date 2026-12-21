# Queen C++ Client - Makefile
# Builds test suite and examples

CXX = g++
CXXFLAGS = -std=c++17 -Wall -Wextra -O2 -pthread

# Include paths: the header, and third_party/nlohmann/json.hpp beside it (used
# when the system has no nlohmann/json of its own).
INCLUDES = -I.

# Check for cpp-httplib installation
# Try Homebrew path first (macOS), then system paths
HTTPLIB_PATHS = /opt/homebrew/include \
                /usr/local/include \
                /usr/include
				
HTTPLIB_FOUND = $(foreach path,$(HTTPLIB_PATHS),$(wildcard $(path)/httplib.h))

ifneq ($(HTTPLIB_FOUND),)
    INCLUDES += -I$(dir $(firstword $(HTTPLIB_FOUND)))
    $(info Found cpp-httplib at: $(dir $(firstword $(HTTPLIB_FOUND))))
else
    $(warning cpp-httplib not found in system paths. Make sure it's installed or in current directory)
    $(warning Run: brew install cpp-httplib  (macOS))
    $(warning Or download: curl -o httplib.h https://raw.githubusercontent.com/yhirose/cpp-httplib/master/httplib.h)
endif

# Libraries
LIBS = -lpthread

# TLS (https:// URLs). On by default: the header turns on cpp-httplib's OpenSSL
# support itself. USE_SSL=0 builds without it (QUEEN_CLIENT_NO_TLS), and an
# https:// URL is then refused at construction.
USE_SSL ?= 1
ifeq ($(USE_SSL),1)
    
    # Detect OpenSSL installation
    OPENSSL_PREFIX := $(shell brew --prefix openssl 2>/dev/null)
    ifneq ($(OPENSSL_PREFIX),)
        INCLUDES += -I$(OPENSSL_PREFIX)/include
        LIBS += -L$(OPENSSL_PREFIX)/lib -lssl -lcrypto
        $(info SSL support enabled with OpenSSL at: $(OPENSSL_PREFIX))
    else
        LIBS += -lssl -lcrypto
        $(info SSL support enabled (using system OpenSSL))
    endif
else
    CXXFLAGS += -DQUEEN_CLIENT_NO_TLS
    $(info TLS disabled (QUEEN_CLIENT_NO_TLS): https:// URLs are refused)
endif

# zstd (optional): the push_compression and framed_pop client options need it,
# and the header takes it only when QUEEN_CLIENT_ZSTD is defined. Only the wire
# forms suite is built with it; without the library that suite still builds and
# runs, and skips what needs zstd. USE_ZSTD=0 leaves it out.
USE_ZSTD ?= 1
ZSTD_FLAGS =
ZSTD_LIBS =
ifeq ($(USE_ZSTD),1)
    ZSTD_PATHS = /opt/homebrew/include /usr/local/include /usr/include
    ZSTD_FOUND = $(foreach path,$(ZSTD_PATHS),$(wildcard $(path)/zstd.h))
    ifneq ($(ZSTD_FOUND),)
        ZSTD_DIR := $(patsubst %/include/,%,$(dir $(firstword $(ZSTD_FOUND))))
        ZSTD_FLAGS = -DQUEEN_CLIENT_ZSTD -I$(ZSTD_DIR)/include
        ZSTD_LIBS = -L$(ZSTD_DIR)/lib -lzstd
    endif
endif

# Targets
.PHONY: all test retry429 run-retry429 kvtimers run-kvtimers locks run-locks conflation run-conflation buffer run-buffer ephemeral run-ephemeral autopilot run-autopilot consumer run-consumer wireforms run-wireforms reads run-reads tokens run-tokens routing run-routing nsrouting run-nsrouting unit run-unit clean help

all: test

# Build test suite
test: bin/test_client
	@echo "Test suite built successfully!"
	@echo "Run with: ./bin/test_client [server_url]"
	@echo "Example: ./bin/test_client http://localhost:6632"

bin/test_client: test_client.cpp queen_client.hpp third_party/nlohmann/json.hpp
	@mkdir -p bin
	$(CXX) $(CXXFLAGS) $(INCLUDES) test_client.cpp -o bin/test_client $(LIBS)

# Build proxy contract test suite (bearer auth, 429 backoff, terminal 403).
# Self-contained: serves its own responses from an in-process httplib::Server,
# so it needs no broker.
retry429: bin/test_retry429
	@echo "Proxy contract test suite built successfully!"
	@echo "Run with: ./bin/test_retry429"

bin/test_retry429: test_retry429.cpp queen_client.hpp third_party/nlohmann/json.hpp
	@mkdir -p bin
	$(CXX) $(CXXFLAGS) $(INCLUDES) test_retry429.cpp -o bin/test_retry429 $(LIBS)

# Run proxy contract tests (no server required)
run-retry429: bin/test_retry429
	./bin/test_retry429

# Build the KV / timers wire-contract suite (PLAN_KV_TIMERS.md §5, §4, §6.3,
# §8.1/§8.3, §9.6). Like retry429 it serves its own responses in-process, so it
# needs no broker -- it asserts the exact JSON body, method and path the client
# puts on the wire, which is the only thing that catches a wrong wire shape
# before production.
kvtimers: bin/test_kv_timers
	@echo "KV/timers wire test suite built successfully!"
	@echo "Run with: ./bin/test_kv_timers"

bin/test_kv_timers: test_kv_timers.cpp queen_client.hpp third_party/nlohmann/json.hpp
	@mkdir -p bin
	$(CXX) $(CXXFLAGS) $(INCLUDES) test_kv_timers.cpp -o bin/test_kv_timers $(LIBS)

run-kvtimers: bin/test_kv_timers
	./bin/test_kv_timers

# Locks, semaphores, `check` and guard(lock): the exact request bodies and what
# the handle does with the answers, against an in-process httplib server. No
# broker needed; give the binary a server URL to run the live half as well.
locks: bin/test_locks
	@echo "Lock wire test suite built successfully!"
	@echo "Run with: ./bin/test_locks            (wire only)"
	@echo "      or: ./bin/test_locks <url>      (wire + a live broker)"

bin/test_locks: test_locks.cpp queen_client.hpp third_party/nlohmann/json.hpp
	@mkdir -p bin
	$(CXX) $(CXXFLAGS) $(INCLUDES) test_locks.cpp -o bin/test_locks $(LIBS)

run-locks: bin/test_locks
	./bin/test_locks

# Build the conflation wire-contract suite (PLAN_CONFLATION.md §4, §3.1). Also
# broker-free, and it has to be: the two things it pins -- that an old broker's
# missing "conflation":true echo raises instead of silently draining a backlog,
# and that a declaration conflict warns exactly ONCE per (queue, group) -- are
# both invisible to an end-to-end run against a live 1.1.0 broker, which can
# never produce the first response and cannot count the second.
conflation: bin/test_conflation
	@echo "Conflation wire test suite built successfully!"
	@echo "Run with: ./bin/test_conflation"

bin/test_conflation: test_conflation.cpp queen_client.hpp third_party/nlohmann/json.hpp
	@mkdir -p bin
	$(CXX) $(CXXFLAGS) $(INCLUDES) test_conflation.cpp -o bin/test_conflation $(LIBS)

run-conflation: bin/test_conflation
	./bin/test_conflation

# Build the buffer contract suite (the 1.0.6 discipline: blocking max_size
# backpressure, failed batches re-queued at the front and retried, loud flush
# deadlines). Also broker-free: it exercises the client against an in-process
# httplib::Server whose responder it controls, which is the only way to make a
# POST fail deterministically and then watch what the buffer does with the
# batch.
buffer: bin/test_buffer
	@echo "Buffer contract test suite built successfully!"
	@echo "Run with: ./bin/test_buffer"

bin/test_buffer: test_buffer.cpp queen_client.hpp third_party/nlohmann/json.hpp
	@mkdir -p bin
	$(CXX) $(CXXFLAGS) $(INCLUDES) test_buffer.cpp -o bin/test_buffer $(LIBS)

run-buffer: bin/test_buffer
	./bin/test_buffer

# Build the ephemeral-queues wire suite (EPHEMERAL_QUEUES.md §3.1, §4, §7.3).
# Broker-free like its siblings, and it has to be: the thing it pins hardest --
# that a 404 from a pre-1.1 broker OR from a proxy that fails closed on unknown
# API paths becomes ONE clear "upgrade" error, while the 404 a LIVE broker
# answers for a queue that is not there stays its own error -- cannot be
# produced by any run against a single broker.
ephemeral: bin/test_ephemeral
	@echo "Ephemeral wire test suite built successfully!"
	@echo "Run with: ./bin/test_ephemeral"

bin/test_ephemeral: test_ephemeral.cpp queen_client.hpp third_party/nlohmann/json.hpp
	@mkdir -p bin
	$(CXX) $(CXXFLAGS) $(INCLUDES) test_ephemeral.cpp -o bin/test_ephemeral $(LIBS)

run-ephemeral: bin/test_ephemeral
	./bin/test_ephemeral

# Build the pop autopilot wire suite. Broker-free like its siblings, and it has
# to be: what it pins -- that a delegated knob is OMITTED and a pinned one still
# travels, that an autopilot-off request is byte-identical to the pre-1.2 one,
# and that an echo this client does not understand never fails a pop -- is
# invisible against a live broker, which happily serves every one of those
# requests.
autopilot: bin/test_autopilot
	@echo "Pop autopilot wire test suite built successfully!"
	@echo "Run with: ./bin/test_autopilot"

bin/test_autopilot: test_autopilot.cpp queen_client.hpp third_party/nlohmann/json.hpp
	@mkdir -p bin
	$(CXX) $(CXXFLAGS) $(INCLUDES) test_autopilot.cpp -o bin/test_autopilot $(LIBS)

run-autopilot: bin/test_autopilot
	./bin/test_autopilot

# Build the consume path contract suite: what ack() and renew() report from the
# broker's 200 body, and what the consume loop sends and surfaces. Broker-free
# like its siblings: the requests a consumer must NOT send, and how many it
# sends, are only countable against a responder the test controls.
consumer: bin/test_consumer
	@echo "Consume path contract test suite built successfully!"
	@echo "Run with: ./bin/test_consumer"

bin/test_consumer: test_consumer.cpp queen_client.hpp third_party/nlohmann/json.hpp
	@mkdir -p bin
	$(CXX) $(CXXFLAGS) $(INCLUDES) test_consumer.cpp -o bin/test_consumer $(LIBS)

run-consumer: bin/test_consumer
	./bin/test_consumer

# Build the wire forms suite: the binary push body and the framed pop answer
# (ClientConfig::binary_push, push_compression, framed_pop). Broker-free like its
# siblings: what it pins -- that a client which sets none of the options sends
# the JSON requests every released broker knows, and that a framed pop hands a
# consumer exactly the messages of the JSON answer -- is about the bytes on the
# socket. Built with zstd when the library is there (see USE_ZSTD above).
wireforms: bin/test_wire_forms
	@echo "Wire forms test suite built successfully!"
	@echo "Run with: ./bin/test_wire_forms"

bin/test_wire_forms: test_wire_forms.cpp queen_client.hpp third_party/nlohmann/json.hpp
	@mkdir -p bin
	$(CXX) $(CXXFLAGS) $(ZSTD_FLAGS) $(INCLUDES) test_wire_forms.cpp -o bin/test_wire_forms $(LIBS) $(ZSTD_LIBS)

run-wireforms: bin/test_wire_forms
	./bin/test_wire_forms

# Build the reads-by-offset suite (QueueBuilder::fetch, changed_since). Broker-free
# against an in-process fake broker; with a URL it also runs against a live one.
reads: bin/test_reads
	@echo "Reads test suite built successfully!"
	@echo "Run with: ./bin/test_reads            (wire only)"
	@echo "      or: ./bin/test_reads <url>      (wire + a live broker)"

bin/test_reads: test_reads.cpp queen_client.hpp third_party/nlohmann/json.hpp
	@mkdir -p bin
	$(CXX) $(CXXFLAGS) $(INCLUDES) test_reads.cpp -o bin/test_reads $(LIBS)

run-reads: bin/test_reads
	./bin/test_reads

# Build the client tokens suite: ClientConfig::token_source (the token kept,
# fetched again near its exp and after a 401, one fetch at a time) and
# tokens().mint(). Broker-free like its siblings: how many times the function
# is called, and which token each try carried, are only countable against a
# responder the test controls.
tokens: bin/test_tokens
	@echo "Client tokens test suite built successfully!"
	@echo "Run with: ./bin/test_tokens"

bin/test_tokens: test_tokens.cpp queen_client.hpp third_party/nlohmann/json.hpp
	@mkdir -p bin
	$(CXX) $(CXXFLAGS) $(INCLUDES) test_tokens.cpp -o bin/test_tokens $(LIBS)

run-tokens: bin/test_tokens
	./bin/test_tokens

# Build the routing suite: message headers, filtered groups (where), reading
# queues (QueueConfig::from) and link in transactions. Broker-free like its
# siblings: what it pins -- the headers flag and block inside a frame, the
# same where on every pop of a group, the settings a reading queue's configure
# leaves out -- is about the bytes on the socket. Built with zstd when the
# library is there, for its framed cases (see USE_ZSTD above).
routing: bin/test_routing
	@echo "Routing wire test suite built successfully!"
	@echo "Run with: ./bin/test_routing"

bin/test_routing: test_routing.cpp queen_client.hpp third_party/nlohmann/json.hpp
	@mkdir -p bin
	$(CXX) $(CXXFLAGS) $(ZSTD_FLAGS) $(INCLUDES) test_routing.cpp -o bin/test_routing $(LIBS) $(ZSTD_LIBS)

run-routing: bin/test_routing
	./bin/test_routing

# Build the namespace routing suite (LoadBalancing::Namespace, RouteMap,
# NamespaceRouter, Admin namespace methods). Broker-free against an in-process
# multi-node cluster of httplib::Server instances.
nsrouting: bin/test_namespace_routing
	@echo "Namespace routing test suite built successfully!"
	@echo "Run with: ./bin/test_namespace_routing"

bin/test_namespace_routing: test_namespace_routing.cpp queen_client.hpp third_party/nlohmann/json.hpp
	@mkdir -p bin
	$(CXX) $(CXXFLAGS) $(INCLUDES) test_namespace_routing.cpp -o bin/test_namespace_routing $(LIBS)

run-nsrouting: bin/test_namespace_routing
	./bin/test_namespace_routing

# Every suite that needs no broker, in one command.
unit: retry429 kvtimers locks conflation buffer ephemeral autopilot consumer wireforms reads tokens routing nsrouting

run-unit: run-retry429 run-kvtimers run-locks run-conflation run-buffer run-ephemeral run-autopilot run-consumer run-wireforms run-reads run-tokens run-routing run-nsrouting

# Run tests (requires Queen server running)
run-test: bin/test_client
	@echo "========================================" 
	@echo "Running Queen C++ Client Tests"
	@echo "========================================"
	@echo "Note: Ensure Queen server is running on localhost:6632"
	@echo ""
	./bin/test_client

# Run tests with custom server URL
run-test-custom: bin/test_client
	@echo "Running tests against: $(SERVER_URL)"
	./bin/test_client $(SERVER_URL)

# Build basic example
example: bin/example_basic
	@echo "Example built successfully!"
	@echo "Run with: ./bin/example_basic"

bin/example_basic: example_basic.cpp queen_client.hpp third_party/nlohmann/json.hpp
	@mkdir -p bin
	$(CXX) $(CXXFLAGS) $(INCLUDES) example_basic.cpp -o bin/example_basic $(LIBS)
	@echo "✓ Example built in bin/example_basic"

examples: bin/example_basic

example_basic: bin/example_basic

# Clean build artifacts
clean:
	rm -f test_client example_basic  # Legacy locations
	rm -rf bin
	rm -f *.o
	@echo "Cleaned build artifacts"

# Help
help:
	@echo "Queen C++ Client - Makefile"
	@echo ""
	@echo "Targets:"
	@echo "  make              - Build test suite (default)"
	@echo "  make test         - Build test suite"
	@echo "  make run-test     - Build and run tests (server must be running)"
	@echo "  make retry429     - Build proxy contract tests (bearer/429/403)"
	@echo "  make run-retry429 - Build and run proxy contract tests (no server needed)"
	@echo "  make kvtimers     - Build KV/timer wire contract tests"
	@echo "  make run-kvtimers - Build and run KV/timer wire tests (no server needed)"
	@echo "  make locks        - Build lock/semaphore wire contract tests"
	@echo "  make run-locks    - Build and run lock wire tests (no server needed)"
	@echo "  make conflation   - Build conflation wire contract tests"
	@echo "  make run-conflation - Build and run conflation wire tests (no server needed)"
	@echo "  make buffer       - Build buffer contract tests (backpressure/lossless retry)"
	@echo "  make run-buffer   - Build and run buffer contract tests (no server needed)"
	@echo "  make ephemeral    - Build ephemeral-queue wire contract tests"
	@echo "  make run-ephemeral - Build and run ephemeral wire tests (no server needed)"
	@echo "  make autopilot    - Build pop autopilot wire contract tests"
	@echo "  make run-autopilot - Build and run pop autopilot wire tests (no server needed)"
	@echo "  make consumer     - Build consume path contract tests (ack/renew results, consume loop)"
	@echo "  make run-consumer - Build and run consume path contract tests (no server needed)"
	@echo "  make wireforms    - Build binary push / framed pop wire tests"
	@echo "  make run-wireforms - Build and run binary push / framed pop wire tests (no server needed)"
	@echo "  make reads        - Build fetch / changed_since tests (reads by offset)"
	@echo "  make run-reads    - Build and run fetch / changed_since wire tests (no server needed)"
	@echo "  make tokens       - Build client token tests (token_source refresh, tokens().mint())"
	@echo "  make run-tokens   - Build and run client token tests (no server needed)"
	@echo "  make routing      - Build headers / where / reading queue / link wire tests"
	@echo "  make run-routing  - Build and run the routing wire tests (no server needed)"
	@echo "  make nsrouting    - Build namespace routing tests (RouteMap, NamespaceRouter, Admin)"
	@echo "  make run-nsrouting - Build and run namespace routing tests (no server needed)"
	@echo "  make unit         - Build every suite that needs no broker"
	@echo "  make run-unit     - Build and run every suite that needs no broker"
	@echo "  make clean        - Remove build artifacts"
	@echo "  make help         - Show this help message"
	@echo ""
	@echo "Options:"
	@echo "  USE_SSL=1         - Enable SSL support (default: 1)"
	@echo "  USE_ZSTD=1        - Build the wire forms suite with zstd when it is installed (default: 1)"
	@echo "  SERVER_URL=...    - Custom server URL for tests"
	@echo ""
	@echo "Examples:"
	@echo "  make test"
	@echo "  make run-test"
	@echo "  make run-test SERVER_URL=http://my-server:6632"
	@echo "  make clean"
	@echo ""
	@echo "Dependencies:"
	@echo "  - C++17 compiler (g++ or clang++)"
	@echo "  - cpp-httplib (header-only HTTP client)"
	@echo "  - OpenSSL (for https://; USE_SSL=0 builds without it)"
	@echo "  - zstd (optional, for the push_compression and framed_pop options)"
	@echo ""
	@echo "Install cpp-httplib:"
	@echo "  macOS:   brew install cpp-httplib"
	@echo "  Manual:  curl -o httplib.h https://raw.githubusercontent.com/yhirose/cpp-httplib/v0.27.0/httplib.h"

