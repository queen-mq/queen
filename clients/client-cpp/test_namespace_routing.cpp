/**
 * Queen C++ Client - Namespace routing tests (LoadBalancing::Namespace)
 *
 * Self-contained against an in-process multi-node FakeCluster of
 * httplib::Server instances on ephemeral localhost ports. No external broker
 * is needed:
 *
 *   make run-nsrouting
 *
 * Pins every piece of the namespace-routing contract:
 *   - RouteMap parsing (version + routes required, subCluster alias preferred
 *     over group, 4096 groups, 4-digit lease tags, namespace_of_kv)
 *   - Lease-first precedence (including untagged lease winning over a tagged
 *     partition id after a move back to the tenant's default group)
 *   - Default sticky followers when load_balancing_strategy == "namespace"
 *     (members = true, followers = true, sticky = true), leader fallback when
 *     followers are suspected, and seed fallback when all members are suspected
 *   - Explicit leader mode (leader_only = true / members = false) across every
 *     call site: push, buffered push, pop, consume, discovery pop, ack,
 *     ack_all, renew, KV, locks, timers, transactions, fetch, changed_since
 *   - Case-insensitive header observation for both x-queen-sub-cluster* and
 *     x-queen-group* (leader follow, group mismatch, missing leader, no-op on
 *     matching map)
 *   - wrong_group refusal, periodic refresh, failover, suspect backoff,
 *     non-idempotent KV/lock writes without blind retry, members/followers/
 *     known_urls_only modes, Admin namespace methods, and clean shutdown.
 */

#include "queen_client.hpp"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include <fcntl.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

using namespace queen;
using json = nlohmann::json;

#define GREEN "\033[32m"
#define RED "\033[31m"
#define BLUE "\033[34m"
#define RESET "\033[0m"

static int failures = 0;

void check(bool condition, const std::string& what) {
    if (!condition) {
        ++failures;
        std::cout << RED << "    x " << what << RESET << std::endl;
    }
}

template <typename Fn>
void check_throws(Fn fn, const std::string& what) {
    try {
        fn();
        check(false, what + " (nothing was thrown)");
    } catch (const std::exception&) {
    }
}

void run_test(const std::string& name, std::function<void()> fn) {
    std::cout << BLUE << "Running: " << name << RESET << std::endl;
    const int before = failures;
    try {
        fn();
    } catch (const std::exception& e) {
        ++failures;
        std::cout << RED << "    x unexpected exception: " << e.what() << RESET << std::endl;
    }
    std::cout << (failures == before ? GREEN "PASS: " : RED "FAIL: ") << name << RESET << std::endl;
}

bool wait_for(std::function<bool()> pred, int timeout_millis = 3000) {
    const auto end = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_millis);
    while (std::chrono::steady_clock::now() < end) {
        if (pred()) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return pred();
}

// ============================================================================
// In-process fake cluster of N broker nodes
// ============================================================================

struct FakeGroup {
    int group = 0;
    uint64_t leader = 0;  // 0 = none known
    std::vector<uint64_t> members;
};

struct RecordedRequest {
    std::string method;
    std::string path;
    std::string body;
};

class FakeNode {
public:
    using Responder = std::function<void(const httplib::Request&, httplib::Response&)>;

    uint64_t id = 0;
    int port = 0;
    httplib::Server server;
    std::thread thread;

    mutable std::mutex mutex;
    std::vector<RecordedRequest> hits;
    Responder responder;

    FakeNode(uint64_t node_id, std::function<void(const httplib::Request&, httplib::Response&)> on_routes)
        : id(node_id) {
        auto dispatch = [this, on_routes](const httplib::Request& req, httplib::Response& res) {
            if (req.method == "GET" && req.path == ROUTES_PATH) {
                on_routes(req, res);
                return;
            }
            Responder fn;
            {
                std::lock_guard<std::mutex> lock(mutex);
                hits.push_back({req.method, req.path, req.body});
                fn = responder;
            }
            if (fn) {
                fn(req, res);
                return;
            }
            res.status = 200;
            res.set_content("{}", "application/json");
        };
        server.Get(".*", dispatch);
        server.Post(".*", dispatch);
        server.Put(".*", dispatch);
        server.Delete(".*", dispatch);
        port = server.bind_to_any_port("127.0.0.1");
        thread = std::thread([this]() { server.listen_after_bind(); });
        server.wait_until_ready();
    }

    ~FakeNode() {
        server.stop();
        if (thread.joinable()) thread.join();
    }

    std::string addr() const { return "127.0.0.1:" + std::to_string(port); }
    std::string url() const { return "http://" + addr(); }

    void set_responder(Responder fn) {
        std::lock_guard<std::mutex> lock(mutex);
        responder = std::move(fn);
    }

    std::vector<RecordedRequest> take_hits() {
        std::lock_guard<std::mutex> lock(mutex);
        std::vector<RecordedRequest> out = std::move(hits);
        hits.clear();
        return out;
    }
};

class FakeCluster {
public:
    std::map<uint64_t, std::unique_ptr<FakeNode>> nodes;
    mutable std::mutex mutex;
    std::string routes_body;  // empty -> 404 (broker without routing call)
    std::atomic<int64_t> route_reads{0};

    explicit FakeCluster(std::initializer_list<uint64_t> ids) {
        auto on_routes = [this](const httplib::Request&, httplib::Response& res) {
            route_reads.fetch_add(1);
            std::string body;
            {
                std::lock_guard<std::mutex> lock(mutex);
                body = routes_body;
            }
            if (body.empty()) {
                res.status = 404;
                res.set_content(R"({"error":"not found"})", "application/json");
                return;
            }
            res.status = 200;
            res.set_content(body, "application/json");
        };
        for (uint64_t id : ids) {
            nodes.emplace(id, std::make_unique<FakeNode>(id, on_routes));
        }
    }

    std::string url(uint64_t id) const { return nodes.at(id)->url(); }
    std::string addr(uint64_t id) const { return nodes.at(id)->addr(); }

    void set_map(const std::string& version, int def_group,
                 const std::map<std::string, int>& namespaces,
                 const std::map<std::string, std::string>& queues,
                 const std::vector<FakeGroup>& groups,
                 bool use_sub_cluster_key = false) {
        const char* gkey = use_sub_cluster_key ? "subCluster" : "group";
        json ns_arr = json::array();
        for (const auto& kv : namespaces) {
            ns_arr.push_back({{"namespace", kv.first}, {gkey, kv.second}});
        }
        json q_arr = json::array();
        for (const auto& kv : queues) {
            q_arr.push_back({{"queue", kv.first}, {"namespace", kv.second}});
        }
        json r_arr = json::array();
        for (const auto& g : groups) {
            json nd = json::array();
            for (uint64_t m : g.members) {
                nd.push_back({{"id", m}, {"address", addr(m)}, {"voter", true}});
            }
            json entry = {{gkey, g.group}, {"nodes", nd}};
            if (g.leader != 0) entry["leader"] = g.leader;
            else entry["leader"] = nullptr;
            r_arr.push_back(std::move(entry));
        }
        json doc = {
            {"version", version},
            {"namespaces", ns_arr},
            {"queues", q_arr},
            {"groups", {{"default", def_group}, {"tenantGroups", 1}}},
            {"routes", r_arr}
        };
        std::lock_guard<std::mutex> lock(mutex);
        routes_body = doc.dump();
    }

    // Default group 0 on [1 (leader), 2], billing in group 1 on [3, 4 (leader)],
    // queue "invoices" configured into billing.
    void set_billing_map(const std::string& version) {
        set_map(version, 0, {{"billing", 1}}, {{"invoices", "billing"}},
                {{0, 1, {1, 2}}, {1, 4, {3, 4}}});
    }

    void set_headers_responder(uint64_t id, const std::string& group_hdr, const std::string& gval,
                               const std::string& leader_hdr, const std::string& lval,
                               const std::string& body = "{}") {
        nodes.at(id)->set_responder([=](const httplib::Request&, httplib::Response& res) {
            if (!group_hdr.empty() && !gval.empty()) res.set_header(group_hdr, gval);
            if (!leader_hdr.empty() && !lval.empty()) res.set_header(leader_hdr, lval);
            res.status = 200;
            res.set_content(body, "application/json");
        });
    }

    void clear_hits() {
        for (auto& kv : nodes) kv.second->take_hits();
    }

    std::vector<RecordedRequest> took(uint64_t id) { return nodes.at(id)->take_hits(); }

    // The single node that received requests since clear_hits (0 if none or multiple).
    std::pair<uint64_t, std::vector<RecordedRequest>> who_took() {
        uint64_t who = 0;
        std::vector<RecordedRequest> all;
        for (auto& kv : nodes) {
            auto h = kv.second->take_hits();
            if (!h.empty()) {
                if (who != 0) {
                    all.insert(all.end(), h.begin(), h.end());
                    return {0, all};
                }
                who = kv.first;
                all = std::move(h);
            }
        }
        return {who, all};
    }
};

std::shared_ptr<NamespaceRouter> router_of(const Queen& q) {
    return q.get_http_client()->get_load_balancer()->namespace_router();
}

std::unique_ptr<Queen> make_ns_client(const std::vector<std::string>& urls,
                                      const NamespaceRoutingConfig& nr = NamespaceRoutingConfig(),
                                      bool use_string_strategy = false) {
    ClientConfig cfg;
    if (use_string_strategy) {
        cfg.load_balancing_strategy = "namespace";
    } else {
        cfg.load_balancing = LoadBalancing::Namespace;
    }
    cfg.namespace_routing = nr;
    cfg.retry_attempts = 2;
    cfg.retry_delay_millis = 1;
    cfg.enable_failover = true;
    cfg.timeout_millis = 5000;
    auto q = std::make_unique<Queen>(urls, cfg);
    // It sleeps until an answer names a sub-cluster, which most of these
    // nodes' answers do not.
    router_of(*q)->start();
    return q;
}

RouteHint queue_hint(const std::string& queue) {
    RouteHint hint;
    hint.queue = queue;
    return hint;
}

// Every one of `urls` has answered `q` and gets the requests of `queue`.
bool reaches(const Queen& q, const std::string& queue, const std::vector<std::string>& urls) {
    std::set<std::string> seen;
    return wait_for([&] {
        if (auto routed = router_of(q)->route(queue_hint(queue))) seen.insert(routed->url);
        return std::all_of(urls.begin(), urls.end(),
                           [&](const std::string& url) { return seen.count(url) > 0; });
    });
}

void push_invoices(Queen& q) {
    try {
        q.queue("invoices").partition("p").push(json{{"n", 1}});
    } catch (...) {
    }
}

// ============================================================================
// 1. RouteMap rules, 4096 groups, 4-digit leases, lease-first, subCluster alias
// ============================================================================

void test_route_map_rules_and_parsing() {
    // Partition IDs: 1 <= (pid >> 40) < 4096.
    struct PidCase { std::string pid; std::optional<int> want; };
    for (const auto& tc : std::vector<PidCase>{
             {"0", std::nullopt},
             {"1", std::nullopt},
             {"17", std::nullopt},
             {std::to_string((uint64_t{1} << 40) - 1), std::nullopt},
             {std::to_string(uint64_t{1} << 40), 1},
             {std::to_string((uint64_t{2} << 40) + 99), 2},
             {std::to_string((uint64_t{63} << 40) + 1), 63},
             {std::to_string(uint64_t{64} << 40), 64},
             {std::to_string((uint64_t{4095} << 40) + 1), 4095},
             {std::to_string(uint64_t{4096} << 40), std::nullopt},
             {"  " + std::to_string(uint64_t{1} << 40) + "  ", 1},
             {"", std::nullopt},
             {"x", std::nullopt},
             {"-1", std::nullopt},
             {"18446744073709551616", std::nullopt}}) {
        check(group_of_partition_id(tc.pid) == tc.want,
              "group_of_partition_id(" + tc.pid + ")");
    }

    // Lease IDs: g<1..4 digits>.<non-empty tail>, no leading 0, 1 <= g < 4096.
    struct LeaseCase { std::string lease; std::optional<int> want; };
    for (const auto& tc : std::vector<LeaseCase>{
             {"g1.abc", 1},
             {"g12.x", 12},
             {"g64.x", 64},
             {"g123.a.b", 123},
             {"g4095.uuid", 4095},
             {"g4096.x", std::nullopt},
             {"g10000.x", std::nullopt},
             {"abc", std::nullopt},
             {"g0.x", std::nullopt},
             {"g01.x", std::nullopt},
             {"g1.", std::nullopt},
             {"g.x", std::nullopt},
             {"G1.x", std::nullopt},
             {"gx.y", std::nullopt},
             {"g1", std::nullopt},
             {"", std::nullopt},
             {"1.x", std::nullopt}}) {
        check(group_of_lease(tc.lease) == tc.want,
              "group_of_lease(" + tc.lease + ")");
    }

    // KV namespaces -> Queen namespace.
    const std::vector<std::pair<std::string, std::string>> kv_cases = {
        {"billing", "billing"},
        {"queen-catalog", ""},
        {"queen-locks", ""},
        {"queen-cross", ""},
        {"queen-pg", ""},
        {"queen-feed", ""},
        {"queen-locks.billing", "billing"},
        {"queen-pg.billing", "billing"},
        {"queen-feed.billing", "billing"},
        {"queen-locks.", "queen-locks."},
        {"queen-pg.", "queen-pg."},
        {"queen-feed.", "queen-feed."},
    };
    for (const auto& tc : kv_cases) {
        check(namespace_of_kv(tc.first) == tc.second,
              "namespace_of_kv(" + tc.first + ") = '" + namespace_of_kv(tc.first) + "'");
    }

    // RouteMap::group_of: LEASE-FIRST precedence (Part 5 / 1e88ed8c7).
    RouteMap m;
    m.default_group = 0;
    m.namespaces = {{"billing", 1}, {"ledger", 2}};
    m.queues = {{"invoices", "billing"}};
    const std::string pid_g1 = std::to_string((uint64_t{1} << 40) + 5);

    // Tagged lease beats partition_id and queue.
    {
        RouteHint h;
        h.lease_id = "g2.lease";
        h.partition_id = pid_g1;
        h.queue = "invoices";
        check(m.group_of(h) == 2, "tagged lease beats partition_id");
    }
    // Untagged lease goes to default_group even when partition_id carries group 1!
    {
        RouteHint h;
        h.lease_id = "untagged-lease";
        h.partition_id = pid_g1;
        h.queue = "invoices";
        check(m.group_of(h) == 0,
              "untagged lease goes to default_group, NOT partition_id's group");
    }
    // Non-zero default_group with untagged lease.
    {
        RouteMap m2 = m;
        m2.default_group = 3;
        check(m2.group_of(RouteHint::for_ack("untagged", pid_g1)) == 3,
              "untagged lease uses non-zero default_group");
    }
    // Empty lease falls through to partition_id, which beats queue.
    {
        RouteHint h;
        h.partition_id = pid_g1;
        h.queue = "orders";
        check(m.group_of(h) == 1, "partition_id beats queue when lease is empty");
    }
    // Below-range partition_id goes to default_group even if queue is in billing.
    {
        RouteHint h;
        h.partition_id = "17";
        h.queue = "invoices";
        check(m.group_of(h) == 0, "below-range partition_id goes to default_group");
    }
    check(m.group_of(RouteHint::for_queue("invoices")) == 1, "configured queue routes to its group");
    check(m.group_of(RouteHint::for_queue("billing.x")) == 0, "queue name prefix never determines group");
    check(m.group_of(RouteHint::for_namespace("billing")) == 1, "placed namespace");
    check(m.group_of(RouteHint::for_namespace("shop")) == 0, "unplaced namespace");
    check(m.group_of(RouteHint::for_kv_namespace("queen-locks.billing")) == 1, "scoped lock kv ns");
    check(m.group_of(RouteHint::for_kv_namespace("queen-pg.billing")) == 1, "scoped pg kv ns");
    check(m.group_of(RouteHint::for_kv_namespace("queen-feed.billing")) == 1, "scoped feed kv ns");
    check(m.group_of(RouteHint::for_kv_namespace("queen-locks")) == 0, "default lock kv ns");
    check(m.group_of(RouteHint::for_kv_namespace("queen-pg")) == 0, "default pg kv ns");
    check(m.group_of(RouteHint::for_kv_namespace("queen-feed")) == 0, "default feed kv ns");
    check(m.group_of(RouteHint{}) == 0, "empty hint goes to default_group");

    // RouteMap::parse validation and subCluster alias.
    check_throws([] { RouteMap::parse(R"({"namespaces":[],"queues":[],"groups":{"default":0}})"); },
                 "missing version and routes throws");
    check_throws([] { RouteMap::parse(R"({"version":"","routes":[]})"); },
                 "empty version throws");
    check_throws([] { RouteMap::parse(R"({"version":"v1","routes":null})"); },
                 "null routes throws");
    check_throws([] { RouteMap::parse("not json"); }, "invalid JSON throws");

    // subCluster alias accepted and preferred over group when both present.
    RouteMap sc = RouteMap::parse(R"({
        "version": "v-sc",
        "namespaces": [
            {"namespace": "billing", "subCluster": 7},
            {"namespace": "both", "group": 2, "subCluster": 9},
            {"namespace": "legacy", "group": 4}
        ],
        "queues": null,
        "groups": {"default": 0},
        "routes": [
            {"subCluster": 7, "leader": 42, "nodes": [{"id": 42, "address": "h1:6632", "voter": true}]},
            {"group": 2, "subCluster": 9, "leader": null, "nodes": [{"id": 99, "address": "h2:6632", "voter": false}]}
        ]
    })");
    check(sc.version == "v-sc", "subCluster map version");
    check(sc.namespaces["billing"] == 7, "subCluster on namespace");
    check(sc.namespaces["both"] == 9, "subCluster preferred over group on namespace");
    check(sc.namespaces["legacy"] == 4, "group fallback on namespace");
    check(sc.groups.count(7) == 1 && sc.groups[7].leader == 42 && sc.groups[7].nodes.size() == 1,
          "subCluster on route");
    check(sc.groups.count(9) == 1 && !sc.groups[9].has_leader() && sc.groups.count(2) == 0,
          "subCluster preferred over group on route, null leader handled");
}

// ============================================================================
// 2. Default sticky followers when load_balancing_strategy == "namespace"
// ============================================================================

void test_default_sticky_followers_and_fallback() {
    // 5 nodes:
    //   group 0 (default): leader 1, followers [2, 5]
    //   group 1 (billing): leader 4, follower [3]
    //   group 2 (solo):    leader 5, no followers
    FakeCluster c{1, 2, 3, 4, 5};
    c.set_map("v1", 0, {{"billing", 1}, {"solo", 2}},
              {{"invoices", "billing"}, {"solo-q", "solo"}},
              {{0, 1, {1, 2, 5}}, {1, 4, {3, 4}}, {2, 5, {5}}});

    // Default NamespaceRoutingConfig with string strategy "namespace".
    auto q = make_ns_client({c.url(1)}, NamespaceRoutingConfig{}, /*use_string_strategy=*/true);
    check(reaches(*q, "invoices", {c.url(3)}), "invoices routed to 3");
    check(reaches(*q, "solo-q", {c.url(5)}), "solo-q routed to 5");
    check(wait_for([&] { return router_of(*q)->route(queue_hint("orders")).has_value(); }),
          "orders routed");
    c.clear_hits();

    // Group 1 has 1 follower (node 3): all 6 pushes go to follower 3, 0 to leader 4.
    for (int i = 0; i < 6; ++i) push_invoices(*q);
    check(c.took(3).size() == 6 && c.took(4).empty(),
          "default sticky followers: billing goes to follower 3, never leader 4");

    // Group 0 has 2 followers (2 and 5): all 6 pushes stick to ONE follower, 0 to leader 1.
    c.clear_hits();
    for (int i = 0; i < 6; ++i) q.get()->queue("orders").push(json{{"n", i}});
    const size_t n1 = c.took(1).size();
    const size_t n2 = c.took(2).size();
    const size_t n5 = c.took(5).size();
    check(n1 == 0 && n2 + n5 == 6 && (n2 == 0 || n5 == 0),
          "default sticky followers: default group sticks to one follower (" +
              std::to_string(n1) + "," + std::to_string(n2) + "," + std::to_string(n5) + ")");

    // Single-node group (no followers): routes to its lone member (leader 5).
    c.clear_hits();
    q->queue("solo-q").push(json{{"n", 1}});
    check(c.who_took().first == 5, "single-node group routes to leader when no followers exist");

    // Explicit seed picks deterministically among followers.
    NamespaceRoutingConfig seeded0;
    seeded0.seed = 2;  // 2 % 2 == 0 -> first follower (node 2)
    seeded0.refresh_millis = 60000;
    auto qs0 = make_ns_client({c.url(1)}, seeded0);
    check(reaches(*qs0, "orders", {c.url(2)}), "qs0 routed to 2");
    c.clear_hits();
    qs0->queue("orders").push(json{{"a", 1}});
    check(c.who_took().first == 2, "seed=2 picks followers[0] (node 2)");

    NamespaceRoutingConfig seeded1;
    seeded1.seed = 1;  // 1 % 2 == 1 -> second follower (node 5)
    seeded1.refresh_millis = 60000;
    auto qs1 = make_ns_client({c.url(1)}, seeded1);
    check(reaches(*qs1, "orders", {c.url(5)}), "qs1 routed to 5");
    c.clear_hits();
    qs1->queue("orders").push(json{{"a", 1}});
    check(c.who_took().first == 5, "seed=1 picks followers[1] (node 5)");

    // All followers suspected -> falls back to non-suspected member (leader 4).
    // All members suspected -> falls back to configured seed (node 1).
    router_of(*q)->failed(c.url(3));
    check(reaches(*q, "invoices", {c.url(4)}), "invoices routed to 4");
    c.clear_hits();
    push_invoices(*q);
    check(c.who_took().first == 4,
          "when all followers are suspected, falls back to non-suspected member (leader 4)");

    router_of(*q)->failed(c.url(4));
    c.clear_hits();
    push_invoices(*q);
    check(c.who_took().first == 1,
          "when all members are suspected, falls back to configured seed URL (node 1)");
}

// ============================================================================
// 3. Explicit leader mode across ALL call sites
// ============================================================================

void test_all_call_sites_in_leader_mode() {
    FakeCluster c{1, 2, 3, 4};
    c.set_billing_map("v1");

    // Customize responses so callers expecting structured JSON succeed cleanly.
    auto smart_answer = [](const httplib::Request& req, httplib::Response& res) {
        res.status = 200;
        if (req.path == "/api/v1/push") {
            res.set_content(R"([{"status":"queued","messageId":"m1","transactionId":"t1"}])",
                            "application/json");
        } else if (req.path.rfind("/api/v1/pop", 0) == 0) {
            res.set_content(
                R"({"messages":[{"transactionId":"t1","partitionId":"1099511627781","leaseId":"g1.l","queue":"invoices","partition":"p","data":{"x":1}}]})",
                "application/json");
        } else if (req.path == "/api/v1/ack") {
            res.set_content(R"([{"success":true}])", "application/json");
        } else if (req.path == "/api/v1/ack/batch") {
            res.set_content(R"([{"success":true},{"success":true}])", "application/json");
        } else if (req.path.rfind("/api/v1/lease/", 0) == 0) {
            res.set_content(R"({"success":true,"leaseId":"g1.l"})", "application/json");
        } else if (req.path == "/api/v1/kv") {
            res.set_content(R"({"results":[{"index":0,"op":"get","found":false}]})",
                            "application/json");
        } else if (req.path == "/api/v1/locks") {
            json body = json::parse(req.body);
            std::string op = body["operations"][0].value("op", "");
            std::string ns = body["operations"][0].value("namespace", "");
            std::string kv_ns = lock_kv_namespace(ns);
            if (op == "acquire") {
                json guard = {{"op", "check"}, {"ns", kv_ns}, {"key", "inv#0"},
                              {"expect", 10}, {"required", true}};
                json out = {{"results", json::array({{
                    {"index", 0}, {"op", "acquire"}, {"name", "inv"}, {"acquired", true},
                    {"slot", 0}, {"token", 10}, {"owner", "w"}, {"guard", guard}
                }})}};
                res.set_content(out.dump(), "application/json");
            } else if (op == "renew") {
                json guard = {{"op", "check"}, {"ns", kv_ns}, {"key", "inv#0"},
                              {"expect", 11}, {"required", true}};
                json out = {{"results", json::array({{
                    {"index", 0}, {"op", "renew"}, {"name", "inv"}, {"renewed", true},
                    {"slot", 0}, {"token", 11}, {"guard", guard}
                }})}};
                res.set_content(out.dump(), "application/json");
            } else if (op == "release") {
                res.set_content(R"({"results":[{"index":0,"op":"release","name":"inv","released":true,"slot":0}]})",
                                "application/json");
            } else {
                res.set_content(R"({"results":[{"index":0,"op":"get","name":"inv","held":false,"holders":[]}]})",
                                "application/json");
            }
        } else if (req.path == "/api/v1/timers") {
            res.set_content(R"({"results":[{"ok":true,"status":"scheduled","queue":"invoices","timerKey":"t1"}]})",
                            "application/json");
        } else if (req.path == "/api/v1/transaction") {
            res.set_content(R"({"transactionId":"tx1","success":true,"results":[]})",
                            "application/json");
        } else if (req.path == "/api/v1/fetch") {
            res.set_content(R"({"entries":[{"partition":"p","highWatermark":0,"logStartOffset":0,"records":[]}]})",
                            "application/json");
        } else if (req.path == "/api/v1/partitions/changed") {
            res.set_content(R"({"safeTime":"2026-12-20T00:00:00.000000Z","entries":[{"partitions":[]}]})",
                            "application/json");
        } else {
            res.set_content("{}", "application/json");
        }
    };
    for (auto& kv : c.nodes) kv.second->set_responder(smart_answer);

    // Client only knows node 2 (a follower of the default group); leader_only routes to leaders 1 and 4.
    NamespaceRoutingConfig nr;
    nr.leader_only = true;
    nr.refresh_millis = 60000;
    auto q = make_ns_client({c.url(2)}, nr);
    check(reaches(*q, "invoices", {c.url(4)}), "invoices routed to 4");
    check(reaches(*q, "orders", {c.url(1)}), "orders routed to 1");

    const std::string g1_pid = std::to_string((uint64_t{1} << 40) + 5);

    struct Case {
        std::string what;
        std::function<void()> call;
        uint64_t want;
    };
    std::vector<Case> cases = {
        {"push billing queue", [&] { q->queue("invoices").partition("p").push(json{{"n", 1}}); }, 4},
        {"push default queue", [&] { q->queue("orders").push(json{{"n", 1}}); }, 1},
        {"push queue named billing.x (unconfigured)", [&] { q->queue("billing.x").push(json{{"n", 1}}); }, 1},
        {"buffered push billing queue", [&] {
            BufferOptions bo;
            bo.message_count = 1;
            bo.time_millis = 50;
            q->queue("invoices").partition("buf").buffer(bo).push(json{{"n", 1}});
            q->queue("invoices").partition("buf").flush_buffer(2000);
        }, 4},
        {"pop billing queue", [&] { q->queue("invoices").batch(1).wait(false).pop(); }, 4},
        {"discovery pop billing namespace", [&] { q->queue("").namespace_name("billing").batch(1).wait(false).pop(); }, 4},
        {"consume billing queue (pop + ack)", [&] {
            q->queue("invoices").batch(1).wait(false).limit(1).consume([](const Message&) {});
        }, 4},
        {"ack with g1 lease + g1 pid", [&] {
            Message m; m.transaction_id = "t"; m.partition_id = g1_pid; m.lease_id = "g1.l";
            q->ack(m);
        }, 4},
        {"ack with untagged lease + g1 pid (lease-first -> default)", [&] {
            Message m; m.transaction_id = "t"; m.partition_id = g1_pid; m.lease_id = "untagged";
            q->ack(m);
        }, 1},
        {"ack with empty lease + g1 pid (falls through to pid)", [&] {
            Message m; m.transaction_id = "t"; m.partition_id = g1_pid;
            q->ack(m);
        }, 4},
        {"ack default group", [&] {
            Message m; m.transaction_id = "t"; m.partition_id = "17"; m.lease_id = "l";
            q->ack(m);
        }, 1},
        {"batch ack in group 1", [&] {
            Message a; a.transaction_id = "a"; a.partition_id = g1_pid; a.lease_id = "g1.l";
            Message b; b.transaction_id = "b"; b.partition_id = g1_pid; b.lease_id = "g1.l";
            q->ack_all({a, b});
        }, 4},
        {"renew g1 lease", [&] { q->renew("g1.lease"); }, 4},
        {"renew untagged lease", [&] { q->renew("lease"); }, 1},
        {"admin renew_lease g1", [&] { q->admin().renew_lease("g1.lease", 30); }, 4},
        {"KV get billing", [&] { q->kv("billing").get("k"); }, 4},
        {"KV get queen-locks.billing", [&] { q->kv("queen-locks.billing").get("k"); }, 4},
        {"KV get queen-pg.billing", [&] { q->kv("queen-pg.billing").get("k"); }, 4},
        {"KV get queen-feed.billing", [&] { q->kv("queen-feed.billing").get("k"); }, 4},
        {"KV get shop (default)", [&] { q->kv("shop").get("k"); }, 1},
        {"locks get_in billing", [&] { q->locks().get_in("billing", "inv"); }, 4},
        {"locks get default", [&] { q->locks().get("daily"); }, 1},
        {"Lock handle in billing (acquire/renew/release)", [&] {
            LockOptions lo; lo.ns = "billing"; lo.owner = "w"; lo.auto_renew = false;
            Lock lk = q->lock("inv", 30, lo);
            lk.acquire();
            lk.renew();
            lk.release();
        }, 4},
        {"timers schedule billing queue", [&] {
            TimerSchedule ts; ts.queue = "invoices"; ts.timer_key = "t1"; ts.delay_millis = 1000; ts.payload = json{{"a", 1}};
            q->timers().schedule(ts);
        }, 4},
        {"timers peek billing queue", [&] { q->timers().peek("invoices", "t1"); }, 4},
        {"timers list billing queue", [&] { q->timers().list("invoices"); }, 4},
        {"timers cancel billing queue", [&] { q->timers().cancel("invoices", "t1"); }, 4},
        {"timers peek default queue", [&] { q->timers().peek("orders", "t1"); }, 1},
        {"tx push billing queue", [&] {
            q->transaction().queue("invoices").push(json{{"n", 1}}).commit();
        }, 4},
        {"tx ack g1 lease", [&] {
            Message m; m.transaction_id = "t"; m.partition_id = g1_pid; m.lease_id = "g1.l";
            q->transaction().ack(m).commit();
        }, 4},
        {"tx ack untagged lease on g1 pid (lease-first -> default)", [&] {
            Message m; m.transaction_id = "t"; m.partition_id = g1_pid; m.lease_id = "plain";
            q->transaction().ack(m).commit();
        }, 1},
        {"tx kv-only billing", [&] {
            q->transaction().kv("billing").put("k", 1, KvTtl::forever()).commit();
        }, 4},
        {"tx guarded by billing lock (queen-locks.billing)", [&] {
            LockOptions lo; lo.ns = "billing"; lo.owner = "w"; lo.auto_renew = false;
            Lock lk = q->lock("inv", 30, lo);
            lk.acquire();
            c.clear_hits();
            q->transaction().guard(lk).kv("billing").put("k", 2, KvTtl::forever()).commit();
        }, 4},
        {"tx timer-only billing queue", [&] {
            TimerSchedule ts; ts.queue = "invoices"; ts.timer_key = "t1"; ts.delay_millis = 1000; ts.payload = json{{"a", 1}};
            q->transaction().timers().schedule(ts).commit();
        }, 4},
        {"fetch billing queue", [&] { q->queue("invoices").fetch({"p"}); }, 4},
        {"changed_since billing queue", [&] { q->queue("invoices").changed_since(); }, 4},
        {"fetch default queue", [&] { q->queue("orders").fetch({"p"}); }, 1},
    };

    for (const auto& tc : cases) {
        c.clear_hits();
        tc.call();
        auto res = c.who_took();
        check(res.first == tc.want,
              tc.what + ": reached node " + std::to_string(res.first) + ", want " +
                  std::to_string(tc.want));
    }

    // Also verify members = false directly (without leader_only) routes to leader.
    NamespaceRoutingConfig mfalse;
    mfalse.members = false;
    mfalse.refresh_millis = 60000;
    auto q2 = make_ns_client({c.url(2)}, mfalse);
    check(reaches(*q2, "invoices", {c.url(4)}), "q2 routed to 4");
    c.clear_hits();
    q2->queue("invoices").push(json{{"n", 1}});
    check(c.who_took().first == 4, "members=false routes to leader 4");
}

// ============================================================================
// 4. Header observation: x-queen-sub-cluster* and x-queen-group* (case-insensitive)
// ============================================================================

void test_header_observation() {
    FakeCluster c{1, 2, 3, 4};
    // Node 3 led before, so it has answered this client already.
    c.set_map("v0", 0, {{"billing", 1}}, {{"invoices", "billing"}},
              {{0, 1, {1, 2}}, {1, 3, {3, 4}}});
    NamespaceRoutingConfig nr;
    nr.leader_only = true;
    nr.refresh_millis = 60000;
    nr.min_refresh_gap_millis = 1;
    auto q = make_ns_client({c.url(1)}, nr);
    check(reaches(*q, "invoices", {c.url(3)}), "invoices routed to 3");
    c.set_billing_map("v1");
    router_of(*q)->refresh();
    check(reaches(*q, "invoices", {c.url(4)}), "invoices routed to 4");

    // 4a. Legacy x-queen-group / x-queen-group-leader failover (mixed case!).
    const int64_t reads_before = c.route_reads.load();
    c.set_headers_responder(4, "X-Queen-Group", "1", "X-Queen-Group-Leader", "3");
    c.clear_hits();
    push_invoices(*q);
    check(c.who_took().first == 4, "first push went to old leader 4");
    push_invoices(*q);
    check(c.who_took().first == 3, "after header named node 3, next push goes straight to node 3");
    check(wait_for([&] { return c.route_reads.load() > reads_before; }),
          "leader change triggered map refresh");

    // 4b. Matching headers trigger zero extra map reads.
    c.set_headers_responder(4, "x-queen-sub-cluster", "1", "x-queen-sub-cluster-leader", "4");
    c.set_billing_map("v1");
    check(wait_for([&] {
        c.clear_hits();
        push_invoices(*q);
        return c.who_took().first == 4;
    }), "leader returned to 4");
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    const int64_t settled = c.route_reads.load();
    for (int i = 0; i < 5; ++i) push_invoices(*q);
    std::this_thread::sleep_for(std::chrono::milliseconds(60));
    check(c.route_reads.load() == settled,
          "matching headers caused " + std::to_string(c.route_reads.load() - settled) + " extra reads");

    // 4c. x-queen-sub-cluster* takes precedence over x-queen-group* when both present.
    const int64_t reads_sc = c.route_reads.load();
    c.nodes.at(4)->set_responder([](const httplib::Request&, httplib::Response& res) {
        res.set_header("X-Queen-Sub-Cluster", "1");
        res.set_header("X-Queen-Sub-Cluster-Leader", "3");
        res.set_header("x-queen-group", "1");
        res.set_header("x-queen-group-leader", "4");
        res.status = 200;
        res.set_content("{}", "application/json");
    });
    c.clear_hits();
    push_invoices(*q);
    check(c.who_took().first == 4, "sent to 4");
    push_invoices(*q);
    check(c.who_took().first == 3, "x-queen-sub-cluster-leader (3) preferred over x-queen-group-leader (4)");
    check(wait_for([&] { return c.route_reads.load() > reads_sc; }),
          "sub-cluster leader change triggered refresh");

    // 4d. Group mismatch triggers map refresh and picks up v2.
    c.set_headers_responder(4, "x-queen-sub-cluster", "0", "x-queen-sub-cluster-leader", "1");
    c.set_map("v2", 0, {{"billing", 1}}, {},
              {{0, 1, {1, 2}}, {1, 4, {3, 4}}});
    // Wait until leader returns to 4 or push triggers v2 load directly.
    c.set_headers_responder(3, "x-queen-sub-cluster", "0", "x-queen-sub-cluster-leader", "1");
    const int64_t reads_mis = c.route_reads.load();
    push_invoices(*q);
    check(wait_for([&] { return c.route_reads.load() > reads_mis; }), "group mismatch refreshed map");
    check(wait_for([&] { return router_of(*q)->map()->version == "v2"; }), "loaded v2");
    c.clear_hits();
    push_invoices(*q);
    check(c.who_took().first == 1, "after v2, invoices routes to default group leader 1");

    // 4e. Missing leader header triggers map refresh.
    c.set_billing_map("v3");
    router_of(*q)->refresh();
    c.set_headers_responder(4, "x-queen-group", "1", "", "");
    const int64_t reads_noleader = c.route_reads.load();
    push_invoices(*q);
    check(wait_for([&] { return c.route_reads.load() > reads_noleader; }),
          "missing leader header triggered refresh");
}

// ============================================================================
// 5. wrong_group refusal, periodic refresh, failover, suspect backoff, no_failover_retry
// ============================================================================

void test_wrong_group_periodic_and_failover() {
    // 5a. wrong_group 400 triggers refresh without retrying or suspecting the node.
    {
        FakeCluster c{1, 2, 3, 4};
        c.set_billing_map("v1");
        NamespaceRoutingConfig nr;
        nr.leader_only = true;
        nr.refresh_millis = 60000;
        nr.min_refresh_gap_millis = 1;
        auto q = make_ns_client({c.url(1)}, nr);
        check(reaches(*q, "invoices", {c.url(4)}), "invoices routed to 4");
        const int64_t reads_before = c.route_reads.load();

        c.nodes.at(4)->set_responder([](const httplib::Request&, httplib::Response& res) {
            res.status = 400;
            res.set_content(
                R"({"error":"wrong_group: not in this raft group; group=0 placed=0","code":"wrong_group"})",
                "application/json");
        });
        c.clear_hits();
        bool threw_400 = false;
        try {
            q->queue("invoices").push(json{{"n", 1}});
        } catch (const HttpError& e) {
            threw_400 = (e.status_code() == 400 && e.code() == "wrong_group");
        }
        check(threw_400, "wrong_group surfaced as HttpError 400");
        check(c.took(4).size() == 1 && c.took(1).empty(), "wrong_group is not retried or failed over");
        check(wait_for([&] { return c.route_reads.load() > reads_before; }),
              "wrong_group triggered map refresh");
    }

    // 5b. Periodic refresh picks up leader move with no traffic.
    {
        FakeCluster c{1, 2, 3, 4};
        c.set_billing_map("v1");
        NamespaceRoutingConfig nr;
        nr.leader_only = true;
        nr.refresh_millis = 35;
        auto q = make_ns_client({c.url(1)}, nr);
        check(wait_for([&] { return router_of(*q)->map() != nullptr; }), "v1 loaded");
        c.set_map("v2", 0, {{"billing", 1}}, {{"invoices", "billing"}},
                  {{0, 1, {1, 2}}, {1, 3, {3, 4}}});
        check(wait_for([&] { return router_of(*q)->map()->version == "v2"; }), "v2 loaded periodically");
        check(reaches(*q, "invoices", {c.url(3)}), "invoices routed to 3");
        c.clear_hits();
        push_invoices(*q);
        check(c.who_took().first == 3, "periodic refresh routed to new leader 3");
    }

    // 5c. Broker without routing call (404): the configured URLs, as with affinity.
    {
        FakeCluster c{1, 2};
        NamespaceRoutingConfig nr;
        nr.refresh_millis = 60000;
        auto q = make_ns_client({c.url(1), c.url(2)}, nr);
        check(wait_for([&] { return c.route_reads.load() > 0; }), "attempted route read");
        ClientConfig affinity;
        affinity.load_balancing = LoadBalancing::Affinity;
        Queen by_affinity({c.url(1), c.url(2)}, affinity);
        c.clear_hits();
        std::set<uint64_t> used;
        for (int i = 0; i < 20; ++i) {
            const std::string queue = "invoices-" + std::to_string(i);
            q->queue(queue).batch(1).wait(false).pop();
            const uint64_t who = c.who_took().first;
            by_affinity.queue(queue).batch(1).wait(false).pop();
            check(who == c.who_took().first, queue + " goes where affinity sends it");
            used.insert(who);
        }
        check(used == std::set<uint64_t>{1, 2}, "both configured URLs are used");
    }

    // 5d. Routed node fails (503) -> retries on configured seed, skips leader while suspect,
    // returns to leader after suspect_millis.
    {
        FakeCluster c{1, 2, 3, 4};
        c.set_billing_map("v1");
        c.nodes.at(1)->set_responder([](const httplib::Request&, httplib::Response& res) {
            res.status = 200;
            res.set_content(R"([{"status":"queued","messageId":"m1","transactionId":"t1"}])",
                            "application/json");
        });
        c.nodes.at(4)->set_responder([](const httplib::Request&, httplib::Response& res) {
            res.status = 503;
            res.set_content(R"({"error":"unavailable"})", "application/json");
        });
        NamespaceRoutingConfig nr;
        nr.leader_only = true;
        nr.refresh_millis = 60000;
        nr.suspect_millis = 250;
        auto q = make_ns_client({c.url(1)}, nr);
        check(reaches(*q, "invoices", {c.url(4)}), "invoices routed to 4");

        c.clear_hits();
        auto res = q->queue("invoices").partition("p").push(json{{"n", 1}});
        check(res.size() == 1 && res[0].status == PushStatus::Queued, "push succeeded via failover");
        check(c.took(4).size() == 1 && c.took(1).size() == 1,
              "attempt 0 hit leader 4, failover hit configured node 1");

        // While suspect: goes directly to configured node 1 without hitting node 4.
        q->queue("invoices").partition("p").push(json{{"n", 2}});
        check(c.took(4).empty() && c.took(1).size() == 1, "skipped leader 4 while suspected");

        // Restore node 4 and wait out suspect_millis.
        c.nodes.at(4)->set_responder([](const httplib::Request&, httplib::Response& res) {
            res.status = 200;
            res.set_content(R"([{"status":"queued","messageId":"m3","transactionId":"t3"}])",
                            "application/json");
        });
        std::this_thread::sleep_for(std::chrono::milliseconds(300));
        check(reaches(*q, "invoices", {c.url(4)}), "invoices routed to 4");
        c.clear_hits();
        q->queue("invoices").partition("p").push(json{{"n", 3}});
        check(c.who_took().first == 4, "returned to leader 4 after suspect backoff expired");
    }

    // 5e. Non-idempotent KV write (putIfAbsent / incr / delete / CAS put) does NOT fail over on 503.
    {
        FakeCluster c{1, 2, 3, 4};
        c.set_billing_map("v1");
        c.nodes.at(4)->set_responder([](const httplib::Request&, httplib::Response& res) {
            res.status = 503;
            res.set_content(R"({"error":"unavailable"})", "application/json");
        });
        NamespaceRoutingConfig nr;
        nr.leader_only = true;
        nr.refresh_millis = 60000;
        nr.suspect_millis = 1;
        auto q = make_ns_client({c.url(1)}, nr);

        auto assert_no_retry = [&](const std::string& label, std::function<void()> call) {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
            check(reaches(*q, "invoices", {c.url(4)}), label + ": routed to 4");
            c.clear_hits();
            bool got_503 = false;
            try {
                call();
            } catch (const HttpError& e) {
                got_503 = (e.status_code() == 503);
            }
            check(got_503, label + ": expected 503");
            check(c.took(4).size() == 1 && c.took(1).empty(),
                  label + ": must not retry or failover on 503");
        };
        assert_no_retry("kv put_if_absent", [&] { q->kv("billing").put_if_absent("k", 1, KvTtl::forever()); });
        assert_no_retry("kv incr", [&] { q->kv("billing").incr("k", 1, KvTtl::forever()); });
        assert_no_retry("kv del", [&] { q->kv("billing").del("k"); });
        assert_no_retry("kv cas put", [&] {
            KvWriteOptions wo; wo.expect = 5;
            q->kv("billing").put("k", 1, KvTtl::forever(), wo);
        });
    }
}

// ============================================================================
// 6. Members, followers round-robin, sticky members, known_urls_only
// ============================================================================

void test_members_followers_and_known_urls_only() {
    FakeCluster c{1, 2, 3, 4, 5};
    c.set_map("v1", 0, {{"billing", 1}}, {{"invoices", "billing"}},
              {{0, 1, {1, 2}}, {1, 4, {3, 4, 5}}});  // group 1: followers 3 & 5, leader 4

    // 6a. members=true, followers=false, sticky=false -> round-robin across all 3 members.
    {
        NamespaceRoutingConfig nr;
        nr.members = true;
        nr.followers = false;
        nr.sticky = false;
        nr.refresh_millis = 60000;
        auto q = make_ns_client({c.url(1)}, nr);
        check(reaches(*q, "invoices", {c.url(3), c.url(4), c.url(5)}), "routed");
        c.clear_hits();
        for (int i = 0; i < 9; ++i) push_invoices(*q);
        check(c.took(3).size() == 3 && c.took(4).size() == 3 && c.took(5).size() == 3,
              "round-robin over all members (3, 4, 5)");
        check(c.took(1).empty() && c.took(2).empty(), "default group nodes untouched");
    }

    // 6b. members=true, followers=true, sticky=false -> round-robin across followers 3 & 5 only.
    {
        NamespaceRoutingConfig nr;
        nr.members = true;
        nr.followers = true;
        nr.sticky = false;
        nr.refresh_millis = 60000;
        auto q = make_ns_client({c.url(1)}, nr);
        check(reaches(*q, "invoices", {c.url(3), c.url(5)}), "routed");
        c.clear_hits();
        for (int i = 0; i < 6; ++i) push_invoices(*q);
        check(c.took(3).size() == 3 && c.took(5).size() == 3 && c.took(4).empty(),
              "round-robin over followers only (3 and 5, never leader 4)");
    }

    // 6c. members=true, followers=false, sticky=true -> all 6 on one member.
    {
        NamespaceRoutingConfig nr;
        nr.members = true;
        nr.followers = false;
        nr.sticky = true;
        nr.seed = 1;  // index 1 -> node 4 (members[1])
        nr.refresh_millis = 60000;
        auto q = make_ns_client({c.url(1)}, nr);
        check(reaches(*q, "invoices", {c.url(4)}), "routed");
        c.clear_hits();
        for (int i = 0; i < 6; ++i) push_invoices(*q);
        check(c.took(4).size() == 6 && c.took(3).empty() && c.took(5).empty(),
              "sticky members with seed=1 sticks to members[1]");
    }

    // 6d. known_urls_only=true skips addresses not in configured URLs.
    {
        NamespaceRoutingConfig nr;
        nr.leader_only = true;
        nr.known_urls_only = true;
        nr.refresh_millis = 60000;
        auto q = make_ns_client({c.url(1), c.url(3)}, nr);
        check(reaches(*q, "orders", {c.url(1)}), "routed");
        c.clear_hits();
        push_invoices(*q);
        check(c.took(4).empty(), "unknown leader 4 was not routed to");
        c.clear_hits();
        q->queue("orders").push(json{{"n", 1}});
        check(c.who_took().first == 1, "known leader 1 was routed to");
    }
}

// ============================================================================
// 7. As the default strategy: nodes this client cannot reach, clusters without
//    sub-clusters
// ============================================================================

// A map whose one group, the default, has its nodes at these addresses; the first one leads.
std::string map_naming(const std::string& version, const std::vector<std::string>& addresses) {
    json nodes = json::array();
    for (const auto& address : addresses) {
        nodes.push_back({{"id", nodes.size() + 1}, {"address", address}, {"voter", true}});
    }
    json route = {{"group", 0}, {"leader", 1}, {"nodes", nodes}};
    json doc = {{"version", version},
                {"namespaces", json::array()},
                {"queues", json::array()},
                {"groups", {{"default", 0}}},
                {"routes", json::array({route})}};
    return doc.dump();
}

// It accepts connections and never answers: a request there waits for its timeout.
struct SilentAddress {
    int fd;
    int port;
    SilentAddress() : fd(::socket(AF_INET, SOCK_STREAM, 0)) {
        sockaddr_in at{};
        at.sin_family = AF_INET;
        at.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        socklen_t len = sizeof(at);
        if (::bind(fd, reinterpret_cast<sockaddr*>(&at), sizeof(at)) != 0 || ::listen(fd, 64) != 0 ||
            ::getsockname(fd, reinterpret_cast<sockaddr*>(&at), &len) != 0) {
            throw std::runtime_error("cannot listen");
        }
        port = ntohs(at.sin_port);
    }
    ~SilentAddress() { ::close(fd); }
    std::string addr() const { return "127.0.0.1:" + std::to_string(port); }
    bool was_tried() const {
        ::fcntl(fd, F_SETFL, O_NONBLOCK);
        const int connection = ::accept(fd, nullptr, nullptr);
        if (connection >= 0) ::close(connection);
        return connection >= 0;
    }
};

NamespaceRoutingConfig quick() {
    NamespaceRoutingConfig nr;
    nr.suspect_millis = 10;
    return nr;
}

void test_silent_addresses_never_delay_a_request() {
    FakeCluster c{1};
    SilentAddress silent[2];
    c.routes_body = map_naming("v1", {silent[0].addr(), silent[1].addr()});
    auto q = make_ns_client({c.url(1)}, quick());
    check(wait_for([&] { return router_of(*q)->map() != nullptr; }), "map loaded");
    c.clear_hits();
    for (int i = 0; i < 20; ++i) {
        const auto start = std::chrono::steady_clock::now();
        push_invoices(*q);
        const auto took = std::chrono::steady_clock::now() - start;
        check(took < std::chrono::seconds(1), "push " + std::to_string(i) + " waited");
        if (took >= std::chrono::seconds(1)) break;  // one is enough to know
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    check(c.took(1).size() == 20, "the configured node took them all");
    check(silent[0].was_tried() || silent[1].was_tried(),
          "the addresses were tried, in the background");
}

void test_another_cluster_gets_no_request() {
    FakeCluster mine{1};
    FakeCluster other{9};
    mine.routes_body = map_naming("mine", {other.addr(9)});
    other.routes_body = map_naming("other", {other.addr(9)});
    auto q = make_ns_client({mine.url(1)}, quick());
    check(wait_for([&] { return router_of(*q)->map() != nullptr; }), "map loaded");
    mine.clear_hits();
    for (int i = 0; i < 10; ++i) {
        push_invoices(*q);
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    check(other.route_reads.load() > 0, "it was asked for its map");
    check(other.took(9).empty(), "and got no request");
    check(mine.took(1).size() == 10, "the configured node took them all");
}

void test_a_failed_node_is_asked_before_it_gets_a_request() {
    FakeCluster c{1};
    std::atomic<bool> dead{false};
    std::atomic<int> asked{0};
    // Dead, it answers 503 to every request, the reads of the map too.
    FakeNode node(2, [&](const httplib::Request&, httplib::Response& res) {
        ++asked;
        std::lock_guard<std::mutex> lock(c.mutex);
        res.status = dead ? 503 : 200;
        res.set_content(dead ? std::string("{}") : c.routes_body, "application/json");
    });
    node.set_responder([&](const httplib::Request&, httplib::Response& res) {
        res.status = dead ? 503 : 200;
        res.set_content("{}", "application/json");
    });
    c.routes_body = map_naming("v1", {node.addr()});
    NamespaceRoutingConfig nr = quick();
    nr.min_refresh_gap_millis = 60000;
    auto q = make_ns_client({c.url(1)}, nr);
    check(reaches(*q, "invoices", {node.url()}), "invoices routed to the node");
    c.clear_hits();
    node.take_hits();
    asked = 0;
    dead = true;
    for (int i = 0; i < 10; ++i) {
        push_invoices(*q);
        std::this_thread::sleep_for(std::chrono::milliseconds(15));
    }
    const size_t requests = node.take_hits().size();
    check(requests == 1, "only the request that found it dead, got " + std::to_string(requests));
    check(asked > 0 && asked < 10,
          "and the router's questions, less and less often: " + std::to_string(asked));
    check(c.took(1).size() == 10, "the configured node took them all");
}

void test_the_default_waits_for_a_sub_cluster() {
    FakeCluster c{1, 2};
    c.routes_body = map_naming("v1", {c.addr(2)});
    Queen q(c.url(1));
    check(router_of(q) != nullptr, "the default strategy is namespace");
    if (!router_of(q)) return;
    for (int i = 0; i < 3; ++i) push_invoices(q);
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    check(c.route_reads.load() == 0, "no read of the map");
    check(c.took(1).size() == 3, "node 1 took the pushes");

    c.set_headers_responder(1, "x-queen-sub-cluster", "0", "x-queen-sub-cluster-leader", "1");
    push_invoices(q);
    check(reaches(q, "invoices", {c.url(2)}), "invoices routed to 2");
    c.clear_hits();
    push_invoices(q);
    check(c.who_took().first == 2, "the next push went to node 2");
}

void test_a_single_configured_node_keeps_its_attempts() {
    FakeCluster c{1, 2};
    // {strategy, the node the map routes to (0: none)}
    const std::vector<std::pair<std::string, uint64_t>> cases = {
        {"", 0}, {"affinity", 0}, {"", 1}, {"", 2}};
    for (const auto& one : cases) {
        const std::string what = one.first + " routed to " + std::to_string(one.second);
        ClientConfig cfg;
        cfg.load_balancing_strategy = one.first;
        cfg.retry_delay_millis = 5;
        Queen q({c.url(1)}, cfg);
        if (one.second != 0) {
            if (!router_of(q)) {
                check(false, what + ": no router");
                continue;
            }
            c.routes_body = map_naming("v1", {c.addr(one.second)});
            router_of(q)->start();
            check(reaches(q, "invoices", {c.url(one.second)}), what);
        }
        auto calls = std::make_shared<std::atomic<int>>(0);
        c.nodes.at(1)->set_responder([calls](const httplib::Request&, httplib::Response& res) {
            res.status = ++*calls < 3 ? 503 : 200;
            res.set_content("{}", "application/json");
        });
        c.nodes.at(2)->set_responder([](const httplib::Request&, httplib::Response& res) {
            res.status = 503;
            res.set_content("{}", "application/json");
        });
        push_invoices(q);
        check(*calls == 3, what + ": " + std::to_string(*calls) + " attempts, want 3");
    }
}

// ============================================================================
// 8. Admin namespace methods + clean shutdown
// ============================================================================

void test_admin_namespace_methods_and_shutdown() {
    FakeCluster c{1, 2, 3, 4};
    c.set_map("v-admin", 0, {{"billing", 1}}, {{"invoices", "billing"}},
              {{0, 1, {1, 2}}, {1, 4, {3, 4}}}, /*use_sub_cluster_key=*/true);

    c.nodes.at(1)->set_responder([](const httplib::Request& req, httplib::Response& res) {
        res.status = 200;
        if (req.method == "PUT" && req.path == "/api/v1/namespaces/billing") {
            res.set_content(R"({"namespace":"billing","group":1,"declared":true})", "application/json");
        } else if (req.method == "GET" && req.path == "/api/v1/namespaces/billing") {
            res.set_content(R"({"namespace":"billing","group":1,"subCluster":1,"declared":true})", "application/json");
        } else if (req.method == "PUT" && req.path == "/api/v1/namespaces/billing/aliases") {
            res.set_content(R"({"namespace":"billing","aliases":{"kv":["rates","fx"],"locks":["invoice-run"]}})",
                            "application/json");
        } else {
            res.set_content("{}", "application/json");
        }
    });

    Queen client(c.url(1));
    json placed = client.admin().place_namespace("billing", 1);
    check(placed["declared"] == true && placed["group"] == 1, "place_namespace response");

    json got = client.admin().get_namespace("billing");
    check(got["namespace"] == "billing" && got["subCluster"] == 1, "get_namespace response");

    json aliases = client.admin().set_namespace_aliases("billing", {"rates", "fx"}, {"invoice-run"});
    check(aliases["aliases"]["kv"] == json::array({"rates", "fx"}) &&
              aliases["aliases"]["locks"] == json::array({"invoice-run"}),
          "set_namespace_aliases response");

    RouteMap rm = client.admin().routes();
    check(rm.version == "v-admin" && rm.namespaces["billing"] == 1 &&
              rm.queues["invoices"] == "billing" && rm.groups[1].leader == 4 &&
              rm.groups[1].nodes.size() == 2 && rm.groups[1].nodes[1].address == c.addr(4),
          "admin().routes() parses RouteMap");

    auto hits = c.took(1);
    check(hits.size() == 3, "expected 3 non-routes hits, got " + std::to_string(hits.size()));
    check(hits[0].method == "PUT" && hits[0].path == "/api/v1/namespaces/billing" &&
              json::parse(hits[0].body) == json{{"group", 1}},
          "place_namespace wire");
    check(hits[1].method == "GET" && hits[1].path == "/api/v1/namespaces/billing",
          "get_namespace wire");
    check(hits[2].method == "PUT" && hits[2].path == "/api/v1/namespaces/billing/aliases" &&
              json::parse(hits[2].body) ==
                  json{{"kv", json::array({"rates", "fx"})}, {"locks", json::array({"invoice-run"})}},
          "set_namespace_aliases wire");

    // Clean rapid create/destroy (both explicit close() and RAII destructor) never hangs.
    for (int i = 0; i < 4; ++i) {
        NamespaceRoutingConfig nr;
        nr.refresh_millis = 50;
        nr.min_refresh_gap_millis = 10;
        auto q = make_ns_client({c.url(1)}, nr);
        if (i % 2 == 0) q->close();
    }
    check(true, "rapid create/close/destroy completed cleanly");
}

int main() {
    std::cout << "========================================" << std::endl;
    std::cout << "Queen C++ Client - Namespace Routing Tests" << std::endl;
    std::cout << "========================================\n" << std::endl;

    run_test("RouteMap rules, 4096 groups, 4-digit leases, lease-first, subCluster alias",
             test_route_map_rules_and_parsing);
    run_test("default strategy is sticky followers with member and seed fallback",
             test_default_sticky_followers_and_fallback);
    run_test("leader mode routes every SDK call site to its group's leader",
             test_all_call_sites_in_leader_mode);
    run_test("header observation supports x-queen-sub-cluster* and x-queen-group* case-insensitively",
             test_header_observation);
    run_test("wrong_group refusal, periodic refresh, failover, suspect backoff, no_failover_retry",
             test_wrong_group_periodic_and_failover);
    run_test("members, followers round-robin, sticky members, known_urls_only",
             test_members_followers_and_known_urls_only);
    run_test("a request never waits for an address that does not answer",
             test_silent_addresses_never_delay_a_request);
    run_test("another cluster at an address of the map gets no request",
             test_another_cluster_gets_no_request);
    run_test("a node that failed is asked before it gets a request",
             test_a_failed_node_is_asked_before_it_gets_a_request);
    run_test("the default sends nothing of its own until an answer names a sub-cluster",
             test_the_default_waits_for_a_sub_cluster);
    run_test("a single configured node gets the attempts it always had",
             test_a_single_configured_node_keeps_its_attempts);
    run_test("Admin namespace methods and clean router shutdown",
             test_admin_namespace_methods_and_shutdown);

    std::cout << std::endl;
    if (failures == 0) {
        std::cout << GREEN << "All namespace routing tests passed" << RESET << std::endl;
        return 0;
    }
    std::cout << RED << failures << " namespace routing check(s) failed" << RESET << std::endl;
    return 1;
}
