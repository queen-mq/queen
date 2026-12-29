package queen

import (
	"fmt"
	"hash/fnv"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// LoadBalancerStrategy represents the load balancing strategy.
type LoadBalancerStrategy string

const (
	// StrategyRoundRobin cycles through healthy servers.
	StrategyRoundRobin LoadBalancerStrategy = "round-robin"
	// StrategySession sticks to the same server per session key.
	StrategySession LoadBalancerStrategy = "session"
	// StrategyAffinity uses consistent hashing with virtual nodes.
	StrategyAffinity LoadBalancerStrategy = "affinity"
	// StrategyNamespace, the default, sends each request that names what the
	// broker routes it by (a queue, a partition or lease id, a KV namespace:
	// RouteHint) to a node of its namespace's sub-cluster, by default one
	// follower the client keeps to. The nodes come from the broker's routing
	// map (GET /api/v1/namespaces, namespace_router.go), read once an answer
	// names a sub-cluster and again when an answer says it went stale.
	// Everything else, and any request it cannot place or whose node failed,
	// goes as with StrategyAffinity; so does every request to a cluster
	// without sub-clusters.
	StrategyNamespace LoadBalancerStrategy = "namespace"
)

// LoadBalancer manages server selection and health tracking.
type LoadBalancer struct {
	urls                   []string
	strategy               LoadBalancerStrategy
	affinityHashRing       int
	healthRetryAfterMillis int
	enableFailover         bool

	mu            sync.RWMutex
	healthStatus  map[string]*serverHealth
	roundRobinIdx int
	sessionMap    map[string]string
	virtualNodes  []virtualNode

	// router places requests by namespace (StrategyNamespace); nil otherwise.
	router atomic.Pointer[NamespaceRouter]
}

// serverHealth tracks the health status of a server.
type serverHealth struct {
	healthy       bool
	lastFailure   time.Time
	failureCount  int
}

// virtualNode represents a virtual node in the consistent hash ring.
type virtualNode struct {
	hash uint32
	url  string
}

// NewLoadBalancer creates a new load balancer.
func NewLoadBalancer(urls []string, strategy LoadBalancerStrategy, affinityHashRing int, healthRetryAfterMillis int, enableFailover bool) *LoadBalancer {
	lb := &LoadBalancer{
		urls:                   urls,
		strategy:               strategy,
		affinityHashRing:       affinityHashRing,
		healthRetryAfterMillis: healthRetryAfterMillis,
		enableFailover:         enableFailover,
		healthStatus:           make(map[string]*serverHealth),
		sessionMap:             make(map[string]string),
	}

	// Initialize health status for all URLs
	for _, url := range urls {
		lb.healthStatus[url] = &serverHealth{healthy: true}
	}

	// Build virtual node ring for affinity strategy; StrategyNamespace needs
	// it too, for what its router cannot place.
	if strategy == StrategyAffinity || strategy == StrategyNamespace {
		lb.buildVirtualNodeRing()
	}

	return lb
}

// wrongGroupCode is the broker's refusal of a call that reached a raft group
// its objects do not live in.
const wrongGroupCode = "wrong_group"

// buildVirtualNodeRing builds the consistent hash ring with virtual nodes.
func (lb *LoadBalancer) buildVirtualNodeRing() {
	lb.virtualNodes = nil

	for _, url := range lb.urls {
		health := lb.healthStatus[url]
		if health != nil && !health.healthy && !lb.shouldRetryUnhealthy(health) {
			continue // Skip unhealthy servers
		}

		// Add virtual nodes for this server
		for i := 0; i < lb.affinityHashRing; i++ {
			key := fmt.Sprintf("%s-%d", url, i)
			hash := fnvHash(key)
			lb.virtualNodes = append(lb.virtualNodes, virtualNode{
				hash: hash,
				url:  url,
			})
		}
	}

	// Sort by hash for binary search
	sort.Slice(lb.virtualNodes, func(i, j int) bool {
		return lb.virtualNodes[i].hash < lb.virtualNodes[j].hash
	})
}

// fnvHash computes FNV-1a hash of a string.
func fnvHash(s string) uint32 {
	h := fnv.New32a()
	h.Write([]byte(s))
	return h.Sum32()
}

// GetURL returns a URL based on the load balancing strategy.
func (lb *LoadBalancer) GetURL(affinityKey string) string {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	switch lb.strategy {
	case StrategyAffinity, StrategyNamespace:
		return lb.getAffinityURL(affinityKey)
	case StrategySession:
		return lb.getSessionURL(affinityKey)
	case StrategyRoundRobin:
		fallthrough
	default:
		return lb.getRoundRobinURL()
	}
}

// SetNamespaceRouter gives the load balancer the router StrategyNamespace
// places requests with.
func (lb *LoadBalancer) SetNamespaceRouter(r *NamespaceRouter) {
	lb.router.Store(r)
}

// NamespaceRouter is the router StrategyNamespace places requests with; nil
// under the other strategies.
func (lb *LoadBalancer) NamespaceRouter() *NamespaceRouter {
	return lb.router.Load()
}

// RouteURL is the URL of the node a request with hint h goes to under
// StrategyNamespace: one of its namespace's group. False when there is no
// router, no map yet, or no node of the group this client can use now: the
// request then takes GetURL (a configured URL).
func (lb *LoadBalancer) RouteURL(h RouteHint) (string, int, bool) {
	r := lb.router.Load()
	if r == nil {
		return "", 0, false
	}
	return r.Route(h)
}

// WakeRouter looks at the headers of an answer no router placed: the first
// one that names a sub-cluster starts the router (NamespaceRouter.Wake).
func (lb *LoadBalancer) WakeRouter(h http.Header) {
	if r := lb.router.Load(); r != nil {
		r.Wake(h)
	}
}

// ObserveRoute reads the routing headers of the answer to a request RouteURL
// sent to base for group (NamespaceRouter.Observe).
func (lb *LoadBalancer) ObserveRoute(base string, group int, h http.Header) {
	if r := lb.router.Load(); r != nil {
		r.Observe(base, group, h)
	}
}

// RouteFailed: a request RouteURL sent to base got no answer, a 5xx, or a
// refusal for living in another group (wrongGroup).
func (lb *LoadBalancer) RouteFailed(base string, wrongGroup bool) {
	r := lb.router.Load()
	if r == nil {
		return
	}
	if wrongGroup {
		r.WrongGroup()
		return
	}
	r.Failed(base)
}

// getAffinityURL returns a URL using consistent hashing.
func (lb *LoadBalancer) getAffinityURL(affinityKey string) string {
	if len(lb.virtualNodes) == 0 {
		// Fall back to round robin if no virtual nodes
		return lb.getRoundRobinURL()
	}

	if affinityKey == "" {
		// No affinity key, use round robin
		return lb.getRoundRobinURL()
	}

	// Find the virtual node for this key
	hash := fnvHash(affinityKey)
	idx := sort.Search(len(lb.virtualNodes), func(i int) bool {
		return lb.virtualNodes[i].hash >= hash
	})

	// Wrap around if needed
	if idx >= len(lb.virtualNodes) {
		idx = 0
	}

	url := lb.virtualNodes[idx].url

	// Check if healthy
	health := lb.healthStatus[url]
	if health != nil && !health.healthy && !lb.shouldRetryUnhealthy(health) {
		// Try to find next healthy server in the ring
		for i := 1; i < len(lb.virtualNodes); i++ {
			nextIdx := (idx + i) % len(lb.virtualNodes)
			nextURL := lb.virtualNodes[nextIdx].url
			nextHealth := lb.healthStatus[nextURL]
			if nextHealth == nil || nextHealth.healthy || lb.shouldRetryUnhealthy(nextHealth) {
				return nextURL
			}
		}
		// All servers unhealthy, return original
	}

	return url
}

// getSessionURL returns a URL based on session stickiness.
func (lb *LoadBalancer) getSessionURL(sessionKey string) string {
	if sessionKey == "" {
		return lb.getRoundRobinURL()
	}

	// Check if we have a session mapping
	if url, ok := lb.sessionMap[sessionKey]; ok {
		health := lb.healthStatus[url]
		if health == nil || health.healthy || lb.shouldRetryUnhealthy(health) {
			return url
		}
		// Session server is unhealthy, reassign
		delete(lb.sessionMap, sessionKey)
	}

	// Assign a new server
	url := lb.getRoundRobinURL()
	lb.sessionMap[sessionKey] = url
	return url
}

// getRoundRobinURL returns the next URL in round-robin order.
func (lb *LoadBalancer) getRoundRobinURL() string {
	if len(lb.urls) == 0 {
		return ""
	}

	// Try to find a healthy server
	healthyURLs := lb.getHealthyURLs()
	if len(healthyURLs) == 0 {
		// All servers unhealthy, return any
		lb.roundRobinIdx = (lb.roundRobinIdx + 1) % len(lb.urls)
		return lb.urls[lb.roundRobinIdx]
	}

	lb.roundRobinIdx = (lb.roundRobinIdx + 1) % len(healthyURLs)
	return healthyURLs[lb.roundRobinIdx]
}

// getHealthyURLs returns a list of healthy URLs.
func (lb *LoadBalancer) getHealthyURLs() []string {
	var healthy []string
	for _, url := range lb.urls {
		health := lb.healthStatus[url]
		if health == nil || health.healthy || lb.shouldRetryUnhealthy(health) {
			healthy = append(healthy, url)
		}
	}
	return healthy
}

// shouldRetryUnhealthy checks if enough time has passed to retry an unhealthy server.
func (lb *LoadBalancer) shouldRetryUnhealthy(health *serverHealth) bool {
	if health.healthy {
		return true
	}
	elapsed := time.Since(health.lastFailure)
	return elapsed.Milliseconds() >= int64(lb.healthRetryAfterMillis)
}

// MarkHealthy marks a URL as healthy.
func (lb *LoadBalancer) MarkHealthy(url string) {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	health := lb.healthStatus[url]
	if health == nil {
		health = &serverHealth{}
		lb.healthStatus[url] = health
	}

	wasUnhealthy := !health.healthy
	health.healthy = true
	health.failureCount = 0

	// Rebuild ring if server was previously unhealthy
	if wasUnhealthy && lb.strategy == StrategyAffinity {
		lb.buildVirtualNodeRing()
	}

	logDebug("LoadBalancer.MarkHealthy", map[string]interface{}{
		"url": url,
	})
}

// MarkUnhealthy marks a URL as unhealthy.
func (lb *LoadBalancer) MarkUnhealthy(url string) {
	if !lb.enableFailover {
		return
	}

	lb.mu.Lock()
	defer lb.mu.Unlock()

	health := lb.healthStatus[url]
	if health == nil {
		health = &serverHealth{}
		lb.healthStatus[url] = health
	}

	wasHealthy := health.healthy
	health.healthy = false
	health.lastFailure = time.Now()
	health.failureCount++

	// Rebuild ring if server was previously healthy
	if wasHealthy && lb.strategy == StrategyAffinity {
		lb.buildVirtualNodeRing()
	}

	logWarn("LoadBalancer.MarkUnhealthy", map[string]interface{}{
		"url":          url,
		"failureCount": health.failureCount,
	})
}

// IsHealthy checks if a URL is healthy.
func (lb *LoadBalancer) IsHealthy(url string) bool {
	lb.mu.RLock()
	defer lb.mu.RUnlock()

	health := lb.healthStatus[url]
	if health == nil {
		return true
	}
	return health.healthy || lb.shouldRetryUnhealthy(health)
}

// GetAllURLs returns all configured URLs.
func (lb *LoadBalancer) GetAllURLs() []string {
	lb.mu.RLock()
	defer lb.mu.RUnlock()
	return append([]string{}, lb.urls...)
}

// Reset resets all health status and session mappings.
func (lb *LoadBalancer) Reset() {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	for _, health := range lb.healthStatus {
		health.healthy = true
		health.failureCount = 0
	}
	lb.sessionMap = make(map[string]string)
	lb.roundRobinIdx = 0

	if lb.strategy == StrategyAffinity {
		lb.buildVirtualNodeRing()
	}
}
