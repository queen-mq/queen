package queen

// Routing by namespace (PLAN_NAMESPACES.md, "Clients that route by
// namespace"): a cluster with several raft groups keeps each namespace in one
// group, and any node takes any request, sending it on to the group that
// holds its objects (one hop when the node does not run that group, one more
// when it does not lead it). A client that knows where everything lives sends
// each request straight to the leader of its namespace's group instead.
//
// The broker publishes that map: GET /api/v1/namespaces answers, for the
// caller's tenant, every placed namespace and its group, every queue
// configured into a namespace of another group, the tenant's default group,
// each group's nodes (client addresses) and leader, and a version of all of
// it. Every answer the router serves names, in two headers, the group that
// served it and the node that leads that group, so a client notices a stale
// map or a failover on the answers themselves.
//
// The rules, the broker's own (server/src/namespaces.rs):
//   - a queue is in a namespace only when its configure named one, and then
//     the map lists it; every other queue is in the default namespace, in the
//     tenant's default group, whatever its name;
//   - a partition id carries its group (group g >= 1 numbers its partitions
//     from g << 40), and so does a lease id (`g<g>.<lease>`); ids below the
//     ranges, and untagged leases, are the default group's;
//   - a KV namespace is the namespace of the same name, except the broker's
//     own (`queen-catalog`, `queen-locks`, `queen-cross`, `queen-pg`,
//     `queen-feed`: the default one; `queen-locks.<ns>`, `queen-pg.<ns>`,
//     `queen-feed.<ns>`: <ns>).
//
// The map only ever saves a hop. The broker still routes and fences every
// call, so a stale map costs a hop and never an error, and any failure here
// (no map, a node that does not answer, a request a group refused) sends the
// request to any node, as the other strategies do.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// RoutesPath is the broker's routing call.
	RoutesPath = "/api/v1/namespaces"
	// GroupHeader names the raft group that served an answer.
	GroupHeader = "x-queen-group"
	// GroupLeaderHeader names the node that leads that group, as the node
	// that answered knows it (absent when it does not).
	GroupLeaderHeader = "x-queen-group-leader"
	// SubClusterHeader and SubClusterLeaderHeader are the sub-cluster twins of
	// GroupHeader and GroupLeaderHeader (PLAN_GROUPS_AND_MOVES_API.md).
	SubClusterHeader       = "x-queen-sub-cluster"
	SubClusterLeaderHeader = "x-queen-sub-cluster-leader"

	// pidGroupShift: group g >= 1 numbers its partitions from g << 40.
	pidGroupShift = 40
	// maxGroups: the most sub-cluster / raft group numbers a cluster may use
	// (server/src/namespaces.rs MAX_GROUPS).
	maxGroups = 4096
)

// RouteHint is what a request names that the broker routes it by. The first
// field set wins, in the broker's order: a lease id (tagged or untagged — it
// names the sub-cluster that leased the partition, even after a move), a
// partition id, a queue, a namespace (a discovery pop), a KV namespace. An
// empty hint routes to the tenant's default group.
type RouteHint struct {
	PartitionID string
	LeaseID     string
	Queue       string
	Namespace   string
	KVNamespace string
}

// RouteNode is one node of a raft group: its id and its client address.
type RouteNode struct {
	ID      uint64 `json:"id"`
	Address string `json:"address"`
	Voter   bool   `json:"voter"`
}

// GroupRoute is one raft group's place in the map.
type GroupRoute struct {
	Group int
	// Leader is the node that leads the group, when HasLeader.
	Leader    uint64
	HasLeader bool
	Nodes     []RouteNode
}

// RouteMap is the broker's routing map for the client's tenant
// (GET /api/v1/namespaces).
type RouteMap struct {
	// Version changes whenever anything below does (a placement, a queue's
	// row, a member, a leader); the same map from any node has the same one.
	Version string
	// DefaultGroup holds the tenant's default namespace: every queue the map
	// does not list, every namespace it does not place.
	DefaultGroup int
	// Namespaces: every placed namespace, by its group.
	Namespaces map[string]int
	// Queues: every queue configured into a namespace of another group than
	// the default, by its namespace.
	Queues map[string]string
	// Groups: every raft group's nodes and leader.
	Groups map[int]GroupRoute
}

// routeMapWire is the routing call's answer as the broker writes it.
type routeMapWire struct {
	Version    *string `json:"version"`
	Namespaces []struct {
		Namespace  string `json:"namespace"`
		Group      int    `json:"group"`
		SubCluster *int   `json:"subCluster"`
	} `json:"namespaces"`
	Queues []struct {
		Queue     string `json:"queue"`
		Namespace string `json:"namespace"`
	} `json:"queues"`
	Groups struct {
		Default int `json:"default"`
	} `json:"groups"`
	Routes []struct {
		Group      int         `json:"group"`
		SubCluster *int        `json:"subCluster"`
		Leader     *uint64     `json:"leader"`
		Nodes      []RouteNode `json:"nodes"`
	} `json:"routes"`
}

// ParseRouteMap reads the routing call's answer. An answer without a version
// or without routes is a broker older than the routing call (its namespace
// list): an error, so the client keeps to any node.
func ParseRouteMap(body []byte) (*RouteMap, error) {
	var w routeMapWire
	if err := json.Unmarshal(body, &w); err != nil {
		return nil, fmt.Errorf("routing map: %w", err)
	}
	if w.Version == nil || *w.Version == "" || w.Routes == nil {
		return nil, fmt.Errorf("routing map: no version or no routes (a broker without the routing call)")
	}
	m := &RouteMap{
		Version:      *w.Version,
		DefaultGroup: w.Groups.Default,
		Namespaces:   make(map[string]int, len(w.Namespaces)),
		Queues:       make(map[string]string, len(w.Queues)),
		Groups:       make(map[int]GroupRoute, len(w.Routes)),
	}
	for _, n := range w.Namespaces {
		grp := n.Group
		if n.SubCluster != nil {
			grp = *n.SubCluster
		}
		m.Namespaces[n.Namespace] = grp
	}
	for _, q := range w.Queues {
		m.Queues[q.Queue] = q.Namespace
	}
	for _, r := range w.Routes {
		grp := r.Group
		if r.SubCluster != nil {
			grp = *r.SubCluster
		}
		g := GroupRoute{Group: grp, Nodes: r.Nodes}
		if r.Leader != nil {
			g.Leader, g.HasLeader = *r.Leader, true
		}
		m.Groups[grp] = g
	}
	return m, nil
}

// GroupOf is the raft group a request with hint h goes to.
func (m *RouteMap) GroupOf(h RouteHint) int {
	if h.LeaseID != "" {
		if g, ok := GroupOfLease(h.LeaseID); ok {
			return g
		}
		return m.DefaultGroup
	}
	if h.PartitionID != "" {
		if g, ok := GroupOfPartitionID(h.PartitionID); ok {
			return g
		}
		return m.DefaultGroup
	}
	if h.Queue != "" {
		return m.groupOfNamespace(m.Queues[h.Queue])
	}
	if h.Namespace != "" {
		return m.groupOfNamespace(h.Namespace)
	}
	if h.KVNamespace != "" {
		return m.groupOfNamespace(NamespaceOfKV(h.KVNamespace))
	}
	return m.DefaultGroup
}

func (m *RouteMap) groupOfNamespace(ns string) int {
	if ns != "" {
		if g, ok := m.Namespaces[ns]; ok {
			return g
		}
	}
	return m.DefaultGroup
}

// GroupOfPartitionID is the group a partition id (decimal) names; false for
// an id below every group's range (the tenant's default group's).
func GroupOfPartitionID(pid string) (int, bool) {
	n, err := strconv.ParseUint(strings.TrimSpace(pid), 10, 64)
	if err != nil {
		return 0, false
	}
	g := n >> pidGroupShift
	if g == 0 || g >= maxGroups {
		return 0, false
	}
	return int(g), true
}

// GroupOfLease is the group a lease id's tag (`g<g>.`) names; false for an
// untagged lease (the tenant's default group's).
func GroupOfLease(lease string) (int, bool) {
	rest, ok := strings.CutPrefix(lease, "g")
	if !ok {
		return 0, false
	}
	digits, tail, ok := strings.Cut(rest, ".")
	if !ok || digits == "" || len(digits) > 4 || digits[0] == '0' || tail == "" {
		return 0, false
	}
	g, err := strconv.Atoi(digits)
	if err != nil || g < 1 || g >= maxGroups {
		return 0, false
	}
	return g, true
}

// NamespaceOfKV is the namespace a KV namespace belongs to.
func NamespaceOfKV(kvNs string) string {
	switch kvNs {
	case "queen-catalog", "queen-locks", "queen-cross", "queen-pg", "queen-feed":
		return ""
	}
	for _, prefix := range []string{"queen-locks.", "queen-pg.", "queen-feed."} {
		if ns, ok := strings.CutPrefix(kvNs, prefix); ok && ns != "" {
			return ns
		}
	}
	return kvNs
}

// NamespaceRouterOptions configures a NamespaceRouter.
type NamespaceRouterOptions struct {
	// URLs are the client's configured broker URLs. A node whose address is
	// the host of one of them is reached through that URL as configured;
	// another node at <scheme of the first>://<address>.
	URLs []string
	// Fetch reads the routing call (GET /api/v1/namespaces) from any node.
	Fetch func(ctx context.Context) ([]byte, error)
	// Probe reads the routing call from the node at base itself, once. The
	// map names each node by the address the cluster uses inside, which a
	// client outside its network may not reach: such an address is asked in
	// the background, and gets requests once it has answered. Without Probe
	// it gets them at once.
	Probe func(ctx context.Context, base string) ([]byte, error)
	// Refresh: the map is read again at least this often (default 60 s; the
	// answers say when it went stale before).
	Refresh time.Duration
	// MinGap: at most one read this often when answers ask for one (default
	// 500 ms).
	MinGap time.Duration
	// SuspectFor: a routed node a request failed on is not routed to for
	// this long (default 5 s); its requests go to any node meanwhile.
	SuspectFor time.Duration
	// Members spreads a group's requests over the group's members instead of
	// sending them to its leader: no hop to another group, and the followers
	// keep preparing their clients' commands for the leader.
	Members bool
	// Followers, with Members: a group's followers only, the leader too only
	// when the group has no follower to reach. The node that takes a request
	// parses it and prepares its command; the leader's CPU is a group's
	// ceiling, so its own work is best left to it (2026-12-17: routing every
	// request to the leaders fell over at 1.8M msg/s, leaders at 7.8 of 8
	// cores, followers at 0.7).
	Followers bool
	// Sticky, with Members: one node of each group for this router's life
	// (picked by Seed), not the next one each request: a client's requests,
	// a consumer's pops and acks among them, keep to one node, as a client
	// pinned to one node's URL does.
	Sticky bool
	// Seed picks a sticky router's node in each group (e.g. a process index,
	// so processes spread over the members); 0 picks one at random.
	Seed uint64
	// KnownURLsOnly routes only to nodes whose address is the host of one of
	// URLs (a node the map names elsewhere gets any node's requests).
	KnownURLsOnly bool
}

// routeState is one map with what the router derived from it; never changed
// once published (a leader learned from an answer publishes a copy).
type routeState struct {
	m       *RouteMap
	nodeURL map[int]map[uint64]string // group → (node id → base URL)
	leader  map[int]uint64            // group → leader node id (absent: not known)
	members map[int][]string          // group → its reachable members' base URLs
	// group → its reachable members but its leader (Followers)
	followers map[int][]string
}

// A map read that failed is tried again this soon; an address that never
// answers is asked again at least this often; a node has this long to answer.
const (
	readAgain    = 5 * time.Second
	maxAskAgain  = time.Minute
	probeTimeout = 5 * time.Second
)

// suspect is a node that is not used before until (unix nanos); misses is how
// often in a row it did not answer the router.
type suspect struct {
	until  int64
	misses int
}

// NamespaceRouter routes requests by namespace: the client side of the
// broker's routing map. Safe for concurrent use; the hot path takes no lock.
type NamespaceRouter struct {
	opts     NamespaceRouterOptions
	seeds    map[string]string // host:port → configured URL
	scheme   string
	state    atomic.Pointer[routeState]
	seedURLs map[string]bool
	suspects sync.Map // base URL → suspect
	reached  sync.Map // base URL of a node the map named, once it answered
	asking   sync.Map // base URL being asked
	rr       atomic.Uint64
	seed     uint64
	kick     chan struct{}
	stop     context.CancelFunc
	ctx      context.Context
	start    sync.Once
	started  atomic.Bool
	reads    atomic.Int64 // completed reads of the map (tests, logs)
}

// NewNamespaceRouter makes a router; Start begins its reads of the map, and
// so does the first answer that names a sub-cluster (Wake).
// Until a map is read, every request goes to any node.
func NewNamespaceRouter(o NamespaceRouterOptions) *NamespaceRouter {
	if o.Refresh <= 0 {
		o.Refresh = time.Minute
	}
	if o.MinGap <= 0 {
		o.MinGap = 500 * time.Millisecond
	}
	if o.SuspectFor <= 0 {
		o.SuspectFor = 5 * time.Second
	}
	r := &NamespaceRouter{
		opts:     o,
		seeds:    make(map[string]string, len(o.URLs)),
		seedURLs: make(map[string]bool, len(o.URLs)),
		scheme:   "http",
		seed:     o.Seed,
		kick:     make(chan struct{}, 1),
	}
	if r.seed == 0 {
		r.seed = uint64(time.Now().UnixNano())
	}
	for i, raw := range o.URLs {
		u, err := url.Parse(strings.TrimRight(raw, "/"))
		if err != nil || u.Host == "" {
			continue
		}
		if i == 0 && u.Scheme != "" {
			r.scheme = u.Scheme
		}
		if _, seen := r.seeds[u.Host]; !seen {
			r.seeds[u.Host] = strings.TrimRight(raw, "/")
			r.seedURLs[r.seeds[u.Host]] = true
		}
	}
	r.ctx, r.stop = context.WithCancel(context.Background())
	return r
}

// Start reads the map now and then again every Refresh, and whenever an
// answer asks for it (at most every MinGap), until Close.
func (r *NamespaceRouter) Start() {
	r.start.Do(func() {
		r.started.Store(true)
		go r.loop()
	})
}

// Wake looks at the headers of any answer: the first one that names a
// sub-cluster starts the router. A cluster without sub-clusters, or a proxy,
// never sends one, and the client then sends no request of its own.
func (r *NamespaceRouter) Wake(h http.Header) {
	if r.started.Load() || r.ctx.Err() != nil {
		return
	}
	if h.Get(SubClusterHeader) != "" || h.Get(GroupHeader) != "" {
		r.Start()
	}
}

// Close stops the reads.
func (r *NamespaceRouter) Close() {
	r.stop()
}

// Map is the map the router routes by; nil before the first read.
func (r *NamespaceRouter) Map() *RouteMap {
	if st := r.state.Load(); st != nil {
		return st.m
	}
	return nil
}

// Reads is how many reads of the map have completed.
func (r *NamespaceRouter) Reads() int64 {
	return r.reads.Load()
}

// Refresh reads the map now. A failed read keeps the map the router has.
func (r *NamespaceRouter) Refresh(ctx context.Context) error {
	if r.opts.Fetch == nil {
		return fmt.Errorf("routing map: no fetch")
	}
	body, err := r.opts.Fetch(ctx)
	if err != nil {
		return fmt.Errorf("routing map: %w", err)
	}
	m, err := ParseRouteMap(body)
	if err != nil {
		return err
	}
	st := r.derive(m)
	old := r.state.Swap(st)
	r.reads.Add(1)
	// A node that left the cluster: another one may get its address.
	named := make(map[string]bool)
	for _, urls := range st.members {
		for _, u := range urls {
			named[u] = true
		}
	}
	for _, known := range []*sync.Map{&r.reached, &r.suspects} {
		known.Range(func(u, _ any) bool {
			if !named[u.(string)] {
				known.Delete(u)
			}
			return true
		})
	}
	if old == nil || old.m.Version != m.Version {
		logDebug("NamespaceRouter.map", map[string]interface{}{
			"version": m.Version,
			"groups":  len(m.Groups),
		})
	}
	return nil
}

// derive builds a state's URL tables from map m.
func (r *NamespaceRouter) derive(m *RouteMap) *routeState {
	st := &routeState{
		m:         m,
		nodeURL:   make(map[int]map[uint64]string, len(m.Groups)),
		leader:    make(map[int]uint64, len(m.Groups)),
		members:   make(map[int][]string, len(m.Groups)),
		followers: make(map[int][]string, len(m.Groups)),
	}
	for g, route := range m.Groups {
		byID := make(map[uint64]string, len(route.Nodes))
		for _, n := range route.Nodes {
			u := r.urlOf(n.Address)
			byID[n.ID] = u
			if u != "" {
				st.members[g] = append(st.members[g], u)
				if !route.HasLeader || n.ID != route.Leader {
					st.followers[g] = append(st.followers[g], u)
				}
			}
		}
		st.nodeURL[g] = byID
		if route.HasLeader {
			st.leader[g] = route.Leader
		}
	}
	return st
}

// urlOf is the base URL of a node at address ("" when it is not routed to).
func (r *NamespaceRouter) urlOf(address string) string {
	if address == "" {
		return ""
	}
	if u, ok := r.seeds[address]; ok {
		return u
	}
	if r.opts.KnownURLsOnly {
		return ""
	}
	return r.scheme + "://" + address
}

// Route is the base URL a request with hint h goes to, and its group; false
// when the router cannot place it (no map, no leader known, no node this
// client can use now): the request then goes to a configured URL.
func (r *NamespaceRouter) Route(h RouteHint) (string, int, bool) {
	st := r.state.Load()
	if st == nil {
		return "", 0, false
	}
	g := st.m.GroupOf(h)
	var pools [2][]string
	var leader [1]string
	if r.opts.Members {
		if r.opts.Followers {
			pools[0] = st.followers[g]
		}
		pools[1] = st.members[g]
	} else if id, ok := st.leader[g]; ok && st.nodeURL[g][id] != "" {
		leader[0] = st.nodeURL[g][id]
		pools[0] = leader[:]
	}
	base := r.pick(pools)
	return base, g, base != ""
}

// pick is the first node of pools, in their order, that this client can use
// now ("" for none). One it would have preferred but has never reached is
// asked meanwhile.
func (r *NamespaceRouter) pick(pools [2][]string) string {
	i := r.seed
	if !r.opts.Sticky {
		i = r.rr.Add(1)
	}
	picked, unreached := "", ""
	for _, pool := range pools {
		n := uint64(len(pool))
		for off := uint64(0); off < n && picked == ""; off++ {
			cand := pool[(i+off)%n]
			switch {
			case r.suspected(cand):
			case r.isReached(cand):
				picked = cand
			case unreached == "":
				unreached = cand
			}
		}
	}
	if unreached != "" {
		r.ask(unreached)
	}
	return picked
}

func (r *NamespaceRouter) suspected(base string) bool {
	v, ok := r.suspects.Load(base)
	return ok && time.Now().UnixNano() < v.(suspect).until
}

// isReached: a configured URL is the user's word; an address of the map has
// to answer first.
func (r *NamespaceRouter) isReached(base string) bool {
	if r.opts.Probe == nil || r.seedURLs[base] {
		return true
	}
	_, ok := r.reached.Load(base)
	return ok
}

// ask reads the map from base itself, in the background. It is one of this
// cluster's nodes when its map is the same as ours: at a private address
// something else can answer, another cluster too.
func (r *NamespaceRouter) ask(base string) {
	if _, busy := r.asking.LoadOrStore(base, true); busy {
		return
	}
	go func() {
		defer r.asking.Delete(base)
		err := r.sameCluster(base)
		if err == nil {
			r.suspects.Delete(base)
			r.reached.Store(base, true)
			return
		}
		misses := 1
		if v, ok := r.suspects.Load(base); ok {
			misses += v.(suspect).misses
		}
		wait := maxAskAgain
		if misses <= 16 {
			wait = min(wait, r.opts.SuspectFor<<(misses-1))
		}
		r.suspects.Store(base, suspect{until: time.Now().Add(wait).UnixNano(), misses: misses})
		if r.ctx.Err() == nil {
			logDebug("NamespaceRouter.unreachable", map[string]interface{}{
				"url": base, "error": err.Error(), "askAgain": wait.String(),
			})
		}
	}()
}

func (r *NamespaceRouter) sameCluster(base string) error {
	ctx, cancel := context.WithTimeout(r.ctx, probeTimeout)
	defer cancel()
	body, err := r.opts.Probe(ctx, base)
	if err != nil {
		return err
	}
	m, err := ParseRouteMap(body)
	if err != nil {
		return err
	}
	if m.Version == r.Map().Version {
		return nil
	}
	// Ours may only be older.
	if err := r.Refresh(ctx); err != nil {
		return err
	}
	if m.Version != r.Map().Version {
		return errors.New("it has another routing map")
	}
	return nil
}

// Observe reads the headers of an answer to a request routed to base for
// group: another group named (the queue is not where the map put it), no
// leader named (the node does not know it, or does not run the group), or
// another leader named (a failover) asks for a fresh map; a new leader the
// map knows is followed at once.
func (r *NamespaceRouter) Observe(base string, group int, h http.Header) {
	gs := h.Get(SubClusterHeader)
	if gs == "" {
		gs = h.Get(GroupHeader)
	}
	if gs == "" {
		// No single group served it, or the broker sends no such header.
		return
	}
	g, err := strconv.Atoi(gs)
	if err != nil {
		return
	}
	st := r.state.Load()
	if st == nil {
		return
	}
	if g != group {
		r.refreshSoon()
		return
	}
	ls := h.Get(SubClusterLeaderHeader)
	if ls == "" {
		ls = h.Get(GroupLeaderHeader)
	}
	if ls == "" {
		r.refreshSoon()
		return
	}
	id, err := strconv.ParseUint(ls, 10, 64)
	if err != nil {
		return
	}
	if cur, ok := st.leader[g]; ok && cur == id {
		return
	}
	if st.nodeURL[g][id] != "" {
		r.follow(g, id)
	}
	r.refreshSoon()
}

// follow publishes a copy of the state with id as group g's leader.
func (r *NamespaceRouter) follow(g int, id uint64) {
	for {
		st := r.state.Load()
		if st == nil {
			return
		}
		if cur, ok := st.leader[g]; ok && cur == id {
			return
		}
		next := *st
		next.leader = make(map[int]uint64, len(st.leader)+1)
		for k, v := range st.leader {
			next.leader[k] = v
		}
		next.leader[g] = id
		next.followers = make(map[int][]string, len(st.followers))
		for k, v := range st.followers {
			next.followers[k] = v
		}
		if route, ok := st.m.Groups[g]; ok {
			var fs []string
			for _, n := range route.Nodes {
				if n.ID != id {
					if u := st.nodeURL[g][n.ID]; u != "" {
						fs = append(fs, u)
					}
				}
			}
			next.followers[g] = fs
		}
		if r.state.CompareAndSwap(st, &next) {
			return
		}
	}
}

// Failed: a request routed to base failed (no answer, or a 5xx). Base is not
// routed to for SuspectFor, and the map is read again. A node the map named
// has to answer in the background before it is used again.
func (r *NamespaceRouter) Failed(base string) {
	r.suspects.Store(base, suspect{until: time.Now().Add(r.opts.SuspectFor).UnixNano()})
	r.reached.Delete(base)
	r.refreshSoon()
}

// WrongGroup: the broker refused a routed request for living in another
// group (`wrong_group`): the map is read again.
func (r *NamespaceRouter) WrongGroup() {
	r.refreshSoon()
}

func (r *NamespaceRouter) refreshSoon() {
	select {
	case r.kick <- struct{}{}:
	default:
	}
}

// routed is the request option that routes a request by h; none for nil.
func routed(h *RouteHint) []RequestOption {
	if h == nil {
		return nil
	}
	return []RequestOption{WithRoute(*h)}
}

// pushRoute: a push goes where its first item's queue lives (the broker cuts
// a push whose items live in several groups).
func pushRoute(items []PushItem) []RequestOption {
	if len(items) == 0 || items[0].Queue == "" {
		return nil
	}
	return routed(&RouteHint{Queue: items[0].Queue})
}

// popRoute: a pop of a queue goes where the queue lives, a discovery pop
// where its namespace does (a task alone: the tenant's default group).
func popRoute(queue, namespace string) []RequestOption {
	if queue != "" {
		return routed(&RouteHint{Queue: queue})
	}
	return routed(&RouteHint{Namespace: namespace})
}

// transactionRoute: a transaction goes where its first object lives, in the
// broker's order (an operation's partition id, lease id or queue, then a
// required lease, a KV op's namespace, a timer's queue). One whose objects
// live in several groups is a step the broker cuts wherever it lands.
func transactionRoute(ops []Operation, leases []string, kv []KVOp, timers []TimerOp) []RequestOption {
	for _, op := range ops {
		switch {
		case op.Type == "push" && len(op.Items) > 0 && op.Items[0].Queue != "":
			return routed(&RouteHint{Queue: op.Items[0].Queue})
		case op.PartitionID != "" || op.LeaseID != "":
			return routed(&RouteHint{PartitionID: op.PartitionID, LeaseID: op.LeaseID})
		case op.Queue != "":
			return routed(&RouteHint{Queue: op.Queue})
		}
	}
	for _, l := range leases {
		if l != "" {
			return routed(&RouteHint{LeaseID: l})
		}
	}
	if len(kv) > 0 {
		return routed(&RouteHint{KVNamespace: kv[0].Ns})
	}
	for _, t := range timers {
		if t.Queue != "" {
			return routed(&RouteHint{Queue: t.Queue})
		}
	}
	return nil
}

func (r *NamespaceRouter) loop() {
	var last time.Time
	next := time.NewTimer(r.opts.Refresh)
	defer next.Stop()
	read := func() {
		ctx, cancel := context.WithTimeout(r.ctx, 10*time.Second)
		defer cancel()
		again := r.opts.Refresh
		if err := r.Refresh(ctx); err != nil && r.ctx.Err() == nil {
			logDebug("NamespaceRouter.refresh", map[string]interface{}{"error": err.Error()})
			// Refused (a 4xx): no sooner than usual. Anything else may pass.
			var refused *HTTPError
			if !errors.As(err, &refused) || refused.StatusCode < 400 || refused.StatusCode >= 500 {
				again = min(again, readAgain)
			}
		}
		last = time.Now()
		next.Reset(again)
	}
	read()
	for {
		select {
		case <-r.ctx.Done():
			return
		case <-next.C:
		case <-r.kick:
			if wait := r.opts.MinGap - time.Since(last); wait > 0 {
				select {
				case <-r.ctx.Done():
					return
				case <-time.After(wait):
				}
			}
		}
		read()
	}
}
