package cmd

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	clierr "github.com/smartpricing/queen/clients/client-cli/v2/internal/errors"
	"gopkg.in/yaml.v3"
)

func resetClusterFlags() {
	clusterMovesRunning = false
	clusterMoveTo = -1
	clusterMoveTenant = ""
	clusterMoveSkipConsumed = false
	clusterMoveWait = false
	clusterTakeBackAcceptLoss = false
	clusterTakeBackWait = false
	clusterMoveHomeTo = ""
	clusterMoveHomeTenant = ""
	clusterMoveHomeSkipConsumed = false
	clusterMoveHomeWait = false
	clusterLinkPromoteYes = false

	resetFlagChanged(clusterMovesCmd, "running")
	resetFlagChanged(clusterMoveCmd, "to", "tenant", "skip-consumed", "wait")
	resetFlagChanged(clusterMoveTakeBackCmd, "accept-loss", "wait")
	resetFlagChanged(clusterMoveHomeCmd, "to", "tenant", "skip-consumed", "wait")
	resetFlagChanged(clusterLinkPromoteCmd, "yes")
	resetPersistentFlagsChanged()
}

func resetPersistentFlagsChanged() {
	for _, name := range []string{"output", "tenant", "token", "insecure", "quiet", "no-headers", "color", "no-color", "context", "server", "config"} {
		if f := rootCmd.PersistentFlags().Lookup(name); f != nil {
			f.Changed = false
		}
	}
}

func runClusterCLI(t *testing.T, server string, args ...string) (string, string, error) {
	t.Helper()
	resetClusterFlags()
	t.Cleanup(resetClusterFlags)
	t.Setenv("QUEEN_TENANT", "")
	stop := captureStdio(t)
	err := runCLI(t, server, append([]string{"cluster"}, args...)...)
	out, errOut := stop()
	return out, errOut, err
}

const sampleClusterOverview = `{
  "catalogVersion": 1287,
  "at": "2026-12-18T09:00:05.123Z",
  "catalog": {"members": ["queen-0-0", "queen-0-1", "queen-0-2"], "leader": "queen-0-1", "hasMajority": true},
  "totals": {"nodes": 6, "nodesUp": 6, "subClusters": 2, "namespaces": 15, "movesRunning": 1, "adviceWaiting": 1},
  "nodes": [],
  "subClusters": [
    {
      "id": 0, "state": "active",
      "nodes": ["queen-0-0", "queen-0-1", "queen-0-2"],
      "leader": "queen-0-0", "term": 5, "lagEntriesMax": 0, "clusterVersion": 10,
      "tenantsAtHome": 3, "namespaces": 3, "queues": 20, "storedBytes": 1048576,
      "pushPerSecond": 120.5, "popPerSecond": 119.0, "ackPerSecond": 118.5,
      "deadLetters": 0, "busiestNode": {"name": "queen-0-2", "usedCores": 1.2, "cores": 8},
      "hot": false, "crossSteps": true, "movesRunning": 0
    },
    {
      "id": 1, "state": "active",
      "nodes": ["queen-1-0", "queen-1-1", "queen-1-2"],
      "leader": "queen-1-0", "term": 12, "lagEntriesMax": 4, "clusterVersion": 10,
      "tenantsAtHome": 0, "namespaces": 12, "queues": 140, "storedBytes": 24159191040,
      "pushPerSecond": 8121.4, "popPerSecond": 8090.2, "ackPerSecond": 8088.9,
      "deadLetters": 17, "busiestNode": {"name": "queen-1-2", "usedCores": 7.1, "cores": 8},
      "hot": true, "crossSteps": true, "movesRunning": 1
    }
  ],
  "namespaces": {"total": 15, "shown": [], "rest": null},
  "pairs": [],
  "moves": [],
  "advice": []
}`

func TestClusterStatusTableWideJSONAndYAML(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/v1/cluster" {
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(sampleClusterOverview))
	}))
	defer srv.Close()

	// table (and alias "overview")
	stdout, _, err := runClusterCLI(t, srv.URL, "overview", "-o", "table")
	if err != nil {
		t.Fatalf("cluster overview table: %v", err)
	}
	for _, want := range []string{
		"Catalog: version=1287", "leader=queen-0-1", "majority=true",
		"nodes=6/6 up", "sub-clusters=2", "namespaces=15", "moves-running=1", "advice-waiting=1",
		"ID", "STATE", "LEADER", "NODES", "NAMESPACES", "QUEUES", "PUSH/S", "POP/S", "BUSIEST CPU", "HOT",
		"queen-1-0", "8121.4/s", "8090.2/s", "7.1/8 (queen-1-2)", "yes",
	} {
		if !strings.Contains(stdout, want) {
			t.Errorf("cluster status table missing %q:\n%s", want, stdout)
		}
	}

	// wide shows additional columns
	stdout, _, err = runClusterCLI(t, srv.URL, "status", "-o", "wide")
	if err != nil {
		t.Fatalf("cluster status wide: %v", err)
	}
	for _, want := range []string{"TERM", "LAG", "VERSION", "NODE LIST", "queen-1-0,queen-1-1,queen-1-2"} {
		if !strings.Contains(stdout, want) {
			t.Errorf("cluster status wide missing %q:\n%s", want, stdout)
		}
	}

	// json preserves the FULL payload (not stripped to subClusters)
	stdout, _, err = runClusterCLI(t, srv.URL, "get", "-o", "json")
	if err != nil {
		t.Fatalf("cluster get json: %v", err)
	}
	var full map[string]any
	if err := json.Unmarshal([]byte(stdout), &full); err != nil {
		t.Fatalf("json decode: %v\n%s", err, stdout)
	}
	if full["catalogVersion"] != float64(1287) || full["totals"] == nil || full["subClusters"] == nil {
		t.Errorf("cluster status -o json dropped top-level fields: %v", full)
	}

	// yaml preserves the FULL payload
	stdout, _, err = runClusterCLI(t, srv.URL, "status", "-o", "yaml")
	if err != nil {
		t.Fatalf("cluster status yaml: %v", err)
	}
	var y map[string]any
	if err := yaml.Unmarshal([]byte(stdout), &y); err != nil {
		t.Fatalf("yaml decode: %v\n%s", err, stdout)
	}
	if y["catalogVersion"] == nil || y["totals"] == nil || y["subClusters"] == nil {
		t.Errorf("cluster status -o yaml dropped top-level fields: %v", y)
	}
}

func TestClusterSubClustersAndRetire(t *testing.T) {
	var paths []string
	retireConflict := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.Method+" "+r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/cluster/sub-clusters":
			_, _ = w.Write([]byte(`{"subClusters":[{"id":1,"state":"active","nodes":["n1"],"leader":"n1","namespaces":0,"queues":0,"pushPerSecond":0,"popPerSecond":0,"busiestNode":null,"hot":false}]}`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/sub-clusters/1/retire":
			if retireConflict {
				w.WriteHeader(http.StatusConflict)
				_, _ = w.Write([]byte(`{"code":"not_empty","error":"sub-cluster 1 still holds namespaces: move them first","namespaces":["billing"],"holdsHistoryFor":[]}`))
				return
			}
			_, _ = w.Write([]byte(`{"id":1,"state":"retired"}`))
		}
	}))
	defer srv.Close()

	stdout, _, err := runClusterCLI(t, srv.URL, "sc", "-o", "table")
	if err != nil {
		t.Fatalf("cluster sc: %v", err)
	}
	if !strings.Contains(stdout, "active") || !strings.Contains(stdout, "n1") {
		t.Errorf("unexpected sc table:\n%s", stdout)
	}

	stdout, _, err = runClusterCLI(t, srv.URL, "retire", "1", "-o", "table")
	if err != nil {
		t.Fatalf("cluster retire 1: %v", err)
	}
	if !strings.Contains(stdout, "sub-cluster 1: retired") {
		t.Errorf("unexpected retire output: %q", stdout)
	}

	retireConflict = true
	_, _, err = runClusterCLI(t, srv.URL, "retire", "1")
	if clierr.CodeOf(err) != clierr.CodeServer {
		t.Errorf("retire 409 should exit %d, got %d (%v)", clierr.CodeServer, clierr.CodeOf(err), err)
	}
	if !strings.Contains(err.Error(), "not_empty") || !strings.Contains(err.Error(), "billing") {
		t.Errorf("retire 409 missing refusal details: %v", err)
	}
}

func TestClusterMovesListStatusCancelUndo(t *testing.T) {
	var queries []string
	var called []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = append(called, r.Method+" "+r.URL.Path)
		if r.URL.Path == "/api/v1/cluster/moves" {
			queries = append(queries, r.URL.RawQuery)
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/cluster/moves":
			_, _ = w.Write([]byte(`{"moves":[{
				"id":"m-1","tenant":"acme","namespaces":["billing"],"from":0,"to":1,
				"step":"copyingMessages","messages":{"bytesCopied":1048576,"bytesTotal":2097152},
				"pausedMs":null,"error":null,"canCancel":true,"canUndo":false
			}]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/cluster/moves/m-1":
			_, _ = w.Write([]byte(`{
				"id":"m-1","tenant":"acme","namespaces":["billing"],"from":0,"to":1,
				"step":"keeping","messages":{"bytesCopied":2097152,"bytesTotal":2097152},
				"pausedMs":1800,"error":null,"canCancel":false,"canUndo":true
			}`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/moves/m-1/cancel":
			_, _ = w.Write([]byte(`{"id":"m-1","step":"copyingMessages"}`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/moves/m-1/undo":
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"id":"m-undo-1"}`))
		}
	}))
	defer srv.Close()

	// moves (all)
	stdout, _, err := runClusterCLI(t, srv.URL, "moves", "-o", "table")
	if err != nil {
		t.Fatalf("cluster moves: %v", err)
	}
	for _, want := range []string{"ID", "TENANT", "NAMESPACES", "FROM", "TO", "STEP", "BYTES", "PAUSED", "ERROR", "m-1", "acme", "billing", "copyingMessages"} {
		if !strings.Contains(stdout, want) {
			t.Errorf("moves table missing %q:\n%s", want, stdout)
		}
	}

	// moves --running
	_, _, err = runClusterCLI(t, srv.URL, "moves", "--running", "-o", "json")
	if err != nil {
		t.Fatalf("cluster moves --running: %v", err)
	}
	if len(queries) != 2 || queries[0] != "state=all" || queries[1] != "state=running" {
		t.Errorf("queries = %v, want [state=all state=running]", queries)
	}

	// move-status
	stdout, _, err = runClusterCLI(t, srv.URL, "move-status", "m-1", "-o", "table")
	if err != nil {
		t.Fatalf("move-status: %v", err)
	}
	if !strings.Contains(stdout, "keeping") || !strings.Contains(stdout, "1800ms") {
		t.Errorf("move-status table missing step/paused:\n%s", stdout)
	}

	// move-cancel
	stdout, _, err = runClusterCLI(t, srv.URL, "move-cancel", "m-1", "-o", "table")
	if err != nil {
		t.Fatalf("move-cancel: %v", err)
	}
	if !strings.Contains(stdout, "cancelled move m-1") {
		t.Errorf("unexpected cancel output: %q", stdout)
	}

	// move-undo
	stdout, _, err = runClusterCLI(t, srv.URL, "move-undo", "m-1", "-o", "table")
	if err != nil {
		t.Fatalf("move-undo: %v", err)
	}
	if !strings.Contains(stdout, "started undo move m-undo-1") {
		t.Errorf("unexpected undo output: %q", stdout)
	}
}

// move-take-back sends the caller's word on the loss as it is: without
// --accept-loss the broker refuses, and its answer names what would be lost.
// With --wait the command ends when the move says that the old sub-cluster
// serves the namespace again.
func TestClusterMoveTakeBack(t *testing.T) {
	origPoll := movePollInterval
	movePollInterval = 5 * time.Millisecond
	t.Cleanup(func() { movePollInterval = origPoll })

	var bodies []map[string]any
	polls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/moves/m-1/take-back":
			var b map[string]any
			_ = json.NewDecoder(r.Body).Decode(&b)
			bodies = append(bodies, b)
			if b["acceptLoss"] != true {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"code":"loss_not_accepted","error":"what was written since 2026-12-18T09:00:05.123Z is lost","move":"m-1"}`))
				return
			}
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"move":"m-1","subCluster":0,"done":false,"text":"sub-cluster 0 serves billing again in a moment"}`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/cluster/moves/m-1":
			polls++
			done := `null`
			if polls >= 3 {
				done = `"2026-12-18T09:20:00.000Z"`
			}
			_, _ = w.Write([]byte(`{"id":"m-1","from":0,"to":1,"step":"keeping","takeBack":{"at":"2026-12-18T09:19:00.000Z","doneAt":` + done + `}}`))
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
		}
	}))
	defer srv.Close()

	// Without the flag: refused, and the refusal reaches the person.
	_, _, err := runClusterCLI(t, srv.URL, "move-take-back", "m-1", "-o", "table")
	if clierr.CodeOf(err) != clierr.CodeServer {
		t.Fatalf("take-back without --accept-loss should exit %d, got %d (%v)", clierr.CodeServer, clierr.CodeOf(err), err)
	}
	if !strings.Contains(err.Error(), "loss_not_accepted") || !strings.Contains(err.Error(), "2026-12-18T09:00:05.123Z") {
		t.Errorf("the refusal must name the loss: %v", err)
	}
	if len(bodies) != 1 || bodies[0]["acceptLoss"] != false {
		t.Errorf("body without the flag = %v, want acceptLoss false", bodies)
	}

	// With the flag: accepted, and the broker's own words are shown.
	stdout, _, err := runClusterCLI(t, srv.URL, "move-take-back", "m-1", "--accept-loss", "-o", "table")
	if err != nil {
		t.Fatalf("take-back --accept-loss: %v", err)
	}
	if len(bodies) != 2 || bodies[1]["acceptLoss"] != true {
		t.Errorf("body with the flag = %v, want acceptLoss true", bodies)
	}
	if !strings.Contains(stdout, "sub-cluster 0 serves billing again in a moment") {
		t.Errorf("unexpected take-back output: %q", stdout)
	}
	if polls != 0 {
		t.Errorf("without --wait the move is not polled, got %d polls", polls)
	}

	// With --wait: polled until the take-back is done.
	stdout, _, err = runClusterCLI(t, srv.URL, "move-take-back", "m-1", "--accept-loss", "--wait", "-o", "table")
	if err != nil {
		t.Fatalf("take-back --wait: %v", err)
	}
	if polls != 3 {
		t.Errorf("polls = %d, want 3", polls)
	}
	if !strings.Contains(stdout, "move m-1 is taken back: sub-cluster 0 serves the namespace again") {
		t.Errorf("unexpected --wait output: %q", stdout)
	}
}

func TestClusterMoveWireAndWaitPolling(t *testing.T) {
	origPoll := movePollInterval
	movePollInterval = 5 * time.Millisecond
	t.Cleanup(func() { movePollInterval = origPoll })

	var postBodies []map[string]any
	steps := []string{"registered", "copyingMessages", "frozen", "keeping"}
	pollIdx := 0

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/moves":
			var b map[string]any
			_ = json.NewDecoder(r.Body).Decode(&b)
			postBodies = append(postBodies, b)
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"id":"m-poll"}`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/cluster/moves/m-poll":
			s := steps[min(pollIdx, len(steps)-1)]
			pollIdx++
			_, _ = w.Write([]byte(`{"id":"m-poll","tenant":"acme","namespaces":["billing"],"from":0,"to":2,"step":"` + s + `","pausedMs":900}`))
		}
	}))
	defer srv.Close()

	// Without --skip-consumed: skipConsumed must be omitted.
	stdout, _, err := runClusterCLI(t, srv.URL, "move", "billing", "--to", "1", "-o", "json")
	if err != nil {
		t.Fatalf("cluster move: %v", err)
	}
	if postBodies[0]["tenant"] != "" || postBodies[0]["to"] != float64(1) {
		t.Errorf("unexpected body[0]: %v", postBodies[0])
	}
	if _, has := postBodies[0]["skipConsumed"]; has {
		t.Errorf("skipConsumed must be omitted when false: %v", postBodies[0])
	}
	nsArr, _ := postBodies[0]["namespaces"].([]any)
	if len(nsArr) != 1 || nsArr[0] != "billing" {
		t.Errorf("namespaces = %v, want [billing]", nsArr)
	}
	if !strings.Contains(stdout, `"m-poll"`) {
		t.Errorf("unexpected stdout: %s", stdout)
	}

	// With --tenant, --skip-consumed, and --wait
	stdout, stderr, err := runClusterCLI(t, srv.URL, "move", "billing", "--to", "2", "--tenant", "acme", "--skip-consumed", "--wait", "-o", "json")
	if err != nil {
		t.Fatalf("cluster move --wait: %v", err)
	}
	if postBodies[1]["tenant"] != "acme" || postBodies[1]["to"] != float64(2) || postBodies[1]["skipConsumed"] != true {
		t.Errorf("unexpected body[1]: %v", postBodies[1])
	}
	if pollIdx != len(steps) {
		t.Errorf("poll count = %d, want %d", pollIdx, len(steps))
	}
	if !strings.Contains(stderr, "move m-poll: copyingMessages") || !strings.Contains(stderr, "move m-poll: keeping") {
		t.Errorf("expected step progress on stderr, got: %q", stderr)
	}
	var finalMove map[string]any
	if err := json.Unmarshal([]byte(stdout), &finalMove); err != nil {
		t.Fatalf("wait stdout not json: %v\n%s", err, stdout)
	}
	if finalMove["step"] != "keeping" {
		t.Errorf("final step = %v, want keeping", finalMove["step"])
	}

	// Failed terminal step returns non-zero server error while still printing final move
	steps = []string{"copyingMessages", "failed"}
	pollIdx = 0
	srvFail := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost {
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"id":"m-fail"}`))
			return
		}
		s := steps[min(pollIdx, len(steps)-1)]
		pollIdx++
		_, _ = w.Write([]byte(`{"id":"m-fail","step":"` + s + `","error":{"code":"pause_too_long","message":"exceeded 5000ms"}}`))
	}))
	defer srvFail.Close()

	stdout, _, err = runClusterCLI(t, srvFail.URL, "move", "billing", "--to", "2", "--wait", "-o", "json")
	if clierr.CodeOf(err) != clierr.CodeServer {
		t.Fatalf("failed move --wait should exit %d, got %d (%v)", clierr.CodeServer, clierr.CodeOf(err), err)
	}
	if !strings.Contains(err.Error(), "pause_too_long") {
		t.Errorf("error missing failure reason: %v", err)
	}
	if !strings.Contains(stdout, `"failed"`) {
		t.Errorf("stdout should still carry final move json: %s", stdout)
	}

	// calledOff terminal step also returns non-zero server error
	steps = []string{"calledOff"}
	pollIdx = 0
	_, _, err = runClusterCLI(t, srvFail.URL, "move", "billing", "--to", "2", "--wait", "-o", "table")
	if clierr.CodeOf(err) != clierr.CodeServer {
		t.Fatalf("calledOff move --wait should exit %d, got %d (%v)", clierr.CodeServer, clierr.CodeOf(err), err)
	}

	// QUEEN_TENANT fallback when --tenant is not passed
	t.Setenv("QUEEN_TENANT", "env-acme")
	stop := captureStdio(t)
	resetClusterFlags()
	err = runCLI(t, srv.URL, "cluster", "move", "billing", "--to", "1", "-o", "json")
	_, _ = stop()
	if err != nil {
		t.Fatalf("cluster move with QUEEN_TENANT: %v", err)
	}
	if got := postBodies[len(postBodies)-1]["tenant"]; got != "env-acme" {
		t.Errorf("QUEEN_TENANT fallback = %v, want env-acme", got)
	}
}

func TestClusterHomesMoveHomeAndDefaultHome(t *testing.T) {
	origPoll := movePollInterval
	movePollInterval = 5 * time.Millisecond
	t.Cleanup(func() { movePollInterval = origPoll })

	var moveHomeBodies []map[string]any
	var defaultHomeBody map[string]any
	pollCount := 0

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/cluster/homes":
			_, _ = w.Write([]byte(`{"defaultHome":0,"homes":{"acme":1,"beta":2}}`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/homes/move":
			var b map[string]any
			_ = json.NewDecoder(r.Body).Decode(&b)
			moveHomeBodies = append(moveHomeBodies, b)
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"id":"m-home-1"}`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/cluster/moves/m-home-1":
			pollCount++
			_, _ = w.Write([]byte(`{"id":"m-home-1","tenant":"acme","namespaces":[""],"from":0,"to":2,"step":"done","pausedMs":320}`))
		case r.Method == http.MethodPut && r.URL.Path == "/api/v1/cluster/homes/default":
			_ = json.NewDecoder(r.Body).Decode(&defaultHomeBody)
			if defaultHomeBody["subCluster"] != float64(0) {
				w.WriteHeader(http.StatusConflict)
				_, _ = w.Write([]byte(`{"code":"default_home_fixed","defaultHome":0,"error":"move its home there with POST /api/v1/cluster/homes/move"}`))
				return
			}
			_, _ = w.Write([]byte(`{"defaultHome":0}`))
		}
	}))
	defer srv.Close()

	// homes table
	stdout, _, err := runClusterCLI(t, srv.URL, "homes", "-o", "table")
	if err != nil {
		t.Fatalf("cluster homes: %v", err)
	}
	for _, want := range []string{"Default home: sub-cluster 0", "TENANT", "SUB-CLUSTER", "acme", "1", "beta", "2"} {
		if !strings.Contains(stdout, want) {
			t.Errorf("homes table missing %q:\n%s", want, stdout)
		}
	}

	// move-home with numeric --to and --tenant (no --skip-consumed)
	_, _, err = runClusterCLI(t, srv.URL, "move-home", "--to", "2", "--tenant", "acme", "-o", "json")
	if err != nil {
		t.Fatalf("move-home numeric: %v", err)
	}
	if moveHomeBodies[0]["tenant"] != "acme" || moveHomeBodies[0]["to"] != float64(2) {
		t.Errorf("unexpected move-home body[0]: %v", moveHomeBodies[0])
	}
	if _, has := moveHomeBodies[0]["skipConsumed"]; has {
		t.Errorf("skipConsumed must be omitted when false: %v", moveHomeBodies[0])
	}

	// move-home with --to auto, --skip-consumed, and --wait
	stdout, _, err = runClusterCLI(t, srv.URL, "move-home", "--to", "auto", "--tenant", "acme", "--skip-consumed", "--wait", "-o", "table")
	if err != nil {
		t.Fatalf("move-home auto --wait: %v", err)
	}
	if moveHomeBodies[1]["to"] != "auto" || moveHomeBodies[1]["skipConsumed"] != true {
		t.Errorf("unexpected move-home body[1]: %v", moveHomeBodies[1])
	}
	if pollCount != 1 {
		t.Errorf("expected 1 poll for immediate done step, got %d", pollCount)
	}
	if !strings.Contains(stdout, "move m-home-1: done (paused 320ms)") {
		t.Errorf("unexpected move-home --wait output: %q", stdout)
	}

	// default-home: the broker takes 0 alone, and says what to do instead
	stdout, _, err = runClusterCLI(t, srv.URL, "default-home", "0", "-o", "table")
	if err != nil {
		t.Fatalf("default-home: %v", err)
	}
	if !strings.Contains(stdout, "default home set to sub-cluster 0") {
		t.Errorf("unexpected default-home output: %q", stdout)
	}
	_, _, err = runClusterCLI(t, srv.URL, "default-home", "2", "-o", "table")
	if defaultHomeBody["subCluster"] != float64(2) {
		t.Errorf("default-home body = %v, want subCluster=2", defaultHomeBody)
	}
	if err == nil || !strings.Contains(err.Error(), "409 default_home_fixed: move its home there with POST /api/v1/cluster/homes/move") {
		t.Errorf("default-home 2: %v, want the broker's refusal", err)
	}

	// Also verify homes array shape ([{"tenant":..., "subCluster":...}])
	srvArr := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"defaultHome":1,"homes":[{"tenant":"","subCluster":1,"version":2,"move":null},{"tenant":"zeta","subCluster":3,"version":5,"move":"m-9"}]}`))
	}))
	defer srvArr.Close()

	stdout, _, err = runClusterCLI(t, srvArr.URL, "homes", "-o", "wide")
	if err != nil {
		t.Fatalf("cluster homes array shape: %v", err)
	}
	for _, want := range []string{"Default home: sub-cluster 1", "(default)", "zeta", "3", "m-9"} {
		if !strings.Contains(stdout, want) {
			t.Errorf("homes array wide table missing %q:\n%s", want, stdout)
		}
	}
}

func TestClusterAdviceCommands(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/cluster/advice":
			_, _ = w.Write([]byte(`{"advice":[{
				"id":"a-1","kind":"move","state":"waiting",
				"what":"Move analytics from sub-cluster 1 to sub-cluster 2",
				"why":"queen-1-2 used 7.4 of 8 cores",
				"after":"queen-1-2 at about 5.2 cores"
			}]}`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/advice/a-1/start":
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"id":"m-adv-1"}`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/cluster/advice/a-1/dismiss":
			_, _ = w.Write([]byte(`{"id":"a-1","state":"dismissed"}`))
		}
	}))
	defer srv.Close()

	stdout, _, err := runClusterCLI(t, srv.URL, "advice", "-o", "table")
	if err != nil {
		t.Fatalf("cluster advice: %v", err)
	}
	for _, want := range []string{"ID", "KIND", "STATE", "WHAT", "WHY", "AFTER", "a-1", "move", "waiting", "Move analytics"} {
		if !strings.Contains(stdout, want) {
			t.Errorf("advice table missing %q:\n%s", want, stdout)
		}
	}

	stdout, _, err = runClusterCLI(t, srv.URL, "advice-start", "a-1", "-o", "table")
	if err != nil {
		t.Fatalf("advice-start: %v", err)
	}
	if !strings.Contains(stdout, "started move m-adv-1 from advice a-1") {
		t.Errorf("unexpected advice-start output: %q", stdout)
	}

	stdout, _, err = runClusterCLI(t, srv.URL, "advice-dismiss", "a-1", "-o", "table")
	if err != nil {
		t.Fatalf("advice-dismiss: %v", err)
	}
	if !strings.Contains(stdout, "dismissed advice a-1") {
		t.Errorf("unexpected advice-dismiss output: %q", stdout)
	}
}

func TestClusterLinkAndPromote(t *testing.T) {
	promoted := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/system/link":
			_, _ = w.Write([]byte(`{
				"role": "standby",
				"groups": [
					{
						"group": 0, "role": "standby", "leader": true, "source": "src-0:7400",
						"position": {"index": 41233, "term": 7, "nowUs": 1759900000000000},
						"follower": {"state": "following", "source": "src-0:7400", "lagEntries": 7, "lagMs": 120, "error": null},
						"readers": [{"name": "eu-west", "after": 41200, "idleMs": 30}],
						"holding": true
					},
					{
						"group": 1, "role": "standby", "leader": false, "source": "src-1:7401",
						"position": {"index": 9001, "term": 3, "nowUs": 1759900000000000},
						"follower": {"state": "idle", "source": "src-1:7401", "lagEntries": 0, "lagMs": 0, "error": null}
					}
				]
			}`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/system/link/promote":
			promoted++
			_, _ = w.Write([]byte(`{"role":"promoted","groups":[{"group":0,"role":"promoted"},{"group":1,"role":"promoted"}]}`))
		}
	}))
	defer srv.Close()

	// link table
	stdout, _, err := runClusterCLI(t, srv.URL, "link", "-o", "table")
	if err != nil {
		t.Fatalf("cluster link: %v", err)
	}
	for _, want := range []string{
		"Cluster role: standby",
		"GROUP", "ROLE", "LEADER", "STATE", "SOURCE", "APPLIED", "LAG", "STANDBYS",
		"src-0:7400", "41,233", "7 entries / 120ms", "eu-west@41200", "following", "9,001",
	} {
		if !strings.Contains(stdout, want) {
			t.Errorf("link table missing %q:\n%s", want, stdout)
		}
	}

	// link-promote without --yes on non-TTY must refuse without calling broker
	origTTY := stdinIsTTY
	stdinIsTTY = func() bool { return false }
	t.Cleanup(func() { stdinIsTTY = origTTY })

	_, _, err = runClusterCLI(t, srv.URL, "link-promote")
	if clierr.CodeOf(err) != clierr.CodeUser {
		t.Fatalf("link-promote without --yes should exit %d, got %d (%v)", clierr.CodeUser, clierr.CodeOf(err), err)
	}
	if promoted != 0 {
		t.Errorf("broker was called despite refusal (%d times)", promoted)
	}

	// link-promote interactive TTY confirmation ("promote")
	rPipe, wPipe, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	origStdin := os.Stdin
	os.Stdin = rPipe
	t.Cleanup(func() { os.Stdin = origStdin })
	stdinIsTTY = func() bool { return true }
	_, _ = wPipe.WriteString("promote\n")
	_ = wPipe.Close()

	stdout, _, err = runClusterCLI(t, srv.URL, "link-promote", "-o", "table")
	if err != nil {
		t.Fatalf("link-promote tty confirm: %v", err)
	}
	if promoted != 1 || !strings.Contains(stdout, "promoted cluster link (role=promoted)") {
		t.Errorf("promoted=%d stdout=%q", promoted, stdout)
	}
	stdinIsTTY = func() bool { return false }

	// link-promote with --yes
	stdout, _, err = runClusterCLI(t, srv.URL, "link-promote", "--yes", "-o", "json")
	if err != nil {
		t.Fatalf("link-promote --yes: %v", err)
	}
	if promoted != 2 || !strings.Contains(stdout, `"promoted"`) {
		t.Errorf("promoted=%d stdout=%q", promoted, stdout)
	}

	// link-promote interactive TTY declined ("no") does not call broker
	rPipe2, wPipe2, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	os.Stdin = rPipe2
	stdinIsTTY = func() bool { return true }
	_, _ = wPipe2.WriteString("no\n")
	_ = wPipe2.Close()

	_, _, err = runClusterCLI(t, srv.URL, "link-promote")
	if clierr.CodeOf(err) != clierr.CodeUser {
		t.Errorf("declined TTY promote should exit %d, got %d (%v)", clierr.CodeUser, clierr.CodeOf(err), err)
	}
	if promoted != 2 {
		t.Errorf("declined TTY promote called broker (promoted=%d)", promoted)
	}
	stdinIsTTY = func() bool { return false }

	// Single-group GET /api/v1/system/link shape
	srvSingle := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"role":"primary","leader":true}`))
	}))
	defer srvSingle.Close()

	stdout, _, err = runClusterCLI(t, srvSingle.URL, "link", "-o", "table")
	if err != nil {
		t.Fatalf("single-group link: %v", err)
	}
	if !strings.Contains(stdout, "Cluster role: primary") || !strings.Contains(stdout, "primary") {
		t.Errorf("unexpected single-group link table:\n%s", stdout)
	}
}

func TestClusterErrorMapping(t *testing.T) {
	cases := []struct {
		name     string
		status   int
		body     string
		wantCode int
		wantSub  []string
	}{
		{
			name:     "404 no_catalog exits user error with explanation",
			status:   http.StatusNotFound,
			body:     `{"code":"no_catalog","error":"this cluster has no catalog: it is not made of sub-clusters"}`,
			wantCode: clierr.CodeUser,
			wantSub:  []string{"no_catalog", "cluster version >= 10"},
		},
		{
			name:     "404 route_blocked delegates to blockedErr",
			status:   http.StatusNotFound,
			body:     `{"code":"route_blocked","error":"not available"}`,
			wantCode: clierr.CodeUser,
			wantSub:  []string{"queen-proxy", "operator-only"},
		},
		{
			name:     "409 move_running carries move id",
			status:   http.StatusConflict,
			body:     `{"code":"move_running","error":"move m-9 is running in sub-cluster 1","move":"m-9","subCluster":1}`,
			wantCode: clierr.CodeServer,
			wantSub:  []string{"move_running", "m-9"},
		},
		{
			name:     "422 splits_a_route carries needs",
			status:   http.StatusUnprocessableEntity,
			body:     `{"code":"splits_a_route","error":"must move together","needs":["orders","inventory"]}`,
			wantCode: clierr.CodeServer,
			wantSub:  []string{"splits_a_route", "orders"},
		},
		{
			name:     "401 unauthorized exits auth code",
			status:   http.StatusUnauthorized,
			body:     `{"code":"unauthorized","error":"invalid token"}`,
			wantCode: clierr.CodeAuth,
			wantSub:  []string{"unauthorized", "invalid token"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()

			_, _, err := runClusterCLI(t, srv.URL, "status")
			if err == nil {
				t.Fatalf("expected error for status %d", tc.status)
			}
			if got := clierr.CodeOf(err); got != tc.wantCode {
				t.Errorf("exit code = %d, want %d (err=%v)", got, tc.wantCode, err)
			}
			for _, sub := range tc.wantSub {
				if !strings.Contains(err.Error(), sub) {
					t.Errorf("error %q missing %q", err.Error(), sub)
				}
			}
		})
	}
}
