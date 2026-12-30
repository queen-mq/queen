package broker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"k8s.io/client-go/rest"
)

// Direct reaches a pod at its own DNS name under the headless Service. It
// needs a network path from the operator to the broker port of every pod.
type Direct struct {
	HTTP *http.Client
	// "<cluster>-headless.<namespace>.svc.<cluster domain>"
	Domain string
	Port   int32
	// The admin token every call carries, for a broker that runs with
	// JWT_ENABLED: it keeps the membership and the cluster's routes for that
	// role. Empty: none is sent.
	Token string
}

func (d *Direct) Do(ctx context.Context, pod, method, path string, body []byte) (int, []byte, error) {
	url := fmt.Sprintf("http://%s%s", net.JoinHostPort(pod+"."+d.Domain, strconv.Itoa(int(d.Port))), path)
	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if d.Token != "" {
		req.Header.Set("Authorization", "Bearer "+d.Token)
	}
	res, err := d.HTTP.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer res.Body.Close()
	out, err := io.ReadAll(io.LimitReader(res.Body, 4<<20))
	return res.StatusCode, out, err
}

// ViaAPIServer reaches a pod through the Kubernetes API server's pod proxy.
// It needs the pods/proxy permission and no network path of its own, which
// is what lets the operator run outside the cluster. It carries no token for
// the broker: the API server reads a request's Authorization as the caller's
// own and does not pass it on.
type ViaAPIServer struct {
	REST      rest.Interface
	Namespace string
	Port      int32
}

func (v *ViaAPIServer) Do(ctx context.Context, pod, method, path string, body []byte) (int, []byte, error) {
	// The query goes as the request's own parameters, which the API server
	// passes on to the pod: in the suffix its `?` would be escaped into the
	// path, and the broker would never see `?group=`.
	path, rawQuery, _ := strings.Cut(path, "?")
	req := v.REST.Verb(method).
		Namespace(v.Namespace).
		Resource("pods").
		Name(net.JoinHostPort(pod, strconv.Itoa(int(v.Port)))).
		SubResource("proxy").
		Suffix(path)
	if rawQuery != "" {
		q, err := url.ParseQuery(rawQuery)
		if err != nil {
			return 0, nil, fmt.Errorf("the query of %s: %w", path, err)
		}
		for k, vs := range q {
			for _, val := range vs {
				req = req.Param(k, val)
			}
		}
	}
	if body != nil {
		req = req.SetHeader("Content-Type", "application/json").Body(body)
	}
	res := req.Do(ctx)
	var status int
	res.StatusCode(&status)
	out, err := res.Raw()
	if status == 0 {
		return 0, nil, err
	}
	// A failure of the proxy itself (the pod does not answer, the name does
	// not exist) comes back as a Kubernetes Status object, not from the broker.
	var st struct {
		Kind    string `json:"kind"`
		Message string `json:"message"`
	}
	if status >= 400 && json.Unmarshal(out, &st) == nil && st.Kind == "Status" {
		return 0, nil, fmt.Errorf("the API server could not reach %s: %s", pod, st.Message)
	}
	// The broker answered: its status and body are the result, whatever
	// client-go makes of a non-2xx.
	return status, out, nil
}
