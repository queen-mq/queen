package cmd

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	clierr "github.com/smartpricing/queen/clients/client-cli/v2/internal/errors"
	queen "github.com/smartpricing/queen/clients/client-go/v2"
)

// codeRouteBlocked is queen-proxy's machine-readable code for an
// operator-only broker surface. The proxy fails closed on those routes and
// answers 404 (not 403) so a tenant learns nothing about the broker's shape -
// which means the SDK error reaching the user is indistinguishable from a
// typo'd URL unless the command says what it was reaching for.
const codeRouteBlocked = "route_blocked"

// blockedErr classifies an SDK error from a command whose broker route the
// proxy may refuse. `surface` names that route and `alt` says what to run
// instead (empty when nothing replaces it). Any other error keeps the
// standard exit code 2; a blocked route is exit 1, since no retry helps and
// the fix is to run a different command.
func blockedErr(err error, surface, alt string) error {
	var he *queen.HTTPError
	if errors.As(err, &he) && he.StatusCode == http.StatusNotFound && he.Code == codeRouteBlocked {
		msg := fmt.Sprintf("%s is an operator-only broker surface; queen-proxy does not expose it to tenant credentials", surface)
		if alt != "" {
			msg += "; " + alt
		}
		return clierr.Userf("%s", msg)
	}
	return clierr.Server(err)
}

// apiErr classifies an HTTP/transport error from the direct JSON helpers in
// internal/sdk using the CLI's exit-code conventions:
//   - 404 route_blocked  -> exit 1 via blockedErr (operator-only surface behind proxy)
//   - 404 no_catalog     -> exit 1 (cluster has no catalog / sub-clusters disabled)
//   - 401 / 403          -> exit 3 (clierr.CodeAuth)
//   - all other 4xx/5xx  -> exit 2 (clierr.CodeServer) with parsed refusal code/message
func apiErr(err error, surface, alt string) error {
	if err == nil {
		return nil
	}
	var he *queen.HTTPError
	if errors.As(err, &he) {
		if he.StatusCode == http.StatusNotFound && he.Code == codeRouteBlocked {
			return blockedErr(err, surface, alt)
		}
		if he.StatusCode == http.StatusNotFound && he.Code == "no_catalog" {
			return clierr.Userf("%s: %s (sub-clusters require a catalog / cluster version >= 10)", surface, formatHTTPErr(he))
		}
		if he.StatusCode == http.StatusUnauthorized || he.StatusCode == http.StatusForbidden {
			return clierr.Auth(fmt.Errorf("%s: %s", surface, formatHTTPErr(he)))
		}
		return clierr.Server(fmt.Errorf("%s: %s", surface, formatHTTPErr(he)))
	}
	return clierr.Server(fmt.Errorf("%s: %w", surface, err))
}

// formatHTTPErr extracts the broker's structured refusal code, message, and
// actionable context fields from an HTTPError body.
func formatHTTPErr(he *queen.HTTPError) string {
	var body map[string]any
	if err := json.Unmarshal([]byte(he.Body), &body); err != nil || body == nil {
		trimmed := strings.TrimSpace(he.Body)
		if trimmed == "" {
			return fmt.Sprintf("HTTP %d %s", he.StatusCode, http.StatusText(he.StatusCode))
		}
		if len(trimmed) > 240 {
			trimmed = trimmed[:240] + "..."
		}
		return fmt.Sprintf("HTTP %d: %s", he.StatusCode, trimmed)
	}

	code := he.Code
	if code == "" {
		if s, _ := body["code"].(string); s != "" {
			code = s
		} else if s, _ := body["reason"].(string); s != "" {
			code = s
		}
	}
	msg := ""
	for _, k := range []string{"detail", "error", "message"} {
		if s, _ := body[k].(string); s != "" && s != code {
			msg = s
			break
		}
	}

	var extras []string
	for _, k := range []string{
		"move", "subCluster", "namespaces", "holdsHistoryFor", "needs",
		"kvNamespace", "lock", "estimatedPauseMs", "limitMs", "skewMs",
	} {
		v, ok := body[k]
		if !ok || v == nil {
			continue
		}
		if arr, ok := v.([]any); ok && len(arr) == 0 {
			continue
		}
		extras = append(extras, fmt.Sprintf("%s=%v", k, v))
	}

	var sb strings.Builder
	fmt.Fprintf(&sb, "HTTP %d", he.StatusCode)
	if code != "" {
		sb.WriteByte(' ')
		sb.WriteString(code)
	}
	if msg != "" {
		sb.WriteString(": ")
		sb.WriteString(msg)
	}
	if len(extras) > 0 {
		sb.WriteString(" (")
		sb.WriteString(strings.Join(extras, ", "))
		sb.WriteByte(')')
	}
	return sb.String()
}
