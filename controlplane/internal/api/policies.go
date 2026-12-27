package api

import (
	"context"
	"net/http"
	"net/url"
	"sort"

	"cloud.google.com/go/spanner"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

// PoliciesService loads per-table recovery policies for GET /v1/policies.
type PoliciesService interface {
	ListPolicies(ctx context.Context) ([]store.TablePolicy, error)
}

func init() {
	registerExtension(func(s *Server) {
		if policiesRouteRegistered(s.Mux()) {
			return
		}
		if s.Client() == nil {
			return
		}
		registerPoliciesRoutes(s.Mux(), &spannerPoliciesService{client: s.Client()})
	})
}

// WithPolicies attaches a custom PoliciesService (primarily for offline unit tests).
func WithPolicies(svc PoliciesService) ServerOption {
	return func(s *Server) {
		if svc == nil || policiesRouteRegistered(s.Mux()) {
			return
		}
		registerPoliciesRoutes(s.Mux(), svc)
	}
}

func policiesRouteRegistered(mux *http.ServeMux) bool {
	req := &http.Request{
		Method: http.MethodGet,
		URL:    &url.URL{Path: "/v1/policies"},
	}
	_, pattern := mux.Handler(req)
	return pattern == "GET /v1/policies"
}

func registerPoliciesRoutes(mux *http.ServeMux, svc PoliciesService) {
	mux.HandleFunc("GET /v1/policies", func(w http.ResponseWriter, r *http.Request) {
		policies, err := svc.ListPolicies(r.Context())
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		if policies == nil {
			policies = []store.TablePolicy{}
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"policies": policies,
		})
	})
}

type spannerPoliciesService struct {
	client *spanner.Client
}

// ListPolicies returns effective policies for all discovered business tables
// merged with any explicit rows in retcon.TablePolicies, read from one strong
// read-only snapshot (I6, I12).
func (s *spannerPoliciesService) ListPolicies(ctx context.Context) ([]store.TablePolicy, error) {
	ro := s.client.ReadOnlyTransaction().WithTimestampBound(spanner.StrongRead())
	defer ro.Close()

	catalog, err := store.LoadCatalogWithTx(ctx, ro)
	if err != nil {
		return nil, err
	}
	explicit, err := store.LoadPoliciesWithTx(ctx, ro)
	if err != nil {
		return nil, err
	}

	merged := make(map[string]store.TablePolicy, len(catalog)+len(explicit))
	for name, tbl := range catalog {
		tp := tbl.Policy
		tp.TableName = name
		tp.Policy = tp.EffectivePolicy()
		merged[name] = tp
	}
	for name, tp := range explicit {
		tp.TableName = name
		tp.Policy = tp.EffectivePolicy()
		merged[name] = tp
	}

	names := make([]string, 0, len(merged))
	for name := range merged {
		names = append(names, name)
	}
	sort.Strings(names)

	out := make([]store.TablePolicy, len(names))
	for i, name := range names {
		out[i] = merged[name]
	}
	return out, nil
}
