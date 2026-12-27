package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/dashboard"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/store"
)

type fakePoliciesService struct {
	policies []store.TablePolicy
	err      error
}

func (f *fakePoliciesService) ListPolicies(_ context.Context) ([]store.TablePolicy, error) {
	return f.policies, f.err
}

type stubPolicyDashboardService struct {
	tables *dashboard.TableList
}

func (s *stubPolicyDashboardService) GetOverview(context.Context) (*dashboard.Overview, error) {
	return nil, nil
}
func (s *stubPolicyDashboardService) ListIncidents(context.Context, dashboard.IncidentFilter) (*dashboard.IncidentList, error) {
	return nil, nil
}
func (s *stubPolicyDashboardService) ListSteps(context.Context, dashboard.StepFilter) (*dashboard.StepList, error) {
	return nil, nil
}
func (s *stubPolicyDashboardService) GetStep(context.Context, string) (*dashboard.StepDetail, error) {
	return nil, nil
}
func (s *stubPolicyDashboardService) GetLineage(context.Context, string, dashboard.LineageOptions) (*dashboard.LineageGraph, error) {
	return nil, nil
}
func (s *stubPolicyDashboardService) ListTables(context.Context) (*dashboard.TableList, error) {
	return s.tables, nil
}
func (s *stubPolicyDashboardService) ListTableRows(context.Context, string, dashboard.TableRowFilter) (*dashboard.TableRowList, error) {
	return nil, nil
}
func (s *stubPolicyDashboardService) GetTableRowHistory(context.Context, string, string) (*dashboard.RowHistory, error) {
	return nil, nil
}
func (s *stubPolicyDashboardService) GetTableRowDiff(context.Context, string, string, time.Time) (*dashboard.RowDiff, error) {
	return nil, nil
}

// TestM7_1_I6_I12_PoliciesEndpointAndTablesPolicy verifies GET /v1/policies
// response shape (empty [] and populated with delta_columns / reversal_config)
// and the policy field on GET /v1/tables.
func TestM7_1_I6_I12_PoliciesEndpointAndTablesPolicy(t *testing.T) {
	pSvc := &fakePoliciesService{
		policies: []store.TablePolicy{
			{
				TableName:    "Accounts",
				Policy:       store.PolicyDeltaReconcile,
				DeltaColumns: []string{"Balance"},
			},
			{
				TableName: "LedgerEntries",
				Policy:    store.PolicyAppendReversal,
				ReversalConfig: &store.ReversalConfig{
					Mode:            store.ReversalModeRow,
					NegateColumns:   []string{"Amount"},
					KeyColumns:      map[string]string{"EntryId": store.ReversalKeyGenerateUUID},
					SetColumns:      map[string]any{"EntryType": "REVERSAL"},
					ReferenceColumn: "ReversesEntryId",
					IncidentColumn:  "RetconIncidentId",
				},
			},
		},
	}

	dSvc := &stubPolicyDashboardService{
		tables: &dashboard.TableList{
			Tables: []dashboard.TableInfo{
				{Name: "Accounts", TrackingMode: store.TrackingModeInline, Policy: store.PolicyDeltaReconcile, PrimaryKeys: []string{"AccountId"}, Columns: []dashboard.TableColumn{}},
				{Name: "LedgerEntries", TrackingMode: store.TrackingModeSidecar, Policy: store.PolicyAppendReversal, PrimaryKeys: []string{"EntryId"}, Columns: []dashboard.TableColumn{}},
			},
		},
	}

	srv := NewServer(nil, WithPolicies(pSvc), WithDashboard(dSvc))

	// 1. GET /v1/policies
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/policies", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/policies status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	var pResp struct {
		Policies []store.TablePolicy `json:"policies"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &pResp); err != nil {
		t.Fatalf("decode /v1/policies: %v", err)
	}
	if len(pResp.Policies) != 2 ||
		pResp.Policies[0].TableName != "Accounts" ||
		pResp.Policies[0].Policy != store.PolicyDeltaReconcile ||
		len(pResp.Policies[0].DeltaColumns) != 1 ||
		pResp.Policies[1].TableName != "LedgerEntries" ||
		pResp.Policies[1].ReversalConfig == nil ||
		pResp.Policies[1].ReversalConfig.ReferenceColumn != "ReversesEntryId" {
		t.Fatalf("unexpected /v1/policies payload: %+v", pResp.Policies)
	}

	// 2. GET /v1/tables exposes policy field on every entry.
	recT := httptest.NewRecorder()
	srv.ServeHTTP(recT, httptest.NewRequest(http.MethodGet, "/v1/tables", nil))
	if recT.Code != http.StatusOK {
		t.Fatalf("GET /v1/tables status = %d, want 200", recT.Code)
	}
	var tResp dashboard.TableList
	if err := json.Unmarshal(recT.Body.Bytes(), &tResp); err != nil {
		t.Fatalf("decode /v1/tables: %v", err)
	}
	if len(tResp.Tables) != 2 || tResp.Tables[0].Policy != store.PolicyDeltaReconcile || tResp.Tables[1].Policy != store.PolicyAppendReversal {
		t.Fatalf("unexpected /v1/tables policies: %+v", tResp.Tables)
	}

	// 3. Nil slice encodes as empty JSON array [], never null.
	emptySrv := NewServer(nil, WithPolicies(&fakePoliciesService{policies: nil}))
	recE := httptest.NewRecorder()
	emptySrv.ServeHTTP(recE, httptest.NewRequest(http.MethodGet, "/v1/policies", nil))
	if recE.Code != http.StatusOK {
		t.Fatalf("GET /v1/policies (empty) status = %d, want 200", recE.Code)
	}
	if body := recE.Body.String(); body != "{\"policies\":[]}\n" {
		t.Fatalf("GET /v1/policies (empty) body = %q, want {\"policies\":[]}\\n", body)
	}
}
