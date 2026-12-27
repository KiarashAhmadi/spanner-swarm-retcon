package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/contain"
	"github.com/KiarashAhmadi/spanner-swarm-retcon/controlplane/internal/registry"
)

// DatabaseServer binds a logical database ID to its dedicated, unmodified Server.
type DatabaseServer struct {
	ID     string
	Server *Server
}

// DatabaseInfo is one entry returned by GET /v1/databases.
type DatabaseInfo struct {
	ID      string `json:"id"`
	Default bool   `json:"default"`
}

// DatabaseList is the JSON response for GET /v1/databases.
type DatabaseList struct {
	Databases []DatabaseInfo `json:"databases"`
}

// MultiResumeResult reports resume outcomes across every registered database.
// Top-level slices aggregate across all databases for backward compatibility,
// while Databases holds each database's individual ResumeResult keyed by ID.
type MultiResumeResult struct {
	Databases map[string]*contain.ResumeResult `json:"databases"`
	Resumed   []string                         `json:"resumed"`
	Contained []string                         `json:"contained"`
	Resolved  []string                         `json:"resolved"`
	Errors    map[string]string                `json:"errors,omitempty"`
}

// MultiServer is the top-level coordinator HTTP router that wraps one
// unmodified api.Server per registered database (D24):
//   - GET /health -> 200 {"status":"ok"}
//   - GET /v1/databases -> {"databases":[{"id":"...","default":true|false}, ...]}
//   - POST /v1/resume -> resumes every registered database and reports per database
//   - /v1/db/{db}/<rest> -> routes to /v1/<rest> on database {db}'s Server (404 if unknown)
//   - all other unprefixed paths -> routed to the default (first) database's Server
type MultiServer struct {
	mux           *http.ServeMux
	order         []string
	servers       map[string]*Server
	defaultID     string
	defaultServer *Server
}

// NewMultiServer constructs a MultiServer over an ordered slice of per-database
// Servers. The first entry is the default database served for unprefixed paths.
func NewMultiServer(dbs []DatabaseServer) (*MultiServer, error) {
	if len(dbs) == 0 {
		return nil, errors.New("api: at least one database server is required")
	}

	m := &MultiServer{
		mux:     http.NewServeMux(),
		order:   make([]string, 0, len(dbs)),
		servers: make(map[string]*Server, len(dbs)),
	}

	for i, db := range dbs {
		id := strings.TrimSpace(db.ID)
		if id == "" {
			return nil, fmt.Errorf("api: database[%d] id is required", i)
		}
		if db.Server == nil {
			return nil, fmt.Errorf("api: database %q server is nil", id)
		}
		if _, dup := m.servers[id]; dup {
			return nil, fmt.Errorf("api: duplicate database id %q", id)
		}
		m.order = append(m.order, id)
		m.servers[id] = db.Server
	}

	m.defaultID = m.order[0]
	m.defaultServer = m.servers[m.defaultID]
	m.registerRoutes()
	return m, nil
}

// NewMultiServerFromRegistry wraps one unmodified api.NewServer per entry in reg.
func NewMultiServerFromRegistry(reg *registry.Registry, opts ...ServerOption) (*MultiServer, error) {
	if reg == nil {
		return nil, errors.New("api: registry is nil")
	}
	dbs := reg.Databases()
	servers := make([]DatabaseServer, 0, len(dbs))
	for _, db := range dbs {
		servers = append(servers, DatabaseServer{
			ID:     db.Entry.ID,
			Server: NewServer(db.Client, opts...),
		})
	}
	return NewMultiServer(servers)
}

func (m *MultiServer) registerRoutes() {
	m.mux.HandleFunc("GET /health", m.handleHealth)
	m.mux.HandleFunc("GET /v1/databases", m.handleListDatabases)
	m.mux.HandleFunc("POST /v1/resume", m.handleResumeAll)
	m.mux.HandleFunc("/v1/db/{$}", m.handleMissingDatabaseID)
	m.mux.HandleFunc("/v1/db/{db}", m.handleDatabaseMissingRest)
	m.mux.HandleFunc("/v1/db/{db}/{rest...}", m.handleDatabaseRoute)
	m.mux.Handle("/", m.defaultServer)
}

// ServeHTTP implements http.Handler.
func (m *MultiServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	m.mux.ServeHTTP(w, r)
}

// DefaultID returns the ID of the default (first) registered database.
func (m *MultiServer) DefaultID() string {
	return m.defaultID
}

// DatabaseIDs returns all registered database IDs in configuration order.
func (m *MultiServer) DatabaseIDs() []string {
	return append([]string(nil), m.order...)
}

// Server returns the underlying api.Server for a database ID.
func (m *MultiServer) Server(id string) (*Server, bool) {
	srv, ok := m.servers[id]
	return srv, ok
}

// Resume runs Server.Resume across every registered database in order and
// returns per-database results plus any fatal per-database errors joined.
func (m *MultiServer) Resume(ctx context.Context) (*MultiResumeResult, error) {
	out := &MultiResumeResult{
		Databases: make(map[string]*contain.ResumeResult, len(m.order)),
		Resumed:   []string{},
		Contained: []string{},
		Resolved:  []string{},
	}

	var fatalErrs []error
	for _, id := range m.order {
		dbRes, err := m.servers[id].Resume(ctx)
		if err != nil {
			fatalErrs = append(fatalErrs, fmt.Errorf("database %s: %w", id, err))
			out.Databases[id] = &contain.ResumeResult{
				Resumed:   []string{},
				Contained: []string{},
				Resolved:  []string{},
				Errors:    map[string]string{"resume": err.Error()},
			}
			if out.Errors == nil {
				out.Errors = make(map[string]string)
			}
			out.Errors[id] = err.Error()
			continue
		}

		norm := normalizeResumeResult(dbRes)
		out.Databases[id] = norm
		out.Resumed = append(out.Resumed, norm.Resumed...)
		out.Contained = append(out.Contained, norm.Contained...)
		out.Resolved = append(out.Resolved, norm.Resolved...)
		for k, v := range norm.Errors {
			if out.Errors == nil {
				out.Errors = make(map[string]string)
			}
			out.Errors[id+":"+k] = v
		}
	}

	return out, errors.Join(fatalErrs...)
}

func normalizeResumeResult(in *contain.ResumeResult) *contain.ResumeResult {
	out := &contain.ResumeResult{
		Resumed:   []string{},
		Contained: []string{},
		Resolved:  []string{},
	}
	if in == nil {
		return out
	}
	if len(in.Resumed) > 0 {
		out.Resumed = append(out.Resumed, in.Resumed...)
	}
	if len(in.Contained) > 0 {
		out.Contained = append(out.Contained, in.Contained...)
	}
	if len(in.Resolved) > 0 {
		out.Resolved = append(out.Resolved, in.Resolved...)
	}
	if len(in.Errors) > 0 {
		out.Errors = make(map[string]string, len(in.Errors))
		for k, v := range in.Errors {
			out.Errors[k] = v
		}
	}
	return out
}

func (m *MultiServer) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (m *MultiServer) handleListDatabases(w http.ResponseWriter, _ *http.Request) {
	dbs := make([]DatabaseInfo, 0, len(m.order))
	for i, id := range m.order {
		dbs = append(dbs, DatabaseInfo{
			ID:      id,
			Default: i == 0,
		})
	}
	writeJSON(w, http.StatusOK, DatabaseList{Databases: dbs})
}

func (m *MultiServer) handleResumeAll(w http.ResponseWriter, r *http.Request) {
	res, err := m.Resume(r.Context())
	if err != nil || len(res.Errors) > 0 {
		writeJSON(w, http.StatusInternalServerError, res)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (m *MultiServer) handleMissingDatabaseID(w http.ResponseWriter, _ *http.Request) {
	writeError(w, http.StatusNotFound, "database id is required")
}

func (m *MultiServer) handleDatabaseMissingRest(w http.ResponseWriter, r *http.Request) {
	dbID := r.PathValue("db")
	if _, ok := m.servers[dbID]; !ok {
		writeError(w, http.StatusNotFound, fmt.Sprintf("database %q not found", dbID))
		return
	}
	writeError(w, http.StatusNotFound, "not found")
}

func (m *MultiServer) handleDatabaseRoute(w http.ResponseWriter, r *http.Request) {
	dbID := r.PathValue("db")
	srv, ok := m.servers[dbID]
	if !ok {
		writeError(w, http.StatusNotFound, fmt.Sprintf("database %q not found", dbID))
		return
	}
	rest := r.PathValue("rest")
	if rest == "" {
		writeError(w, http.StatusNotFound, "not found")
		return
	}

	r2 := r.Clone(r.Context())
	u := *r.URL
	u.Path = "/v1/" + rest
	if u.RawPath != "" {
		if rawRest, ok := strings.CutPrefix(u.RawPath, "/v1/db/"); ok {
			if _, rawTail, ok := strings.Cut(rawRest, "/"); ok {
				u.RawPath = "/v1/" + rawTail
			} else {
				u.RawPath = ""
			}
		} else {
			u.RawPath = ""
		}
	}
	r2.URL = &u
	srv.ServeHTTP(w, r2)
}
