package main

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
)

const (
	roleStaff      = "staff"
	roleSupervisor = "supervisor"
)

// AuthMode selects how portal requests to /api/* are authenticated.
type AuthMode string

const (
	// AuthModeIAP verifies Cloud IAP JWT assertions on incoming requests.
	AuthModeIAP AuthMode = "iap"
	// AuthModeDev uses a configured local developer email without IAP verification.
	AuthModeDev AuthMode = "dev"
)

// CoordinatorAuthMode selects how the proxy authenticates to the upstream controller.
type CoordinatorAuthMode string

const (
	// CoordinatorAuthOIDC attaches an auto-refreshed Google OIDC ID token.
	CoordinatorAuthOIDC CoordinatorAuthMode = "oidc"
	// CoordinatorAuthNone sends no Authorization header to the controller.
	CoordinatorAuthNone CoordinatorAuthMode = "none"
)

const (
	defaultPort        = "8082"
	defaultDevUser     = "dev@localhost"
	defaultLocalStatic = "./web/dist"
	defaultImageStatic = "/srv/web"
	defaultDatabaseID  = "support-portal"
)

// Config holds validated runtime configuration for the portal server.
type Config struct {
	Port            string
	ControllerURL   *url.URL
	StaticDir       string
	AuthMode        AuthMode
	IAPAudience     string
	DevUser         string
	DevRole         string
	CoordinatorAuth CoordinatorAuthMode
	SupervisorUsers map[string]struct{}
	DashboardURL    *url.URL
	DatabaseID      string
}

// LoadConfigFromEnv reads and validates configuration from process env vars.
func LoadConfigFromEnv() (Config, error) {
	return LoadConfig(os.Getenv, func(path string) bool {
		info, err := os.Stat(path)
		return err == nil && info.IsDir()
	})
}

func parseHTTPURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, errors.New("must be an http or https URL with a host")
	}
	return u, nil
}

// LoadConfig parses and validates server configuration using the provided
// lookup functions so startup behavior can be tested deterministically.
func LoadConfig(getenv func(string) string, dirExists func(string) bool) (Config, error) {
	port := strings.TrimSpace(getenv("PORT"))
	if port == "" {
		port = defaultPort
	}
	portNum, err := strconv.Atoi(port)
	if err != nil || portNum < 1 || portNum > 65535 {
		return Config{}, fmt.Errorf("invalid PORT %q: must be an integer between 1 and 65535", port)
	}

	rawCtrl := strings.TrimRight(strings.TrimSpace(getenv("RETCON_CONTROLLER_URL")), "/")
	if rawCtrl == "" {
		return Config{}, errors.New("RETCON_CONTROLLER_URL is required")
	}
	controllerURL, err := parseHTTPURL(rawCtrl)
	if err != nil {
		return Config{}, fmt.Errorf("invalid RETCON_CONTROLLER_URL %q: %w", rawCtrl, err)
	}

	staticDir := strings.TrimSpace(getenv("RETCON_STATIC_DIR"))
	if staticDir == "" {
		if dirExists != nil && dirExists(defaultLocalStatic) {
			staticDir = defaultLocalStatic
		} else {
			staticDir = defaultImageStatic
		}
	}

	iapAudience := strings.TrimSpace(getenv("RETCON_IAP_AUDIENCE"))
	iapDisabled := strings.TrimSpace(getenv("RETCON_IAP_DISABLED")) == "true"

	var authMode AuthMode
	var devUser string
	switch {
	case iapAudience != "":
		authMode = AuthModeIAP
	case iapDisabled:
		authMode = AuthModeDev
		devUser = strings.TrimSpace(getenv("RETCON_DEV_USER"))
		if devUser == "" {
			devUser = defaultDevUser
		}
	default:
		return Config{}, errors.New("RETCON_IAP_AUDIENCE is required unless RETCON_IAP_DISABLED=true")
	}

	rawCoordAuth := strings.ToLower(strings.TrimSpace(getenv("RETCON_COORDINATOR_AUTH")))
	if rawCoordAuth == "" {
		rawCoordAuth = "auto"
	}
	var coordAuth CoordinatorAuthMode
	switch rawCoordAuth {
	case "auto":
		if strings.TrimSpace(getenv("K_SERVICE")) != "" || controllerURL.Scheme == "https" {
			coordAuth = CoordinatorAuthOIDC
		} else {
			coordAuth = CoordinatorAuthNone
		}
	case "oidc":
		coordAuth = CoordinatorAuthOIDC
	case "none":
		coordAuth = CoordinatorAuthNone
	default:
		return Config{}, fmt.Errorf("invalid RETCON_COORDINATOR_AUTH %q: must be auto, oidc, or none", rawCoordAuth)
	}

	supervisors := make(map[string]struct{})
	for _, entry := range strings.Split(getenv("RETCON_SUPERVISOR_USERS"), ",") {
		clean := strings.ToLower(strings.TrimSpace(entry))
		if clean != "" {
			supervisors[clean] = struct{}{}
		}
	}

	rawDevRole := strings.ToLower(strings.TrimSpace(getenv("RETCON_DEV_ROLE")))
	if rawDevRole == "" {
		rawDevRole = roleStaff
	}
	if rawDevRole != roleStaff && rawDevRole != roleSupervisor {
		return Config{}, fmt.Errorf("invalid RETCON_DEV_ROLE %q: must be staff or supervisor", rawDevRole)
	}
	if rawDevRole == roleSupervisor && authMode != AuthModeDev {
		return Config{}, errors.New("RETCON_DEV_ROLE=supervisor is only allowed in dev auth mode")
	}

	var dashboardURL *url.URL
	rawDash := strings.TrimRight(strings.TrimSpace(getenv("RETCON_DASHBOARD_URL")), "/")
	if rawDash != "" {
		dashURL, err := parseHTTPURL(rawDash)
		if err != nil {
			return Config{}, fmt.Errorf("invalid RETCON_DASHBOARD_URL %q: %w", rawDash, err)
		}
		dashboardURL = dashURL
	}

	dbID := strings.TrimSpace(getenv("RETCON_DATABASE_ID"))
	if dbID == "" {
		dbID = defaultDatabaseID
	}

	return Config{
		Port:            port,
		ControllerURL:   controllerURL,
		StaticDir:       staticDir,
		AuthMode:        authMode,
		IAPAudience:     iapAudience,
		DevUser:         devUser,
		DevRole:         rawDevRole,
		CoordinatorAuth: coordAuth,
		SupervisorUsers: supervisors,
		DashboardURL:    dashboardURL,
		DatabaseID:      dbID,
	}, nil
}
