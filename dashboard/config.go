package main

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
)

// AppMode selects which application surface the dashboard binary serves.
type AppMode string

const (
	// AppModeOperator serves the Retcon operator dashboard and proxies to the coordinator.
	AppModeOperator AppMode = "operator"
	// AppModeSupport serves the Store Support Portal and proxies an allowlist to the controller.
	AppModeSupport AppMode = "support"
)

const (
	roleStaff      = "staff"
	roleSupervisor = "supervisor"
)

// AuthMode selects how operator requests to /api/* are authenticated.
type AuthMode string

const (
	// AuthModeIAP verifies Cloud IAP JWT assertions on incoming requests.
	AuthModeIAP AuthMode = "iap"
	// AuthModeDev uses a configured local developer email without IAP verification.
	AuthModeDev AuthMode = "dev"
)

// CoordinatorAuthMode selects how the proxy authenticates to the coordinator.
type CoordinatorAuthMode string

const (
	// CoordinatorAuthOIDC attaches an auto-refreshed Google OIDC ID token.
	CoordinatorAuthOIDC CoordinatorAuthMode = "oidc"
	// CoordinatorAuthNone sends no Authorization header to the coordinator.
	CoordinatorAuthNone CoordinatorAuthMode = "none"
)

const (
	defaultPort               = "8081"
	defaultDevUser            = "dev@localhost"
	defaultLocalStatic        = "./web/dist"
	defaultLocalSupportStatic = "./web/dist-support"
	defaultImageStatic        = "/srv/web"
	defaultDatabaseID         = "support-portal"
)

// Config holds validated runtime configuration for the dashboard server.
type Config struct {
	AppMode         AppMode
	Port            string
	CoordinatorURL  *url.URL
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
	rawMode := strings.ToLower(strings.TrimSpace(getenv("RETCON_APP_MODE")))
	if rawMode == "" {
		rawMode = string(AppModeOperator)
	}
	var appMode AppMode
	switch AppMode(rawMode) {
	case AppModeOperator, AppModeSupport:
		appMode = AppMode(rawMode)
	default:
		return Config{}, fmt.Errorf("invalid RETCON_APP_MODE %q: must be operator or support", rawMode)
	}

	port := strings.TrimSpace(getenv("PORT"))
	if port == "" {
		port = defaultPort
	}
	portNum, err := strconv.Atoi(port)
	if err != nil || portNum < 1 || portNum > 65535 {
		return Config{}, fmt.Errorf("invalid PORT %q: must be an integer between 1 and 65535", port)
	}

	var coordURL, controllerURL, upstreamURL *url.URL
	if appMode == AppModeSupport {
		rawCtrl := strings.TrimRight(strings.TrimSpace(getenv("RETCON_CONTROLLER_URL")), "/")
		if rawCtrl == "" {
			return Config{}, errors.New("RETCON_CONTROLLER_URL is required")
		}
		controllerURL, err = parseHTTPURL(rawCtrl)
		if err != nil {
			return Config{}, fmt.Errorf("invalid RETCON_CONTROLLER_URL %q: %w", rawCtrl, err)
		}
		upstreamURL = controllerURL
	} else {
		rawCoord := strings.TrimRight(strings.TrimSpace(getenv("RETCON_COORDINATOR_URL")), "/")
		if rawCoord == "" {
			return Config{}, errors.New("RETCON_COORDINATOR_URL is required")
		}
		coordURL, err = parseHTTPURL(rawCoord)
		if err != nil {
			return Config{}, fmt.Errorf("invalid RETCON_COORDINATOR_URL %q: %w", rawCoord, err)
		}
		upstreamURL = coordURL
	}

	staticDir := strings.TrimSpace(getenv("RETCON_STATIC_DIR"))
	if staticDir == "" {
		localDefault := defaultLocalStatic
		if appMode == AppModeSupport {
			localDefault = defaultLocalSupportStatic
		}
		if dirExists != nil && dirExists(localDefault) {
			staticDir = localDefault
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
		if strings.TrimSpace(getenv("K_SERVICE")) != "" || upstreamURL.Scheme == "https" {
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

	cfg := Config{
		AppMode:         appMode,
		Port:            port,
		CoordinatorURL:  coordURL,
		ControllerURL:   controllerURL,
		StaticDir:       staticDir,
		AuthMode:        authMode,
		IAPAudience:     iapAudience,
		DevUser:         devUser,
		CoordinatorAuth: coordAuth,
	}

	if appMode == AppModeSupport {
		supervisors := make(map[string]struct{})
		for _, entry := range strings.Split(getenv("RETCON_SUPERVISOR_USERS"), ",") {
			clean := strings.ToLower(strings.TrimSpace(entry))
			if clean != "" {
				supervisors[clean] = struct{}{}
			}
		}
		cfg.SupervisorUsers = supervisors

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
		cfg.DevRole = rawDevRole

		rawDash := strings.TrimRight(strings.TrimSpace(getenv("RETCON_DASHBOARD_URL")), "/")
		if rawDash != "" {
			dashURL, err := parseHTTPURL(rawDash)
			if err != nil {
				return Config{}, fmt.Errorf("invalid RETCON_DASHBOARD_URL %q: %w", rawDash, err)
			}
			cfg.DashboardURL = dashURL
		}

		dbID := strings.TrimSpace(getenv("RETCON_DATABASE_ID"))
		if dbID == "" {
			dbID = defaultDatabaseID
		}
		cfg.DatabaseID = dbID
	}

	return cfg, nil
}
