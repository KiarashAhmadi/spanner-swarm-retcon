package main

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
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
	defaultPort        = "8081"
	defaultDevUser     = "dev@localhost"
	defaultLocalStatic = "./web/dist"
	defaultImageStatic = "/srv/web"
)

// Config holds validated runtime configuration for the operator dashboard server.
type Config struct {
	Port            string
	CoordinatorURL  *url.URL
	StaticDir       string
	AuthMode        AuthMode
	IAPAudience     string
	DevUser         string
	CoordinatorAuth CoordinatorAuthMode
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

	rawCoord := strings.TrimRight(strings.TrimSpace(getenv("RETCON_COORDINATOR_URL")), "/")
	if rawCoord == "" {
		return Config{}, errors.New("RETCON_COORDINATOR_URL is required")
	}
	coordURL, err := parseHTTPURL(rawCoord)
	if err != nil {
		return Config{}, fmt.Errorf("invalid RETCON_COORDINATOR_URL %q: %w", rawCoord, err)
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
		if strings.TrimSpace(getenv("K_SERVICE")) != "" || coordURL.Scheme == "https" {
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

	return Config{
		Port:            port,
		CoordinatorURL:  coordURL,
		StaticDir:       staticDir,
		AuthMode:        authMode,
		IAPAudience:     iapAudience,
		DevUser:         devUser,
		CoordinatorAuth: coordAuth,
	}, nil
}
