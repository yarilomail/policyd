// Package admin is the admin port of policyd: status, reset and stats over
// HTTPS with a client certificate and a bearer token, as the other admin
// targets of yarctl.
package admin

import (
	"context"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/yarilomail/policyd/internal/server"
)

// RoleSuffix ends the DNS name that carries the role of a certificate:
// <role>.role.yarilo.internal, as for every internal certificate of yarilo.
const RoleSuffix = ".role.yarilo.internal"

// Service is what the admin port asks.
type Service interface {
	Status(ctx context.Context, user string) (server.Status, error)
	Reset(ctx context.Context, user string, send, receive bool) (server.ResetResult, error)
	Stats(since time.Time) (server.Stats, error)
}

// TLSConfig is the server side of the admin port: TLS 1.3, a client
// certificate from caFile, and a role in roles. No error names a file: the
// paths stay out of the log.
func TLSConfig(certFile, keyFile, caFile string, roles []string, log *slog.Logger) (*tls.Config, error) {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("admin_tls_cert and admin_tls_key: %s", reason(err, "not a certificate and its key"))
	}
	pem, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("admin_tls_ca: %s", reason(err, "cannot be read"))
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, errors.New("admin_tls_ca: no certificate in the file")
	}
	return &tls.Config{
		Certificates: []tls.Certificate{cert},
		ClientCAs:    pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS13,
		// Runs on resumed sessions too.
		VerifyConnection: func(cs tls.ConnectionState) error {
			if len(cs.PeerCertificates) == 0 {
				return errors.New("admin: no client certificate")
			}
			c := cs.PeerCertificates[0]
			role, err := RoleOf(c)
			if err == nil && !slices.Contains(roles, role) {
				err = fmt.Errorf("role %q is not in admin_tls_roles", role)
			}
			if err != nil {
				log.Warn("policyd: admin client refused", "subject", c.Subject.String(), "reason", err.Error())
				return fmt.Errorf("admin: %w", err)
			}
			return nil
		},
	}, nil
}

// reason says why a file failed without naming it.
func reason(err error, other string) string {
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return "file not found"
	case errors.Is(err, fs.ErrPermission):
		return "file not readable"
	}
	return other
}

// RoleOf is the one role a certificate carries.
func RoleOf(c *x509.Certificate) (string, error) {
	var roles []string
	for _, n := range c.DNSNames {
		n = strings.ToLower(n)
		if strings.HasSuffix(n, RoleSuffix) {
			roles = append(roles, strings.TrimSuffix(n, RoleSuffix))
		}
	}
	switch len(roles) {
	case 0:
		return "", errors.New("the certificate carries no role")
	case 1:
		return roles[0], nil
	}
	return "", fmt.Errorf("the certificate carries %d roles, want one", len(roles))
}

// Handler serves the routes behind the bearer token. maxBody is
// request_max_bytes, the largest request policyd reads.
func Handler(svc Service, token string, since time.Time, maxBody int) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/policyd/status", func(w http.ResponseWriter, r *http.Request) {
		st, err := svc.Status(r.Context(), r.URL.Query().Get("user"))
		reply(w, st, err)
	})
	mux.HandleFunc("POST /api/policyd/reset", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			User    string `json:"user"`
			Send    bool   `json:"send"`
			Receive bool   `json:"receive"`
		}
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, int64(maxBody)))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&body); err != nil {
			writeError(w, http.StatusBadRequest, "body: want {\"user\": ..., \"send\": bool, \"receive\": bool}")
			return
		}
		res, err := svc.Reset(r.Context(), body.User, body.Send, body.Receive)
		reply(w, res, err)
	})
	mux.HandleFunc("GET /api/policyd/stats", func(w http.ResponseWriter, _ *http.Request) {
		st, err := svc.Stats(since)
		reply(w, st, err)
	})
	want := []byte(token)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		got, ok := strings.CutPrefix(auth, "Bearer ")
		if !ok || subtle.ConstantTimeCompare([]byte(got), want) != 1 {
			writeError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func reply(w http.ResponseWriter, v any, err error) {
	switch {
	case err == nil:
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(v)
	case server.IsBadRequest(err):
		writeError(w, http.StatusBadRequest, err.Error())
	default:
		writeError(w, http.StatusServiceUnavailable, err.Error())
	}
}

func writeError(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}
