package admin

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yarilomail/policyd/internal/server"
)

// pki is a CA and a way to sign certificates with it.
type pki struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  []byte
}

func newPKI(t *testing.T, name string) *pki {
	t.Helper()
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	tpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: name},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	c, _ := x509.ParseCertificate(der)
	return &pki{cert: c, key: key, pem: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}
}

// issue signs a certificate with the DNS names and returns it as PEM.
func (p *pki) issue(t *testing.T, cn string, dns []string, ips []net.IP, usage x509.ExtKeyUsage) (certPEM, keyPEM []byte) {
	t.Helper()
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	tpl := &x509.Certificate{SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: cn},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		DNSNames: dns, IPAddresses: ips, ExtKeyUsage: []x509.ExtKeyUsage{usage}, KeyUsage: x509.KeyUsageDigitalSignature}
	der, err := x509.CreateCertificate(rand.Reader, tpl, p.cert, &key.PublicKey, p.key)
	if err != nil {
		t.Fatal(err)
	}
	kd, _ := x509.MarshalECPrivateKey(key)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kd})
}

type fakeService struct {
	resets []string
}

func (f *fakeService) Status(_ context.Context, user string) (server.Status, error) {
	if user == "" {
		return server.Status{}, errors.New("unused")
	}
	if user == "bad" {
		return server.Status{}, server.ErrBadUser
	}
	return server.Status{User: user, Receive: server.DirectionStatus{Key: "mailbox@x.test", State: "ok"}}, nil
}

func (f *fakeService) Reset(_ context.Context, user string, send, receive bool) (server.ResetResult, error) {
	f.resets = append(f.resets, user)
	return server.ResetResult{User: user}, nil
}

func (f *fakeService) Stats(since time.Time) (server.Stats, error) {
	return server.Stats{Since: since}, nil
}

// adminServer starts the admin port with a server certificate of ca, the
// roles and the token.
func adminServer(t *testing.T, ca *pki, roles []string, token string) (string, *fakeService, *bytes.Buffer) {
	t.Helper()
	dir := t.TempDir()
	cp, kp := ca.issue(t, "policyd", []string{"policyd-internal"}, []net.IP{net.ParseIP("127.0.0.1")}, x509.ExtKeyUsageServerAuth)
	for name, b := range map[string][]byte{"tls.crt": cp, "tls.key": kp, "ca.crt": ca.pem} {
		if err := os.WriteFile(filepath.Join(dir, name), b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	var logs bytes.Buffer
	tc, err := TLSConfig(filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key"), filepath.Join(dir, "ca.crt"), roles,
		slog.New(slog.NewTextHandler(&logs, nil)), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	svc := &fakeService{}
	s := httptest.NewUnstartedServer(Handler(svc, token, time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC), 65536))
	s.TLS = tc
	s.Config.ErrorLog = slog.NewLogLogger(slog.NewTextHandler(io.Discard, nil), slog.LevelDebug)
	s.StartTLS()
	t.Cleanup(s.Close)
	return s.URL, svc, &logs
}

// client dials with the certificate (none when certPEM is nil) and trusts ca.
func client(t *testing.T, ca *pki, certPEM, keyPEM []byte) *http.Client {
	t.Helper()
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(ca.pem)
	cfg := &tls.Config{RootCAs: pool, ServerName: "policyd-internal", MinVersion: tls.VersionTLS13}
	if certPEM != nil {
		c, err := tls.X509KeyPair(certPEM, keyPEM)
		if err != nil {
			t.Fatal(err)
		}
		cfg.Certificates = []tls.Certificate{c}
	}
	return &http.Client{Transport: &http.Transport{TLSClientConfig: cfg}, Timeout: 5 * time.Second}
}

func get(c *http.Client, url, token string) (int, string, error) {
	req, _ := http.NewRequest(http.MethodGet, url, nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := c.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b), nil
}

func TestAdminPortAuthentication(t *testing.T) {
	ca := newPKI(t, "internal-ca")
	url, _, logs := adminServer(t, ca, []string{"admin", "policyd"}, "t0ken")
	status := url + "/api/policyd/status?user=a@b.test"
	adminCert, adminKey := ca.issue(t, "console", []string{"admin" + RoleSuffix}, nil, x509.ExtKeyUsageClientAuth)

	// The request without a client certificate is refused in the handshake.
	if _, _, err := get(client(t, ca, nil, nil), status, "t0ken"); err == nil {
		t.Error("no client certificate: the request went through")
	}
	// A certificate with a role outside admin_tls_roles.
	c, k := ca.issue(t, "imap", []string{"imap" + RoleSuffix}, nil, x509.ExtKeyUsageClientAuth)
	if _, _, err := get(client(t, ca, c, k), status, "t0ken"); err == nil {
		t.Error("role imap: the request went through")
	}
	if !strings.Contains(logs.String(), `role \"imap\" is not in admin_tls_roles`) {
		t.Errorf("the refusal is not logged:\n%s", logs.String())
	}
	// A certificate without a role, and one from another CA.
	c, k = ca.issue(t, "norole", []string{"someone.example"}, nil, x509.ExtKeyUsageClientAuth)
	if _, _, err := get(client(t, ca, c, k), status, "t0ken"); err == nil {
		t.Error("no role: the request went through")
	}
	other := newPKI(t, "other-ca")
	c, k = other.issue(t, "console", []string{"admin" + RoleSuffix}, nil, x509.ExtKeyUsageClientAuth)
	if _, _, err := get(client(t, ca, c, k), status, "t0ken"); err == nil {
		t.Error("another CA: the request went through")
	}
	// The right certificate: no token and a wrong token are refused.
	ok := client(t, ca, adminCert, adminKey)
	for _, tok := range []string{"", "wrong", "t0ken0"} {
		if code, body, err := get(ok, status, tok); err != nil || code != http.StatusUnauthorized || !strings.Contains(body, "unauthorized") {
			t.Errorf("token %q: %d %q %v, want 401", tok, code, body, err)
		}
	}
	code, body, err := get(ok, status, "t0ken")
	if err != nil || code != http.StatusOK {
		t.Fatalf("right certificate and token: %d %q %v", code, body, err)
	}
	var st server.Status
	if err := json.Unmarshal([]byte(body), &st); err != nil || st.User != "a@b.test" || st.Receive.Key != "mailbox@x.test" {
		t.Fatalf("status = %q, %v", body, err)
	}
	if strings.Contains(logs.String(), "t0ken") {
		t.Errorf("the token is in the log:\n%s", logs.String())
	}
	// The pod's own role is accepted too.
	c, k = ca.issue(t, "pod", []string{"policyd" + RoleSuffix}, nil, x509.ExtKeyUsageClientAuth)
	if code, _, err := get(client(t, ca, c, k), status, "t0ken"); err != nil || code != http.StatusOK {
		t.Errorf("role policyd: %d %v", code, err)
	}
}

func TestAdminRoutes(t *testing.T) {
	ca := newPKI(t, "internal-ca")
	url, svc, _ := adminServer(t, ca, []string{"admin"}, "t0ken")
	c, k := ca.issue(t, "console", []string{"admin" + RoleSuffix}, nil, x509.ExtKeyUsageClientAuth)
	cl := client(t, ca, c, k)
	post := func(body string) (int, string) {
		req, _ := http.NewRequest(http.MethodPost, url+"/api/policyd/reset", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer t0ken")
		resp, err := cl.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	if code, body := post(`{"user":"a@b.test","send":true}`); code != http.StatusOK || len(svc.resets) != 1 {
		t.Errorf("reset: %d %q", code, body)
	}
	for _, bad := range []string{`{"user":`, `{"user":"a@b.test","all":true}`} {
		if code, _ := post(bad); code != http.StatusBadRequest {
			t.Errorf("reset %q: %d, want 400", bad, code)
		}
	}
	if code, body, _ := get(cl, url+"/api/policyd/stats", "t0ken"); code != http.StatusOK || !strings.Contains(body, `"since":"2026-12-24T10:00:00Z"`) {
		t.Errorf("stats: %d %q", code, body)
	}
	if code, _, _ := get(cl, url+"/api/policyd/status", "t0ken"); code != http.StatusServiceUnavailable {
		t.Errorf("status error: %d, want 503", code)
	}
	if code, _, _ := get(cl, url+"/api/policyd/nothing", "t0ken"); code != http.StatusNotFound {
		t.Errorf("unknown route: %d, want 404", code)
	}
}

// A file that cannot be used is named by its key, never by its path.
func TestTLSConfigErrorsNameNoPath(t *testing.T) {
	dir := t.TempDir()
	missing := filepath.Join(dir, "secret-dir", "tls.key")
	ca := newPKI(t, "ca")
	cp, kp := ca.issue(t, "s", []string{"s"}, nil, x509.ExtKeyUsageServerAuth)
	_ = os.WriteFile(filepath.Join(dir, "tls.crt"), cp, 0o600)
	_ = os.WriteFile(filepath.Join(dir, "tls.key"), kp, 0o600)
	_ = os.WriteFile(filepath.Join(dir, "empty.pem"), []byte("x"), 0o600)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	for _, tc := range []struct{ cert, key, ca, want string }{
		{filepath.Join(dir, "tls.crt"), missing, filepath.Join(dir, "tls.crt"), "admin_tls_cert and admin_tls_key: file not found"},
		{filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.crt"), "not a certificate and its key"},
		{filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key"), missing, "admin_tls_ca: file not found"},
		{filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key"), filepath.Join(dir, "empty.pem"), "admin_tls_ca: no certificate"},
	} {
		_, err := TLSConfig(tc.cert, tc.key, tc.ca, []string{"admin"}, log, time.Minute)
		if err == nil || !strings.Contains(err.Error(), tc.want) || strings.Contains(err.Error(), dir) {
			t.Errorf("%v, want %q and no path", err, tc.want)
		}
	}
}

func TestRoleOf(t *testing.T) {
	for _, tc := range []struct {
		dns  []string
		want string
		ok   bool
	}{
		{[]string{"x", "Admin" + RoleSuffix}, "admin", true},
		{[]string{"x"}, "", false},
		{[]string{"a" + RoleSuffix, "b" + RoleSuffix}, "", false},
	} {
		role, err := RoleOf(&x509.Certificate{DNSNames: tc.dns})
		if role != tc.want || (err == nil) != tc.ok {
			t.Errorf("%v = %q, %v", tc.dns, role, err)
		}
	}
}

func TestAdminBadUserIs400(t *testing.T) {
	ca := newPKI(t, "internal-ca")
	url, _, _ := adminServer(t, ca, []string{"admin"}, "t0ken")
	c, k := ca.issue(t, "console", []string{"admin" + RoleSuffix}, nil, x509.ExtKeyUsageClientAuth)
	if code, body, err := get(client(t, ca, c, k), url+"/api/policyd/status?user=bad", "t0ken"); err != nil || code != http.StatusBadRequest || !strings.Contains(body, "not a valid") {
		t.Errorf("bad user: %d %q %v", code, body, err)
	}
}

// writeServerFiles writes a server certificate of ca and ca itself into dir.
func writeServerFiles(t *testing.T, dir string, ca *pki, when time.Time) {
	t.Helper()
	cp, kp := ca.issue(t, "policyd", []string{"policyd-internal"}, []net.IP{net.ParseIP("127.0.0.1")}, x509.ExtKeyUsageServerAuth)
	for name, b := range map[string][]byte{"tls.crt": cp, "tls.key": kp, "ca.crt": ca.pem} {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(p, when, when); err != nil {
			t.Fatal(err)
		}
	}
}

// The files are replaced while the server runs: a new connection gets the
// new certificate and a client of the new CA goes through, with no restart.
// A file that cannot be used keeps the last good set, logged once in the
// interval.
func TestTLSFilesAreReadAgain(t *testing.T) {
	dir := t.TempDir()
	oldCA, newCA := newPKI(t, "old-ca"), newPKI(t, "new-ca")
	start := time.Now().Add(-time.Hour)
	writeServerFiles(t, dir, oldCA, start)
	var logs bytes.Buffer
	tc, err := TLSConfig(filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key"), filepath.Join(dir, "ca.crt"),
		[]string{"admin"}, slog.New(slog.NewTextHandler(&logs, nil)), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	s := httptest.NewUnstartedServer(Handler(&fakeService{}, "t0ken", time.Now(), 65536))
	s.TLS = tc
	s.Config.ErrorLog = slog.NewLogLogger(slog.NewTextHandler(io.Discard, nil), slog.LevelDebug)
	s.StartTLS()
	defer s.Close()
	status := s.URL + "/api/policyd/status?user=a@b.test"
	fresh := func(ca *pki) *http.Client {
		c, k := ca.issue(t, "console", []string{"admin" + RoleSuffix}, nil, x509.ExtKeyUsageClientAuth)
		cl := client(t, ca, c, k)
		cl.Transport.(*http.Transport).DisableKeepAlives = true
		return cl
	}
	if code, _, err := get(fresh(oldCA), status, "t0ken"); err != nil || code != http.StatusOK {
		t.Fatalf("old CA before the change: %d %v", code, err)
	}

	writeServerFiles(t, dir, newCA, start.Add(time.Minute))
	if code, _, err := get(fresh(newCA), status, "t0ken"); err != nil || code != http.StatusOK {
		t.Fatalf("new CA after the change: %d %v", code, err)
	}
	if _, _, err := get(fresh(oldCA), status, "t0ken"); err == nil {
		t.Fatal("old CA after the change: the request went through")
	}
	if !strings.Contains(logs.String(), "read again") {
		t.Errorf("the reload is not logged:\n%s", logs.String())
	}

	// A broken key: the last good set stays, one line in the interval.
	for i := 0; i < 3; i++ {
		p := filepath.Join(dir, "tls.key")
		if err := os.WriteFile(p, []byte(fmt.Sprintf("broken %d", i)), 0o600); err != nil {
			t.Fatal(err)
		}
		_ = os.Chtimes(p, start.Add(time.Duration(2+i)*time.Minute), start.Add(time.Duration(2+i)*time.Minute))
		if code, _, err := get(fresh(newCA), status, "t0ken"); err != nil || code != http.StatusOK {
			t.Fatalf("broken key %d: %d %v, want the last good certificate", i, code, err)
		}
	}
	if n := strings.Count(logs.String(), "cannot be used; the last good ones stay in use"); n != 1 {
		t.Errorf("%d lines about the broken files, want 1:\n%s", n, logs.String())
	}
	if strings.Contains(logs.String(), dir) {
		t.Errorf("a path is in the log:\n%s", logs.String())
	}
}
