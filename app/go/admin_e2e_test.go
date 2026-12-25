package main

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// writePKI writes a CA, a server certificate for 127.0.0.1 and a client
// certificate with the role admin into dir.
func writePKI(t *testing.T, dir string) {
	t.Helper()
	caKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	caTpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "ca"}, IsCA: true,
		BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	caDER, _ := x509.CreateCertificate(rand.Reader, caTpl, caTpl, &caKey.PublicKey, caKey)
	ca, _ := x509.ParseCertificate(caDER)
	write := func(name string, typ string, b []byte) {
		if err := os.WriteFile(filepath.Join(dir, name), pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: b}), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("ca.crt", "CERTIFICATE", caDER)
	for _, c := range []struct {
		name  string
		dns   []string
		usage x509.ExtKeyUsage
	}{{"server", []string{"policyd-internal"}, x509.ExtKeyUsageServerAuth}, {"client", []string{"admin.role.yarilo.internal"}, x509.ExtKeyUsageClientAuth}} {
		k, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		tpl := &x509.Certificate{SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: c.name}, DNSNames: c.dns,
			IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, ExtKeyUsage: []x509.ExtKeyUsage{c.usage}, KeyUsage: x509.KeyUsageDigitalSignature,
			NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
		der, _ := x509.CreateCertificate(rand.Reader, tpl, ca, &k.PublicKey, caKey)
		kd, _ := x509.MarshalECPrivateKey(k)
		write(c.name+".crt", "CERTIFICATE", der)
		write(c.name+".key", "EC PRIVATE KEY", kd)
	}
}

// The admin port runs with TLS and the token; without Redis status is 503.
// The token and the paths are in no log line.
func TestAdminPortEndToEnd(t *testing.T) {
	dir := t.TempDir()
	writePKI(t, dir)
	t.Setenv("POLICYD_E2E_ADMIN_TOKEN", "e2e-t0ken")
	policyAddr, metricsAddr, adminAddr := freePort(t), freePort(t), freePort(t)
	p := filepath.Join(dir, "policyd.yaml")
	cfg := "listen: " + policyAddr + "\nmetrics_listen: " + metricsAddr + "\nadmin_listen: " + adminAddr +
		"\nadmin_token: ${POLICYD_E2E_ADMIN_TOKEN}\nadmin_tls_cert: " + filepath.Join(dir, "server.crt") +
		"\nadmin_tls_key: " + filepath.Join(dir, "server.key") + "\nadmin_tls_ca: " + filepath.Join(dir, "ca.crt") +
		"\nredis_addr: redis://127.0.0.1:1/0\nredis_op_timeout: 200ms\nshutdown_drain: 1s\n"
	if err := os.WriteFile(p, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	done := make(chan error, 1)
	go func() { done <- run([]string{"-config", p}, &out) }()

	cert, err := tls.LoadX509KeyPair(filepath.Join(dir, "client.crt"), filepath.Join(dir, "client.key"))
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	caPEM, _ := os.ReadFile(filepath.Join(dir, "ca.crt"))
	pool.AppendCertsFromPEM(caPEM)
	cl := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{
		Certificates: []tls.Certificate{cert}, RootCAs: pool, ServerName: "policyd-internal", MinVersion: tls.VersionTLS13}}}
	var resp *http.Response
	deadline := time.Now().Add(5 * time.Second)
	for {
		req, _ := http.NewRequest(http.MethodGet, "https://"+adminAddr+"/api/policyd/status?user=a@b.cd", nil)
		req.Header.Set("Authorization", "Bearer e2e-t0ken")
		resp, err = cl.Do(req)
		if err == nil || time.Now().After(deadline) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || !strings.Contains(string(body), "counter") {
		t.Fatalf("status without Redis = %d %q, want 503", resp.StatusCode, body)
	}
	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("run did not stop")
	}
	if strings.Contains(out.String(), "e2e-t0ken") || strings.Contains(out.String(), dir) {
		t.Fatalf("the log shows the token or a path:\n%s", out.String())
	}
}

// With admin_listen set the port needs TLS and the token: no start without
// them, and the message names the keys, not the values.
func TestAdminPortWithoutTLSDoesNotStart(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "policyd.yaml")
	if err := os.WriteFile(p, []byte("redis_addr: redis://127.0.0.1:1/0\nadmin_listen: :0\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	err := run([]string{"-config", p}, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "does not start without TLS") {
		t.Fatalf("run = %v", err)
	}
	t.Setenv("POLICYD_E2E_ADMIN_TOKEN", "x")
	missing := filepath.Join(dir, "nowhere")
	cfg := "redis_addr: redis://127.0.0.1:1/0\nlisten: " + freePort(t) + "\nmetrics_listen: " + freePort(t) + "\nadmin_listen: " + freePort(t) +
		"\nadmin_token: ${POLICYD_E2E_ADMIN_TOKEN}\nadmin_tls_cert: " + missing + "\nadmin_tls_key: " + missing + "\nadmin_tls_ca: " + missing + "\n"
	if err := os.WriteFile(p, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	err = run([]string{"-config", p}, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "admin_tls_cert and admin_tls_key: file not found") || strings.Contains(err.Error(), dir) {
		t.Fatalf("run with missing files = %v", err)
	}
}
