package rpc

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/SamuelSupe/graphdb/v3/internal/coord"
	"github.com/SamuelSupe/graphdb/v3/internal/coord/engine"
)

func TestRPCRoleBasedAuthReadOnlyVsReadWrite(t *testing.T) {
	ctx := context.Background()
	eng, err := engine.Open(engine.Config{Storage: engine.StorageMemory})
	if err != nil {
		t.Fatalf("Open engine: %v", err)
	}
	defer eng.Close()

	// Reject ReadAuthToken without AuthToken.
	if _, err := NewServer(ServerConfig{Store: eng, ReadAuthToken: "ro-only"}); err == nil {
		t.Fatal("expected error when ReadAuthToken is set without AuthToken")
	}

	srv, err := NewServer(ServerConfig{
		Store:         eng,
		AuthToken:     "rw-secret-token",
		ReadAuthToken: "ro-secret-token",
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	rwClient, err := NewClient(ClientConfig{Endpoints: []string{ts.URL}, AuthToken: "rw-secret-token"})
	if err != nil {
		t.Fatalf("NewClient rw: %v", err)
	}
	defer rwClient.Close()

	roClient, err := NewClient(ClientConfig{Endpoints: []string{ts.URL}, AuthToken: "ro-secret-token"})
	if err != nil {
		t.Fatalf("NewClient ro: %v", err)
	}
	defer roClient.Close()

	badClient, err := NewClient(ClientConfig{Endpoints: []string{ts.URL}, AuthToken: "wrong-token"})
	if err != nil {
		t.Fatalf("NewClient bad: %v", err)
	}
	defer badClient.Close()

	// Unauthenticated / wrong token fails with 401.
	if _, err := badClient.Stats(ctx); err == nil {
		t.Fatal("expected unauthorized error for wrong token")
	}

	// Read-write client seeds durable state, lease, and can export snapshots.
	e1, err := rwClient.CompareAndSwap(ctx, "/kv/p/tenants/t1/manifest.parquet", []byte("v1"), 0, coord.CASCondition{MustNotExist: true})
	if err != nil {
		t.Fatalf("rw CAS: %v", err)
	}
	l1, err := rwClient.AcquireLease(ctx, "p/tenant:t1", "w1", time.Minute)
	if err != nil {
		t.Fatalf("rw AcquireLease: %v", err)
	}
	if _, _, err := rwClient.Snapshot(ctx); err != nil {
		t.Fatalf("rw Snapshot: %v", err)
	}

	// Read-only client CAN read, list, watch, inspect, and publish ephemeral reader heartbeats.
	if got, err := roClient.Get(ctx, e1.Key); err != nil || string(got.Value) != "v1" {
		t.Fatalf("ro Get = %+v, err=%v", got, err)
	}
	if items, _, err := roClient.ListPrefix(ctx, "/kv/p/", "", 10); err != nil || len(items) != 1 {
		t.Fatalf("ro ListPrefix = %d, err=%v", len(items), err)
	}
	if l, err := roClient.GetLease(ctx, "p/tenant:t1"); err != nil || l.OwnerID != "w1" {
		t.Fatalf("ro GetLease = %+v, err=%v", l, err)
	}
	if _, err := roClient.ListLeases(ctx, ""); err != nil {
		t.Fatalf("ro ListLeases: %v", err)
	}
	if _, err := roClient.Stats(ctx); err != nil {
		t.Fatalf("ro Stats: %v", err)
	}
	if _, err := roClient.Inspect(ctx, "t1", "", 10); err != nil {
		t.Fatalf("ro Inspect: %v", err)
	}
	hbKey := "/kv/p/tenants/t1/control/readers/reader-1.parquet"
	hbEntry, err := roClient.CompareAndSwap(ctx, hbKey, []byte("hb"), 5*time.Minute, coord.CASCondition{Ephemeral: true})
	if err != nil {
		t.Fatalf("ro ephemeral reader heartbeat CAS failed: %v", err)
	}
	if err := roClient.DeleteIf(ctx, hbKey, coord.CASCondition{ExpectedRevision: hbEntry.Revision, Ephemeral: true}); err != nil {
		t.Fatalf("ro ephemeral reader heartbeat DeleteIf failed: %v", err)
	}

	// Read-only client MUST be forbidden from ALL durable writes, lease mutations, epoch bumps, and snapshots.
	if _, err := roClient.CompareAndSwap(ctx, "/kv/p/tenants/t1/manifest.parquet", []byte("evil"), 0, coord.CASCondition{}); !errors.Is(err, coord.ErrForbidden) {
		t.Fatalf("ro durable CAS err=%v, want ErrForbidden", err)
	}
	// Ephemeral flag on a non-heartbeat key must ALSO be rejected!
	if _, err := roClient.CompareAndSwap(ctx, "/kv/p/tenants/t1/manifest.parquet", []byte("evil"), time.Minute, coord.CASCondition{Ephemeral: true}); !errors.Is(err, coord.ErrForbidden) {
		t.Fatalf("ro ephemeral non-heartbeat CAS err=%v, want ErrForbidden", err)
	}
	if err := roClient.DeleteIf(ctx, e1.Key, coord.CASCondition{}); !errors.Is(err, coord.ErrForbidden) {
		t.Fatalf("ro durable DeleteIf err=%v, want ErrForbidden", err)
	}
	if _, err := roClient.AcquireLease(ctx, "p/tenant:t2", "rogue", time.Minute); !errors.Is(err, coord.ErrForbidden) {
		t.Fatalf("ro AcquireLease err=%v, want ErrForbidden", err)
	}
	if _, err := roClient.RenewLease(ctx, "p/tenant:t1", l1.OwnerID, l1.FenceToken, l1.FenceEpoch, time.Minute); !errors.Is(err, coord.ErrForbidden) {
		t.Fatalf("ro RenewLease err=%v, want ErrForbidden", err)
	}
	if err := roClient.ReleaseLease(ctx, "p/tenant:t1", l1.OwnerID, l1.FenceToken, l1.FenceEpoch); !errors.Is(err, coord.ErrForbidden) {
		t.Fatalf("ro ReleaseLease err=%v, want ErrForbidden", err)
	}
	if err := roClient.EnsureMinEpoch(ctx, "p/tenant:t1", 9999); !errors.Is(err, coord.ErrForbidden) {
		t.Fatalf("ro EnsureMinEpoch err=%v, want ErrForbidden", err)
	}
	if _, _, err := roClient.Snapshot(ctx); !errors.Is(err, coord.ErrForbidden) {
		t.Fatalf("ro Snapshot err=%v, want ErrForbidden", err)
	}
}

type testPKI struct {
	caFile         string
	serverCertFile string
	serverKeyFile  string
	clientCertFile string
	clientKeyFile  string
	rogueCertFile  string
	rogueKeyFile   string
}

func generateTestPKI(t *testing.T) testPKI {
	t.Helper()
	dir := t.TempDir()
	now := time.Now().UTC()

	writePEM := func(name, blockType string, der []byte) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: der}), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	newCA := func(cn string) (*x509.Certificate, *ecdsa.PrivateKey, string) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		tmpl := &x509.Certificate{
			SerialNumber:          big.NewInt(1),
			Subject:               pkix.Name{CommonName: cn},
			NotBefore:             now.Add(-time.Hour),
			NotAfter:              now.Add(24 * time.Hour),
			KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
			BasicConstraintsValid: true,
			IsCA:                  true,
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
		if err != nil {
			t.Fatal(err)
		}
		cert, err := x509.ParseCertificate(der)
		if err != nil {
			t.Fatal(err)
		}
		return cert, key, writePEM(cn+".crt", "CERTIFICATE", der)
	}
	issueLeaf := func(name string, caCert *x509.Certificate, caKey *ecdsa.PrivateKey, isServer bool) (string, string) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(2),
			Subject:      pkix.Name{CommonName: name},
			NotBefore:    now.Add(-time.Hour),
			NotAfter:     now.Add(24 * time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
		}
		if isServer {
			tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
			tmpl.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
			tmpl.DNSNames = []string{"localhost"}
		} else {
			tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &key.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		keyDER, err := x509.MarshalECPrivateKey(key)
		if err != nil {
			t.Fatal(err)
		}
		return writePEM(name+".crt", "CERTIFICATE", der), writePEM(name+".key", "EC PRIVATE KEY", keyDER)
	}

	caCert, caKey, caFile := newCA("coord-test-ca")
	rogueCA, rogueCAKey, _ := newCA("rogue-ca")
	srvCert, srvKey := issueLeaf("coord-server", caCert, caKey, true)
	cliCert, cliKey := issueLeaf("coord-client", caCert, caKey, false)
	rogueCert, rogueKey := issueLeaf("rogue-client", rogueCA, rogueCAKey, false)
	return testPKI{
		caFile: caFile, serverCertFile: srvCert, serverKeyFile: srvKey,
		clientCertFile: cliCert, clientKeyFile: cliKey,
		rogueCertFile: rogueCert, rogueKeyFile: rogueKey,
	}
}

func TestRPCTLSEndToEndAndMTLS(t *testing.T) {
	ctx := context.Background()
	pki := generateTestPKI(t)

	eng, err := engine.Open(engine.Config{Storage: engine.StorageMemory})
	if err != nil {
		t.Fatalf("Open engine: %v", err)
	}
	defer eng.Close()

	// Start real mTLS-enforcing HTTP/2 server.
	srv, err := NewServer(ServerConfig{
		Store:           eng,
		AuthToken:       "mtls-tok",
		TLSCertFile:     pki.serverCertFile,
		TLSKeyFile:      pki.serverKeyFile,
		TLSClientCAFile: pki.caFile,
	})
	if err != nil {
		t.Fatalf("NewServer mTLS: %v", err)
	}
	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	tlsLn := tls.NewListener(rawLn, srv.TLSConfig().Clone())
	httpSrv := srv.NewHTTPServer(rawLn.Addr().String())
	go func() { _ = httpSrv.Serve(tlsLn) }()
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = httpSrv.Shutdown(shutCtx)
		cancel()
	}()
	endpoint := "https://" + rawLn.Addr().String()

	// 1. Valid mTLS client succeeds on CAS, Get, Lease, and Watch!
	goodClient, err := NewClient(ClientConfig{
		Endpoints:   []string{endpoint},
		AuthToken:   "mtls-tok",
		TLSCAFile:   pki.caFile,
		TLSCertFile: pki.clientCertFile,
		TLSKeyFile:  pki.clientKeyFile,
	})
	if err != nil {
		t.Fatalf("NewClient valid mTLS: %v", err)
	}
	defer goodClient.Close()

	e1, err := goodClient.CompareAndSwap(ctx, "/kv/mtls/k1", []byte("ok"), 0, coord.CASCondition{MustNotExist: true})
	if err != nil {
		t.Fatalf("mTLS CAS failed: %v", err)
	}
	if got, err := goodClient.Get(ctx, "/kv/mtls/k1"); err != nil || string(got.Value) != "ok" {
		t.Fatalf("mTLS Get = %+v, err=%v", got, err)
	}

	watchCtx, watchCancel := context.WithCancel(ctx)
	watchCh, err := goodClient.Watch(watchCtx, "/kv/mtls/", e1.Revision)
	if err != nil {
		t.Fatalf("mTLS Watch: %v", err)
	}
	if _, err := goodClient.CompareAndSwap(ctx, "/kv/mtls/k2", []byte("v2"), 0, coord.CASCondition{MustNotExist: true}); err != nil {
		t.Fatalf("mTLS CAS k2: %v", err)
	}
	select {
	case ev := <-watchCh:
		if ev.Entry.Key != "/kv/mtls/k2" {
			t.Fatalf("unexpected mTLS watch event: %+v", ev)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for mTLS Watch event")
	}
	watchCancel()

	// 2. Client WITHOUT client cert MUST fail TLS handshake against mTLS server.
	noCertClient, err := NewClient(ClientConfig{
		Endpoints: []string{endpoint},
		AuthToken: "mtls-tok",
		TLSCAFile: pki.caFile,
	})
	if err != nil {
		t.Fatalf("NewClient noCert: %v", err)
	}
	defer noCertClient.Close()
	if _, err := noCertClient.Get(ctx, "/kv/mtls/k1"); err == nil {
		t.Fatal("expected mTLS server to reject client without client certificate")
	}

	// 3. Client with UNTRUSTED (rogue CA) client cert MUST fail TLS handshake.
	rogueClient, err := NewClient(ClientConfig{
		Endpoints:   []string{endpoint},
		AuthToken:   "mtls-tok",
		TLSCAFile:   pki.caFile,
		TLSCertFile: pki.rogueCertFile,
		TLSKeyFile:  pki.rogueKeyFile,
	})
	if err != nil {
		t.Fatalf("NewClient rogue: %v", err)
	}
	defer rogueClient.Close()
	if _, err := rogueClient.Get(ctx, "/kv/mtls/k1"); err == nil {
		t.Fatal("expected mTLS server to reject client signed by untrusted CA")
	}

	// 4. Plain HTTP client against TLS server fails.
	plainResp, err := http.Get("http://" + rawLn.Addr().String() + "/healthz")
	if err == nil {
		_ = plainResp.Body.Close()
		if plainResp.StatusCode == http.StatusOK {
			t.Fatal("expected plaintext HTTP request against TLS listener to fail")
		}
	}
}
