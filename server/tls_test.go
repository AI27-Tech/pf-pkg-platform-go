package server

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"net/http"
	"syscall"
	"testing"
	"time"
)

func puertoLibre(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

// arrancar inicia Start y devuelve el canal con su resultado.
func arrancar(t *testing.T, s *Server) chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- s.Start(context.Background()) }()
	return done
}

func esperar(t *testing.T, c *http.Client, url string) *http.Response {
	t.Helper()
	var err error
	for i := 0; i < 100; i++ {
		var r *http.Response
		if r, err = c.Get(url); err == nil {
			return r
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("sin respuesta de %s: %v", url, err)
	return nil
}

func apagar(t *testing.T, done chan error) {
	t.Helper()
	if err := syscall.Kill(syscall.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("apagado con error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Start no terminó tras SIGTERM")
	}
}

func TestHTTPSReadyYApagado(t *testing.T) {
	t.Setenv(EnvHTTPSEnabled, "true")
	t.Setenv("SERVICE_NAME", "svc-prueba")
	addr := puertoLibre(t)
	s := New(addr)
	s.MarkReady()
	done := arrancar(t, s)

	// El cliente confía en el certificado del propio servidor y valida el SAN.
	leaf := s.httpServer.TLSConfig.Certificates[0].Leaf
	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	c := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, ServerName: "svc-prueba"}}}
	r := esperar(t, c, "https://"+addr+"/ready")
	r.Body.Close()
	if r.StatusCode != 200 || r.TLS == nil {
		t.Fatalf("status=%d tls=%v", r.StatusCode, r.TLS != nil)
	}
	if leaf.NotAfter.Sub(leaf.NotBefore) < 364*24*time.Hour {
		t.Fatalf("vigencia corta: %v", leaf.NotAfter.Sub(leaf.NotBefore))
	}
	if leaf.ExtKeyUsage[0] != x509.ExtKeyUsageServerAuth {
		t.Fatal("falta ExtKeyUsage de servidor")
	}

	// TLS 1.1 se rechaza en el handshake.
	_, err := tls.Dial("tcp", addr, &tls.Config{InsecureSkipVerify: true, MaxVersion: tls.VersionTLS11})
	if err == nil {
		t.Fatal("el handshake TLS 1.1 debía fallar")
	}
	// TLS 1.2 sí.
	conn, err := tls.Dial("tcp", addr, &tls.Config{RootCAs: pool, ServerName: "localhost", MaxVersion: tls.VersionTLS12})
	if err != nil {
		t.Fatalf("TLS 1.2 debía funcionar: %v", err)
	}
	conn.Close()

	apagar(t, done)
}

func TestHTTPSinVariable(t *testing.T) {
	t.Setenv(EnvHTTPSEnabled, "")
	addr := puertoLibre(t)
	s := New(addr)
	if s.httpServer.TLSConfig != nil {
		t.Fatal("sin HTTPS_ENABLED no debe haber TLSConfig")
	}
	done := arrancar(t, s)
	r := esperar(t, http.DefaultClient, "http://"+addr+"/health")
	r.Body.Close()
	if r.StatusCode != 200 || r.TLS != nil {
		t.Fatalf("status=%d", r.StatusCode)
	}
	apagar(t, done)
}

func TestHTTPSEnabledValores(t *testing.T) {
	for v, want := range map[string]bool{"": false, "false": false, "FALSE": false, "true": true, " True ": true} {
		t.Setenv(EnvHTTPSEnabled, v)
		got, err := httpsEnabled()
		if err != nil || got != want {
			t.Errorf("%q: got=%v err=%v", v, got, err)
		}
	}
	for _, v := range []string{"1", "ture", "yes", "on"} {
		t.Setenv(EnvHTTPSEnabled, v)
		if _, err := httpsEnabled(); err == nil {
			t.Errorf("%q debía fallar", v)
		}
	}
}

func TestHTTPSInvalidoFallaEnStartSinEscuchar(t *testing.T) {
	t.Setenv(EnvHTTPSEnabled, "ture")
	addr := puertoLibre(t)
	s := New(addr)
	if err := s.Start(context.Background()); err == nil {
		t.Fatal("Start debía fallar con HTTPS_ENABLED inválido")
	}
	if c, err := net.DialTimeout("tcp", addr, 200*time.Millisecond); err == nil {
		c.Close()
		t.Fatal("no debía escuchar")
	}
}

func TestCertificadoSinNombreDeServicio(t *testing.T) {
	t.Setenv("SERVICE_NAME", "")
	cfg, huella, err := nuevoTLSConfig()
	if err != nil || len(huella) != 64 {
		t.Fatalf("err=%v huella=%q", err, huella)
	}
	if cfg.MinVersion != tls.VersionTLS12 {
		t.Fatalf("MinVersion=%x", cfg.MinVersion)
	}
	if got := cfg.Certificates[0].Leaf.DNSNames; fmt.Sprint(got) != "[localhost]" {
		t.Fatalf("DNSNames=%v", got)
	}
}
