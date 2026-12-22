package server

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"fmt"
	"math/big"
	"net"
	"os"
	"strings"
	"time"

	"github.com/AI27-Tech/pf-pkg-platform-go/config"
)

// EnvHTTPSEnabled activa HTTPS con certificado autofirmado (DEC-186).
const EnvHTTPSEnabled = "HTTPS_ENABLED"

// httpsEnabled interpreta HTTPS_ENABLED. Acepta solo vacío, "true" o "false"
// (sin distinguir mayúsculas). Un valor distinto es un error y no se degrada a
// HTTP en silencio: un typo ("ture", "1") dejaría la tarea en HTTP detrás de un
// balanceador que espera HTTPS. Por eso no se usa config.GetEnvBool, que ante
// un valor inválido devuelve el valor por defecto.
func httpsEnabled() (bool, error) {
	switch v := strings.ToLower(strings.TrimSpace(os.Getenv(EnvHTTPSEnabled))); v {
	case "", "false":
		return false, nil
	case "true":
		return true, nil
	default:
		return false, fmt.Errorf("servidor: %s=%q no es válido (usa true o false)", EnvHTTPSEnabled, v)
	}
}

// nuevoTLSConfig genera una llave ECDSA P-256 y un certificado autofirmado de
// un año, solo en memoria. Devuelve también la huella SHA-256 del certificado.
// El certificado cubre localhost, loopback y SERVICE_NAME si está definido.
func nuevoTLSConfig() (*tls.Config, string, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, "", fmt.Errorf("servidor: generar llave TLS: %w", err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
	if err != nil {
		return nil, "", fmt.Errorf("servidor: generar serie TLS: %w", err)
	}

	cn, dns := "localhost", []string{"localhost"}
	if name := os.Getenv(config.EnvServiceName); name != "" && name != "localhost" {
		cn, dns = name, append(dns, name)
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: cn},
		DNSNames:              dns,
		IPAddresses:           []net.IP{net.IPv4(127, 0, 0, 1), net.IPv6loopback},
		NotBefore:             now.Add(-time.Minute), // tolera desfase de reloj
		NotAfter:              now.AddDate(1, 0, 0),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, "", fmt.Errorf("servidor: crear certificado TLS: %w", err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, "", fmt.Errorf("servidor: leer certificado TLS: %w", err)
	}
	sum := sha256.Sum256(der)
	return &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}},
	}, hex.EncodeToString(sum[:]), nil
}
