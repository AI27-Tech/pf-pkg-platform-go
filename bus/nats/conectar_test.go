package nats

import (
	"strings"
	"testing"
)

// Una NATS_URL con usuario y clave no debe volver en el error de Conectar, ni cuando
// está mal formada (url.Parse repite la URL entera) ni cuando es una lista.
func TestConectarNoFiltraLaURL(t *testing.T) {
	casos := map[string]string{
		"con espacio":     "nats://usr:S3CRETO@host name:4222",
		"escape inválido": "nats://usr:S3CRETO@host:4222/%zz",
		"puerto inválido": "nats://usr:S3CRETO@host:abc",
		"lista con clave": "nats://usr:S3CRETO@127.0.0.1:1,nats://otro:S3CRETO@127.0.0.1:2",
		"broker caído":    "nats://usr:S3CRETO@127.0.0.1:1",
	}
	for nombre, url := range casos {
		t.Run(nombre, func(t *testing.T) {
			_, err := Conectar(url)
			if err == nil {
				t.Fatal("debió fallar")
			}
			if strings.Contains(err.Error(), "S3CRETO") {
				t.Errorf("el error repite la clave de la URL: %v", err)
			}
		})
	}
}

func TestSinURLConservaElRestoDelMensaje(t *testing.T) {
	got := sinURL(`dial tcp: connect nats://usr:x@h:1 refused; reintentando nats://usr:x@h:1`, "nats://usr:x@h:1")
	if got != "dial tcp: connect <url> refused; reintentando <url>" {
		t.Errorf("sinURL = %q", got)
	}
	if got := sinURL("sin url aquí", ""); got != "sin url aquí" {
		t.Errorf("con URL vacía no debe cambiar nada: %q", got)
	}
}
