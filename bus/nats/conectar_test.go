package nats

import (
	"errors"
	neturl "net/url"
	"strings"
	"testing"
)

// Una NATS_URL con usuario y clave no debe volver en el error de Conectar, ni cuando
// está mal formada (url.Parse repite la URL entera) ni cuando es una lista.
func TestConectarNoFiltraLaURL(t *testing.T) {
	casos := map[string]string{
		"con espacio":         "nats://usr:S3CRETO@host name:4222",
		"escape inválido":     "nats://usr:S3CRETO@host:4222/%zz",
		"puerto inválido":     "nats://usr:S3CRETO@host:abc",
		"lista con clave":     "nats://usr:S3CRETO@127.0.0.1:1,nats://otro:S3CRETO@127.0.0.1:2",
		"broker caído":        "nats://usr:S3CRETO@127.0.0.1:1",
		"clave con comillas":  `nats://usr:S3"CRETO@host name:1`,
		"clave con barra":     `nats://usr:S3\CRETO@host name:1`,
		"clave con control":   "nats://usr:S3\x01CRETO@host name:1",
		"clave con invisible": "nats://usr:S3\u200bCRETO@host name:1",
		"clave con UTF-8 mal": "nats://usr:S3\xffCRETO@host name:1",
	}
	for nombre, url := range casos {
		t.Run(nombre, func(t *testing.T) {
			_, err := Conectar(url)
			if err == nil {
				t.Fatal("debió fallar")
			}
			for _, frag := range []string{"S3CRETO", "CRETO", "S3\"", "S3\\", "usr:", "otro:"} {
				if strings.Contains(err.Error(), frag) {
					t.Errorf("el error repite parte de la URL (%q): %v", frag, err)
				}
			}
		})
	}
}

func TestSinURLConservaElRestoDelMensaje(t *testing.T) {
	err := errors.New(`dial tcp: connect nats://usr:x@h:1 refused; reintentando nats://usr:x@h:1`)
	if got := sinURL(err, "nats://usr:x@h:1"); got != "dial tcp: connect <url> refused; reintentando <url>" {
		t.Errorf("sinURL = %q", got)
	}
	if got := sinURL(errors.New("sin url aquí"), ""); got != "sin url aquí" {
		t.Errorf("con URL vacía no debe cambiar nada: %q", got)
	}
}

// De un *url.Error se usa solo la causa: el error cita la URL con %q y ese texto escapado
// ya no coincide con la URL cruda.
func TestSinURLDeUnErrorDeParseUsaSoloLaCausa(t *testing.T) {
	_, err := neturl.Parse(`nats://usr:S3"CRETO@host name:1`)
	got := sinURL(err, `nats://usr:S3"CRETO@host name:1`)
	if strings.Contains(got, "CRETO") || strings.Contains(got, "usr") {
		t.Errorf("sinURL repite la URL: %q", got)
	}
	if !strings.HasPrefix(got, "parse: ") {
		t.Errorf("sinURL = %q, se esperaba que conservara la operación y la causa", got)
	}
}
