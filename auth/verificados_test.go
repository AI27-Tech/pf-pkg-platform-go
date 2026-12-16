package auth

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"crypto/rsa"
)

// jwksIntercambiable sirve un JWKS cuya clave se puede cambiar en la prueba
// (rotación).
type jwksIntercambiable struct {
	mu  sync.Mutex
	kid string
	pub *rsa.PublicKey
}

func (j *jwksIntercambiable) servir(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		j.mu.Lock()
		body := jwksResponse{Keys: []jwksKey{{
			Kid: j.kid, Kty: "RSA", Alg: "RS256",
			N: base64.RawURLEncoding.EncodeToString(j.pub.N.Bytes()),
			E: base64.RawURLEncoding.EncodeToString(big.NewInt(int64(j.pub.E)).Bytes()),
		}}}
		j.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(body)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestCacheVerificacion_ReusaYDevuelveCopias(t *testing.T) {
	key := nuevaClave(t)
	srv, _ := jwksServer(t, testKid, &key.PublicKey)
	v := NewVerifier(srv.URL, testAud, time.Hour)
	tok := firmarToken(t, key, testKid, claimsBase())

	c1, err := v.VerifyToken(context.Background(), tok)
	if err != nil {
		t.Fatal(err)
	}
	if n := len(v.verificados.entradas); n != 1 {
		t.Fatalf("entradas = %d; se esperaba 1 tras verificar", n)
	}
	c1.Raw["sub"] = "modificado"
	c1.Subject = "modificado"
	c2, err := v.VerifyToken(context.Background(), tok)
	if err != nil {
		t.Fatal(err)
	}
	if c2.Subject != "usuario-1" || c2.Raw["sub"] != "usuario-1" {
		t.Fatalf("la entrada guardada cambió al modificar la copia: %q %v", c2.Subject, c2.Raw["sub"])
	}
	if c1 == c2 {
		t.Fatal("dos peticiones recibieron el mismo puntero de claims")
	}
	if n := v.aciertosCache.Load(); n != 1 {
		t.Fatalf("aciertos = %d; la segunda verificación debía salir de la caché", n)
	}
	// Lo mismo para una copia que ya salió de la caché.
	c2.Raw["sub"], c2.Subject = "otra vez", "otra vez"
	c3, err := v.VerifyToken(context.Background(), tok)
	if err != nil {
		t.Fatal(err)
	}
	if c3.Subject != "usuario-1" || c3.Raw["sub"] != "usuario-1" || c3 == c2 {
		t.Fatalf("una copia leída de la caché modificó la entrada: %q %v", c3.Subject, c3.Raw["sub"])
	}
}

// Los valores anidados de Raw (listas y mapas) tampoco se comparten.
func TestCacheVerificacion_RawAnidadoNoSeComparte(t *testing.T) {
	key := nuevaClave(t)
	srv, _ := jwksServer(t, testKid, &key.PublicKey)
	v := NewVerifier(srv.URL, testAud, time.Hour)
	c := claimsBase()
	c["aud"] = []any{testAud, "otra"}
	c["realm_access"] = map[string]any{"roles": []any{"monitorista"}}
	c["grupos"] = []any{map[string]any{"nombre": "monitoreo"}}
	tok := firmarToken(t, key, testKid, c)
	c1, err := v.VerifyToken(context.Background(), tok)
	if err != nil {
		t.Fatal(err)
	}
	c1.Raw["aud"].([]any)[0] = "alterada"
	c1.Raw["realm_access"].(map[string]any)["roles"].([]any)[0] = "administrador"
	c1.Raw["grupos"].([]any)[0].(map[string]any)["nombre"] = "administracion"
	c2, err := v.VerifyToken(context.Background(), tok)
	if err != nil {
		t.Fatal(err)
	}
	if got := c2.Raw["aud"].([]any)[0]; got != testAud {
		t.Fatalf("aud anidado compartido entre peticiones: %v", got)
	}
	if got := c2.Raw["realm_access"].(map[string]any)["roles"].([]any)[0]; got != "monitorista" {
		t.Fatalf("mapa anidado compartido entre peticiones: %v", got)
	}
	if got := c2.Raw["grupos"].([]any)[0].(map[string]any)["nombre"]; got != "monitoreo" {
		t.Fatalf("mapa dentro de una lista compartido entre peticiones: %v", got)
	}
}

// Si la clave se reemplaza conservando su kid, los tokens firmados con la
// anterior dejan de valer aunque estén en la caché.
func TestCacheVerificacion_ClaveReemplazadaConMismoKid(t *testing.T) {
	vieja, nueva := nuevaClave(t), nuevaClave(t)
	j := &jwksIntercambiable{kid: "k1", pub: &vieja.PublicKey}
	srv := j.servir(t)
	v := NewVerifier(srv.URL, testAud, time.Hour)
	tok := firmarToken(t, vieja, "k1", claimsBase())
	if _, err := v.VerifyToken(context.Background(), tok); err != nil {
		t.Fatal(err)
	}
	j.mu.Lock()
	j.pub = &nueva.PublicKey // mismo kid, otra clave
	j.mu.Unlock()
	v.mu.Lock()
	v.cacheExpiry = time.Now().Add(-time.Hour)
	v.mu.Unlock()
	otro := claimsBase()
	otro["sesion_id"] = "sesion-2"
	if _, err := v.VerifyToken(context.Background(), firmarToken(t, nueva, "k1", otro)); err != nil {
		t.Fatalf("token de la clave nueva: %v", err)
	}
	if _, err := v.VerifyToken(context.Background(), tok); err == nil {
		t.Fatal("un token firmado con la clave reemplazada no debe aceptarse desde la caché")
	}
}

// Una sesión revocada después de cachear su token se rechaza: la revocación no
// pasa por la caché.
func TestCacheVerificacion_RevocacionPosteriorSeAplica(t *testing.T) {
	key := nuevaClave(t)
	srv, _ := jwksServer(t, testKid, &key.PublicKey)
	v := NewVerifier(srv.URL, testAud, time.Hour)
	tok := firmarToken(t, key, testKid, claimsBase()) // sesion_id = "sesion-1"
	rev := revocacionFalsa{revocadas: map[string]bool{}}
	protegido := Middleware(v, rev)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	pedir := func() int {
		req := httptest.NewRequest(http.MethodGet, "/x", nil)
		req.Header.Set("Authorization", "Bearer "+tok)
		rec := httptest.NewRecorder()
		protegido.ServeHTTP(rec, req)
		return rec.Code
	}
	if c := pedir(); c != http.StatusOK {
		t.Fatalf("antes de revocar: %d", c)
	}
	rev.revocadas["sesion-1"] = true
	if c := pedir(); c != http.StatusUnauthorized {
		t.Fatalf("tras revocar la sesión con el token en caché: %d; se esperaba 401", c)
	}
	if v.aciertosCache.Load() == 0 {
		t.Fatal("la segunda petición debía salir de la caché para que la prueba valga")
	}
}

// La caché solo se usa con la firma ya verificada: un token alterado no la toca
// aunque comparta claims con uno cacheado.
func TestCacheVerificacion_TokenAlteradoNoSeAcepta(t *testing.T) {
	key, otra := nuevaClave(t), nuevaClave(t)
	srv, _ := jwksServer(t, testKid, &key.PublicKey)
	v := NewVerifier(srv.URL, testAud, time.Hour)
	if _, err := v.VerifyToken(context.Background(), firmarToken(t, key, testKid, claimsBase())); err != nil {
		t.Fatal(err)
	}
	falso := firmarToken(t, otra, testKid, claimsBase()) // mismos claims, firma de otra clave
	for range 2 {
		if _, err := v.VerifyToken(context.Background(), falso); err == nil {
			t.Fatal("un token con firma ajena no debe verificar")
		}
	}
	if n := len(v.verificados.entradas); n != 1 {
		t.Fatalf("entradas = %d; un token rechazado no se guarda", n)
	}
}

// Un token vencido no sale de la caché: se vuelve a verificar y se rechaza.
func TestCacheVerificacion_VenceConElExp(t *testing.T) {
	key := nuevaClave(t)
	srv, _ := jwksServer(t, testKid, &key.PublicKey)
	v := NewVerifier(srv.URL, testAud, time.Hour)
	c := claimsBase()
	c["exp"] = time.Now().Add(2 * time.Second).Unix()
	tok := firmarToken(t, key, testKid, c)
	if _, err := v.VerifyToken(context.Background(), tok); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2500 * time.Millisecond)
	if _, err := v.VerifyToken(context.Background(), tok); err == nil {
		t.Fatal("un token vencido no debe aceptarse desde la caché")
	}
	if n := len(v.verificados.entradas); n != 0 {
		t.Fatalf("la entrada vencida no se borró: %d", n)
	}
}

// Si la clave con que se firmó sale del JWKS (rotación), el token cacheado
// deja de valer aunque no haya vencido.
func TestCacheVerificacion_ClaveRetiradaInvalida(t *testing.T) {
	vieja, nueva := nuevaClave(t), nuevaClave(t)
	j := &jwksIntercambiable{kid: "k1", pub: &vieja.PublicKey}
	srv := j.servir(t)
	v := NewVerifier(srv.URL, testAud, time.Hour)
	tok := firmarToken(t, vieja, "k1", claimsBase())
	if _, err := v.VerifyToken(context.Background(), tok); err != nil {
		t.Fatal(err)
	}
	j.mu.Lock()
	j.kid, j.pub = "k2", &nueva.PublicKey
	j.mu.Unlock()
	v.mu.Lock()
	v.cacheExpiry = time.Now().Add(-time.Hour) // fuerza el refresco del JWKS en la siguiente verificación
	v.mu.Unlock()
	if _, err := v.VerifyToken(context.Background(), firmarToken(t, nueva, "k2", claimsBase())); err != nil {
		t.Fatalf("token de la clave nueva: %v", err)
	}
	if _, err := v.VerifyToken(context.Background(), tok); err == nil {
		t.Fatal("el token de una clave retirada del JWKS no debe aceptarse desde la caché")
	}
}

// Con el JWKS caído y la caché de claves vencida fuera de la gracia, la caché de
// tokens no debe abrir lo que sin ella falla cerrado.
func TestCacheVerificacion_RespetaElFalloCerrado(t *testing.T) {
	key := nuevaClave(t)
	srv, caido := jwksServer(t, testKid, &key.PublicKey)
	v := NewVerifier(srv.URL, testAud, time.Hour)
	tok := firmarToken(t, key, testKid, claimsBase())
	if _, err := v.VerifyToken(context.Background(), tok); err != nil {
		t.Fatal(err)
	}
	caido.Store(true)
	v.mu.Lock()
	v.cacheExpiry = time.Now().Add(-5 * time.Second) // dentro de la gracia
	v.mu.Unlock()
	if _, err := v.VerifyToken(context.Background(), tok); err != nil {
		t.Fatalf("dentro de la gracia debe aceptar: %v", err)
	}
	v.mu.Lock()
	v.cacheExpiry = time.Now().Add(-time.Hour) // fuera de la gracia
	v.mu.Unlock()
	if _, err := v.VerifyToken(context.Background(), tok); err == nil {
		t.Fatal("con JWKS caído y caché de claves vencida debe rechazar aunque el token esté cacheado")
	}
}

func TestCacheVerificacion_Apagada(t *testing.T) {
	key := nuevaClave(t)
	srv, _ := jwksServer(t, testKid, &key.PublicKey)
	v := NewVerifier(srv.URL, testAud, time.Hour, ConCacheVerificacion(0))
	tok := firmarToken(t, key, testKid, claimsBase())
	for range 2 {
		if _, err := v.VerifyToken(context.Background(), tok); err != nil {
			t.Fatal(err)
		}
	}
	if v.verificados != nil {
		t.Fatal("con ConCacheVerificacion(0) no debe haber caché")
	}
}

func TestCacheVerificacion_Acotada(t *testing.T) {
	c := nuevaCacheVerificados(3)
	ahora := time.Now()
	vigente := entradaVerificada{claims: &Claims{}, exp: ahora.Add(time.Hour)}
	vencida := entradaVerificada{claims: &Claims{}, exp: ahora.Add(-time.Second)}
	c.guardar([32]byte{1}, vencida, ahora)
	c.guardar([32]byte{2}, vigente, ahora)
	c.guardar([32]byte{3}, vigente, ahora)
	c.guardar([32]byte{4}, vigente, ahora) // llena: borra la vencida y entra
	if n := len(c.entradas); n != 3 {
		t.Fatalf("entradas = %d; se esperaban 3 tras borrar la vencida", n)
	}
	c.guardar([32]byte{5}, vigente, ahora) // llena sin vencidas: se vacía y entra
	if n := len(c.entradas); n != 1 {
		t.Fatalf("entradas = %d; se esperaba 1 tras vaciar", n)
	}
	for i := range 100 {
		c.guardar([32]byte{byte(i), 9}, vigente, ahora)
		if len(c.entradas) > 3 {
			t.Fatalf("la caché pasó su tope: %d", len(c.entradas))
		}
	}
}

func TestCacheVerificacion_Concurrente(t *testing.T) {
	key := nuevaClave(t)
	srv, _ := jwksServer(t, testKid, &key.PublicKey)
	v := NewVerifier(srv.URL, testAud, time.Hour)
	toks := make([]string, 8)
	for i := range toks {
		c := claimsBase()
		c["sesion_id"] = string(rune('a' + i))
		toks[i] = firmarToken(t, key, testKid, c)
	}
	var wg sync.WaitGroup
	for g := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 200 {
				k := (g + i) % len(toks)
				c, err := v.VerifyToken(context.Background(), toks[k])
				if err != nil {
					t.Error(err)
					return
				}
				if want := string(rune('a' + k)); c.SesionID != want {
					t.Errorf("token %d recibió la sesión %q; se esperaba %q", k, c.SesionID, want)
					return
				}
				c.Raw["x"] = g // cada quien modifica su copia
			}
		}()
	}
	wg.Wait()
}

// BenchmarkVerifyToken compara verificar la firma en cada petición contra leer
// la caché: go test ./auth/ -bench VerifyToken -run '^$'
func BenchmarkVerifyToken(b *testing.B) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		b.Fatal(err)
	}
	t := &testing.T{}
	srv, _ := jwksServer(t, testKid, &key.PublicKey)
	defer srv.Close()
	tok := firmarToken(t, key, testKid, claimsBase())
	for _, caso := range []struct {
		nombre string
		opts   []Opcion
	}{{"sin_cache", []Opcion{ConCacheVerificacion(0)}}, {"con_cache", nil}} {
		b.Run(caso.nombre, func(b *testing.B) {
			v := NewVerifier(srv.URL, testAud, time.Hour, caso.opts...)
			for b.Loop() {
				if _, err := v.VerifyToken(context.Background(), tok); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
