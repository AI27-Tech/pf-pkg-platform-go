package auth

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const (
	testKid = "clave-de-prueba-1"
	testAud = "ai27-interno"
)

// jwksServer arma un servidor JWKS de prueba que sirve la clave pública dada.
// Devuelve el servidor y un puntero atómico para simular caídas (503).
func jwksServer(t *testing.T, kid string, pub *rsa.PublicKey) (*httptest.Server, *atomic.Bool) {
	t.Helper()
	caido := &atomic.Bool{}

	body := jwksResponse{Keys: []jwksKey{{
		Kid: kid,
		Kty: "RSA",
		Alg: "RS256",
		N:   base64.RawURLEncoding.EncodeToString(pub.N.Bytes()),
		E:   base64.RawURLEncoding.EncodeToString(big.NewInt(int64(pub.E)).Bytes()),
	}}}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if caido.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(body)
	}))
	t.Cleanup(srv.Close)
	return srv, caido
}

// firmarToken firma un JWT RS256 con el kid y claims dados.
func firmarToken(t *testing.T, key *rsa.PrivateKey, kid string, claims jwt.MapClaims) string {
	t.Helper()
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	tok.Header["kid"] = kid
	s, err := tok.SignedString(key)
	if err != nil {
		t.Fatalf("firmar token: %v", err)
	}
	return s
}

func claimsBase() jwt.MapClaims {
	return jwt.MapClaims{
		"sub":       "usuario-1",
		"rol":       "operator",
		"tenant_id": "tenant-1",
		"aud":       testAud,
		"sesion_id": "sesion-1",
		"exp":       time.Now().Add(time.Hour).Unix(),
		"iat":       time.Now().Add(-time.Minute).Unix(),
	}
}

func nuevaClave(t *testing.T) *rsa.PrivateKey {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generar clave RSA: %v", err)
	}
	return key
}

func TestVerifyToken_Valido(t *testing.T) {
	key := nuevaClave(t)
	srv, _ := jwksServer(t, testKid, &key.PublicKey)
	v := NewVerifier(srv.URL, testAud, time.Minute)

	tok := firmarToken(t, key, testKid, claimsBase())
	claims, err := v.VerifyToken(context.Background(), tok)
	if err != nil {
		t.Fatalf("token válido debería verificar: %v", err)
	}

	// Extracción de claims.
	if claims.Subject != "usuario-1" {
		t.Errorf("Subject = %q, se esperaba usuario-1", claims.Subject)
	}
	if claims.Rol != "operator" {
		t.Errorf("Rol = %q, se esperaba operator", claims.Rol)
	}
	if claims.TenantID != "tenant-1" {
		t.Errorf("TenantID = %q, se esperaba tenant-1", claims.TenantID)
	}
	if claims.Audience != testAud {
		t.Errorf("Audience = %q, se esperaba %q", claims.Audience, testAud)
	}
	// Sin claim personalizado "audiencia", se deriva del rol. El rol de prueba
	// no es "cliente", así que la Audiencia de dominio debe ser Interno.
	if claims.Audiencia != AudienciaInterno {
		t.Errorf("Audiencia = %q, se esperaba Interno", claims.Audiencia)
	}
	if claims.SesionID != "sesion-1" {
		t.Errorf("SesionID = %q, se esperaba sesion-1", claims.SesionID)
	}
}

func TestVerifyToken_FirmaInvalida(t *testing.T) {
	// El JWKS publica una clave, pero el token se firma con OTRA.
	keyBuena := nuevaClave(t)
	keyMala := nuevaClave(t)
	srv, _ := jwksServer(t, testKid, &keyBuena.PublicKey)
	v := NewVerifier(srv.URL, testAud, time.Minute)

	tok := firmarToken(t, keyMala, testKid, claimsBase())
	if _, err := v.VerifyToken(context.Background(), tok); err == nil {
		t.Fatal("un token con firma inválida no debería verificar")
	}
}

func TestVerifyToken_Expirado(t *testing.T) {
	key := nuevaClave(t)
	srv, _ := jwksServer(t, testKid, &key.PublicKey)
	v := NewVerifier(srv.URL, testAud, time.Minute)

	claims := claimsBase()
	claims["exp"] = time.Now().Add(-time.Hour).Unix() // expirado
	tok := firmarToken(t, key, testKid, claims)
	if _, err := v.VerifyToken(context.Background(), tok); err == nil {
		t.Fatal("un token expirado no debería verificar")
	}
}

func TestVerifyToken_AudienciaIncorrecta(t *testing.T) {
	key := nuevaClave(t)
	srv, _ := jwksServer(t, testKid, &key.PublicKey)
	v := NewVerifier(srv.URL, testAud, time.Minute)

	claims := claimsBase()
	claims["aud"] = "otra-audiencia"
	tok := firmarToken(t, key, testKid, claims)
	if _, err := v.VerifyToken(context.Background(), tok); err == nil {
		t.Fatal("un token con audiencia incorrecta no debería verificar")
	}
}

func TestVerifyToken_KidDesconocido(t *testing.T) {
	key := nuevaClave(t)
	srv, _ := jwksServer(t, testKid, &key.PublicKey)
	v := NewVerifier(srv.URL, testAud, time.Minute)

	tok := firmarToken(t, key, "kid-que-no-existe", claimsBase())
	if _, err := v.VerifyToken(context.Background(), tok); err == nil {
		t.Fatal("un token con kid desconocido no debería verificar")
	}
}

func TestVerifyToken_SinKid(t *testing.T) {
	key := nuevaClave(t)
	srv, _ := jwksServer(t, testKid, &key.PublicKey)
	v := NewVerifier(srv.URL, testAud, time.Minute)

	// Firmar sin header kid.
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, claimsBase())
	s, err := tok.SignedString(key)
	if err != nil {
		t.Fatalf("firmar: %v", err)
	}
	if _, err := v.VerifyToken(context.Background(), s); err == nil {
		t.Fatal("un token sin kid no debería verificar")
	}
}

// TestVerifyToken_FailClosed es el caso de seguridad más importante: si el JWKS
// es inalcanzable y la caché expiró, la verificación DEBE rechazar, no aceptar.
func TestVerifyToken_FailClosed(t *testing.T) {
	key := nuevaClave(t)
	srv, caido := jwksServer(t, testKid, &key.PublicKey)
	// TTL muy corto para que la caché expire de inmediato.
	v := NewVerifier(srv.URL, testAud, time.Nanosecond)

	tok := firmarToken(t, key, testKid, claimsBase())

	// Primera verificación: JWKS disponible, funciona y cachea.
	if _, err := v.VerifyToken(context.Background(), tok); err != nil {
		t.Fatalf("primera verificación debería funcionar: %v", err)
	}

	// El JWKS "cae" y esperamos a que pase la ventana de gracia (30s) del código.
	caido.Store(true)
	// Forzamos expiración de la caché y de la gracia manipulando el estado interno.
	v.mu.Lock()
	v.cacheExpiry = time.Now().Add(-time.Hour) // caché vencida hace 1h (> 30s de gracia)
	v.mu.Unlock()

	if _, err := v.VerifyToken(context.Background(), tok); err == nil {
		t.Fatal("con JWKS caído y caché vencida (fuera de gracia), debe rechazar (fail-closed)")
	}
}

// TestVerifyToken_GraciaConJWKSCaido comprueba que dentro de la ventana de
// gracia sí se aceptan claves obsoletas (disponibilidad ante fallos transitorios).
func TestVerifyToken_GraciaConJWKSCaido(t *testing.T) {
	key := nuevaClave(t)
	srv, caido := jwksServer(t, testKid, &key.PublicKey)
	v := NewVerifier(srv.URL, testAud, time.Nanosecond)

	tok := firmarToken(t, key, testKid, claimsBase())
	if _, err := v.VerifyToken(context.Background(), tok); err != nil {
		t.Fatalf("primera verificación debería funcionar: %v", err)
	}

	caido.Store(true)
	// Caché vencida hace 5s: dentro de la gracia de 30s -> debe seguir aceptando.
	v.mu.Lock()
	v.cacheExpiry = time.Now().Add(-5 * time.Second)
	v.mu.Unlock()

	// Un token que no está en la caché de tokens, para que la verificación pase por
	// getKeys y ejercite la gracia (con el mismo token la serviría la caché).
	otro := claimsBase()
	otro["sesion_id"] = "sesion-2"
	if _, err := v.VerifyToken(context.Background(), firmarToken(t, key, testKid, otro)); err != nil {
		t.Fatalf("dentro de la gracia debería aceptar claves obsoletas: %v", err)
	}
}

func TestMiddleware(t *testing.T) {
	key := nuevaClave(t)
	srv, _ := jwksServer(t, testKid, &key.PublicKey)
	v := NewVerifier(srv.URL, testAud, time.Minute)
	tokValido := firmarToken(t, key, testKid, claimsBase())

	// Handler protegido que confirma que los claims llegaron al contexto.
	var claimsVistos *Claims
	protegido := v.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		claimsVistos = ClaimsFromContext(r.Context())
		w.WriteHeader(http.StatusOK)
	}))

	casos := []struct {
		nombre     string
		header     string
		wantStatus int
	}{
		{"con token válido", "Bearer " + tokValido, http.StatusOK},
		{"sin header", "", http.StatusUnauthorized},
		{"sin prefijo Bearer", tokValido, http.StatusUnauthorized},
		{"token basura", "Bearer no-es-un-jwt", http.StatusUnauthorized},
	}

	for _, c := range casos {
		t.Run(c.nombre, func(t *testing.T) {
			claimsVistos = nil
			req := httptest.NewRequest(http.MethodGet, "/protegido", nil)
			if c.header != "" {
				req.Header.Set("Authorization", c.header)
			}
			rec := httptest.NewRecorder()
			protegido.ServeHTTP(rec, req)

			if rec.Code != c.wantStatus {
				t.Errorf("status = %d, se esperaba %d", rec.Code, c.wantStatus)
			}
			if c.wantStatus == http.StatusOK {
				if claimsVistos == nil {
					t.Error("los claims deberían estar en el contexto del handler")
				} else if claimsVistos.SesionID != "sesion-1" {
					t.Errorf("SesionID en contexto = %q, se esperaba sesion-1", claimsVistos.SesionID)
				}
			}
		})
	}
}

func TestClaimsFromContext_Vacio(t *testing.T) {
	if c := ClaimsFromContext(context.Background()); c != nil {
		t.Errorf("sin claims en contexto debería devolver nil, got %+v", c)
	}
}

// TestAudiencia_DesdeClaimPersonalizado: si el IdP emite el claim de dominio,
// se usa tal cual, sin derivarlo del rol.
func TestAudiencia_DesdeClaimPersonalizado(t *testing.T) {
	key := nuevaClave(t)
	srv, _ := jwksServer(t, testKid, &key.PublicKey)
	v := NewVerifier(srv.URL, testAud, time.Minute)

	claims := claimsBase()
	claims["audiencia"] = "Cliente" // claim personalizado explícito
	tok := firmarToken(t, key, testKid, claims)

	got, err := v.VerifyToken(context.Background(), tok)
	if err != nil {
		t.Fatalf("verificar: %v", err)
	}
	if got.Audiencia != AudienciaCliente {
		t.Errorf("Audiencia = %q, se esperaba Cliente (del claim)", got.Audiencia)
	}
}

// TestAudiencia_DerivadaDelRolCliente: sin claim personalizado, el rol
// "cliente" mapea a Audiencia Cliente; cualquier otro, a Interno (DEC-054).
func TestAudiencia_DerivadaDelRolCliente(t *testing.T) {
	key := nuevaClave(t)
	srv, _ := jwksServer(t, testKid, &key.PublicKey)
	v := NewVerifier(srv.URL, testAud, time.Minute)

	claims := claimsBase()
	claims["rol"] = "cliente"
	tok := firmarToken(t, key, testKid, claims)

	got, err := v.VerifyToken(context.Background(), tok)
	if err != nil {
		t.Fatalf("verificar: %v", err)
	}
	if got.Audiencia != AudienciaCliente {
		t.Errorf("Audiencia = %q, se esperaba Cliente (derivada del rol)", got.Audiencia)
	}
	if got.Rol != "cliente" {
		t.Errorf("Rol = %q, se esperaba cliente", got.Rol)
	}
}

// TestAudiencia_RolesInternosSonInterno: sin claim personalizado, cada uno de
// los siete roles internos de DEC-053 deriva Audiencia Interno. Pasa por
// VerifyToken para fijar el camino real, no solo el helper.
func TestAudiencia_RolesInternosSonInterno(t *testing.T) {
	key := nuevaClave(t)
	srv, _ := jwksServer(t, testKid, &key.PublicKey)
	v := NewVerifier(srv.URL, testAud, time.Minute)

	internos := []string{"jefe_operativo", "monitorista", "supervisor", "coordinador", "ejecutivo", "reaccion", "administrador"}
	for _, rol := range internos {
		t.Run(rol, func(t *testing.T) {
			claims := claimsBase()
			claims["rol"] = rol
			got, err := v.VerifyToken(context.Background(), firmarToken(t, key, testKid, claims))
			if err != nil {
				t.Fatalf("verificar: %v", err)
			}
			if got.Audiencia != AudienciaInterno {
				t.Errorf("Audiencia = %q, se esperaba Interno", got.Audiencia)
			}
		})
	}
}

// TestAudiencia_RolDesconocidoEsInterno fija el comportamiento VIGENTE para un
// rol no vacío fuera de DEC-053: deriva Interno, porque este paquete no conoce
// la lista de roles. Pendiente de decisión (ver PR); si se decide rechazarlo,
// esta prueba cambia a esperar error.
func TestAudiencia_RolDesconocidoEsInterno(t *testing.T) {
	key := nuevaClave(t)
	srv, _ := jwksServer(t, testKid, &key.PublicKey)
	v := NewVerifier(srv.URL, testAud, time.Minute)

	claims := claimsBase()
	claims["rol"] = "rol_inventado"
	got, err := v.VerifyToken(context.Background(), firmarToken(t, key, testKid, claims))
	if err != nil {
		t.Fatalf("verificar: %v", err)
	}
	if got.Audiencia != AudienciaInterno {
		t.Errorf("Audiencia = %q, se esperaba Interno", got.Audiencia)
	}
}

// TestVerifyToken_SinRolNiAudienciaSeRechaza: un token bien firmado sin rol y
// sin claim `audiencia` no debe derivar Interno (DEC-129: Interno no se acota
// por tenant). El verificador lo rechaza y el middleware responde 401
// no_autorizado, igual que a un token inválido.
func TestVerifyToken_SinRolNiAudienciaSeRechaza(t *testing.T) {
	key := nuevaClave(t)
	srv, _ := jwksServer(t, testKid, &key.PublicKey)
	v := NewVerifier(srv.URL, testAud, time.Minute)
	protegido := Middleware(v, nil)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	casos := []struct {
		nombre string
		ajuste func(jwt.MapClaims)
	}{
		{"rol ausente", func(c jwt.MapClaims) { delete(c, "rol") }},
		{"rol vacío", func(c jwt.MapClaims) { c["rol"] = "" }},
		{"rol no es cadena", func(c jwt.MapClaims) { c["rol"] = []any{"administrador"} }},
		{"rol ausente y audiencia vacía", func(c jwt.MapClaims) { delete(c, "rol"); c["audiencia"] = "" }},
	}
	for _, c := range casos {
		t.Run(c.nombre, func(t *testing.T) {
			claims := claimsBase()
			c.ajuste(claims)
			tok := firmarToken(t, key, testKid, claims)

			if got, err := v.VerifyToken(context.Background(), tok); err == nil {
				t.Fatalf("se esperaba rechazo; se obtuvo Audiencia %q", got.Audiencia)
			}

			req := httptest.NewRequest(http.MethodGet, "/x", nil)
			req.Header.Set("Authorization", "Bearer "+tok)
			rec := httptest.NewRecorder()
			protegido.ServeHTTP(rec, req)
			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("status = %d, se esperaba 401", rec.Code)
			}
			var cuerpo map[string]string
			if err := json.Unmarshal(rec.Body.Bytes(), &cuerpo); err != nil {
				t.Fatalf("cuerpo no es JSON: %v", err)
			}
			if cuerpo["codigo"] != "no_autorizado" {
				t.Errorf("codigo = %q, se esperaba no_autorizado", cuerpo["codigo"])
			}
		})
	}
}

// revocacionFalsa es un RevocationChecker de prueba.
type revocacionFalsa struct{ revocadas map[string]bool }

func (r revocacionFalsa) Revocada(ctx context.Context, sesionID string) bool {
	return r.revocadas[sesionID]
}

// TestMiddlewareFuncion_FormaDeError verifica que el middleware común responde
// con la forma {codigo, mensaje} de la plataforma, no con {error}.
func TestMiddlewareFuncion_FormaDeError(t *testing.T) {
	key := nuevaClave(t)
	srv, _ := jwksServer(t, testKid, &key.PublicKey)
	v := NewVerifier(srv.URL, testAud, time.Minute)

	protegido := Middleware(v, nil)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodGet, "/x", nil) // sin Authorization
	rec := httptest.NewRecorder()
	protegido.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, se esperaba 401", rec.Code)
	}
	var cuerpo map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &cuerpo); err != nil {
		t.Fatalf("cuerpo no es JSON: %v", err)
	}
	if cuerpo["codigo"] != "no_autorizado" {
		t.Errorf("codigo = %q, se esperaba no_autorizado", cuerpo["codigo"])
	}
	if cuerpo["mensaje"] == "" {
		t.Error("el error debería traer un mensaje")
	}
}

// TestMiddlewareFuncion_RechazaSesionRevocada verifica la costura de revocación.
func TestMiddlewareFuncion_RechazaSesionRevocada(t *testing.T) {
	key := nuevaClave(t)
	srv, _ := jwksServer(t, testKid, &key.PublicKey)
	v := NewVerifier(srv.URL, testAud, time.Minute)
	tok := firmarToken(t, key, testKid, claimsBase()) // sesion_id = "sesion-1"

	rev := revocacionFalsa{revocadas: map[string]bool{"sesion-1": true}}
	protegido := Middleware(v, rev)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodGet, "/x", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	rec := httptest.NewRecorder()
	protegido.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("una sesión revocada debería dar 401, got %d", rec.Code)
	}
}

// TestRefrescoProactivo_RenuevaAntesDeVencer: con refresco proactivo activo y un
// TTL corto, la caché se renueva en segundo plano aunque nadie verifique, de
// modo que una verificación posterior NO depende de la gracia.
func TestRefrescoProactivo_RenuevaAntesDeVencer(t *testing.T) {
	key := nuevaClave(t)
	srv, _ := jwksServer(t, testKid, &key.PublicKey)
	// TTL de 100ms: el refresco debería dispararse a ~80ms y renovar.
	v := NewVerifier(srv.URL, testAud, 100*time.Millisecond)

	// Primer fetch para poblar la caché.
	tok := firmarToken(t, key, testKid, claimsBase())
	if _, err := v.VerifyToken(context.Background(), tok); err != nil {
		t.Fatalf("primera verificación: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	v.IniciarRefrescoProactivo(ctx)

	// Esperar más de un ciclo de TTL; el refresco proactivo debería haber
	// renovado la caché al menos una vez.
	time.Sleep(400 * time.Millisecond)

	v.mu.RLock()
	expiry := v.cacheExpiry
	v.mu.RUnlock()
	if !expiry.After(time.Now()) {
		t.Error("el refresco proactivo debería mantener la caché vigente")
	}

	// Y una verificación debe seguir funcionando sin tocar la gracia.
	if _, err := v.VerifyToken(context.Background(), tok); err != nil {
		t.Errorf("verificación tras refresco proactivo debería funcionar: %v", err)
	}
}

// Emisor y clientes de prueba con la forma de un user pool (E4-T12): el access
// token trae `client_id` y `token_use`, no `aud`; el ID token trae `aud`.
const (
	testIss        = "https://idp.example.test/pool-1"
	testClientA    = "cliente-portal"
	testClientB    = "cliente-panel"
	testAudiencias = testClientA + ", " + testClientB
)

// claimsAccess arma un access token sin `aud`, con `client_id` y `token_use`.
func claimsAccess(clientID string) jwt.MapClaims {
	c := claimsBase()
	delete(c, "aud")
	c["client_id"] = clientID
	c["token_use"] = "access"
	c["iss"] = testIss
	return c
}

// TestVerifyToken_AudienciasYTokenUse cubre los criterios de E4-T12: varias
// audiencias permitidas, `client_id` sin `aud`, `token_use = access` y `iss`.
func TestVerifyToken_AudienciasYTokenUse(t *testing.T) {
	key := nuevaClave(t)
	srv, _ := jwksServer(t, testKid, &key.PublicKey)
	estricto := NewVerifier(srv.URL, testAudiencias, time.Minute, ConTokenUseAccess(), ConEmisor(testIss))

	idToken := claimsBase()
	idToken["aud"] = testClientB
	idToken["token_use"] = "id"
	idToken["iss"] = testIss

	casos := []struct {
		nombre string
		v      *Verifier
		claims func() jwt.MapClaims
		pasa   bool
	}{
		{"access token del primer cliente", estricto, func() jwt.MapClaims { return claimsAccess(testClientA) }, true},
		{"access token del segundo cliente", estricto, func() jwt.MapClaims { return claimsAccess(testClientB) }, true},
		{"access token con aud agregado por el trigger", estricto, func() jwt.MapClaims {
			c := claimsAccess(testClientB)
			c["aud"] = testClientB
			return c
		}, true},
		{"ID token del mismo cliente", estricto, func() jwt.MapClaims { return idToken }, false},
		{"access token sin token_use", estricto, func() jwt.MapClaims {
			c := claimsAccess(testClientA)
			delete(c, "token_use")
			return c
		}, false},
		{"access token de otro cliente", estricto, func() jwt.MapClaims { return claimsAccess("cliente-ajeno") }, false},
		{"aud no permitida no se rescata por client_id", estricto, func() jwt.MapClaims {
			c := claimsAccess(testClientA)
			c["aud"] = "otra-audiencia"
			return c
		}, false},
		{"sin aud ni client_id", estricto, func() jwt.MapClaims {
			c := claimsAccess(testClientA)
			delete(c, "client_id")
			return c
		}, false},
		{"iss ajeno", estricto, func() jwt.MapClaims {
			c := claimsAccess(testClientA)
			c["iss"] = "https://idp.example.test/pool-ajeno"
			return c
		}, false},
		{"sin iss", estricto, func() jwt.MapClaims {
			c := claimsAccess(testClientA)
			delete(c, "iss")
			return c
		}, false},
		{"access token vencido", estricto, func() jwt.MapClaims {
			c := claimsAccess(testClientA)
			c["exp"] = time.Now().Add(-time.Hour).Unix()
			return c
		}, false},
		{"lista de audiencias vacía rechaza todo", NewVerifier(srv.URL, " , ", time.Minute), func() jwt.MapClaims { return claimsAccess(testClientA) }, false},
		// Keycloak: sin token_use ni client_id, con su aud de siempre.
		{"token de Keycloak con su configuración actual", NewVerifier(srv.URL, testAud, time.Minute), claimsBase, true},
		{"token de Keycloak con ConEmisor", NewVerifier(srv.URL, testAud, time.Minute, ConEmisor(testIss)), func() jwt.MapClaims {
			c := claimsBase()
			c["iss"] = testIss
			return c
		}, true},
		{"token de Keycloak con aud en lista de varias", NewVerifier(srv.URL, testAudiencias+","+testAud, time.Minute), claimsBase, true},
		// Endurecimiento tras la revisión semántica (.scratch/semantic-review/platform-80.md).
		{"sin ConTokenUseAccess no hay respaldo a client_id", NewVerifier(srv.URL, testAudiencias, time.Minute), func() jwt.MapClaims {
			c := claimsBase()
			delete(c, "aud")
			c["client_id"] = testClientA
			return c
		}, false},
		{"ID token rechazado aunque no se pida ConTokenUseAccess", NewVerifier(srv.URL, testClientB, time.Minute), func() jwt.MapClaims { return idToken }, false},
		{"token_use que no es texto", estricto, func() jwt.MapClaims {
			c := claimsAccess(testClientA)
			c["token_use"] = []string{"access"}
			return c
		}, false},
		{"aud vacía como lista con client_id permitido", estricto, func() jwt.MapClaims {
			c := claimsAccess(testClientA)
			c["aud"] = []string{}
			return c
		}, true},
		{"aud vacía como texto no activa el respaldo a client_id", estricto, func() jwt.MapClaims {
			c := claimsAccess(testClientA)
			c["aud"] = ""
			return c
		}, false},
		{"ConEmisor vacío rechaza todo", NewVerifier(srv.URL, testAud, time.Minute, ConEmisor("")), func() jwt.MapClaims {
			c := claimsBase()
			c["iss"] = ""
			return c
		}, false},
	}
	for _, tc := range casos {
		t.Run(tc.nombre, func(t *testing.T) {
			_, err := tc.v.VerifyToken(context.Background(), firmarToken(t, key, testKid, tc.claims()))
			if tc.pasa && err != nil {
				t.Fatalf("debería verificar: %v", err)
			}
			if !tc.pasa && err == nil {
				t.Fatal("no debería verificar")
			}
		})
	}
}
