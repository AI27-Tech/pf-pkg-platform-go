package auth

import (
	"crypto/rsa"
	"sync"
	"time"
)

// cacheVerificados recuerda los tokens que ya pasaron la verificación, por el
// SHA-256 del token completo, hasta su `exp` (DEC-179 #2). No guarda el token.
type cacheVerificados struct {
	max int

	mu       sync.Mutex
	entradas map[[32]byte]entradaVerificada
}

type entradaVerificada struct {
	claims *Claims
	kid    string         // kid del header
	pub    *rsa.PublicKey // clave con que se verificó: si el JWKS ya no la tiene bajo ese kid, la entrada deja de valer
	exp    time.Time      // `exp` del token
}

func nuevaCacheVerificados(max int) *cacheVerificados {
	return &cacheVerificados{max: max, entradas: make(map[[32]byte]entradaVerificada)}
}

// leer devuelve la entrada si existe y el token no ha vencido. Una entrada
// vencida se borra.
func (c *cacheVerificados) leer(llave [32]byte, ahora time.Time) (entradaVerificada, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entradas[llave]
	if !ok {
		return entradaVerificada{}, false
	}
	if !ahora.Before(e.exp) {
		delete(c.entradas, llave)
		return entradaVerificada{}, false
	}
	return e, true
}

// guardar agrega la entrada. Si la caché está llena, primero borra las vencidas
// y, si sigue llena, la vacía.
// shortcut: vaciar todo en vez de desalojar la más vieja; basta mientras el tope sea holgado frente a los usuarios activos, cambiar a LRU si se llena en producción.
func (c *cacheVerificados) guardar(llave [32]byte, e entradaVerificada, ahora time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.entradas) >= c.max {
		for k, v := range c.entradas {
			if !ahora.Before(v.exp) {
				delete(c.entradas, k)
			}
		}
		if len(c.entradas) >= c.max {
			clear(c.entradas)
		}
	}
	c.entradas[llave] = e
}

// clonar devuelve una copia profunda que el llamador puede modificar sin tocar
// la entrada guardada ni las copias de otras peticiones.
func (c *Claims) clonar() *Claims {
	cp := *c
	cp.Raw, _ = clonarValor(c.Raw).(map[string]any)
	return &cp
}

// clonarValor copia los valores que deja el JSON decodificado: mapas y listas se
// copian a fondo; los escalares (string, float64, bool, nil) son inmutables.
func clonarValor(v any) any {
	switch x := v.(type) {
	case map[string]any:
		if x == nil {
			return x
		}
		m := make(map[string]any, len(x))
		for k, e := range x {
			m[k] = clonarValor(e)
		}
		return m
	case []any:
		if x == nil {
			return x
		}
		l := make([]any, len(x))
		for i, e := range x {
			l[i] = clonarValor(e)
		}
		return l
	default:
		return v
	}
}
