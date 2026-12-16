package auth

import (
	"maps"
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
	kid    string    // clave con que se firmó: si sale del JWKS, la entrada deja de valer
	exp    time.Time // `exp` del token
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

// clonar devuelve una copia que el llamador puede modificar sin tocar la entrada
// guardada ni las copias de otras peticiones. La copia de Raw es superficial: un
// valor compuesto (p. ej. `aud` como lista) se comparte y no se debe modificar.
func (c *Claims) clonar() *Claims {
	cp := *c
	cp.Raw = maps.Clone(c.Raw)
	return &cp
}
