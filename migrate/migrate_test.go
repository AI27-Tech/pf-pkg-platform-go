package migrate

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// ejecutorEspia registra el orden de las sentencias aplicadas y con qué rol, sin
// tocar una base real. Basta para afirmar el orden de dos fases y el ciclo de la
// transacción, que son la lógica del aplicador; el SQL real se ejerce en el test
// de integración.
type ejecutorEspia struct {
	rol        string
	aplicadas  *[]aplicada // compartido entre los ejecutores de una corrida
	errAlAchar string      // si el SQL contiene este substring, Exec falla
	eventos    *[]string   // begin, lock, commit, rollback (opcional)
}

func (e ejecutorEspia) evento(ev string) {
	if e.eventos != nil {
		*e.eventos = append(*e.eventos, ev)
	}
}

// Begin devuelve una transacción espía: Aplicar aplica el módulo en ella.
func (e ejecutorEspia) Begin(context.Context) (pgx.Tx, error) {
	e.evento("begin")
	return txEspia{e: e}, nil
}

// txEspia embebe pgx.Tx (nil) y solo implementa lo que Aplicar usa.
type txEspia struct {
	pgx.Tx
	e ejecutorEspia
}

func (t txEspia) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if strings.HasPrefix(sql, "SELECT pg_advisory_xact_lock") {
		t.e.evento("lock")
		return pgconn.CommandTag{}, nil
	}
	if sql == sqlLockTimeout {
		t.e.evento("timeout")
		return pgconn.CommandTag{}, nil
	}
	return t.e.Exec(ctx, sql, args...)
}
func (t txEspia) Commit(context.Context) error   { t.e.evento("commit"); return nil }
func (t txEspia) Rollback(context.Context) error { t.e.evento("rollback"); return nil }

type aplicada struct {
	rol string
	sql string
}

func (e ejecutorEspia) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if e.errAlAchar != "" && strings.Contains(sql, e.errAlAchar) {
		return pgconn.CommandTag{}, errors.New("fallo simulado")
	}
	*e.aplicadas = append(*e.aplicadas, aplicada{rol: e.rol, sql: strings.TrimSpace(sql)})
	return pgconn.CommandTag{}, nil
}

// moduloOperacionFalso reproduce la forma de operacion: cinco esquemas, cada uno
// con 0001 (estructura) y 0002 (grants cruzados), más un 0003 en viajes. El
// contenido de cada .sql es una marca legible para afirmar el orden.
func moduloOperacionFalso() (Modulo, fstest.MapFS) {
	fs := fstest.MapFS{
		"viajes/0001_init.sql":       {Data: []byte("viajes.init")},
		"viajes/0002_grants.sql":     {Data: []byte("viajes.grants")},
		"viajes/0003_ficha.sql":      {Data: []byte("viajes.ficha")},
		"bitacora/0001_init.sql":     {Data: []byte("bitacora.init")},
		"bitacora/0002_grants.sql":   {Data: []byte("bitacora.grants")},
		"asignacion/0001_init.sql":   {Data: []byte("asignacion.init")},
		"asignacion/0002_grants.sql": {Data: []byte("asignacion.grants")},
	}
	m := Modulo{
		Nombre: "operacion",
		Esquemas: []Esquema{
			{Nombre: "viajes", Rol: "op_viajes", FS: fs, Dir: "viajes"},
			{Nombre: "bitacora", Rol: "op_bitacora", FS: fs, Dir: "bitacora"},
			{Nombre: "asignacion", Rol: "op_asignacion", FS: fs, Dir: "asignacion"},
		},
	}
	return m, fs
}

func resolverEspia(aplicadas *[]aplicada, errAlAchar string) ResolverEjecutor {
	// Un solo ejecutor para todos los roles: el módulo se aplica en una transacción.
	ej := ejecutorEspia{aplicadas: aplicadas, errAlAchar: errAlAchar}
	return func(string) (Ejecutor, error) { return ej, nil }
}

// TestAplicarDosFases es el corazón: todos los 0001 (fase 1) deben aplicarse
// ANTES que cualquier 0002+ (fase 2), respetando el orden de esquemas dentro de
// cada fase. Es la regla que la excepción de GRANT de operacion obliga.
func TestAplicarDosFases(t *testing.T) {
	m, _ := moduloOperacionFalso()
	var aplicadas []aplicada
	if err := Aplicar(context.Background(), m, resolverEspia(&aplicadas, "")); err != nil {
		t.Fatalf("Aplicar devolvió error: %v", err)
	}

	quiero := []aplicada{
		// Fase 1: el 0001 de cada esquema en orden de módulo.
		{sql: "viajes.init"},
		{sql: "bitacora.init"},
		{sql: "asignacion.init"},
		// Fase 2: el resto de cada esquema en orden de módulo y de nombre.
		{sql: "viajes.grants"},
		{sql: "viajes.ficha"},
		{sql: "bitacora.grants"},
		{sql: "asignacion.grants"},
	}
	if len(aplicadas) != len(quiero) {
		t.Fatalf("se aplicaron %d archivos, se esperaban %d: %+v", len(aplicadas), len(quiero), aplicadas)
	}
	for i := range quiero {
		if aplicadas[i] != quiero[i] {
			t.Errorf("paso %d: apliqué %+v, esperaba %+v", i, aplicadas[i], quiero[i])
		}
	}
}

// TestAplicarUnEsquema confirma el caso simple (reportes/identidad): un esquema,
// archivos en orden de nombre. Fase 1 = 0001, fase 2 = el resto.
func TestAplicarUnEsquema(t *testing.T) {
	fs := fstest.MapFS{
		"reportes/0001_init.sql":     {Data: []byte("r.init")},
		"reportes/0002_grants.sql":   {Data: []byte("r.grants")},
		"reportes/0003_unidades.sql": {Data: []byte("r.unidades")},
	}
	m := Modulo{Nombre: "reportes", Esquemas: []Esquema{
		{Nombre: "reportes", Rol: "svc_reportes", FS: fs, Dir: "reportes"},
	}}
	var aplicadas []aplicada
	if err := Aplicar(context.Background(), m, resolverEspia(&aplicadas, "")); err != nil {
		t.Fatalf("Aplicar: %v", err)
	}
	quiero := []string{"r.init", "r.grants", "r.unidades"}
	if len(aplicadas) != len(quiero) {
		t.Fatalf("apliqué %d, esperaba %d", len(aplicadas), len(quiero))
	}
	for i, s := range quiero {
		if aplicadas[i].sql != s {
			t.Errorf("paso %d: %+v", i, aplicadas[i])
		}
	}
}

// TestValidaAntesDeAplicar: un esquema vacío hace fallar la corrida SIN aplicar
// nada (falla antes, no a mitad dejando la base a medias).
func TestValidaAntesDeAplicar(t *testing.T) {
	fs := fstest.MapFS{
		"viajes/0001_init.sql": {Data: []byte("viajes.init")},
		// "vacio" no tiene archivos
	}
	m := Modulo{Nombre: "operacion", Esquemas: []Esquema{
		{Nombre: "viajes", Rol: "op_viajes", FS: fs, Dir: "viajes"},
		{Nombre: "vacio", Rol: "op_vacio", FS: fs, Dir: "vacio"},
	}}
	var aplicadas []aplicada
	err := Aplicar(context.Background(), m, resolverEspia(&aplicadas, ""))
	if err == nil {
		t.Fatal("se esperaba error por esquema vacío")
	}
	if len(aplicadas) != 0 {
		t.Fatalf("no debió aplicar nada al fallar la validación previa, aplicó %d: %+v", len(aplicadas), aplicadas)
	}
}

// TestRolSinEjecutor: si el resolvedor no puede dar un ejecutor para un rol, la
// corrida falla antes de aplicar nada.
func TestRolSinEjecutor(t *testing.T) {
	m, _ := moduloOperacionFalso()
	var aplicadas []aplicada
	resolver := func(rol string) (Ejecutor, error) {
		if rol == "op_asignacion" {
			return nil, errors.New("sin credencial para op_asignacion")
		}
		return ejecutorEspia{rol: rol, aplicadas: &aplicadas}, nil
	}
	err := Aplicar(context.Background(), m, resolver)
	if err == nil {
		t.Fatal("se esperaba error por rol sin ejecutor")
	}
	if len(aplicadas) != 0 {
		t.Fatalf("no debió aplicar nada: %+v", aplicadas)
	}
}

// TestErrorEnFaseDosSePropaga: un fallo al aplicar un archivo se propaga (no se
// traga). Verifica que el error de Exec sube.
func TestErrorEnFaseDosSePropaga(t *testing.T) {
	m, _ := moduloOperacionFalso()
	var aplicadas []aplicada
	// Falla al aplicar los grants de asignacion.
	err := Aplicar(context.Background(), m, resolverEspia(&aplicadas, "asignacion.grants"))
	if err == nil {
		t.Fatal("se esperaba que el error de Exec se propagara")
	}
}

// TestTransaccionUnicaConLock: un módulo con varios esquemas abre UNA transacción,
// toma el lock antes de aplicar nada y confirma al final.
func TestTransaccionUnicaConLock(t *testing.T) {
	m, _ := moduloOperacionFalso()
	var aplicadas []aplicada
	var eventos []string
	ej := ejecutorEspia{aplicadas: &aplicadas, eventos: &eventos}
	if err := Aplicar(context.Background(), m, func(string) (Ejecutor, error) { return ej, nil }); err != nil {
		t.Fatalf("Aplicar: %v", err)
	}
	if got := strings.Join(eventos, ","); got != "begin,lock,timeout,commit" {
		t.Errorf("eventos = %s, se esperaba begin,lock,timeout,commit", got)
	}
	if len(aplicadas) != 7 {
		t.Errorf("se aplicaron %d archivos, se esperaban 7", len(aplicadas))
	}
}

// TestFalloHaceRollbackYNoConfirma: si un archivo falla se revierte, nunca se
// confirma.
func TestFalloHaceRollbackYNoConfirma(t *testing.T) {
	m, _ := moduloOperacionFalso()
	var aplicadas []aplicada
	var eventos []string
	ej := ejecutorEspia{aplicadas: &aplicadas, eventos: &eventos, errAlAchar: "viajes.ficha"}
	if err := Aplicar(context.Background(), m, func(string) (Ejecutor, error) { return ej, nil }); err == nil {
		t.Fatal("se esperaba error")
	}
	if got := strings.Join(eventos, ","); got != "begin,lock,timeout,rollback" {
		t.Errorf("eventos = %s, se esperaba begin,lock,timeout,rollback", got)
	}
}

// TestEjecutoresDistintosFallaAntesDeTocarLaBase: dos conexiones no caben en una
// transacción; se rechaza sin abrir ninguna.
func TestEjecutoresDistintosFallaAntesDeTocarLaBase(t *testing.T) {
	m, _ := moduloOperacionFalso()
	var aplicadas []aplicada
	var eventos []string
	resolver := func(rol string) (Ejecutor, error) {
		return ejecutorEspia{rol: rol, aplicadas: &aplicadas, eventos: &eventos}, nil
	}
	err := Aplicar(context.Background(), m, resolver)
	if err == nil || !strings.Contains(err.Error(), "ejecutores distintos") || !strings.Contains(err.Error(), "mismo ejecutor") {
		t.Fatalf("se esperaba error por ejecutores distintos con la sugerencia, vino: %v", err)
	}
	if len(eventos) != 0 || len(aplicadas) != 0 {
		t.Errorf("no debió tocar la base: eventos=%v aplicadas=%v", eventos, aplicadas)
	}
}

// TestEjecutorSinBegin: un Ejecutor que no inicia transacciones se rechaza en vez
// de aplicar sin atomicidad en silencio.
func TestEjecutorSinBegin(t *testing.T) {
	m, _ := moduloOperacionFalso()
	err := Aplicar(context.Background(), m, func(string) (Ejecutor, error) { return soloExec{}, nil })
	if err == nil || !strings.Contains(err.Error(), "transacción") {
		t.Fatalf("se esperaba error por ejecutor sin Begin, vino: %v", err)
	}
}

type soloExec struct{}

func (soloExec) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, nil
}

// ejecutorNoComparable es "comparable" para reflect (struct) pero == entra en
// pánico porque el campo any guarda un slice.
type ejecutorNoComparable struct{ x any }

func (ejecutorNoComparable) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, nil
}

// TestEjecutorNoComparableNoEntraEnPanico: se rechaza como "distintos", sin pánico.
func TestEjecutorNoComparableNoEntraEnPanico(t *testing.T) {
	m, _ := moduloOperacionFalso()
	ej := ejecutorNoComparable{x: []int{1}}
	err := Aplicar(context.Background(), m, func(string) (Ejecutor, error) { return ej, nil })
	if err == nil || !strings.Contains(err.Error(), "ejecutores distintos") {
		t.Fatalf("se esperaba error por ejecutores distintos, vino: %v", err)
	}
}

// TestResolverRecibeElRolDeCadaEsquema: el resolver se invoca con el Rol de cada
// esquema, en el orden del módulo.
func TestResolverRecibeElRolDeCadaEsquema(t *testing.T) {
	casos := map[string][]string{"operacion": {"op_viajes", "op_bitacora", "op_asignacion"}}
	m, _ := moduloOperacionFalso()
	un := Modulo{Nombre: "reportes", Esquemas: []Esquema{
		{Nombre: "reportes", Rol: "svc_reportes", FS: fstest.MapFS{"reportes/0001_init.sql": {Data: []byte("r")}}, Dir: "reportes"},
	}}
	casos["reportes"] = []string{"svc_reportes"}
	for _, mod := range []Modulo{m, un} {
		var roles []string
		var aplicadas []aplicada
		ej := ejecutorEspia{aplicadas: &aplicadas}
		if err := Aplicar(context.Background(), mod, func(rol string) (Ejecutor, error) {
			roles = append(roles, rol)
			return ej, nil
		}); err != nil {
			t.Fatalf("%s: %v", mod.Nombre, err)
		}
		if got, want := strings.Join(roles, ","), strings.Join(casos[mod.Nombre], ","); got != want {
			t.Errorf("%s: roles = %s, se esperaba %s", mod.Nombre, got, want)
		}
	}
}
