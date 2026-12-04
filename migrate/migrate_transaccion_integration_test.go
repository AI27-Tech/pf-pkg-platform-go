package migrate_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/AI27-Tech/pf-pkg-platform-go/internal/dbtest"
	"github.com/AI27-Tech/pf-pkg-platform-go/migrate"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// DT-37: cada servicio trae un 0002_grants.sql con REVOKE ALL ON ALL TABLES que
// solo re-otorga las tablas del 0001; las tablas posteriores recuperan su grant
// en un archivo posterior. Estas pruebas fijan que Aplicar (1) no deja ver ni
// persistir el estado intermedio, (2) revierte el módulo entero si un archivo
// falla y (3) serializa corridas simultáneas.

const (
	txEsquema = "mig_tx"
	txRol     = "mig_tx_rol"
)

// moduloTx imita la forma real: 0001 crea esquema, rol y dos tablas; 0002 revoca
// todo y solo re-otorga t1; 0003 re-otorga t2. Los archivos extra se añaden al
// final (p. ej. uno que falla).
func moduloTx(extra map[string]string) migrate.Modulo {
	fsys := fstest.MapFS{
		"mig_tx/0001_init.sql": {Data: []byte(`
			CREATE SCHEMA IF NOT EXISTS mig_tx;
			DO $$ BEGIN
			  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='mig_tx_rol') THEN
			    CREATE ROLE mig_tx_rol NOLOGIN;
			  END IF;
			END $$;
			CREATE TABLE IF NOT EXISTS mig_tx.t1 (id int primary key);
			CREATE TABLE IF NOT EXISTS mig_tx.t2 (id int primary key);`)},
		"mig_tx/0002_grants.sql": {Data: []byte(`
			REVOKE ALL ON ALL TABLES IN SCHEMA mig_tx FROM mig_tx_rol;
			GRANT USAGE ON SCHEMA mig_tx TO mig_tx_rol;
			GRANT SELECT ON mig_tx.t1 TO mig_tx_rol;`)},
		"mig_tx/0003_t2.sql": {Data: []byte(`GRANT SELECT ON mig_tx.t2 TO mig_tx_rol;`)},
	}
	for nombre, sql := range extra {
		fsys["mig_tx/"+nombre] = &fstest.MapFile{Data: []byte(sql)}
	}
	return migrate.Modulo{Nombre: "tx", Esquemas: []migrate.Esquema{
		{Nombre: txEsquema, Rol: txRol, FS: fsys, Dir: "mig_tx"},
	}}
}

func limpiarTx(t *testing.T, ctx context.Context, c *pgx.Conn) {
	t.Helper()
	dbtest.Exec(t, ctx, c, "DROP SCHEMA IF EXISTS mig_tx CASCADE")
	dbtest.Exec(t, ctx, c, "DROP ROLE IF EXISTS mig_tx_rol")
}

func tienePrivilegio(t *testing.T, ctx context.Context, c *pgx.Conn, tabla string) bool {
	t.Helper()
	var ok bool
	if err := c.QueryRow(ctx, `SELECT has_table_privilege('mig_tx_rol', $1, 'SELECT')`, tabla).Scan(&ok); err != nil {
		t.Fatalf("consultar privilegio sobre %s: %v", tabla, err)
	}
	return ok
}

// observador envuelve una conexión y, tras cada archivo que aplica Aplicar,
// consulta desde OTRA conexión si mig_tx_rol sigue viendo t2. Intercepta Exec
// tanto de la conexión como de la transacción que ésta abra, así la misma
// prueba sirve antes y después del arreglo.
type observador struct {
	c   *pgx.Conn
	obs func(sql string)
}

func (o observador) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	tag, err := o.c.Exec(ctx, sql, args...)
	o.obs(sql)
	return tag, err
}

func (o observador) Begin(ctx context.Context) (pgx.Tx, error) {
	tx, err := o.c.Begin(ctx)
	return observadorTx{Tx: tx, obs: o.obs}, err
}

type observadorTx struct {
	pgx.Tx
	obs func(sql string)
}

func (o observadorTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	tag, err := o.Tx.Exec(ctx, sql, args...)
	o.obs(sql)
	return tag, err
}

// Una corrida sobre una base que ya tiene grants nunca debe dejar ver, desde
// otra conexión, el estado entre 0002 (REVOKE) y 0003 (grant de t2).
func TestAplicarNoExponeEstadoIntermedio(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	admin, cerrar := dbtest.AdminConn(t, ctx)
	defer cerrar()
	observer, cerrarObs := dbtest.AdminConn(t, ctx)
	defer cerrarObs()
	limpiarTx(t, ctx, admin)
	defer limpiarTx(t, ctx, admin)

	m := moduloTx(nil)
	resolver := func(string) (migrate.Ejecutor, error) { return admin, nil }
	if err := migrate.Aplicar(ctx, m, resolver); err != nil {
		t.Fatalf("primera corrida: %v", err)
	}
	if !tienePrivilegio(t, ctx, observer, "mig_tx.t2") {
		t.Fatal("tras la primera corrida t2 debe tener grant")
	}

	var vistas []string
	obs := observador{c: admin, obs: func(sql string) {
		if !tienePrivilegio(t, ctx, observer, "mig_tx.t2") {
			vistas = append(vistas, strings.Fields(sql)[0]+"…")
		}
	}}
	err := migrate.Aplicar(ctx, m, func(string) (migrate.Ejecutor, error) { return obs, nil })
	if err != nil {
		t.Fatalf("segunda corrida: %v", err)
	}
	if len(vistas) > 0 {
		t.Errorf("otra conexión vio t2 sin grant durante la corrida (%d veces tras: %v)", len(vistas), vistas)
	}
	if !tienePrivilegio(t, ctx, observer, "mig_tx.t2") {
		t.Error("al terminar, t2 debe tener grant")
	}
}

// Si un archivo falla (aquí justo entre el 0002 y el 0003), el módulo entero se
// revierte: no se persiste el REVOKE del 0002 ni lo creado por archivos previos
// al fallo.
func TestAplicarFalloRevierteElModulo(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	admin, cerrar := dbtest.AdminConn(t, ctx)
	defer cerrar()
	limpiarTx(t, ctx, admin)
	defer limpiarTx(t, ctx, admin)

	resolver := func(string) (migrate.Ejecutor, error) { return admin, nil }
	if err := migrate.Aplicar(ctx, moduloTx(nil), resolver); err != nil {
		t.Fatalf("corrida inicial: %v", err)
	}

	roto := moduloTx(map[string]string{
		"0002a_nueva.sql": `CREATE TABLE mig_tx.nueva (id int);`,
		"0002b_falla.sql": `SELECT 1/0;`,
	})
	err := migrate.Aplicar(ctx, roto, resolver)
	if err == nil || !strings.Contains(err.Error(), "0002b_falla.sql") {
		t.Fatalf("se esperaba error en 0002b_falla.sql, vino: %v", err)
	}

	var existe bool
	if e := admin.QueryRow(ctx, `SELECT to_regclass('mig_tx.nueva') IS NOT NULL`).Scan(&existe); e != nil {
		t.Fatal(e)
	}
	if existe {
		t.Error("mig_tx.nueva persistió: el fallo no revirtió el módulo")
	}
	if !tienePrivilegio(t, ctx, admin, "mig_tx.t2") {
		t.Error("t2 perdió su grant: el REVOKE del 0002 quedó persistido tras el fallo")
	}
	// La conexión sigue usable tras el rollback (no queda una transacción abierta).
	if _, e := admin.Exec(ctx, "SELECT 1"); e != nil {
		t.Errorf("la conexión quedó inutilizable tras el fallo: %v", e)
	}
}

// Varias corridas simultáneas sobre una base vacía no fallan ni se pisan. Se
// repite sobre bases recién vaciadas porque la carrera (CREATE SCHEMA/ROLE y el
// REVOKE/GRANT sobre la misma fila de pg_class) no sale en cada intento.
func TestAplicarCorridasConcurrentes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	admin, cerrar := dbtest.AdminConn(t, ctx)
	defer cerrar()
	defer limpiarTx(t, ctx, admin)

	const corredores, rondas = 8, 6
	m := moduloTx(nil)
	for r := 0; r < rondas; r++ {
		limpiarTx(t, ctx, admin)
		conns := make([]*pgx.Conn, corredores)
		for i := range conns {
			c, cerrarC := dbtest.AdminConn(t, ctx)
			defer cerrarC()
			conns[i] = c
		}
		errs := make([]error, corredores)
		var wg sync.WaitGroup
		inicio := make(chan struct{})
		for i := range conns {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-inicio
				errs[i] = migrate.Aplicar(ctx, m, func(string) (migrate.Ejecutor, error) { return conns[i], nil })
			}()
		}
		close(inicio)
		wg.Wait()
		for i, e := range errs {
			if e != nil {
				t.Errorf("ronda %d, corredor %d: %v", r, i, e)
			}
		}
		for _, tabla := range []string{"mig_tx.t1", "mig_tx.t2"} {
			if !tienePrivilegio(t, ctx, admin, tabla) {
				t.Errorf("ronda %d: %s quedó sin grant", r, tabla)
			}
		}
		if t.Failed() {
			fmt.Printf("fallo en ronda %d\n", r)
			return
		}
	}
}

// Si otra sesión retiene un lock sobre una tabla del módulo, Aplicar falla
// dentro del tope de lock_timeout (10 s), el error menciona el timeout y el
// módulo revierte completo.
func TestAplicarLockTimeoutRevierteElModulo(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	admin, cerrar := dbtest.AdminConn(t, ctx)
	defer cerrar()
	bloqueador, cerrarB := dbtest.AdminConn(t, ctx)
	defer cerrarB()
	limpiarTx(t, ctx, admin)
	defer limpiarTx(t, ctx, admin)

	resolver := func(string) (migrate.Ejecutor, error) { return admin, nil }
	if err := migrate.Aplicar(ctx, moduloTx(nil), resolver); err != nil {
		t.Fatalf("corrida inicial: %v", err)
	}

	tx, err := bloqueador.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if _, err := tx.Exec(ctx, "LOCK TABLE mig_tx.t1 IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}

	// 0002_0nueva crea una tabla y 0002_1alter se bloquea en t1: ALTER TABLE pide
	// ACCESS EXCLUSIVE en toda versión (el REVOKE no espera el lock en Postgres 16).
	roto := moduloTx(map[string]string{
		"0002_0nueva.sql": `CREATE TABLE mig_tx.nueva (id int);`,
		"0002_1alter.sql": `ALTER TABLE mig_tx.t1 ADD COLUMN IF NOT EXISTS extra int;`,
	})
	inicio := time.Now()
	err = migrate.Aplicar(ctx, roto, resolver)
	if err == nil || !strings.Contains(err.Error(), "lock timeout") {
		t.Fatalf("se esperaba error de lock timeout, vino: %v", err)
	}
	if d := time.Since(inicio); d > 20*time.Second {
		t.Errorf("Aplicar tardó %v, el tope es 10 s", d)
	}

	var existe bool
	if e := admin.QueryRow(ctx, `SELECT to_regclass('mig_tx.nueva') IS NOT NULL`).Scan(&existe); e != nil {
		t.Fatal(e)
	}
	if existe {
		t.Error("mig_tx.nueva persistió: el timeout no revirtió el módulo")
	}
	if !tienePrivilegio(t, ctx, admin, "mig_tx.t2") {
		t.Error("t2 perdió su grant tras el timeout")
	}
}
