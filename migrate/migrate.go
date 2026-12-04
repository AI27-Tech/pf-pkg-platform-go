// Package migrate aplica las migraciones SQL que cada módulo embebe, respetando
// el orden entre esquemas y la separación en dos fases que la excepción de GRANT
// de operacion obliga (ADR 33). No abre conexiones ni elige credenciales: el
// llamador le pasa un Ejecutor por esquema, de modo que el bootstrap de
// despliegue corra con credencial administrativa y el servicio nunca porte
// privilegio de CREATE SCHEMA/CREATE ROLE (DEC-096, invariante I1 de ADR 17).
//
// platform-go no administra schemas: cada módulo trae los suyos como un embed.FS
// (00 "Forma de un módulo"). Este paquete solo los ejecuta en el orden correcto.
//
// Las dos fases. Un módulo de un solo esquema (reportes, identidad, catalogos,
// mensajeria) se aplica en el orden de nombre de sus archivos y no necesita más.
// operacion reparte CINCO esquemas cuyo primer archivo (0001) crea el esquema y
// su rol, y cuyos archivos siguientes (0002+) otorgan grants que CRUZAN esquemas:
// viajes/0002 otorga a op_asignacion, pero ese rol lo crea asignacion/0001, el
// último del orden. Aplicar esquema por esquema de principio a fin haría que
// viajes/0002 otorgara a un rol inexistente. Por eso se aplica en dos fases a
// través de los esquemas: primero el 0001 de cada uno (estructura: esquemas,
// roles, tablas), luego el resto de cada uno (grants y migraciones posteriores).
// Para un módulo de un esquema las dos fases dan el mismo resultado que el orden
// secuencial, así que la regla es uniforme.
//
// Una transacción y un lock por módulo (DT-37). Los 0002_grants.sql de los
// servicios hacen REVOKE ALL ON ALL TABLES y solo re-otorgan las tablas del 0001;
// las tablas posteriores recuperan su grant en un archivo posterior. Si cada
// archivo fuera su propia transacción, entre ambos el servicio vería
// "permission denied" y una corrida cortada a la mitad dejaría los grants
// perdidos. Por eso Aplicar abre UNA transacción, toma un pg_advisory_xact_lock
// (dos corridas simultáneas se serializan en vez de fallar con "tuple
// concurrently updated") y aplica en ella todos los archivos del módulo: o queda
// todo o no queda nada.
package migrate

import (
	"context"
	"fmt"
	"io/fs"
	"reflect"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// claveLock es la clave del advisory lock que serializa las corridas de Aplicar.
// Es el ASCII de "AI27DT37". Las pruebas de los servicios usan claves propias
// (727224..748230); esta no coincide con ninguna, porque sostienen su lock
// mientras corren el bootstrap.
const claveLock int64 = 0x4149323744543337

// sqlLockTimeout acota la espera de cada lock de tabla del módulo a 10 s. Como
// el módulo es atómico, si un lock no se obtiene a tiempo se revierte todo y
// reintentar es seguro; sin tope, una migración atascada encolaría el tráfico
// de la app detrás de los locks que ya retiene. Fijo a propósito: no es
// configurable.
const sqlLockTimeout = "SET LOCAL lock_timeout = '10s'"

// iniciador lo cumplen *pgx.Conn, *pgxpool.Pool y pgx.Tx (en este caso Begin abre
// un savepoint). Aplicar lo exige para poder aplicar el módulo en una sola
// transacción.
type iniciador interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

// Ejecutor ejecuta una sentencia SQL. Lo cumple *pgxpool.Pool y pgx.Conn/Tx sin
// adaptador (su Exec tiene esta firma). El aplicador lo recibe ya resuelto para
// que la credencial (quién se conecta) la decida el llamador, no este paquete
// (DEC-096). Al aplicar no se inspecciona el CommandTag, solo el error.
type Ejecutor interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// Esquema es una unidad de migración: un esquema de base de datos, el rol que lo
// posee y el sistema de archivos con sus .sql. Dir es el subdirectorio dentro de
// FS que contiene los archivos (p. ej. "viajes"); coincide con el nombre del
// esquema por convención, pero se nombra aparte por si divergen.
type Esquema struct {
	Nombre string // esquema de BD, p. ej. "viajes"
	Rol    string // rol dueño, p. ej. "op_viajes" (clave para resolver el Ejecutor)
	FS     fs.FS  // sistema de archivos embebido del módulo
	Dir    string // subdirectorio en FS con los .sql (p. ej. "viajes")
}

// Modulo es el conjunto ordenado de esquemas de un módulo. El orden importa por
// las dependencias de GRANT entre esquemas (operacion: roster antes que
// asignacion; viajes/bitacora/auditoria antes que asignacion). Un módulo de un
// solo esquema trae un solo elemento.
type Modulo struct {
	Nombre   string // nombre del módulo, para diagnósticos (p. ej. "operacion")
	Esquemas []Esquema
}

// ResolverEjecutor devuelve el Ejecutor con el que aplicar las migraciones del
// rol dado. El bootstrap de despliegue devuelve aquí una conexión con credencial
// administrativa (permiso de CREATE SCHEMA/CREATE ROLE); nunca el pool de app del
// servicio (DEC-096). Si un rol no tiene ejecutor, Aplicar falla antes de tocar
// la base.
type ResolverEjecutor func(rol string) (Ejecutor, error)

// Aplicar ejecuta las migraciones del módulo en dos fases (ver doc del paquete):
// primero el primer archivo de cada esquema en orden, luego el resto de cada
// esquema en orden. Cada esquema se aplica con el Ejecutor que resolver asocie a
// su rol dueño. Es idempotente en la medida en que lo sean los .sql (los de AI27
// usan IF NOT EXISTS / CREATE OR REPLACE y guardas de rol): reaplicar no debe
// fallar ni duplicar efecto.
//
// Todo el módulo se aplica en una transacción, bajo un advisory lock (ver doc del
// paquete): si un archivo falla, se revierte el módulo entero. Por eso el
// Ejecutor debe poder iniciar una transacción (Begin, como *pgx.Conn y
// *pgxpool.Pool) y el resolver debe devolver el MISMO Ejecutor para todos los
// esquemas del módulo; con ejecutores distintos (conexiones distintas) no hay una
// transacción posible y Aplicar falla antes de tocar la base. Los .sql no pueden
// llevar sentencias que Postgres rechaza dentro de una transacción (CREATE INDEX
// CONCURRENTLY, VACUUM, ...) ni sus propios BEGIN/COMMIT.
//
// La transacción retiene los locks de tabla de todos los archivos hasta el
// COMMIT; por eso cada lock de tabla espera como máximo 10 s (lock_timeout) y,
// si vence, el módulo revierte completo con un error que menciona el lock
// timeout. Conviene migrar en ventana de poco tráfico.
//
// Límite: el ALTER ROLE ... SET search_path que core y mensajeria ejecutan
// fuera de Aplicar NO queda bajo este lock; dos corridas simultáneas pueden
// chocar ahí (tuple concurrently updated). Lo resuelven los consumidores al
// subir el pin.
func Aplicar(ctx context.Context, m Modulo, resolver ResolverEjecutor) error {
	if len(m.Esquemas) == 0 {
		return fmt.Errorf("migrate: módulo %q sin esquemas", m.Nombre)
	}

	// Resolver y validar los archivos de cada esquema por adelantado: si algo
	// falta (un esquema vacío, un rol sin ejecutor), se falla antes de aplicar
	// nada, no a mitad de camino dejando la base a medias.
	resueltos := make([]esquemaResuelto, 0, len(m.Esquemas))
	for _, e := range m.Esquemas {
		archivos, err := archivosDe(e.FS, e.Dir)
		if err != nil {
			return fmt.Errorf("migrate: módulo %q, esquema %q: %w", m.Nombre, e.Nombre, err)
		}
		if len(archivos) == 0 {
			return fmt.Errorf("migrate: módulo %q, esquema %q: sin archivos .sql en %q", m.Nombre, e.Nombre, e.Dir)
		}
		ej, err := resolver(e.Rol)
		if err != nil {
			return fmt.Errorf("migrate: módulo %q, esquema %q: resolver ejecutor del rol %q: %w", m.Nombre, e.Nombre, e.Rol, err)
		}
		if ej == nil {
			return fmt.Errorf("migrate: módulo %q, esquema %q: ejecutor nil para el rol %q", m.Nombre, e.Nombre, e.Rol)
		}
		resueltos = append(resueltos, esquemaResuelto{esq: e, archivos: archivos, ej: ej})
	}

	ej := resueltos[0].ej
	for _, r := range resueltos[1:] {
		if !mismoEjecutor(ej, r.ej) {
			return fmt.Errorf("migrate: módulo %q: los roles %q y %q resuelven a ejecutores distintos; el módulo se aplica en una sola transacción y necesita un único ejecutor: resuelva todos los roles al mismo ejecutor (una conexión admin)",
				m.Nombre, resueltos[0].esq.Rol, r.esq.Rol)
		}
	}
	ini, ok := ej.(iniciador)
	if !ok {
		return fmt.Errorf("migrate: módulo %q: el ejecutor %T no puede iniciar una transacción (necesita Begin, como *pgx.Conn o *pgxpool.Pool)", m.Nombre, ej)
	}

	tx, err := ini.Begin(ctx)
	if err != nil {
		return fmt.Errorf("migrate: módulo %q: iniciar transacción: %w", m.Nombre, err)
	}
	if err := aplicarFases(ctx, tx, m.Nombre, resueltos); err != nil {
		// Aunque ctx esté cancelado, el rollback debe llegar a la base.
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = tx.Rollback(rctx)
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("migrate: módulo %q: confirmar transacción: %w", m.Nombre, err)
	}
	return nil
}

// esquemaResuelto es un esquema con sus archivos (ordenados por nombre) y el
// ejecutor que su rol resolvió.
type esquemaResuelto struct {
	esq      Esquema
	archivos []string
	ej       Ejecutor
}

// aplicarFases toma el advisory lock y aplica las dos fases sobre tx. El lock
// es de transacción: se libera solo al confirmar o revertir.
func aplicarFases(ctx context.Context, tx Ejecutor, modulo string, rs []esquemaResuelto) error {
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", claveLock); err != nil {
		return fmt.Errorf("migrate: módulo %q: tomar el lock de migración: %w", modulo, err)
	}
	if _, err := tx.Exec(ctx, sqlLockTimeout); err != nil {
		return fmt.Errorf("migrate: módulo %q: fijar lock_timeout: %w", modulo, err)
	}

	// Fase 1: el primer archivo (estructura: esquema, rol, tablas) de cada
	// esquema, en el orden del módulo.
	for _, r := range rs {
		if err := aplicarArchivo(ctx, tx, r.esq, r.archivos[0]); err != nil {
			return err
		}
	}

	// Fase 2: el resto de cada esquema (grants cruzados y migraciones
	// posteriores), en el mismo orden.
	for _, r := range rs {
		for _, nombre := range r.archivos[1:] {
			if err := aplicarArchivo(ctx, tx, r.esq, nombre); err != nil {
				return err
			}
		}
	}
	return nil
}

// mismoEjecutor dice si a y b son el mismo ejecutor (misma conexión o pool). Un
// valor no comparable se trata como distinto: Comparable() no basta (un struct
// con un campo any que guarda un slice es "comparable" y aun así == entra en
// pánico), por eso se recupera.
func mismoEjecutor(a, b Ejecutor) (mismo bool) {
	defer func() {
		if recover() != nil {
			mismo = false
		}
	}()
	return reflect.TypeOf(a) == reflect.TypeOf(b) && a == b
}

// aplicarArchivo lee un .sql del FS del esquema y lo ejecuta como una sola
// sentencia batch sobre el ejecutor (pgx acepta múltiples statements en un Exec).
func aplicarArchivo(ctx context.Context, ej Ejecutor, e Esquema, nombre string) error {
	ruta := e.Dir + "/" + nombre
	sqlBytes, err := fs.ReadFile(e.FS, ruta)
	if err != nil {
		return fmt.Errorf("migrate: leer %q del esquema %q: %w", ruta, e.Nombre, err)
	}
	if _, err := ej.Exec(ctx, string(sqlBytes)); err != nil {
		return fmt.Errorf("migrate: aplicar %q (rol %q): %w", ruta, e.Rol, err)
	}
	return nil
}

// archivosDe devuelve los .sql de un directorio del FS, ordenados por nombre
// (0001 antes que 0002). El orden por nombre es la fuente del orden de aplicación
// dentro de un esquema.
func archivosDe(fsys fs.FS, dir string) ([]string, error) {
	entradas, err := fs.ReadDir(fsys, dir)
	if err != nil {
		return nil, fmt.Errorf("migrate: leer directorio %q: %w", dir, err)
	}
	nombres := make([]string, 0, len(entradas))
	for _, e := range entradas {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".sql") {
			nombres = append(nombres, e.Name())
		}
	}
	sort.Strings(nombres)
	return nombres, nil
}
