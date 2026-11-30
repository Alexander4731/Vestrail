package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unsafe"

	"github.com/jackc/pgx/v5"
	"golang.org/x/sys/windows"
)

const portableAppRole = "vestrail_app"

type databaseProvision struct {
	AdminUser     string
	AdminPassword string
	AppPassword   string
	NewCluster    bool
	Original      json.RawMessage
}

func prepareDatabaseRole(root string, cfg databaseConfiguration, fresh, migrate bool) (*databaseProvision, error) {
	if cfg.User == portableAppRole {
		if fresh {
			return nil, errors.New("portable PostgreSQL data is missing")
		}
		return nil, nil
	}
	path := filepath.Join(root, "data", "postgres-admin.dpapi")
	raw, err := os.ReadFile(path)
	if err == nil {
		raw, err = protectPortableData(raw, false)
		if err != nil {
			return nil, fmt.Errorf("unlock portable PostgreSQL bootstrap state: %w", err)
		}
		var state databaseProvision
		if err := json.Unmarshal(raw, &state); err != nil {
			return nil, err
		}
		if fresh && !state.NewCluster {
			return nil, errors.New("portable PostgreSQL data is missing")
		}
		return &state, nil
	}
	if !os.IsNotExist(err) {
		return nil, err
	}
	if !fresh && !migrate {
		return nil, nil
	}
	original, err := os.ReadFile(filepath.Join(root, "config.json"))
	if err != nil {
		return nil, err
	}
	state := &databaseProvision{
		AdminUser: cfg.User, AdminPassword: cfg.Password, AppPassword: rand.Text(),
		NewCluster: fresh, Original: original,
	}
	if fresh {
		state.AdminUser = "vestrail_admin"
		state.AdminPassword = rand.Text()
	}
	raw, err = json.Marshal(state)
	if err != nil {
		return nil, err
	}
	sealed, err := protectPortableData(raw, true)
	if err != nil {
		return nil, err
	}
	if err := writePortableFile(path, sealed); err != nil {
		return nil, err
	}
	return state, nil
}

func provisionDatabaseRole(root string, cfg databaseConfiguration, state *databaseProvision) error {
	if cfg.DBName == "" {
		cfg.DBName = cfg.User
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	admin, err := connectPortableDB(ctx, cfg, "postgres", state.AdminUser, state.AdminPassword)
	if err != nil {
		return errors.New("cannot authenticate portable PostgreSQL bootstrap role")
	}
	defer admin.Close(context.Background())
	var dir string
	if err := admin.QueryRow(ctx, "SHOW data_directory").Scan(&dir); err != nil {
		return err
	}
	wantDir, err := filepath.EvalSymlinks(filepath.Join(root, "data", "postgres"))
	if err != nil {
		return err
	}
	dir, err = filepath.EvalSymlinks(dir)
	if err != nil || !strings.EqualFold(dir, wantDir) {
		return errors.New("database port belongs to a different PostgreSQL data directory")
	}
	var exists bool
	if err := admin.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname=$1)", cfg.DBName).Scan(&exists); err != nil {
		return err
	}
	if !exists && !state.NewCluster {
		return errors.New("portable application database does not exist")
	}
	roleSQL := pgx.Identifier{portableAppRole}.Sanitize()
	dbSQL := pgx.Identifier{cfg.DBName}.Sanitize()
	if !exists {
		if err := ensurePortableAppRole(ctx, admin, roleSQL, state.AppPassword); err != nil {
			return err
		}
		if _, err := admin.Exec(ctx, "CREATE DATABASE "+dbSQL+" OWNER "+roleSQL); err != nil {
			return fmt.Errorf("create portable application database: %w", err)
		}
	}
	target, err := connectPortableDB(ctx, cfg, cfg.DBName, state.AdminUser, state.AdminPassword)
	if err != nil {
		return errors.New("cannot open portable application database as the bootstrap role")
	}
	defer target.Close(context.Background())
	var locked bool
	// This is the runtime advisory lock used by db.AcquireRuntimeLock.
	if err := target.QueryRow(ctx, "SELECT pg_try_advisory_lock(7337741003)").Scan(&locked); err != nil {
		return err
	}
	if !locked {
		return errors.New("stop Vestrail before migrating the database role")
	}
	if err := ensurePortableAppRole(ctx, target, roleSQL, state.AppPassword); err != nil {
		return err
	}
	app, err := connectPortableDB(ctx, cfg, cfg.DBName, portableAppRole, state.AppPassword)
	if err != nil {
		return errors.New("the restricted PostgreSQL role could not authenticate")
	}
	defer app.Close(context.Background())
	if err := transferPortableObjects(ctx, target, dbSQL, roleSQL); err != nil {
		return err
	}
	var owner, schemaOwner, restricted bool
	if err := app.QueryRow(ctx, `
SELECT d.datdba=r.oid, n.nspowner=r.oid,
       r.rolcanlogin AND NOT (r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolreplication OR r.rolbypassrls)
FROM pg_roles r JOIN pg_database d ON d.datname=current_database()
JOIN pg_namespace n ON n.nspname='public' WHERE r.rolname=current_user
`).Scan(&owner, &schemaOwner, &restricted); err != nil {
		return err
	}
	if !owner || !schemaOwner || !restricted {
		return errors.New("portable database ownership or role restrictions are incorrect")
	}
	return switchPortableDatabaseConfig(root, cfg.DBName, state.AppPassword)
}

func connectPortableDB(ctx context.Context, cfg databaseConfiguration, database, user, password string) (*pgx.Conn, error) {
	address := url.URL{
		Scheme: "postgres", Host: net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port)),
		User: url.UserPassword(user, password), Path: "/" + database, RawQuery: "sslmode=disable",
	}
	conn, err := pgx.ParseConfig(address.String())
	if err != nil {
		return nil, err
	}
	return pgx.ConnectConfig(ctx, conn)
}

func ensurePortableAppRole(ctx context.Context, conn *pgx.Conn, roleSQL, password string) error {
	var restricted bool
	err := conn.QueryRow(ctx, `
SELECT rolcanlogin AND NOT (rolsuper OR rolcreatedb OR rolcreaterole OR rolreplication OR rolbypassrls)
       AND NOT EXISTS(SELECT FROM pg_auth_members WHERE member=pg_roles.oid)
FROM pg_roles WHERE rolname=$1`, portableAppRole).Scan(&restricted)
	if errors.Is(err, pgx.ErrNoRows) {
		_, err := conn.Exec(ctx, "CREATE ROLE "+roleSQL+" LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD '"+password+"'")
		if err != nil {
			return errors.New("could not create the restricted PostgreSQL role")
		}
		return nil
	}
	if err != nil {
		return err
	}
	if !restricted {
		return errors.New("the existing vestrail_app PostgreSQL role has unexpected privileges")
	}
	return nil
}

func transferPortableObjects(ctx context.Context, conn *pgx.Conn, dbSQL, roleSQL string) error {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.Background())
	rows, err := tx.Query(ctx, `
SELECT format('ALTER %s %I.%I OWNER TO %I',
   CASE c.relkind WHEN 'S' THEN 'SEQUENCE' WHEN 'v' THEN 'VIEW' WHEN 'm' THEN 'MATERIALIZED VIEW' ELSE 'TABLE' END,
   n.nspname,c.relname,$1::text)
FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
WHERE n.nspname='public' AND c.relkind IN ('r','p','S','v','m')
  AND NOT EXISTS(SELECT FROM pg_depend d WHERE d.classid='pg_class'::regclass AND d.objid=c.oid AND d.deptype='e')
UNION ALL
SELECT format('ALTER ROUTINE %I.%I(%s) OWNER TO %I', n.nspname,p.proname,pg_get_function_identity_arguments(p.oid),$1::text)
FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
WHERE n.nspname='public'
  AND NOT EXISTS(SELECT FROM pg_depend d WHERE d.classid='pg_proc'::regclass AND d.objid=p.oid AND d.deptype='e')
ORDER BY 1 DESC`, portableAppRole)
	if err != nil {
		return err
	}
	statements, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for _, statement := range append(statements, "ALTER SCHEMA public OWNER TO "+roleSQL, "ALTER DATABASE "+dbSQL+" OWNER TO "+roleSQL) {
		if _, err := tx.Exec(ctx, statement); err != nil {
			return fmt.Errorf("transfer portable application ownership: %w", err)
		}
	}
	return tx.Commit(ctx)
}

func switchPortableDatabaseConfig(root, database, password string) error {
	path := filepath.Join(root, "config.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var config map[string]json.RawMessage
	if err := json.Unmarshal(raw, &config); err != nil {
		return err
	}
	var settings map[string]json.RawMessage
	if err := json.Unmarshal(config["database"], &settings); err != nil {
		return err
	}
	for key, value := range map[string]string{"user": portableAppRole, "password": password, "dbname": database} {
		settings[key], _ = json.Marshal(value)
	}
	config["database"], _ = json.Marshal(settings)
	raw, err = json.MarshalIndent(config, "", "  ")
	if err != nil {
		return err
	}
	return writePortableFile(path, append(raw, '\n'))
}

func writePortableFile(path string, raw []byte) error {
	temp, err := os.CreateTemp(filepath.Dir(path), ".portable-db-*")
	if err != nil {
		return err
	}
	defer os.Remove(temp.Name())
	if err := restrictPortableFile(temp.Name()); err != nil {
		temp.Close()
		return err
	}
	_, writeErr := temp.Write(raw)
	if err := errors.Join(writeErr, temp.Sync(), temp.Close()); err != nil {
		return err
	}
	return os.Rename(temp.Name(), path)
}

func restrictPortableFile(path string) error {
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		return err
	}
	security, err := windows.SecurityDescriptorFromString("D:P(A;;FA;;;SY)(A;;FA;;;" + user.User.Sid.String() + ")")
	if err != nil {
		return err
	}
	dacl, _, err := security.DACL()
	if err != nil {
		return err
	}
	return windows.SetNamedSecurityInfo(path, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION, nil, nil, dacl, nil)
}

func protectPortableData(raw []byte, encrypt bool) ([]byte, error) {
	if len(raw) == 0 {
		return nil, errors.New("empty portable database state")
	}
	in := windows.DataBlob{Size: uint32(len(raw)), Data: &raw[0]}
	var out windows.DataBlob
	var err error
	if encrypt {
		err = windows.CryptProtectData(&in, nil, nil, 0, nil, windows.CRYPTPROTECT_UI_FORBIDDEN, &out)
	} else {
		err = windows.CryptUnprotectData(&in, nil, nil, 0, nil, windows.CRYPTPROTECT_UI_FORBIDDEN, &out)
	}
	if err != nil {
		return nil, err
	}
	defer windows.LocalFree(windows.Handle(uintptr(unsafe.Pointer(out.Data))))
	return append([]byte(nil), unsafe.Slice(out.Data, out.Size)...), nil
}
