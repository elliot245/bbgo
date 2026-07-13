package service

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"
	"github.com/sirupsen/logrus"

	"github.com/c9s/rockhopper/v2"

	mysqlMigrations "github.com/c9s/bbgo/pkg/migrations/mysql"
	sqlite3Migrations "github.com/c9s/bbgo/pkg/migrations/sqlite3"
)

// reflect cache for database
var dbCache = NewReflectCache()

type DatabaseService struct {
	Driver string
	DSN    string
	DB     *sqlx.DB

	migrationPackages []string
}

func NewDatabaseService(driver, dsn string) *DatabaseService {
	if driver == "mysql" {
		var err error
		dsn, err = ReformatMysqlDSN(dsn)
		if err != nil {
			// incorrect mysql dsn is logical exception
			panic(err)
		}
	}

	return &DatabaseService{
		Driver: driver,
		DSN:    dsn,
	}
}

func (s *DatabaseService) Connect() error {
	var err error
	s.DB, err = sqlx.Connect(s.Driver, s.DSN)
	return err
}

func (s *DatabaseService) Insert(record interface{}) error {
	sql := dbCache.InsertSqlOf(record)
	_, err := s.DB.NamedExec(sql, record)
	return err
}

func (s *DatabaseService) AddMigrationPackages(pkgNames ...string) {
	s.migrationPackages = append(s.migrationPackages, pkgNames...)
}

func (s *DatabaseService) Close() error {
	return s.DB.Close()
}

func (s *DatabaseService) Upgrade(ctx context.Context) error {
	dialect, err := rockhopper.LoadDialect(s.Driver)
	if err != nil {
		return err
	}

	var migrations rockhopper.MigrationSlice

	switch s.Driver {
	case "sqlite3":
		migrations = sqlite3Migrations.Migrations()
	case "mysql":
		migrations = mysqlMigrations.Migrations()

	}

	// sqlx.DB is different from sql.DB
	rh := rockhopper.New(s.Driver, dialect, s.DB.DB, rockhopper.TableName)

	if err := rh.Touch(ctx); err != nil {
		return err
	}

	if len(migrations) == 0 {
		return nil
	}

	pkgNames := append([]string{rockhopper.DefaultPackageName}, s.migrationPackages...)
	filteredMigrations := migrations.FilterPackage(pkgNames)

	if err := rockhopper.Upgrade(ctx, rh, filteredMigrations); err != nil {
		// Workaround for a rockhopper (<= v2.0.7) sqlite3 dialect bug: the
		// migrationSQL query selects 2 columns while LoadMigration scans 3, so
		// any Upgrade against an ALREADY-migrated sqlite database fails with
		// "sql: expected 2 destination arguments in Scan, not 3" before doing
		// any work. (Fixed upstream in rockhopper v2.0.8, which requires
		// go >= 1.25 and cannot be picked up under this repo's toolchain.)
		//
		// When Upgrade errors but the recorded migration head is already at
		// (or beyond) the highest known migration version, the schema is
		// current and the error is safely ignored.
		if s.Driver == "sqlite3" && s.isUpgradedToHead(filteredMigrations) {
			logrus.WithError(err).Warnf("ignoring migration upgrade error: sqlite database schema is already at the latest known migration version")
			return nil
		}

		return err
	}

	return nil
}

// isUpgradedToHead reports whether every migration package is already
// recorded at (or beyond) its highest known migration version. It reads the
// rockhopper version table directly to avoid the buggy sqlite3 dialect query
// (see the workaround note in Upgrade).
func (s *DatabaseService) isUpgradedToHead(migrations rockhopper.MigrationSlice) bool {
	maxVersions := map[string]int64{}
	for _, m := range migrations {
		if m.Version > maxVersions[m.Package] {
			maxVersions[m.Package] = m.Version
		}
	}

	for pkgName, wantVersion := range maxVersions {
		var appliedVersion sql.NullInt64
		query := fmt.Sprintf("SELECT MAX(version_id) FROM %s WHERE package = ? AND is_applied = 1", rockhopper.TableName)
		if err := s.DB.Get(&appliedVersion, query, pkgName); err != nil {
			return false
		}

		if !appliedVersion.Valid || appliedVersion.Int64 < wantVersion {
			return false
		}
	}

	return len(maxVersions) > 0
}

func ReformatMysqlDSN(dsn string) (string, error) {
	config, err := mysql.ParseDSN(dsn)
	if err != nil {
		return "", err
	}

	// we need timestamp and datetime fields to be parsed into time.Time struct
	config.ParseTime = true
	dsn = config.FormatDSN()
	return dsn, nil
}
