// Copyright 2023 The Kubeflow Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package integration

import (
	"flag"
	"testing"
	"time"

	cm "github.com/kubeflow/pipelines/backend/src/apiserver/client_manager"
	"github.com/kubeflow/pipelines/backend/src/apiserver/common"
	"github.com/kubeflow/pipelines/backend/src/common/dbcreds"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/suite"
)

var runIntegrationTests = flag.Bool("runIntegrationTests", false, "Run database integration tests")
var runPostgreSQLTests = flag.Bool("runPostgreSQLTests", false, "Use PostgreSQL instead of MySQL")

type DBTestSuite struct {
	suite.Suite
}

// Skip if it's not integration test running.
func (s *DBTestSuite) SetupTest() {
	if !*runIntegrationTests {
		s.T().SkipNow()
		return
	}
}

// setPostgreSQLTestConfig points viper at the local PostgreSQL used by integration tests.
func setPostgreSQLTestConfig() {
	viper.Set("DBDriverName", "pgx")
	viper.Set("DBConfig.PostgreSQLConfig.DBName", "mlpipeline")
	// Using localhost to match MySQL behavior and port-forward default.
	viper.Set("DBConfig.PostgreSQLConfig.Host", "localhost")
	viper.Set("DBConfig.PostgreSQLConfig.User", "user")
	viper.Set("DBConfig.PostgreSQLConfig.Password", "password")
	// sslmode must be set explicitly (secure-by-default); the local PostgreSQL
	// used by integration tests does not use TLS, so opt into "disable".
	viper.Set("DBConfig.PostgreSQLConfig.ExtraParams", map[string]string{"sslmode": "disable"})
}

// useStaticCredentialProvider enables the static credential provider for the
// rest of the test and resets it when the test finishes.
func useStaticCredentialProvider(t *testing.T) {
	t.Helper()
	viper.Set(common.DBCredentialProviderEnabled, true)
	viper.Set(common.DBCredentialProvider, dbcreds.StaticProviderName)
	t.Cleanup(func() {
		viper.Set(common.DBCredentialProviderEnabled, false)
		viper.Set(common.DBCredentialProvider, "")
	})
}

// assertDBClientInitialized initializes the DB client from viper and checks it
// connected with the expected dialect.
func assertDBClientInitialized(t *testing.T, dialectName string) {
	t.Helper()
	duration, _ := time.ParseDuration("1m")
	db, dialect, _ := cm.InitDBClient(duration)
	assert.NotNil(t, db)
	assert.Equal(t, dialectName, dialect.Name())
}

// Test MySQL initializes correctly
func (s *DBTestSuite) TestInitDBClient_MySQL() {
	if *runPostgreSQLTests {
		s.T().SkipNow()
		return
	}
	t := s.T()
	viper.Set("DBDriverName", "mysql")
	viper.Set("DBConfig.MySQLConfig.DBName", "mlpipeline")
	// The default port-forwarding IP address that test uses is different compared to production
	viper.Set("DBConfig.MySQLConfig.Host", "localhost")
	assertDBClientInitialized(t, "mysql")
}

// Test PostgreSQL initializes correctly
func (s *DBTestSuite) TestInitDBClient_PostgreSQL() {
	if !*runPostgreSQLTests {
		s.T().SkipNow()
		return
	}
	t := s.T()
	setPostgreSQLTestConfig()
	assertDBClientInitialized(t, "pgx")
}

// Test the credential provider path initializes correctly against a real
// database. The static provider carries the configured password, so this
// exercises everything the opt-in path does -- registry lookup, provider
// construction, connector building, and the schema migration that follows --
// without needing a cloud identity.
func (s *DBTestSuite) TestInitDBClient_MySQL_CredentialProvider() {
	if *runPostgreSQLTests {
		s.T().SkipNow()
		return
	}
	t := s.T()
	viper.Set("DBDriverName", "mysql")
	viper.Set("DBConfig.MySQLConfig.DBName", "mlpipeline")
	viper.Set("DBConfig.MySQLConfig.Host", "localhost")
	// Set explicitly rather than inheriting whatever a sibling test left in
	// viper: the suite only happens to run them in an order that works.
	viper.Set("DBConfig.MySQLConfig.User", "root")
	viper.Set("DBConfig.MySQLConfig.Password", "")
	useStaticCredentialProvider(t)
	assertDBClientInitialized(t, "mysql")
}

// Test the credential provider path for PostgreSQL.
func (s *DBTestSuite) TestInitDBClient_PostgreSQL_CredentialProvider() {
	if !*runPostgreSQLTests {
		s.T().SkipNow()
		return
	}
	t := s.T()
	// localhost, matching the pre-provider case above: the integration
	// workflow port-forwards without --address, which binds loopback only.
	setPostgreSQLTestConfig()
	useStaticCredentialProvider(t)
	assertDBClientInitialized(t, "pgx")
}

func TestDB(t *testing.T) {
	suite.Run(t, new(DBTestSuite))
}
