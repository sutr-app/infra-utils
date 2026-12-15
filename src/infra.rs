pub mod rdb;
pub mod redis;
pub mod redis_cluster;

// for test only
pub mod test {
    use super::{
        rdb::{RdbConfig, RdbPool},
        redis::{RedisClient, RedisConfig, RedisPool},
    };
    use anyhow::Result;
    use once_cell::sync::Lazy;
    use sqlx::migrate::Migrator;
    use tokio::{runtime::Runtime, sync::OnceCell};

    // Tests using the static RDB pool MUST run on this runtime, not
    // #[tokio::test]: sqlx returns connections via a task on the current
    // runtime, so a per-test runtime leaks pool slots (PoolTimedOut on MySQL).
    // ref. https://qiita.com/autotaker1984/items/d0ae2d7feb148ffb8989
    // ref. https://github.com/launchbadge/sqlx/issues/2881
    // ref. https://github.com/kingwingfly/share_runtime_example
    //
    // NOTE: Using multi_thread runtime to avoid deadlocks in stream! macro contexts
    // that use RwLock. Single-threaded runtime causes deadlock when stream needs
    // to acquire locks while being polled.
    pub static TEST_RUNTIME: Lazy<Runtime> = Lazy::new(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
    });

    pub async fn setup_test_rdb() -> &'static RdbPool {
        if cfg!(feature = "mysql") {
            setup_test_rdb_from::<&str>("sql/mysql").await
        } else if cfg!(all(feature = "postgres", not(feature = "mysql"))) {
            setup_test_rdb_from::<&str>("sql/postgres").await
        } else {
            setup_test_rdb_from::<&str>("sql/sqlite").await
        }
    }

    // migrate once in initialization
    #[cfg(feature = "mysql")]
    static MYSQL_INIT: OnceCell<RdbPool> = OnceCell::const_new();

    #[cfg(feature = "mysql")]
    pub static MYSQL_CONFIG: Lazy<RdbConfig> = Lazy::new(|| {
        //let host = std::env::var("TEST_MYSQL_HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
        //RdbConfig::new(
        //    host,
        //    "3306".to_string(),
        //    "mysql".to_string(),
        //    "mysql".to_string(),
        //    "test".to_string(),
        //    20,
        //)
        RdbConfig::new_by_url(
            std::env::var("TEST_MYSQL_URL")
                .unwrap_or_else(|_| "mysql://mysql:mysqlpw@127.0.0.1:3306/test".to_string())
                .as_str(),
            20,
        )
    });

    #[cfg(feature = "mysql")]
    pub async fn setup_test_rdb_from<T: Into<String>>(dir: T) -> &'static RdbPool {
        MYSQL_INIT
            .get_or_init(|| async {
                let pool = crate::infra::rdb::new_rdb_pool(&MYSQL_CONFIG, None)
                    .await
                    .unwrap();
                sqlx::query("DROP TABLE IF EXISTS _sqlx_migrations;")
                    .execute(&pool)
                    .await
                    .unwrap();
                Migrator::new(std::path::Path::new(&dir.into()))
                    .await
                    .unwrap()
                    .run(&pool)
                    .await
                    .unwrap();
                pool
            })
            .await
    }

    #[cfg(feature = "mysql")]
    pub async fn truncate_tables(pool: &RdbPool, tables: Vec<&str>) {
        // Disable FK checks so tables with foreign key references can be truncated in any order
        let mut sql = String::from("SET FOREIGN_KEY_CHECKS = 0; ");
        for t in &tables {
            sql.push_str(&format!("TRUNCATE TABLE {t}; "));
        }
        sql.push_str("SET FOREIGN_KEY_CHECKS = 1;");
        // AssertSqlSafe: table names come from the test harness, not external input.
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
            .execute(pool)
            .await
            .expect("truncate all tables");
    }

    // migrate once in initialization
    #[cfg(all(feature = "postgres", not(feature = "mysql")))]
    static POSTGRES_INIT: OnceCell<RdbPool> = OnceCell::const_new();

    #[cfg(all(feature = "postgres", not(feature = "mysql")))]
    pub static POSTGRES_CONFIG: Lazy<RdbConfig> = Lazy::new(|| {
        //let host = std::env::var("TEST_POSTGRES_HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
        //RdbConfig::new(
        //    host,
        //    "3306".to_string(),
        //    "postgres".to_string(),
        //    "postgres".to_string(),
        //    "test".to_string(),
        //    20,
        //)
        RdbConfig::new_by_url(
            std::env::var("TEST_POSTGRES_URL")
                .unwrap_or_else(|_| "postgres://postgres:postgres@127.0.0.1:5432/test".to_string())
                .as_str(),
            20,
        )
    });

    #[cfg(all(feature = "postgres", not(feature = "mysql")))]
    pub async fn setup_test_rdb_from<T: Into<String>>(dir: T) -> &'static RdbPool {
        POSTGRES_INIT
            .get_or_init(|| async {
                let pool = crate::infra::rdb::new_rdb_pool(&POSTGRES_CONFIG, None)
                    .await
                    .unwrap();
                Migrator::new(std::path::Path::new(&dir.into()))
                    .await
                    .unwrap()
                    .run(&pool)
                    .await
                    .unwrap();
                pool
            })
            .await
    }

    #[cfg(all(feature = "postgres", not(feature = "mysql")))]
    pub async fn truncate_tables(pool: &RdbPool, tables: Vec<&str>) {
        let sql = tables
            .iter()
            .map(|t| format!("TRUNCATE TABLE {};", t))
            .collect::<Vec<String>>()
            .join(" ");
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
            .execute(pool)
            .await
            .expect("truncate all tables");
    }

    #[cfg(not(any(feature = "mysql", feature = "postgres")))]
    static SQLITE_INIT: OnceCell<RdbPool> = OnceCell::const_new();

    #[cfg(not(any(feature = "mysql", feature = "postgres")))]
    pub static SQLITE_CONFIG: Lazy<RdbConfig> = Lazy::new(|| {
        RdbConfig::new(
            "".to_string(),
            "".to_string(),
            "".to_string(),
            "".to_string(),
            "./test_db.sqlite3".to_string(),
            20,
        )
    });

    #[cfg(not(any(feature = "mysql", feature = "postgres")))]
    pub async fn setup_test_rdb_from<T: Into<String>>(dir: T) -> &'static RdbPool {
        SQLITE_INIT
            .get_or_init(|| async {
                _setup_sqlite_internal(dir)
                    .await
                    .inspect_err(|e| tracing::error!("error: {:?}", e))
                    .unwrap()
            })
            .await
    }

    #[cfg(not(any(feature = "mysql", feature = "postgres")))]
    async fn _setup_sqlite_internal<T: Into<String>>(dir: T) -> Result<RdbPool> {
        // Remove stale SQLite state so interrupted tests cannot retain WAL locks.
        let db_path = std::path::Path::new("./test_db.sqlite3");
        remove_sqlite_database_files(db_path)?;
        let pool = crate::infra::rdb::new_rdb_pool(&SQLITE_CONFIG, None).await?;
        Migrator::new(std::path::Path::new(&dir.into()))
            .await?
            .run(&pool)
            .await?;
        Ok(pool)
    }

    #[cfg(not(any(feature = "mysql", feature = "postgres")))]
    pub(crate) fn remove_sqlite_database_files(db_path: &std::path::Path) -> Result<()> {
        let mut paths = vec![db_path.to_path_buf()];
        for suffix in ["wal", "shm"] {
            paths.push(std::path::PathBuf::from(format!(
                "{}-{suffix}",
                db_path.display()
            )));
        }

        for path in paths {
            if let Err(error) = std::fs::remove_file(path)
                && error.kind() != std::io::ErrorKind::NotFound
            {
                return Err(error.into());
            }
        }
        Ok(())
    }

    #[cfg(all(test, not(any(feature = "mysql", feature = "postgres"))))]
    #[test]
    fn remove_sqlite_database_files_removes_database_and_sidecars() {
        let test_dir =
            std::env::temp_dir().join(format!("infra-utils-sqlite-cleanup-{}", std::process::id()));
        std::fs::create_dir_all(&test_dir).unwrap();
        let database = test_dir.join("test.sqlite3");
        for path in [
            database.clone(),
            std::path::PathBuf::from(format!("{}-wal", database.display())),
            std::path::PathBuf::from(format!("{}-shm", database.display())),
        ] {
            std::fs::write(path, []).unwrap();
        }

        remove_sqlite_database_files(&database).unwrap();

        assert!(!database.exists());
        assert!(!std::path::PathBuf::from(format!("{}-wal", database.display())).exists());
        assert!(!std::path::PathBuf::from(format!("{}-shm", database.display())).exists());
        std::fs::remove_dir(&test_dir).unwrap();
    }

    #[cfg(not(any(feature = "mysql", feature = "postgres")))]
    pub async fn truncate_tables(pool: &RdbPool, tables: Vec<&str>) {
        let sql = tables
            .iter()
            .map(|t| format!("DELETE FROM '{t}'; DELETE FROM SQLITE_SEQUENCE WHERE name = '{t}'; "))
            .collect::<Vec<String>>()
            .join(" ");
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
            .execute(pool)
            .await
            .unwrap_or_else(|_| panic!("delete tables: {}", tables.join(",")));
    }

    pub static REDIS_CONFIG: Lazy<RedisConfig> = Lazy::new(|| {
        let url = std::env::var("TEST_REDIS_URL")
            .unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string());
        RedisConfig {
            username: None,
            password: None,
            url,
            pool_connection_timeout_msec: None,
            pool_idle_timeout_msec: None,
            pool_max_lifetime_msec: None,
            pool_size: 20,
            pool_min_idle: None,
            blocking: false,
        }
    });

    static REDIS: tokio::sync::OnceCell<RedisPool> = tokio::sync::OnceCell::const_new();
    static REDIS_BLOCKING: tokio::sync::OnceCell<RedisPool> = tokio::sync::OnceCell::const_new();

    pub async fn setup_test_redis_pool() -> &'static RedisPool {
        setup_redis_pool(REDIS_CONFIG.clone()).await
    }
    pub async fn setup_test_redis_blocking_pool() -> &'static RedisPool {
        let mut config = REDIS_CONFIG.clone();
        config.blocking = true;
        setup_redis_blocking_pool(config).await
    }
    pub fn setup_test_redis_client() -> Result<RedisClient> {
        crate::infra::redis::new_redis_client(REDIS_CONFIG.clone())
    }
    pub async fn setup_redis_pool(config: RedisConfig) -> &'static RedisPool {
        REDIS
            .get_or_init(|| async {
                crate::infra::redis::new_redis_pool(config)
                    .await
                    .expect("failed to initialize test redis pool")
            })
            .await
    }
    pub async fn setup_redis_blocking_pool(config: RedisConfig) -> &'static RedisPool {
        REDIS_BLOCKING
            .get_or_init(|| async {
                let mut blocking_config = config;
                blocking_config.blocking = true;
                crate::infra::redis::new_named_redis_pool(
                    blocking_config,
                    &TEST_REDIS_BLOCKING_CLIENT_NAME,
                )
                .await
                .expect("failed to initialize test redis blocking pool")
            })
            .await
    }

    /// Server-side name of the test blocking pool's connections. It includes the
    /// process id so a cleanup only touches this process's connections.
    pub static TEST_REDIS_BLOCKING_CLIENT_NAME: Lazy<String> =
        Lazy::new(|| format!("infra-utils-test-blocking-{}", std::process::id()));

    /// Closes the test blocking pool's connections that are still blocked on the
    /// server, e.g. a BLPOP abandoned by a stopped worker, which would otherwise
    /// pop elements meant for later tests. The pool replaces them on next use.
    pub async fn release_test_redis_blocking_clients() -> Result<usize> {
        crate::infra::redis::kill_blocked_clients(
            &setup_test_redis_client()?,
            &TEST_REDIS_BLOCKING_CLIENT_NAME,
        )
        .await
    }
}
