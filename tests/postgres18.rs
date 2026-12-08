//! Differential tests against an isolated PostgreSQL 18 process with C collation.
//! Set MQLITE_PG18_BIN to the directory containing initdb, pg_ctl and psql,
//! then run cargo test --test postgres18 -- --ignored.

#[cfg(unix)]
mod postgres18 {
    use mqlite::{Connection, Database, ValueRef};
    use std::{
        path::{Path, PathBuf},
        process::{Command, Output, Stdio},
    };

    type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

    struct Reference {
        bin: PathBuf,
        dir: tempfile::TempDir,
    }

    impl Reference {
        fn start() -> Result<Self> {
            let bin = PathBuf::from(
                std::env::var_os("MQLITE_PG18_BIN")
                    .ok_or("set MQLITE_PG18_BIN to PostgreSQL 18 bin directory")?,
            );
            let version = Command::new(bin.join("psql")).arg("--version").output()?;
            assert!(version.status.success());
            assert!(String::from_utf8_lossy(&version.stdout).contains(" 18."));
            let dir = tempfile::Builder::new()
                .prefix("mqpg-")
                .tempdir_in("/tmp")?;
            let init = Command::new(bin.join("initdb"))
                .arg("-D")
                .arg(dir.path().join("data"))
                .args([
                    "--locale=C",
                    "--encoding=UTF8",
                    "--auth=trust",
                    "--username=reference",
                ])
                .stdout(Stdio::null())
                .output()?;
            if !init.status.success() {
                return Err(String::from_utf8_lossy(&init.stderr).into_owned().into());
            }
            let options = format!("-h '' -k {} -p 5432", dir.path().display());
            let start = Command::new(bin.join("pg_ctl"))
                .arg("-D")
                .arg(dir.path().join("data"))
                .arg("-l")
                .arg(dir.path().join("server.log"))
                .arg("-o")
                .arg(options)
                .args(["-w", "start"])
                .output()?;
            if !start.status.success() {
                return Err(String::from_utf8_lossy(&start.stderr).into_owned().into());
            }
            Ok(Self { bin, dir })
        }

        fn sql(&self, sql: &str) -> Result<Output> {
            Ok(Command::new(self.bin.join("psql"))
                .arg("-h")
                .arg(self.dir.path())
                .args([
                    "-p",
                    "5432",
                    "-U",
                    "reference",
                    "-d",
                    "postgres",
                    "-X",
                    "-q",
                    "-A",
                    "-t",
                    "-F",
                    "\t",
                    "-P",
                    "null=\\N",
                    "-v",
                    "ON_ERROR_STOP=1",
                    "-v",
                    "VERBOSITY=verbose",
                    "-c",
                    sql,
                ])
                .output()?)
        }
    }

    impl Drop for Reference {
        fn drop(&mut self) {
            let _ = Command::new(self.bin.join("pg_ctl"))
                .arg("-D")
                .arg(self.dir.path().join("data"))
                .args(["-m", "fast", "-w", "stop"])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
        }
    }

    fn create(path: &Path) -> Result<(Database, Connection)> {
        let db = Database::create_new(path, Default::default())?;
        let connection = db.connect()?;
        Ok((db, connection))
    }

    fn execute_both(reference: &Reference, connection: &mut Connection, sql: &str) -> Result<()> {
        let pg = reference.sql(sql)?;
        assert!(
            pg.status.success(),
            "{sql}: {}",
            String::from_utf8_lossy(&pg.stderr)
        );
        connection.execute(sql, &[])?;
        Ok(())
    }

    fn assert_error(
        reference: &Reference,
        connection: &mut Connection,
        sql: &str,
        state: &str,
    ) -> Result<()> {
        let pg = reference.sql(sql)?;
        assert!(!pg.status.success(), "reference accepted {sql}");
        assert!(
            String::from_utf8_lossy(&pg.stderr).contains(&format!("{state}:")),
            "reference: {}",
            String::from_utf8_lossy(&pg.stderr)
        );
        assert_eq!(
            connection.execute(sql, &[]).unwrap_err().sqlstate(),
            Some(state),
            "{sql}"
        );
        Ok(())
    }

    fn assert_query_error(
        reference: &Reference,
        connection: &mut Connection,
        sql: &str,
        state: &str,
    ) -> Result<()> {
        let pg = reference.sql(sql)?;
        assert!(!pg.status.success(), "reference accepted {sql}");
        assert!(
            String::from_utf8_lossy(&pg.stderr).contains(&format!("{state}:")),
            "reference: {}",
            String::from_utf8_lossy(&pg.stderr)
        );
        assert_eq!(
            connection.query_optional(sql, &[]).unwrap_err().sqlstate(),
            Some(state),
            "{sql}"
        );
        Ok(())
    }

    fn render(value: ValueRef<'_>) -> String {
        match value {
            ValueRef::Null => "\\N".into(),
            ValueRef::Boolean(v) => if v { "t" } else { "f" }.into(),
            ValueRef::Integer(v) => v.to_string(),
            ValueRef::BigInt(v) => v.to_string(),
            ValueRef::Text(v) => v.to_owned(),
            ValueRef::Bytea(v) => {
                use std::fmt::Write;
                let mut result = String::from("\\x");
                for byte in v {
                    write!(result, "{byte:02x}").unwrap();
                }
                result
            }
            _ => panic!("unexpected value variant"),
        }
    }

    fn compare(
        reference: &Reference,
        connection: &mut Connection,
        sql: &str,
        ordered: bool,
    ) -> Result<()> {
        let pg = reference.sql(sql)?;
        assert!(
            pg.status.success(),
            "{sql}: {}",
            String::from_utf8_lossy(&pg.stderr)
        );
        let text = String::from_utf8(pg.stdout)?;
        let mut expected = text.lines().map(str::to_owned).collect::<Vec<_>>();
        let mut actual = Vec::new();
        let mut rows = connection.query(sql, &[])?;
        while let Some(row) = rows.next_row()? {
            actual.push(row.values().map(render).collect::<Vec<_>>().join("\t"));
        }
        if !ordered {
            expected.sort();
            actual.sort();
        }
        assert_eq!(actual, expected, "{sql}");
        Ok(())
    }

    #[test]
    #[ignore = "requires an isolated PostgreSQL 18 installation; set MQLITE_PG18_BIN"]
    fn shared_sql_results_and_constraint_outcomes_match_postgres18() -> Result<()> {
        let reference = Reference::start()?;
        let local = tempfile::tempdir()?;
        let (_db, mut conn) = create(&local.path().join("db"))?;
        for sql in [
            "CREATE TABLE projects (id INTEGER PRIMARY KEY, title TEXT UNIQUE)",
            "CREATE TABLE tasks (id INTEGER PRIMARY KEY, project_id INTEGER REFERENCES projects(id), value INTEGER CHECK(value>=0), flag BOOLEAN NOT NULL, payload BYTEA)",
            "CREATE INDEX by_project ON tasks(project_id)",
            "CREATE TABLE IF NOT EXISTS by_project (id INTEGER PRIMARY KEY)",
            "CREATE INDEX IF NOT EXISTS projects ON tasks(project_id)",
            "INSERT INTO projects VALUES (7,'alpha'),(8,'beta'),(9,'gamma')",
            "INSERT INTO tasks VALUES (10,7,1,false,'\\x00ff'::bytea),(20,7,2,false,'\\x'::bytea),(25,8,3,true,NULL),(30,7,4,true,'\\x01'::bytea),(40,7,NULL,true,NULL),(50,NULL,9,true,NULL)",
            "CREATE TABLE unique_test(a INTEGER PRIMARY KEY,b INTEGER UNIQUE,c INTEGER UNIQUE)",
            "INSERT INTO unique_test VALUES (1,10,20),(2,30,40)",
        ] {
            execute_both(&reference, &mut conn, sql)?;
        }
        for (sql, ordered) in [
            (
                "SELECT id FROM tasks WHERE project_id=7 ORDER BY id LIMIT 2",
                true,
            ),
            (
                "SELECT id FROM tasks WHERE project_id=7 AND flag=TRUE ORDER BY id LIMIT 2",
                true,
            ),
            (
                "SELECT id,value FROM tasks ORDER BY value DESC NULLS LAST,id",
                true,
            ),
            (
                "SELECT id,payload FROM tasks WHERE id>=20 AND id<50 ORDER BY id DESC",
                true,
            ),
            (
                "SELECT id FROM tasks WHERE project_id IS NULL OR value IS NULL ORDER BY id",
                true,
            ),
            (
                "SELECT p.title,t.id FROM projects p INNER JOIN tasks t ON p.id=t.project_id ORDER BY t.id",
                true,
            ),
            (
                "SELECT project_id, COUNT(*), COUNT(value), SUM(value) FROM tasks GROUP BY project_id ORDER BY project_id",
                true,
            ),
            (
                "SELECT project_id, COUNT(*) FROM tasks GROUP BY 1 ORDER BY 1",
                true,
            ),
            (
                "SELECT project_id AS project, COUNT(*) FROM tasks GROUP BY project ORDER BY project",
                true,
            ),
            ("SELECT id FROM tasks ORDER BY (1) DESC", true),
            ("SELECT COUNT(*), SUM(value) FROM tasks WHERE id=0", true),
            (
                "SELECT project_id, MIN(value), MAX(id::BIGINT), COALESCE(SUM(value), -1) FROM tasks GROUP BY project_id HAVING MAX(id)>0 ORDER BY project_id",
                true,
            ),
            (
                "SELECT MIN(id), COALESCE(MAX(id::BIGINT), -1)+1 FROM tasks WHERE id<0",
                true,
            ),
            (
                "SELECT id, value IN (2,4,NULL), value NOT IN (2,4,NULL), COALESCE(value, id::BIGINT) FROM tasks ORDER BY id",
                true,
            ),
            (
                "SELECT 2 IN (NULL,2), 2 NOT IN (3,NULL), NULL IN (1,TRUE)",
                true,
            ),
            (
                "SELECT NULL AND FALSE, NULL OR TRUE, NULL = NULL, '42'::INTEGER, -2147483648::BIGINT, 'a' || 'b'",
                true,
            ),
            (
                "SELECT '-9223372036854775808'::BIGINT % '-1'::BIGINT, 'tr'::BOOLEAN, 'of'::BOOLEAN",
                true,
            ),
            ("SELECT id FROM tasks WHERE value BETWEEN 2 AND 9", false),
            (
                "UPDATE tasks SET value=value+1 WHERE id=10 RETURNING value",
                true,
            ),
        ] {
            compare(&reference, &mut conn, sql, ordered)?;
        }
        for (sql, state) in [
            ("SELECT '2147483648'::INTEGER", "22003"),
            ("SELECT '9223372036854775808'::BIGINT", "22003"),
            ("SELECT 'not an integer'::INTEGER", "22P02"),
            ("SELECT 'o'::BOOLEAN", "22P02"),
            ("SELECT COUNT(*) FROM tasks GROUP BY 1", "42803"),
            ("SELECT 1 AS n ORDER BY -1", "42P10"),
            ("SELECT COUNT(*) FROM tasks GROUP BY -1", "42P10"),
            ("SELECT 7 ORDER BY TRUE", "42601"),
            ("SELECT 7 ORDER BY NULL", "42601"),
            ("SELECT 7 ORDER BY 'txt'", "42601"),
            ("SELECT 7 GROUP BY TRUE", "42601"),
            ("SELECT 7 GROUP BY NULL", "42601"),
            ("SELECT 7 GROUP BY 'txt'", "42601"),
        ] {
            assert_query_error(&reference, &mut conn, sql, state)?;
        }
        for sql in [
            "SELECT 7 ORDER BY TRUE::BOOLEAN",
            "SELECT 7 GROUP BY NULL::INTEGER",
            "SELECT 7 ORDER BY 'txt'::TEXT",
            r"SELECT E'\xC3\xA9', E'\uD83D\uDE00', e'\303\251'",
            "SELECT '0x2a'::INTEGER, '-0x2a'::INTEGER, '+0o52'::INTEGER, '-0b101010'::INTEGER, '0x_2a'::INTEGER, '1_000'::BIGINT",
            r"SELECT E'\x0b12\x0b'::INTEGER, E'\x0b12\x0b'::BIGINT, E'\x0bTRUE\x0b'::BOOLEAN",
        ] {
            compare(&reference, &mut conn, sql, true)?;
        }
        for (sql, state) in [
            (r"SELECT E'\xFF'", "22021"),
            (r"SELECT E'\uD83D'", "42601"),
            (r"SELECT E'\uDE00'", "42601"),
            (r"SELECT E'\u12'", "22025"),
            ("SELECT '_1000'::INTEGER", "22P02"),
            ("SELECT '1__000'::BIGINT", "22P02"),
            ("SELECT '1000_'::INTEGER", "22P02"),
            ("SELECT '0x80000000'::INTEGER", "22003"),
            ("SELECT '\u{00a0}12'::INTEGER", "22P02"),
            ("SELECT '\u{00a0}TRUE'::BOOLEAN", "22P02"),
        ] {
            assert_query_error(&reference, &mut conn, sql, state)?;
        }
        // A targeted conflict can skip a row that would also hit another
        // unique index. A conflict solely on a different index still fails.
        execute_both(
            &reference,
            &mut conn,
            "INSERT INTO unique_test VALUES (3,10,40) ON CONFLICT(c) DO NOTHING",
        )?;
        assert_error(
            &reference,
            &mut conn,
            "INSERT INTO unique_test VALUES(3,10,50) ON CONFLICT(c) DO NOTHING",
            "23505",
        )?;
        // Nondeferrable PostgreSQL uniqueness is checked during row changes.
        assert_error(
            &reference,
            &mut conn,
            "UPDATE unique_test SET b=40-b",
            "23505",
        )?;
        assert_error(
            &reference,
            &mut conn,
            "INSERT INTO tasks VALUES (51,77,1,true,NULL)",
            "23503",
        )?;
        assert_error(
            &reference,
            &mut conn,
            "DELETE FROM projects WHERE id=7",
            "23503",
        )?;
        assert_error(
            &reference,
            &mut conn,
            "INSERT INTO tasks VALUES (51,7,-1,true,NULL)",
            "23514",
        )?;
        assert_error(
            &reference,
            &mut conn,
            "INSERT INTO tasks VALUES (51,7,1,NULL,NULL)",
            "23502",
        )?;
        compare(
            &reference,
            &mut conn,
            "SELECT * FROM unique_test ORDER BY a",
            true,
        )?;
        compare(
            &reference,
            &mut conn,
            "SELECT id,value FROM tasks ORDER BY id",
            true,
        )?;
        for sql in [
            "SELECT project_id,COUNT(*) FROM tasks GROUP BY project_id ORDER BY count,project_id",
            r#"SELECT value+1,COUNT(*) FROM tasks GROUP BY "?column?" ORDER BY "?column?""#,
            "SELECT (project_id)::text, 1::bigint::integer FROM tasks ORDER BY project_id,int4",
            "SELECT COUNT(*)+1 AS n, COUNT(*)+1 AS n FROM tasks ORDER BY n",
            "SELECT -id AS id FROM tasks ORDER BY ((id))",
            "SELECT project_id AS grp,COUNT(*) FROM tasks GROUP BY ((grp)) ORDER BY (grp)",
        ] {
            compare(&reference, &mut conn, sql, true)?;
        }
        compare(
            &reference,
            &mut conn,
            "SELECT p.id,t.id FROM projects p, tasks t JOIN projects q ON t.project_id=q.id WHERE p.id=t.project_id ORDER BY p.id,t.id",
            true,
        )?;
        assert_query_error(
            &reference,
            &mut conn,
            "SELECT 1 FROM projects p, tasks t JOIN projects q ON p.id=q.id",
            "42P01",
        )?;
        assert_query_error(
            &reference,
            &mut conn,
            "SELECT NULL::INTEGER IN ('bad'::INTEGER)",
            "22P02",
        )?;
        assert_query_error(
            &reference,
            &mut conn,
            "SELECT 1 IN (1, 'bad'::INTEGER)",
            "22P02",
        )?;
        compare_targeted_upserts(&reference, &mut conn)?;
        execute_both(
            &reference,
            &mut conn,
            "CREATE TABLE drop_a (id INTEGER PRIMARY KEY)",
        )?;
        execute_both(
            &reference,
            &mut conn,
            "CREATE TABLE drop_b (id INTEGER PRIMARY KEY)",
        )?;
        execute_both(&reference, &mut conn, "CREATE INDEX drop_ix ON drop_b (id)")?;
        execute_both(&reference, &mut conn, "INSERT INTO drop_a VALUES (42)")?;
        assert_error(
            &reference,
            &mut conn,
            "DROP TABLE IF EXISTS drop_a, drop_ix",
            "42809",
        )?;
        assert_error(&reference, &mut conn, "DROP TABLE drop_ix", "42809")?;
        compare(&reference, &mut conn, "SELECT id FROM drop_a", true)?;
        execute_both(
            &reference,
            &mut conn,
            "DROP TABLE IF EXISTS drop_a, absent_table",
        )?;
        assert_error(
            &reference,
            &mut conn,
            "CREATE TABLE dup_check (id INTEGER PRIMARY KEY, CONSTRAINT ck CHECK(id > 0), CONSTRAINT ck CHECK(id < 2))",
            "42710",
        )?;
        assert_error(
            &reference,
            &mut conn,
            "CREATE TABLE dup_cross (id INTEGER CONSTRAINT ck PRIMARY KEY, CONSTRAINT ck CHECK(id > 0))",
            "42710",
        )?;
        execute_both(
            &reference,
            &mut conn,
            "CREATE TABLE unnamed_checks (id INTEGER PRIMARY KEY, CHECK(id > 0), CHECK(id < 10))",
        )?;
        assert_error(
            &reference,
            &mut conn,
            "INSERT INTO projects VALUES ROW(99, 'bad')",
            "42601",
        )?;
        Ok(())
    }

    fn compare_targeted_upserts(reference: &Reference, conn: &mut Connection) -> Result<()> {
        execute_both(
            reference,
            conn,
            "CREATE TABLE vote(id INTEGER PRIMARY KEY, cue TEXT UNIQUE, points INTEGER NOT NULL DEFAULT 0 CHECK(points>=0))",
        )?;
        execute_both(reference, conn, "CREATE UNIQUE INDEX vote_id ON vote(id)")?;
        execute_both(
            reference,
            conn,
            "INSERT INTO vote VALUES(1,'a',1),(2,'b',2)",
        )?;
        compare(
            reference,
            conn,
            "INSERT INTO vote AS dst VALUES(1,'b',4) ON CONFLICT(id) DO UPDATE SET points=dst.points+excluded.points RETURNING id,cue,points",
            true,
        )?;
        assert_error(
            reference,
            conn,
            "INSERT INTO vote VALUES(1,'b',4) ON CONFLICT(id) DO UPDATE SET cue=excluded.cue",
            "23505",
        )?;
        assert_error(
            reference,
            conn,
            "INSERT INTO vote VALUES(1,'a',-1) ON CONFLICT(id) DO UPDATE SET points=0",
            "23514",
        )?;
        compare(
            reference,
            conn,
            "INSERT INTO vote(id,cue) VALUES (7,'a') ON CONFLICT(cue) DO UPDATE SET points=excluded.points RETURNING *",
            true,
        )?;
        execute_both(
            reference,
            conn,
            "CREATE TABLE moved(id INTEGER PRIMARY KEY)",
        )?;
        execute_both(reference, conn, "INSERT INTO moved VALUES(1)")?;
        assert_error(
            reference,
            conn,
            "INSERT INTO moved VALUES(1),(2) ON CONFLICT(id) DO UPDATE SET id=moved.id+1",
            "21000",
        )?;
        compare(
            reference,
            conn,
            "INSERT INTO moved VALUES(1),(1) ON CONFLICT(id) DO UPDATE SET id=moved.id+1 RETURNING id",
            false,
        )?;
        compare(reference, conn, "SELECT * FROM moved ORDER BY id", true)
    }
}
