//! What `#[weft_db_macros::test]` runs a database test through: a
//! database of its own on the server `$DATABASE_URL` names, made before
//! the test and dropped after it, passed or not.
//!
//! A test that wants a group list's schema asks [`with_groups`] for it:
//! the first test of a run to ask builds it, once, with the boot's own
//! `apply_groups`, into a template database, and every test asking for the
//! same list starts as a copy of that.

use std::future::Future;
use std::time::Duration;

use futures::FutureExt as _;

use super::{Client as _, Config, Pool, Session, Waits};

/// The most connections a test's pool holds at once, and how long a
/// statement waits for one.
const TEST_POOL: u32 = 10;
const TEST_POOL_WAIT: Duration = Duration::from_secs(30);

/// The two kinds of advisory lock the tests take on the server, each the
/// first key of a pair whose second is a name's hash: one a test holds
/// for as long as it lives, shared with every test of its run, and one a
/// test holds while it builds a template.
const RUN_ALIVE: i32 = 0x7765_6601;
#[cfg(feature = "migrate")]
const TEMPLATE_BUILD: i32 = 0x7765_6602;

/// The test server, from `$DATABASE_URL`.
fn server(name: &str) -> Config {
    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| panic!("{name} needs a Postgres: run it through scripts/run-db-tests.sh, which sets DATABASE_URL"));
    super::config(&url).expect("DATABASE_URL is a Postgres address")
}

/// This test run, as cargo-nextest names it: the same for every test of
/// one `cargo nextest run`, and new for the next. The templates carry it,
/// so a run only ever copies what its own build made.
fn this_run() -> String {
    let id = std::env::var("NEXTEST_RUN_ID").unwrap_or_else(|_| {
        panic!("a database test runs under cargo-nextest, which names the run its templates belong to: run it through scripts/run-db-tests.sh")
    });
    let run: String = id.chars().filter(char::is_ascii_hexdigit).take(12).collect::<String>().to_ascii_lowercase();
    assert_eq!(run.len(), 12, "NEXTEST_RUN_ID is '{id}', which is no run id of cargo-nextest's");
    run
}

/// Run the test `name`, handing `body` a pool on a fresh database.
pub fn run<F, Fut>(name: &str, body: F)
where
    F: FnOnce(Pool) -> Fut,
    Fut: Future<Output = ()>,
{
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("a test runtime");
    runtime.block_on(async {
        let server = server(name);
        let database = format!("weft_test_{}", uuid::Uuid::new_v4().simple());
        let admin = Session::connect(&server).await.expect("reach the test server");
        // Held until this session closes with the test: while any test
        // of a run holds it, no other run takes this run's templates
        // away (`drop_templates_of_ended_runs`).
        admin.execute("SELECT pg_advisory_lock_shared($1, hashtext($2))", &[&RUN_ALIVE, &this_run()]).await.expect("say this run is alive");
        admin.batch_execute(&format!("CREATE DATABASE {database}")).await.expect("make the test's database");
        let mut config = server.clone();
        config.dbname(&database);
        let pool = Pool::open(config, TEST_POOL, TEST_POOL_WAIT, Waits::Expected);
        let outcome = std::panic::AssertUnwindSafe(body(pool.clone())).catch_unwind().await;
        pool.close();
        drop(pool);
        // FORCE: a connection the test left open (a task it spawned, a
        // pool it opened) is ended rather than keeping the database.
        admin.batch_execute(&format!("DROP DATABASE {database} WITH (FORCE)")).await.expect("drop the test's database");
        if let Err(panic) = outcome {
            std::panic::resume_unwind(panic);
        }
    });
}

/// Give the test's database the schema of `groups`, as `apply_groups`
/// builds it on an empty database. Called first thing, on the database
/// `run` made, before the test's first statement, and once, with every
/// group the test needs: the database is replaced by a copy of the
/// template for `groups`, which the first test of this run to ask for
/// that list built with `apply_groups` itself. A second call would
/// replace what the first one gave, so it is refused.
///
/// For a test that needs the schema to work on. A test ABOUT building it
/// (the schema guard, a migration, a database from an older weft) calls
/// `apply_groups` on its own database, as the boot does.
#[cfg(feature = "migrate")]
pub async fn with_groups(pool: &Pool, groups: &[&crate::SchemaGroup]) {
    let database = pool.config().get_dbname().expect("a test's pool names its database").to_string();
    let run = this_run();
    let template = format!("weft_template_{}_{run}", &crate::schema_guard::build_fingerprint(groups)[..TEMPLATE_FINGERPRINT]);
    let server = server(&database);
    let admin = Session::connect(&server).await.expect("reach the test server");
    let copied: bool = admin
        .scalar("SELECT shobj_description(oid, 'pg_database') IS NOT NULL FROM pg_database WHERE datname = $1", &[&database])
        .await
        .expect("look at the test's database");
    assert!(!copied, "{database} is a copy of a template already: `with_groups` is called once, with every group the test needs");
    // Each test is a process of its own, so the server is where they
    // take turns: one builds a template, the others wait and find it.
    admin.execute("SELECT pg_advisory_lock($1, hashtext($2))", &[&TEMPLATE_BUILD, &template]).await.expect("take the template's turn");
    let built: bool =
        admin.scalar("SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)", &[&template]).await.expect("look for the template");
    if !built {
        drop_templates_of_ended_runs(&admin, &run).await;
        // Under another name until it is whole, so a build that died half
        // way is never copied: the next one drops it and starts over.
        let building = format!("{template}{BUILDING}");
        admin.batch_execute(&format!("DROP DATABASE IF EXISTS {building} WITH (FORCE)")).await.expect("drop a half-built template");
        admin.batch_execute(&format!("CREATE DATABASE {building}")).await.expect("make the template's database");
        let mut config = server.clone();
        config.dbname(&building);
        let builder = Pool::open(config, TEST_POOL, TEST_POOL_WAIT, Waits::Expected);
        crate::apply_groups(&builder, groups).await.expect("build the groups' schema");
        builder.close();
        drop(builder);
        admin.batch_execute(&format!("ALTER DATABASE {building} RENAME TO {template}")).await.expect("name the finished template");
    }
    admin.execute("SELECT pg_advisory_unlock($1, hashtext($2))", &[&TEMPLATE_BUILD, &template]).await.expect("give the template's turn back");
    // No FORCE: a database something already uses is a test that asked
    // too late, and replacing it would lose what it wrote.
    admin.batch_execute(&format!("DROP DATABASE {database}")).await.unwrap_or_else(|e| {
        panic!("{database} cannot become a copy of its template ({e}): `with_groups` comes before the test's first statement")
    });
    admin
        .batch_execute(&format!("CREATE DATABASE {database} TEMPLATE {template}"))
        .await
        .expect("copy the template into the test's database");
    // What a second call reads, to refuse.
    admin.batch_execute(&format!("COMMENT ON DATABASE {database} IS 'a copy of {template}'")).await.expect("mark the test's database as a copy");
}

/// How much of the schema's fingerprint a template's name carries.
#[cfg(feature = "migrate")]
const TEMPLATE_FINGERPRINT: usize = 16;
/// What a template's name ends in while it is being built.
#[cfg(feature = "migrate")]
const BUILDING: &str = "_building";

/// The run a database named like a template belongs to
/// (`weft_template_<fingerprint>_<run>`, half built or whole); `None`
/// for any other name.
#[cfg(feature = "migrate")]
fn template_run(database: &str) -> Option<&str> {
    let name = database.strip_suffix(BUILDING).unwrap_or(database);
    let (fingerprint, run) = name.strip_prefix("weft_template_")?.split_once('_')?;
    let hex = |text: &str, len: usize| text.len() == len && text.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
    (hex(fingerprint, TEMPLATE_FINGERPRINT) && hex(run, 12)).then_some(run)
}

/// Drop the templates of every run that has ended, which is one none of
/// whose tests is alive to hold [`RUN_ALIVE`]. On a server that outlives
/// its runs (one `$DATABASE_URL` names by hand), this is what keeps the
/// templates to those of the last run; a throwaway server takes them
/// with it.
#[cfg(feature = "migrate")]
async fn drop_templates_of_ended_runs(admin: &Session, this_run: &str) {
    let names: Vec<String> =
        admin.scalars("SELECT datname::text FROM pg_database WHERE datname LIKE 'weft\\_template\\_%'", &[]).await.expect("list the templates");
    let mut ended: std::collections::BTreeMap<&str, Vec<&str>> = std::collections::BTreeMap::new();
    for name in &names {
        if let Some(run) = template_run(name).filter(|run| *run != this_run) {
            ended.entry(run).or_default().push(name);
        }
    }
    for (run, templates) in ended {
        // A test of that run holds the lock shared for as long as it
        // lives, and a new one waits here for it before it looks for a
        // template: taking it whole means none is alive, and none starts
        // until the templates are gone.
        let over: bool = admin.scalar("SELECT pg_try_advisory_lock($1, hashtext($2))", &[&RUN_ALIVE, &run]).await.expect("ask whether a run ended");
        if !over {
            continue;
        }
        for template in templates {
            admin.batch_execute(&format!("DROP DATABASE IF EXISTS {template} WITH (FORCE)")).await.expect("drop an ended run's template");
        }
        admin.execute("SELECT pg_advisory_unlock($1, hashtext($2))", &[&RUN_ALIVE, &run]).await.expect("let the ended run's name go");
    }
}

#[cfg(all(test, feature = "migrate"))]
mod tests {
    use super::*;

    #[test]
    fn a_template_names_its_run_and_nothing_else_reads_as_one() {
        assert_eq!(template_run("weft_template_0123456789abcdef_aabbccddeeff"), Some("aabbccddeeff"));
        assert_eq!(template_run("weft_template_0123456789abcdef_aabbccddeeff_building"), Some("aabbccddeeff"));
        // A test's own database, a short fingerprint, a name SQL would
        // read as more than a name.
        assert_eq!(template_run("weft_test_0123456789abcdef0123456789abcdef"), None);
        assert_eq!(template_run("weft_template_0123_aabbccddeeff"), None);
        assert_eq!(template_run("weft_template_0123456789abcdef_aabbccddeef\""), None);
        assert_eq!(template_run("weft_template_0123456789ABCDEF_aabbccddeeff"), None);
    }
}

#[cfg(all(test, feature = "migrate"))]
mod db_tests {
    use super::*;

    /// A second `with_groups` on one database would replace the schema
    /// the first one gave with its own groups alone, so it is refused.
    #[weft_db_macros::test]
    async fn a_database_takes_its_schema_once(pool: Pool) {
        with_groups(&pool, &[&crate::locks::GROUP]).await;
        let again = std::panic::AssertUnwindSafe(with_groups(&pool, &[&crate::unanswered::GROUP])).catch_unwind().await;
        let refusal = again.expect_err("the second call is refused");
        let said = refusal.downcast_ref::<String>().expect("a panic with a message");
        assert!(said.contains("`with_groups` is called once"), "{said}");
        let kept: bool = pool.scalar("SELECT to_regclass('lease') IS NOT NULL", &[]).await.unwrap();
        assert!(kept, "and the first schema is still there");
    }
}
