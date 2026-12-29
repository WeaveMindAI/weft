//! A role's tick against a real Postgres: a ring the alarm carried is
//! answered by the tick that takes it, and no other tick touches what was
//! written down.

use std::sync::Arc;

use weft_platform_traits::CoreRole;
use weft_runtime::server::Tick;
use weft_task_store::db::{Client as _, Pool};
use weft_task_store::drain::{Pass, TickBody};
use weft_task_store::unanswered::{self, Callee};

fn tick(pool: &Pool) -> Tick {
    Tick {
        role: CoreRole::Dispatcher,
        run: Arc::new(|_, _| Box::pin(async { Ok(()) })),
        alarm: Arc::new(weft_platform_traits::FakeAlarm::new()),
        pool: Some(pool.clone()),
    }
}

/// Where a ring not answered is written down, with the run columns every
/// write of a failure reads.
async fn setup(pool: &Pool) {
    weft_task_store::db::testing::with_groups(pool, &[&unanswered::GROUP]).await;
    unanswered::judged_run_columns(pool).await.expect("the run columns");
}

async fn written(pool: &Pool) -> Vec<String> {
    pool.scalars("SELECT callee FROM unanswered_call ORDER BY callee", &[]).await.unwrap()
}

#[weft_db_macros::test]
async fn only_the_tick_of_a_ring_the_alarm_carried_answers_it(pool: Pool) {
    setup(&pool).await;
    unanswered::failed(&pool, Callee::Role("dispatcher"), None, "connection refused").await.unwrap().log();
    unanswered::failed(&pool, Callee::Role("supervisor"), None, "connection refused").await.unwrap().log();
    let t = tick(&pool);
    t.pass(TickBody { loops: vec!["delivery".into()], ..TickBody::default() }, Pass::Tick).await.unwrap();
    assert_eq!(written(&pool).await, vec!["role:dispatcher".to_string(), "role:supervisor".to_string()], "a plain tick answers nothing");
    t.pass(TickBody { loops: vec!["delivery".into()], after_failed_ring: true, ..TickBody::default() }, Pass::Tick).await.unwrap();
    assert_eq!(written(&pool).await, vec!["role:supervisor".to_string()], "the carried ring is answered, for this role only");
}

/// A carried ring whose pass failed is not answered: the queue calls the
/// tick again, and the role still reads as not answering meanwhile.
#[weft_db_macros::test]
async fn a_carried_ring_whose_pass_failed_stays_written_down(pool: Pool) {
    setup(&pool).await;
    unanswered::failed(&pool, Callee::Role("dispatcher"), None, "connection refused").await.unwrap().log();
    let t = Tick {
        run: Arc::new(|_, _| {
            Box::pin(async { Err(weft_task_store::drain::PassFailed { loops: vec!["delivery".into()], error: "the database is down".into() }) })
        }),
        ..tick(&pool)
    };
    t.pass(TickBody { loops: vec!["delivery".into()], after_failed_ring: true, ..TickBody::default() }, Pass::Tick).await.unwrap_err();
    assert_eq!(written(&pool).await, vec!["role:dispatcher".to_string()]);
}
