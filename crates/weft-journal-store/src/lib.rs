//! A run's record in Postgres: every write and read of its row and its
//! log (`record`), its cost rows (`costs`) and its tag rows (`tags`), and
//! the outputs its runs saw come out too heavy (`weights`). The
//! record's types, its events and its fold are `weft_journal`, which holds
//! no database driver, so a worker links that crate and never this one.

pub mod costs;
pub mod record;
pub mod tags;
pub mod weights;
