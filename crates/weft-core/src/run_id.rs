//! How a run is named on a line and taken back from one. One owner for
//! both, so every short form weft prints is a form it accepts.
//!
//! A run id is a UUID. Printed short it is its first three groups
//! (`0195a3b2-7c4d-7a1f`): the millisecond a run started at and twelve
//! random bits ([`crate::new_run_id`]), or sixteen hex of a hash for a
//! run a fire started. Taken back, any start of an id is a reference
//! (four hex or more, dashes optional), and a reference is a range of
//! ids, so the lookup is a range on the run table's key.

use crate::RunId;

/// The characters of a printed short form: an id's first three groups
/// and the dashes between them.
pub const SHORT_LEN: usize = 18;

/// The fewest hex characters a reference may give.
pub const MIN_REFERENCE_HEX: usize = 4;

/// The short form of `run_id`, for a line.
pub fn short(run_id: RunId) -> String {
    let mut text = run_id.to_string();
    text.truncate(SHORT_LEN);
    text
}

/// [`short`] of an id already in its printed form (what a JSON answer
/// carries); a shorter text is given back whole.
pub fn short_of(printed: &str) -> &str {
    printed.get(..SHORT_LEN).unwrap_or(printed)
}

/// What a person typed to name a run: a whole id or the start of one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunRef {
    first: RunId,
    last: RunId,
}

/// A text that is not the start of a run id.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("'{0}' is not the start of a run id: give at least {MIN_REFERENCE_HEX} hex characters of one, or a whole id")]
pub struct NotARunRef(pub String);

impl RunRef {
    /// Read a reference: hex in either case, dashes anywhere or nowhere.
    pub fn parse(text: &str) -> Result<Self, NotARunRef> {
        let hex: String = text.chars().filter(|c| *c != '-').map(|c| c.to_ascii_lowercase()).collect();
        if !(MIN_REFERENCE_HEX..=32).contains(&hex.len()) || !hex.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(NotARunRef(text.to_string()));
        }
        let padded = |with: char| {
            let whole: String = hex.chars().chain(std::iter::repeat(with)).take(32).collect();
            uuid::Uuid::parse_str(&whole).expect("32 hex characters are a uuid")
        };
        Ok(Self { first: padded('0'), last: padded('f') })
    }

    /// Whether `run_id` is one this reference may mean.
    pub fn names(&self, run_id: RunId) -> bool {
        (self.first..=self.last).contains(&run_id)
    }

    /// The lowest and highest id it may mean, both included.
    pub fn bounds(&self) -> (RunId, RunId) {
        (self.first, self.last)
    }

    /// The run itself, when the reference is a whole id.
    pub fn whole(&self) -> Option<RunId> {
        (self.first == self.last).then_some(self.first)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The printer and the resolver agree: whatever is printed for a run
    /// names that run, in the short form, the whole id, or any start of
    /// four hex or more, with or without dashes, in either case.
    #[test]
    fn every_printed_form_names_its_run() {
        for run_id in [crate::new_run_id(), crate::door_fire::run_of_fire(uuid::Uuid::from_u128(7))] {
            let whole = run_id.to_string();
            let short = short(run_id);
            assert_eq!(short.len(), SHORT_LEN);
            assert_eq!(short_of(&whole), short);
            for form in [whole.clone(), short.clone(), short.replace('-', ""), short.to_uppercase(), whole[..8].to_string(), whole[..4].to_string()] {
                assert!(RunRef::parse(&form).unwrap().names(run_id), "{form} names {whole}");
            }
            assert_eq!(RunRef::parse(&whole).unwrap().whole(), Some(run_id));
            assert_eq!(RunRef::parse(&short).unwrap().whole(), None);
        }
        assert_eq!(short_of("0195"), "0195", "a text shorter than the short form is given back whole");
    }

    #[test]
    fn a_reference_is_a_range_of_ids() {
        let reference = RunRef::parse("0195a3b2-7c4d").unwrap();
        let (first, last) = reference.bounds();
        assert_eq!(first.to_string(), "0195a3b2-7c4d-0000-0000-000000000000");
        assert_eq!(last.to_string(), "0195a3b2-7c4d-ffff-ffff-ffffffffffff");
        assert!(!reference.names("0195a3b2-7c4e-0000-0000-000000000000".parse().unwrap()));
    }

    #[test]
    fn what_is_no_start_of_an_id_is_refused_by_name() {
        for bad in ["", "abc", "run-one", "0195a3b2-7c4d-7a1f-8000-0000000000000", "éééé"] {
            let e = RunRef::parse(bad).unwrap_err();
            assert!(e.to_string().contains(&format!("'{bad}'")) && e.to_string().contains("at least 4 hex"), "{e}");
        }
    }

    /// The short form tells apart two runs born back to back: the bits
    /// after the millisecond are random for each id, never a counter
    /// whose top bits two ids of one millisecond share.
    #[test]
    fn runs_born_back_to_back_have_different_short_forms() {
        let same = (0..400).filter(|_| short(crate::new_run_id()) == short(crate::new_run_id())).count();
        assert!(same <= 4, "{same} of 400 pairs shared a short form");
    }
}
