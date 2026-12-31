//! What the commands that refresh weft's files in a project share
//! (`weft catalog update`, `weft tangle update`, `weft connect-lib`,
//! `weft new`): run the refresh (`weft_compiler::project_copies`) and say
//! which of the person's files were saved and which files it left that no
//! longer belong to weft.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use weft_compiler::project_copies::{ProjectCopy, Refresh, Saved, Standing};

/// Bring `copies` up to date in the project at `root`, and give back what
/// it found in weft's own folders that this weft does not ship
/// ([`Refresh::apply`]).
pub fn refresh(root: &Path, copies: &[ProjectCopy]) -> Result<Vec<PathBuf>> {
    let refresh = Refresh::prepare(root, copies)?;
    // Said before anything is replaced: whoever stops it part way still
    // knows where their files are.
    if let Some(saved) = refresh.saved() {
        println!("{}", saved_text(saved));
    }
    let unread = refresh.unread().to_vec();
    let leftovers = refresh.apply().context(
        "the refresh stopped part way. Everything it replaced that was not weft's is in the folder named \
         above, if it named one. Fix what is said here and run the same command again: it finishes the rest",
    )?;
    if !leftovers.is_empty() {
        println!("{}", leftovers_text(root, &leftovers));
    }
    if !unread.is_empty() {
        println!(
            "could not look in these folders for files that are not part of this weft, so nothing in them is listed \
             or changed:\n  {}",
            unread.join("\n  ")
        );
    }
    Ok(leftovers)
}

fn saved_text(saved: &Saved) -> String {
    let folder = saved.folder.display();
    let why = |standing: &Standing| match standing {
        Standing::BeforeRecord => {
            "weft had not yet noted which files it wrote here, so it saved every file of its own that differs from \
             what it ships now, edited by somebody or not. From the next update on, it saves only the edited ones."
        }
        Standing::Recorded => "These were edited since weft wrote them, or were never weft's.",
        Standing::New => "Some stood where weft now puts files it had not installed here before.",
    };
    let why = match saved.standings.iter().collect::<Vec<_>>()[..] {
        [Standing::New] => "These stood where weft now puts files it had not installed here before.".to_string(),
        ref several => several.iter().map(|standing| why(standing)).collect::<Vec<_>>().join(" "),
    };
    let line = |file: &PathBuf| match saved.taken_out.contains(file) {
        true => format!("  {} (taken out: weft no longer ships it)", file.display()),
        false => format!("  {}", file.display()),
    };
    format!(
        "saved under {folder}/ before weft's own version takes their place:\n{}\n{why} Put back what you still \
         want from there, then delete that folder.",
        saved.files.iter().map(line).collect::<Vec<_>>().join("\n"),
    )
}

fn leftovers_text(root: &Path, leftovers: &[PathBuf]) -> String {
    let named = leftovers.iter().map(|path| match root.join(path).is_dir() {
        true => format!("  {}/", path.display()),
        false => format!("  {}", path.display()),
    });
    format!(
        "left where they are, and not part of this weft:\n{}\nIf nobody added one of these, it came with an older \
         weft, and you can delete it.",
        named.collect::<Vec<_>>().join("\n"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_was_saved_names_every_file_and_the_folder() {
        let mut saved = Saved {
            folder: ".weft/replaced/2026-01-02T03-04-05".into(),
            files: vec!["CLAUDE.md".into(), ".claude/settings.json".into(), "gone.md".into()],
            taken_out: [PathBuf::from("gone.md")].into(),
            standings: [Standing::Recorded].into(),
        };
        let text = saved_text(&saved);
        for part in [".weft/replaced/2026-01-02T03-04-05/", "\n  CLAUDE.md\n", "\n  .claude/settings.json\n", "\n  gone.md (taken out", "edited since weft wrote them"] {
            assert!(text.contains(part), "{part:?} in {text}");
        }
        saved.standings = [Standing::BeforeRecord].into();
        assert!(saved_text(&saved).contains("edited by somebody or not"));
        saved.standings = [Standing::New].into();
        assert!(saved_text(&saved).contains("it had not installed here before"));
    }

    #[test]
    fn a_leftover_folder_reads_as_one() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join("nodes/base_catalog/old")).unwrap();
        let text = leftovers_text(root.path(), &["nodes/base_catalog/old".into(), "nodes/base_catalog/x.rs".into()]);
        assert!(text.contains("\n  nodes/base_catalog/old/\n  nodes/base_catalog/x.rs\n"), "{text}");
    }
}
