//! `weft tangle update`: bring the project's Tangle personas, skills and
//! commands up to date with the installed weft, the way `weft catalog
//! update` does for the base node catalog.
//!
//! Tangle lives in the project as ordinary files, so a project holds the
//! version that installed it. This is how it catches up: the files Tangle
//! put there are replaced, one somebody changed is saved first, and
//! everything else in those folders (a skill, an agent, a setting of the
//! person's own) is left alone (`weft_compiler::project_copies`).

use anyhow::Result;

use super::new::{
    install_tangle, installed_assistants, known_assistants, resolve_assistants, AssistantSpec, CODEX, FALLBACK,
};
use super::Ctx;

pub async fn update(ctx: Ctx, assistants: Vec<String>) -> Result<()> {
    let project = ctx.project()?;
    let root = project.root.clone();

    // With no flag, refresh what the project already has. With one, that
    // is also how Tangle is added to a project created without it.
    let chosen: Vec<&'static AssistantSpec> = if assistants.is_empty() {
        installed_assistants(&root)?
    } else {
        let chosen = resolve_assistants(&assistants)?;
        // Both live in `AGENTS.md` and `.agents/`, so a project has one.
        if chosen.iter().any(|spec| spec.dir == FALLBACK.dir)
            && installed_assistants(&root)?.iter().any(|spec| spec.dir == CODEX)
        {
            anyhow::bail!(
                "this project has Tangle for Codex, in the same AGENTS.md and .agents/ that '{}' installs, so an \
                 assistant that reads those already has it. `weft tangle update` brings it up to date",
                FALLBACK.shorthand
            );
        }
        chosen
    };

    if chosen.is_empty() {
        anyhow::bail!(
            "{} has no tangle to update; --assistant <name> installs it here\n     {}\n     \
             using something else? --assistant {} installs the persona as a plain AGENTS.md",
            root.display(),
            known_assistants(),
            FALLBACK.shorthand
        );
    }

    install_tangle(&root, &chosen)?;
    let named: Vec<&str> = chosen.iter().map(|spec| spec.dir).collect();
    println!(
        "re-synced tangle ({}) at {} from the installed weft",
        named.join(", "),
        root.display()
    );
    Ok(())
}
