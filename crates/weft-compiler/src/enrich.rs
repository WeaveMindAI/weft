//! Post-compilation enrichment. Given a parsed ProjectDefinition and
//! a `MetadataCatalog`, populate each NodeDefinition's inputs/outputs/features
//! from the catalog, materialize config-derived ports, merge
//! weft-declared custom ports for nodes with
//! canAddInputPorts/canAddOutputPorts, and validate that every
//! referenced node type exists.
//!
//! Two node-types are built-in (not catalog): `LoopIn` / `LoopOut`, a
//! loop's boundaries. Their ports are written by the compiler's lowering
//! (`push_loop_boundaries` in `weft_compiler.rs`), never by enrich: enrich
//! does not consult the catalog for them (it `continue`s past these node
//! types), and only resolves the type variables the two share, per place.
//! A group is no node: what enrich does for its ports (cast the literals
//! written on them) it does on the group itself.

use weft_core::run::skip::{SHOULD_FLOW_PORT, SHOULD_NOT_FLOW_PORT};
use weft_core::node::{derive_config_ports, materialize_auto_type_vars, MetadataCatalog, Widget, AUTO_TYPE_VAR};
use weft_core::project::{InputDefinition, PortDefinition, ProjectDefinition, Span};
use weft_core::node::Accepts;
use weft_core::storage::fit::OutputShape;
use weft_core::weft_type::WeftType;

/// One enrich failure carrying the SOURCE SPAN of the offending node, so a
/// diagnostic consumer (the editor's squiggles, the CLI's error lines) points
/// at the exact line instead of a span-less blob. The span is the node's
/// header (`header_span_or_default`); `Span::default()` only for the rare
/// project-level error with no node to blame.
pub struct EnrichError {
    /// The diagnostic code: `enrich` for a node whose ports could not be
    /// worked out, or the specific code of a check enrich owns (a
    /// metadata wire's, `crate::metadata`).
    pub code: &'static str,
    pub span: Span,
    pub message: String,
    /// The file the span's coordinates live in, when the offending node
    /// came from a full-mode `@include` (same rule as
    /// `NodeDefinition::source_file`). None = the compiled source.
    pub file: Option<String>,
    /// The nodes and groups the error is about, by id
    /// (`Diagnostic::subjects`): the node being enriched, or both ends of
    /// a wire; empty only for a fault of the catalog itself, which no cut
    /// can step around.
    pub subjects: Vec<String>,
}

impl EnrichError {
    /// The finding this error is, for a caller that reports diagnostics.
    pub fn diagnostic(&self) -> crate::Diagnostic {
        crate::Diagnostic::at(self.span, crate::Severity::Error, self.code, self.message.clone())
            .in_file(self.file.as_deref())
            .about(self.subjects.iter().cloned())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PortDirection {
    Input,
    Output,
}

impl PortDirection {
    fn side(self) -> weft_core::weft_type::PortSide {
        match self {
            PortDirection::Input => weft_core::weft_type::PortSide::Input,
            PortDirection::Output => weft_core::weft_type::PortSide::Output,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Input => "input",
            Self::Output => "output",
        }
    }
}

/// Move every constant written for an input port out of `config` into
/// `port_literals`, now that the full input list is known (catalog
/// ports, the ports the config list derives, and the ports the source
/// created). After this pass a constant has ONE home whichever
/// spelling wrote it: every config key that names an input port moves to
/// `port_literals` (the engine delivers it as a pulse on the port, the
/// editor edits it there), and `config` keeps only what is not a port
/// (the `_`-reserved keys, a loop's knobs, and on a node that takes no
/// custom inputs the undeclared keys validate reports).
fn normalize_port_literals(node: &mut weft_core::project::NodeDefinition) {
    let Some(cfg) = node.config.as_object_mut() else { return };
    let moved: Vec<String> = node
        .inputs
        .iter()
        .filter(|input| cfg.contains_key(&input.name))
        .map(|input| input.name.clone())
        .collect();
    for name in moved {
        if let Some(value) = cfg.remove(&name) {
            node.port_literals.insert(name.clone(), value);
        }
        if let Some(span) = node.config_spans.remove(&name) {
            node.port_literal_spans.insert(name, span);
        }
    }
}

/// The wire-port core the input and output merges share. The two
/// directions genuinely need distinct instance types (an input carries
/// accepted drivers + editor surface, an output is a bare wire port), but both
/// hold one [`PortDefinition`], and the source-vs-catalog merge is one
/// rule over that struct's fields; this hands the merge that struct so
/// a new port field never needs a second accessor list.
/// The program's `?` rides along: on an input it is `optional`, on an
/// output it means nothing.
trait AsPort: Clone {
    fn port(&self) -> &PortDefinition;
    fn port_mut(&mut self) -> &mut PortDefinition;
    fn optional(&self) -> bool;
    fn set_optional(&mut self, optional: bool);
}

impl AsPort for InputDefinition {
    fn port(&self) -> &PortDefinition { &self.port }
    fn port_mut(&mut self) -> &mut PortDefinition { &mut self.port }
    fn optional(&self) -> bool { self.optional }
    fn set_optional(&mut self, optional: bool) { self.optional = optional; }
}

impl AsPort for PortDefinition {
    fn port(&self) -> &PortDefinition { self }
    fn port_mut(&mut self) -> &mut PortDefinition { self }
    fn optional(&self) -> bool { false }
    fn set_optional(&mut self, _: bool) {}
}

/// Whether a type the source declares on a catalog port may replace the
/// catalog's: `Err` says why not. An input narrows to anything that fits
/// in the catalog's type; an output is the node's contract, so it takes
/// another type only where the node lets the program say what it holds
/// (a narrowable output, within its bound) or a type variable is pinned.
type DeclarationFits<'a> = &'a dyn Fn(&PortDefinition, &WeftType) -> Result<(), String>;

#[allow(clippy::too_many_arguments)]
fn merge_ports<T: AsPort>(
    catalog_ports: &[T],
    weft_ports: &[T],
    can_add: bool,
    fits: DeclarationFits<'_>,
    node_id: &str,
    span: Span,
    file: Option<&str>,
    direction: PortDirection,
    errors: &mut Vec<EnrichError>,
) -> Vec<T> {
    use std::collections::HashMap;

    let catalog_by_name: HashMap<&str, &T> = catalog_ports
        .iter()
        .map(|p| (p.port().name.as_str(), p))
        .collect();

    let mut result: Vec<T> = catalog_ports
        .iter()
        .map(|cp| {
            let Some(wp) = weft_ports.iter().find(|w| w.port().name == cp.port().name) else {
                return cp.clone();
            };
            let (cp_port, wp_port) = (cp.port(), wp.port());
            let mut merged = cp.clone();
            merged.port_mut().required = wp_port.required;
            merged.set_optional(wp.optional());
            // The catalog clone has no declared stamp; the header DOES
            // declare this port, so the editor's round-trip needs the
            // authored spelling carried onto the merged result.
            merged.port_mut().declared_type = wp_port.declared_type.clone();
            // A port the header names with no type keeps the catalog's.
            if !wp_port.is_untyped(direction.side()) {
                match fits(cp_port, &wp_port.port_type) {
                    Ok(()) => merged.port_mut().port_type = wp_port.port_type.clone(),
                    Err(why) => errors.push(EnrichError {
                        code: "enrich",
                        span,
                        file: file.map(str::to_string),
                        subjects: vec![node_id.to_string()],
                        message: format!(
                            "node '{}': {} port '{}' is declared {}, {why}",
                            node_id,
                            direction.as_str(),
                            cp_port.name,
                            wp_port.port_type,
                        ),
                    }),
                }
            }
            merged
        })
        .collect();

    for wp in weft_ports {
        if catalog_by_name.contains_key(wp.port().name.as_str()) {
            continue;
        }
        if !can_add {
            // The user wrote a port in source that this node type does
            // not accept in this direction. Dropping it silently makes
            // it vanish from the materialized node (edges wired to it
            // later surface as a confusing unknown-port error, and an
            // unwired one disappears with no signal). Fail loud instead.
            // Not gated by EnrichPolicy: that only forgives unknown node
            // TYPES; a known type rejecting an authored port is a hard
            // authoring error in every mode.
            errors.push(EnrichError { code: "enrich", span, file: file.map(str::to_string), subjects: vec![node_id.to_string()], message: format!(
                "node '{}': declares custom {} port '{}' but node type does not support custom {} ports",
                node_id,
                direction.as_str(),
                wp.port().name,
                direction.as_str(),
            )});
            continue;
        }
        result.push(wp.clone());
    }

    result
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnrichPolicy {
    Strict,
    Lenient,
}

/// The message for a type the catalog does not serve: the catalog's own
/// sentence when it saw the node (not ready yet, or failed to load),
/// otherwise unknown.
pub fn unknown_type_message(catalog: &dyn MetadataCatalog, node_type: &str) -> String {
    catalog
        .unavailable(node_type)
        .unwrap_or_else(|| format!("unknown node type: '{node_type}'"))
}

/// The two gate ports, which sit on EVERY node: the port that says
/// whether it runs at all, and the same gate read the other way round.
/// Unwired, `_should_flow`'s `true` default fills it and nothing
/// changes; wired, a `false` or a closure skips the node.
///
/// They sit with the catalog ports because the node type owns them, not
/// the node in the program, and the node body never sees them (the input bag drops
/// them: the language's decision, not the node's data).
///
/// One port each rather than one port with a flag: a wire names the
/// port it lands on, which is what makes the polarity visible in source
/// and in the graph. A node uses ONE of them; wiring both is refused by
/// validate.
fn gate_inputs() -> [InputDefinition; 2] {
    [
        InputDefinition {
            port: PortDefinition {
                name: SHOULD_FLOW_PORT.to_string(),
                // Its OWN type variable, never the node's `T`: a join whose
                // branches carry Strings must not also force its permission
                // to be a String.
                port_type: WeftType::port_var(weft_core::weft_type::PortSide::Input, SHOULD_FLOW_PORT),
                // Optional: unwired and unset, the node runs. The skip rule
                // reads this port itself, so a closure on it does not need
                // the required-input rule to bite.
                required: false,
                description: Some(
                    "Whether this node runs. A `false` value or a closed input skips it, \
                     and everything downstream closes in turn."
                        .to_string(),
                ),
                synthesized_from_carry: false,
                declared_type: None,
            },
            // Both, and never switchable: `_should_flow` is the
            // language's gate, and validate types its constant itself.
            accepts: Accepts::both(),
            // The skip rules read the gate themselves (rule 0); a closure
            // on it is never the required-input rule's to act on.
            optional: true,
            passes_through: false,
            widget: None,
            default: None,
            label: None,
            placeholder: None,
            from_spec: true,
            requires_scopes: None,
            requires_values: None,
            keeps_blank: false,
        },
        InputDefinition {
            port: PortDefinition {
                name: SHOULD_NOT_FLOW_PORT.to_string(),
                port_type: WeftType::port_var(weft_core::weft_type::PortSide::Input, SHOULD_NOT_FLOW_PORT),
                required: false,
                description: Some(
                    "Whether this node runs, read the other way round. A value here skips \
                     it; a CLOSED input (the thing never happened) is what runs it."
                        .to_string(),
                ),
                synthesized_from_carry: false,
                declared_type: None,
            },
            accepts: Accepts::both(),
            optional: true,
            passes_through: false,
            widget: None,
            default: None,
            label: None,
            placeholder: None,
            from_spec: true,
            requires_scopes: None,
            requires_values: None,
            keeps_blank: false,
        },
    ]
}

/// Enrich, returning every failure with the SOURCE SPAN of the offending node
/// (empty vec = clean), so each error squiggles its own line. Every
/// pipeline in `crate` (the editor's parse, the strict compile, the build's
/// `compile_program`) enriches through this.
pub fn enrich_collecting(
    project: &mut ProjectDefinition,
    catalog: &dyn MetadataCatalog,
    policy: EnrichPolicy,
) -> Vec<EnrichError> {
    // Metadata wires first: each writes its value into the input it
    // points at and leaves the program's wires, so everything below sees
    // a written literal there and no wire (`crate::metadata`).
    let mut errors: Vec<EnrichError> = crate::metadata::resolve(project, catalog);
    // One [reserved-node-type] error per offending TYPE, not per node:
    // boundary types appear on two nodes per loop, and a project full
    // of loops would otherwise report the same corrupt catalog entry
    // 2xN times.
    let mut reported_reserved: std::collections::HashSet<String> =
        std::collections::HashSet::new();
    // Where each wire LANDS, per target node: the port it feeds and the
    // source line it was written on. Read while the node loop holds
    // `project.nodes` mutably, so it is collected up front.
    let incoming_wires = incoming_wires_by_node(project);
    // The nodes whose type types the inputs a program adds, by node id.
    let mut added_inputs: std::collections::HashMap<String, AddedInputs> = std::collections::HashMap::new();

    for node in project.nodes.iter_mut() {
        // An opaque `@include` node (interface parse only): its file's
        // body is not in the graph, so the parser recorded which node
        // types are in there and this settles what they MEAN against the
        // catalog. Without it the editor reads an include as an empty box
        // and hides the Activate button on a project whose only trigger
        // is inside one. The include node itself gets neither
        // `requiresInfra` nor `is_trigger`: those drive real per-node
        // work (a provisioned infra slot, a trigger's mount URL) and the
        // alias is not the node that does it.
        if let Some(contents) = &mut node.include_contents {
            for node_type in &contents.node_types {
                let Some(meta) = catalog.lookup(node_type) else { continue };
                contents.requires_infra |= meta.requires_infra;
                contents.has_trigger |= meta.features.is_trigger;
            }
            // The gate ports too, or the editor underlines
            // `f._should_flow = x` on an include that the real build
            // accepts: this interface parse is the only enrichment the
            // include node gets, and structural validation runs on it.
            let gates: Vec<InputDefinition> = gate_inputs()
                .into_iter()
                .filter(|gate| !node.inputs.iter().any(|p| p.name == gate.name))
                .collect();
            node.inputs.extend(gates);
            // And a value written for one of its ports (`keep.n = 7`)
            // gets the one home every port constant has, so the editor
            // shows and edits it like any node's. The build, which
            // inlines the file, lands the same line on the call site's
            // port.
            normalize_port_literals(node);
            continue;
        }

        // Built-in boundary node-types. Their ports are written by the
        // compiler's loop lowering (LoopIn / LoopOut); enrich does not
        // consult the catalog for them. A catalog entry that masquerades
        // as one of these built-in names is rejected loud as a corrupt
        // catalog: letting a catalog impl shadow the runtime built-in
        // would silently break loop boundaries.
        if weft_core::project::boundary_types::is_boundary(&node.node_type) {
            if catalog.lookup(&node.node_type).is_some()
                && reported_reserved.insert(node.node_type.clone())
            {
                errors.push(EnrichError { code: "enrich", span: node.header_span_or_default(), file: node.source_file.clone(), subjects: Vec::new(), message: format!(
                    "[reserved-node-type] catalog declares '{}' but that name is a built-in language type; rename the catalog node",
                    node.node_type,
                )});
            }
            continue;
        }

        // A catalog claiming any other type name weft owns is also a
        // corrupt catalog (e.g. an entry literally named 'Group' or
        // 'Loop'). `own_types` is the single source of truth for this
        // check.
        if weft_core::project::own_types::is_own(&node.node_type) {
            if catalog.lookup(&node.node_type).is_some()
                && reported_reserved.insert(node.node_type.clone())
            {
                errors.push(EnrichError { code: "enrich", span: node.header_span_or_default(), file: node.source_file.clone(), subjects: Vec::new(), message: format!(
                    "[reserved-node-type] catalog declares '{}' but that name is a reserved language keyword",
                    node.node_type,
                )});
            }
            continue;
        }

        let Some(meta) = catalog.lookup(&node.node_type) else {
            // A node with an include path that reaches here is the
            // placeholder an included file that does not compile leaves
            // behind (`broken_include`): that file's own errors say what is
            // wrong, and its type was never a catalog name.
            if policy == EnrichPolicy::Strict && node.include_path.is_none() {
                errors.push(EnrichError {
                    code: "enrich",
                    span: node.header_span_or_default(),
                    file: node.source_file.clone(),
                    subjects: vec![node.id.clone()],
                    message: unknown_type_message(catalog, &node.node_type),
                });
            }
            continue;
        };

        // The offending node's header span, so a port error squiggles its line.
        let node_span = node.header_span_or_default();
        let weft_inputs = std::mem::take(&mut node.inputs);
        let weft_outputs = std::mem::take(&mut node.outputs);

        let catalog_inputs: Vec<InputDefinition> = meta
            .inputs
            .iter()
            .map(|spec| InputDefinition {
                port: PortDefinition {
                    name: spec.name.clone(),
                    port_type: spec.input_type.clone(),
                    required: spec.required,
                    description: spec.description.clone(),
                    synthesized_from_carry: false,
                    declared_type: None,
                },
                accepts: spec.effective_accepts(meta.is_compiler_read(&spec.name)),
                // Optional in the metadata is required once wired, until
                // the program writes otherwise.
                optional: false,
                passes_through: false,
                // The DECLARED widget only; the type-derived default is
                // stamped after TypeVar resolution (see the final pass),
                // so a `T` input resolved to Image gets a file picker.
                widget: spec.widget.clone(),
                default: spec.default.clone(),
                label: spec.label.clone(),
                placeholder: spec.placeholder.clone(),
                from_spec: true,
                requires_scopes: spec.requires_scopes.clone(),
                requires_values: spec.requires_values.clone(),
                keeps_blank: spec.keeps_blank,
            })
            .collect();
        let mut catalog_outputs: Vec<PortDefinition> = meta
            .outputs
            .iter()
            .map(|p| PortDefinition {
                name: p.name.clone(),
                port_type: p.port_type.clone(),
                required: true,
                description: p.description.clone(),
                synthesized_from_carry: false,
                declared_type: None,
            })
            .collect();

        // The ports of a node that derives them from its own config (a form's
        // `fields`, a switch's `cases`). Fold them into the catalog port set
        // BEFORE merging the source-declared ports, so they count as known
        // ports: a header that re-declares a derived port (the graph editor
        // never writes these, but a hand-authored `.weft` may) merges cleanly
        // IF it matches by name + type, and a header port that does NOT match a
        // derived (or catalog) port is the genuine "custom port on a node that
        // forbids them" error. Declaring them is always OPTIONAL: omitting the
        // header is the normal case.
        let mut catalog_inputs = catalog_inputs;
        if let Some(ports_from_config) = &meta.ports_from_config {
            let (derived_inputs, derived_outputs) =
                derive_config_ports(node.written_value(&ports_from_config.field), ports_from_config);
            catalog_inputs.extend(derived_inputs);
            catalog_outputs.extend(derived_outputs);
        }

        catalog_inputs.extend(gate_inputs());

        // A node taking a connection (an access node, or one checking its
        // callers, whose recipe follows its `auth`): stamp the service
        // name onto its `access` widget, so the runtime bag and the
        // editor read it off the node. The permissions are NOT
        // materialized as an input: they are ticked once at connect time
        // and live on the stored connection, never in source. The stamp
        // itself is `AccessSpec::stamp_onto`, the one definition the
        // compact wiring view shares.
        let connection = crate::connection_field::resolve(meta, node, node_span, &mut errors);
        if let Some(field) = &connection {
            for input in catalog_inputs.iter_mut().filter(|i| i.name == field.input) {
                if let Some(widget) = &mut input.widget {
                    field.spec.stamp_onto(widget);
                }
            }
        }

        // A header PORT declaration naming a compiler-read input is a
        // collision, not a merge: the compiler reads that value to build
        // the node, so "I declared it as a port" can only mean the user
        // expects to wire it, which it never takes. Every input name is
        // in ONE namespace, so this is the whole collision rule.
        for wp in &weft_inputs {
            if catalog_inputs.iter().any(|cp| cp.name == wp.name) && meta.is_compiler_read(&wp.name) {
                errors.push(EnrichError { code: "enrich", span: node_span, file: node.source_file.clone(), subjects: vec![node.id.clone()], message: format!(
                    "node '{}': input '{}' of node type {} is read by the compiler to build \
                     the node; it takes an inline value only and cannot be declared as a \
                     port. Write it in the config braces instead",
                    node.id, wp.name, node.node_type,
                )});
            }
        }

        // Ports this node's own config CREATES: a key that names no
        // declared port, on a node type that accepts custom inputs. They
        // join the source-declared ports, since that is exactly what they
        // are: a port the author wrote, in the other form. On a node type
        // that does NOT accept custom inputs nothing is created and
        // validate reports the key (`undeclared-port-no-custom`), which
        // knows how to say it with the key's own span.
        let mut weft_inputs = weft_inputs;
        if meta.features.can_add_input_ports {
            weft_inputs.extend(created_input_ports(
                node,
                &catalog_inputs,
                &weft_inputs,
                &catalog_outputs,
                &weft_outputs,
                &meta.features,
                incoming_wires.get(node.id.as_str()).map(Vec::as_slice).unwrap_or(&[]),
                &mut errors,
            ));
        }
        // A `?` on a key that creates no port would silently mean nothing,
        // so it is refused where it cannot apply.
        for key in &node.optional_ports {
            if !weft_inputs.iter().any(|p| p.name == *key) {
                errors.push(EnrichError { code: "enrich", span: node_span, file: node.source_file.clone(), subjects: vec![node.id.clone()], message: format!(
                    "node '{}': '{}?' marks a port optional, but '{}' is not a port this node \
                     creates. Declare optionality on the port itself (`{}?: Type`) instead",
                    node.id, key, key, key,
                )});
            }
        }

        // A program may make an input its node calls optional required
        // (`x: T`) or optional even when wired (`x?: T`), but never make a
        // required one optional: the node's code is written to need it.
        for wp in &weft_inputs {
            if !wp.required && catalog_inputs.iter().any(|cp| cp.name == wp.name && cp.required) {
                errors.push(EnrichError { code: "enrich", span: node_span, file: node.source_file.clone(), subjects: vec![node.id.clone()], message: format!(
                    "node '{}': input '{}' of node type {} is required, and its code needs it: \
                     declare it `{}: {}` without `?`, or drop it from the node's inputs",
                    node.id, wp.name, node.node_type, wp.name, wp.port_type,
                )});
            }
        }

        // SYNC: input_fits <-> packages/weft-graph/src/webview/lib/projection/header-ports.ts declarationRule
        let input_fits = |catalog: &PortDefinition, declared: &WeftType| {
            if WeftType::is_compatible(declared, &catalog.port_type) {
                Ok(())
            } else {
                Err(format!("which does not fit in its type {}", catalog.port_type))
            }
        };
        let inputs = merge_ports(
            &catalog_inputs,
            &weft_inputs,
            meta.features.can_add_input_ports,
            &input_fits,
            &node.id,
            node_span,
            node.source_file.as_deref(),
            PortDirection::Input,
            &mut errors,
        );
        // Every node has an `_error` output the language gave it and
        // the runtime fills; a source port of that name would read as
        // the author's own value on it. The declared port is dropped
        // before the merge so this is the one error it earns, not this
        // plus a type mismatch against the catalog's.
        let mut weft_outputs = weft_outputs;
        let port = weft_core::node::ERROR_PORT;
        if weft_outputs.iter().any(|p| p.name == port) {
            weft_outputs.retain(|p| p.name != port);
            errors.push(EnrichError { code: "enrich", span: node_span, file: node.source_file.clone(), subjects: vec![node.id.clone()], message: format!(
                "node '{}': '{port}' is the output every node already has for its failures \
                 (wire it to handle them); remove '{port}' from the node's outputs, or give \
                 your own port another name",
                node.id,
            )});
        }
        // A node that pairs its added ports makes the output of each input
        // the program adds, and an added output the header names with no
        // type takes the node's type for it, as a created input takes
        // `customInputType`. A name its own ports already use is no added
        // input's output; validate refuses it (`unpaired-port`).
        if meta.features.pairs_added_ports {
            for input in &weft_inputs {
                let taken = catalog_inputs.iter().any(|p| p.name == input.name)
                    || catalog_outputs.iter().any(|p| p.name == input.name)
                    || weft_outputs.iter().any(|p| p.name == input.name);
                if !taken {
                    weft_outputs.push(PortDefinition {
                        name: input.name.clone(),
                        port_type: WeftType::port_var(weft_core::weft_type::PortSide::Output, &input.name),
                        required: true,
                        description: None,
                        synthesized_from_carry: false,
                        declared_type: None,
                    });
                }
            }
        }
        if let Some(custom) = &meta.features.custom_output_type {
            for output in weft_outputs.iter_mut() {
                if !catalog_outputs.iter().any(|p| p.name == output.name) && output.is_untyped(weft_core::weft_type::PortSide::Output) {
                    output.port_type = custom.clone();
                }
            }
        }
        let output_fits = |catalog: &PortDefinition, declared: &WeftType| {
            meta.output_declaration_fits(&catalog.name, &catalog.port_type, declared).map(drop)
        };
        let outputs = merge_ports(
            &catalog_outputs,
            &weft_outputs,
            meta.features.can_add_output_ports,
            &output_fits,
            &node.id,
            node_span,
            node.source_file.as_deref(),
            PortDirection::Output,
            &mut errors,
        );

        node.inputs = inputs;
        node.outputs = outputs;
        // What weft does with each output beside sending it as it is:
        // stored whole where the header says `File`, or cut the way the
        // node type says. A declaration refused above stores nothing.
        node.output_shapes = node
            .outputs
            .iter()
            .filter_map(|output| {
                let shape = match catalog_outputs.iter().find(|p| p.name == output.name) {
                    Some(catalog) => {
                        let declared = weft_outputs
                            .iter()
                            .find(|p| p.name == output.name && !p.is_untyped(weft_core::weft_type::PortSide::Output));
                        meta.output_shape(&output.name, &catalog.port_type, declared.map(|p| &p.port_type))
                    }
                    None => meta.added_output_shape(&output.port_type),
                };
                shape.map(|shape| (output.name.clone(), shape))
            })
            .collect();
        node.file_declarations = meta.file_declarations(node.outputs.iter().map(|output| {
            match catalog_outputs.iter().find(|p| p.name == output.name) {
                Some(catalog) => (output.name.as_str(), &catalog.port_type, &output.port_type, false),
                None => (output.name.as_str(), &output.port_type, &output.port_type, true),
            }
        }));
        // The node's bounds: its type's, then the ones the program wrote
        // after the type name (`KeepFile[T: Image]`), which hold on top.
        // A written one must bound a variable the node's ports use, which
        // only now, with the type's own ports in, can be asked.
        let written_params = std::mem::take(&mut node.type_params);
        let mut used = std::collections::BTreeSet::new();
        for ty in node.inputs.iter().map(|p| &p.port_type).chain(node.outputs.iter().map(|p| &p.port_type)) {
            ty.collect_type_vars(&mut used);
        }
        if let Err(why) = weft_core::weft_type::TypeParam::check_used(&written_params, &used) {
            errors.push(EnrichError { code: "enrich", span: node_span, file: node.source_file.clone(), subjects: vec![node.id.clone()], message: format!("node '{}': {why}", node.id) });
        }
        node.type_params = meta.type_param_list();
        node.type_params.extend(written_params);
        // Each list is acyclic on its own; together they may not be
        // (the type bounds `T` by `T2`, the program `T2` by `T`).
        if let Err(why) = weft_core::weft_type::TypeParam::check_cycles(&node.type_params) {
            errors.push(EnrichError { code: "enrich", span: node_span, file: node.source_file.clone(), subjects: vec![node.id.clone()], message: format!("node '{}': {why}", node.id) });
        }
        // A declared port that narrows a catalog typevar narrows it
        // EVERYWHERE on this node: `Wait(value: String)` pins the `T`
        // that `value` carries in and out, so the pass-through output
        // is String too. Without this the input alone narrows and the
        // output stays `T`, which the validator then reports as an
        // unresolvable typevar on a program that named the type.
        //
        // Two ports of the same var narrowed to different types is a
        // contradiction the merge cannot see (each declaration is only
        // ever compared against the catalog's `T`, and everything is
        // compatible with an unresolved type), so it is refused here,
        // naming both: silently keeping the first would give the node a
        // contract it never had.
        let mut narrowings: Vec<(String, WeftType)> = Vec::new();
        for cp in &catalog_inputs {
            if let Some(merged) = node.inputs.iter().find(|p| p.name == cp.name) {
                collect_type_var_bindings(&cp.port_type, &merged.port_type, &mut narrowings);
            }
        }
        for cp in &catalog_outputs {
            if let Some(merged) = node.outputs.iter().find(|p| p.name == cp.name) {
                collect_type_var_bindings(&cp.port_type, &merged.port_type, &mut narrowings);
            }
        }
        let mut settled: Vec<(String, WeftType)> = Vec::new();
        for (var, concrete) in narrowings {
            match settled.iter().find(|(v, _)| *v == var) {
                Some((_, first)) if *first != concrete => {
                    errors.push(EnrichError { code: "enrich", span: node_span, file: node.source_file.clone(), subjects: vec![node.id.clone()], message: format!(
                        "node '{}': the declared ports pin type '{var}' to two different types \
                         ({first} and {concrete}); every port that carries '{var}' on one node \
                         has to name the same type",
                        node.id,
                    )});
                }
                Some(_) => {}
                None => settled.push((var, concrete)),
            }
        }
        // What the node type makes of the inputs the program adds: read
        // before the declared types go in, held at every place once the
        // wires are in too (`resolve_type_vars`).
        let mut added = meta
            .features
            .custom_input_type
            .as_ref()
            .and_then(|takes| AddedInputs::of(takes, node, &catalog_inputs, &catalog_outputs));
        for (var, concrete) in &settled {
            substitute_type_var_on(node, var, concrete);
            if let Some(added) = &mut added {
                added.takes.substitute_var(var, concrete);
            }
        }
        if let Some(added) = added {
            added_inputs.insert(node.id.clone(), added);
        }
        // The instance's own `@require_one_of` groups were lowered from
        // source onto `node.features` before enrich; the catalog's
        // features replace everything else but must not wipe them
        // (they once did, and every `@require_one_of` on a catalog-typed
        // node silently vanished). A group the catalog itself declares
        // stays too.
        let own_one_of = std::mem::take(&mut node.features.one_of_required);
        node.features = meta.features.clone();
        // On the node, so a rule of a node it is wired into reads them
        // off the program (`weft_core::node::ValueList::Wired`).
        node.lists = meta.lists.clone();
        // A group the catalog declares and the author repeats at the
        // call site is ONE constraint; appending both would report one
        // unsatisfied node twice at the same span.
        for group in own_one_of {
            if !node.features.one_of_required.contains(&group) {
                node.features.one_of_required.push(group);
            }
        }
        // A member of a one-of group is decided by its group: the node
        // skips when every member closed, not when one wired member did.
        // A member the program wrote required stays required.
        for input in node.inputs.iter_mut() {
            if !input.required && node.features.one_of_required.iter().any(|g| g.contains(&input.name)) {
                input.optional = true;
            }
        }
        node.requires_infra = meta.requires_infra;
        node.images = meta.images.clone();
        node.fires_with = meta.fires_with.clone();
        node.baked_outputs = meta.outputs.iter().filter(|o| o.baked).map(|o| o.name.clone()).collect();
        // A node that hands out a connection to something it runs
        // itself carries that service's recipe from here on. Resolved
        // now, against the WHOLE catalog, because the built worker
        // ships only the node types this project uses and so usually
        // does not include the service's own access node.
        if let Some(service) = &meta.publishes {
            match weft_core::access::spec::published_recipe(catalog.all(), &node.id, service) {
                Ok(spec) => node.published_service = Some(spec.clone()),
                Err(message) => errors.push(EnrichError {
                    code: "enrich",
                    span: node_span,
                    file: node.source_file.clone(),
                    subjects: vec![node.id.clone()],
                    message,
                }),
            }
        }
        normalize_port_literals(node);
        // A node's connection is picked on each install, never written in
        // the source (`weft_core::picks`): a field neither wired nor
        // `@instance_filled` is marked picked on the install, and a
        // connection written there (an instance's fallback included) is
        // the old way, refused naming the fix, since its id means nothing
        // on any other install. A node checking no caller takes none.
        if let Some(input) = connection.as_ref().and_then(|field| meta.inputs.iter().find(|i| i.name == field.input)) {
            let wired = incoming_wires
                .get(&node.id)
                .is_some_and(|wires| wires.iter().any(|w| w.target_port == input.name));
            match node.port_literals.get(&input.name) {
                None if !wired => {
                    node.port_literals.insert(input.name.clone(), weft_core::picks::install_picked_literal());
                }
                // With no connection, a node checking its callers would
                // check nobody: every instance has to bring one.
                Some(value)
                    if meta.features.checks_callers
                        && weft_core::instance::as_instance_filled(value).is_some_and(|filled| filled.may_stay_empty) =>
                {
                    let span = node.written_span(&input.name).map(|s| s.span).unwrap_or(node_span);
                    errors.push(EnrichError {
                        code: "enrich",
                        span,
                        file: node.source_file.clone(),
                        subjects: vec![node.id.clone()],
                        message: format!(
                            "'{id}.{field}' checks its callers against the instance's connection, so an instance \
                             cannot leave it empty (with none it would check nobody); write `@instance_filled` alone",
                            id = node.id,
                            field = input.name,
                        ),
                    });
                }
                // An instance's fallback is a connection written in the
                // source too, with the same id that means nothing elsewhere.
                Some(value)
                    if weft_core::instance::as_instance_filled(value).is_some_and(|filled| filled.fallback.is_some()) =>
                {
                    let span = node.written_span(&input.name).map(|s| s.span).unwrap_or(node_span);
                    errors.push(EnrichError {
                        code: "enrich",
                        span,
                        file: node.source_file.clone(),
                        subjects: vec![node.id.clone()],
                        message: format!(
                            "'{id}.{field}' falls back to a connection written in the source. That was the \
                             old way: a connection lives in one install, so its id means nothing on any \
                             other. Write `@instance_filled` alone, and an instance that connected none is refused, \
                             naming the field; or `@instance_filled(null)`, and the node skips for it. See {doc}",
                            id = node.id,
                            field = input.name,
                            doc = weft_core::picks::PICKS_DOC,
                        ),
                    });
                }
                Some(value) if !weft_core::picks::fills_later(value) => {
                    let span = node.written_span(&input.name).map(|s| s.span).unwrap_or(node_span);
                    errors.push(EnrichError {
                        code: "enrich",
                        span,
                        file: node.source_file.clone(),
                        subjects: vec![node.id.clone()],
                        message: format!(
                            "'{id}.{field}' holds a connection written in the source. That was the old way \
                             of connecting a node: a connection lives in one install, so its id means \
                             nothing on any other. Erase this line and connect again with `weft connect \
                             {id}` (or the node's Connect button); the pick is kept by the install. \
                             See {doc}",
                            id = node.id,
                            field = input.name,
                            doc = weft_core::picks::PICKS_DOC,
                        ),
                    });
                }
                _ => {}
            }
        }
        // A node with an `@instance_filled` field carries what checking an
        // instance's value needs (its rules): the instance door has only
        // the program to read them from. A connection field filled after
        // the build, by an instance or picked on the install, carries what
        // its connect page needs (the service's recipe), for the same
        // reason: the instance door and the program connections door read
        // it off the program.
        let filled: Vec<String> = weft_core::instance::instance_filled_fields(node).map(|(field, _)| field.to_string()).collect();
        node.instance_rules = (!filled.is_empty()).then(|| weft_core::project::InstanceRules {
            rules: crate::validate::node_rules(meta, node),
            custom: weft_core::rules::CustomPorts::of(node, meta),
        });
        node.connection_service = match connection {
            Some(field)
                if filled.contains(&field.input)
                    || node.port_literals.get(&field.input).is_some_and(weft_core::picks::is_install_picked) =>
            {
                Some(field.spec)
            }
            _ => None,
        };
    }

    // Type resolution runs whatever the merge found: it is a per-edge
    // fixed-point walk over the ports that DO exist, so a node the
    // catalog could not resolve (empty ports) or a port the merge
    // refused simply contributes no binding. Gating it on a clean
    // merge once meant one unknown node type anywhere left every
    // type variable in the project unresolved, and the validator then
    // buried the one real error under an `unresolved-typevar` for
    // every Switch, Debug and `_should_flow` in the file.
    resolve_type_vars(project, &added_inputs, &mut errors);
    refuse_unstorable(project, &mut errors);

    // A trigger that fires with the outputs its program added has its
    // `firesWith` made here, from their resolved types: the event it is
    // sent is held to them like any trigger's.
    for node in project.nodes.iter_mut().filter(|node| node.features.fires_with_added_outputs) {
        match weft_core::node::fires_with_outputs(&node.outputs) {
            Ok(fields) => node.fires_with = fields,
            Err(why) => errors.push(EnrichError {
                code: "enrich",
                span: node.header_span_or_default(),
                file: node.source_file.clone(),
                subjects: vec![node.id.clone()],
                message: format!("node '{}': {why}", node.id),
            }),
        }
    }

    // Effective-widget stamping, AFTER TypeVar resolution so a `T` input
    // resolved to Image gets the file picker its concrete type implies.
    // A node whose places resolve apart (`place_types`) is stamped from
    // its own types: the widget is what the editor draws, and the editor
    // never sees an included file's places; a widget derived from a type
    // adds no rule the run checks (only a declared one does).
    // Declared widgets are already in place from the catalog mapping;
    // everything still blank (type-derived inputs, user-added ports,
    // form-derived inputs) fills from the RESOLVED instance type. Runs
    // even when errors were collected: the editor renders lenient
    // parses and needs every input's widget regardless.
    for node in project.nodes.iter_mut() {
        for input in node.inputs.iter_mut() {
            if input.widget.is_none() {
                input.widget = Some(Widget::default_for_type(&input.port_type));
            }
        }
        cast_literals(node);
    }
    // A literal on a group's own port is cast the same way, against the
    // type the group declares there: the group sends it to every member
    // that reads the port (`weft_core::run::scope`). A loop holds none:
    // its sit on its `LoopIn`, cast above.
    for group in &mut project.groups {
        for input in &group.in_ports {
            if input.port_type.is_unresolved() { continue; }
            let Some(value) = group.port_literals.get(&input.name).cloned() else { continue };
            if WeftType::is_compatible(&crate::file_ref::literal_type(&value), &input.port_type) { continue; }
            if let Ok(cast) = input.port_type.cast_value(&value) {
                group.port_literals.insert(input.name.clone(), cast);
            }
        }
    }
    // A group's input gets what a node input of its type gets, worked out
    // from its resolved type: the drivers it takes and the widget the
    // editor draws a value written there with. A loop's are its
    // `LoopIn`'s, stamped above, whose types are the ones its iterations
    // resolve.
    let loop_inputs: std::collections::HashMap<String, Vec<InputDefinition>> = project.nodes.iter()
        .filter_map(|n| n.group_boundary.as_ref()
            .filter(|b| b.role == weft_core::project::GroupBoundaryRole::In)
            .map(|b| (b.group_id.clone(), n.inputs.clone())))
        .collect();
    for group in project.groups.iter_mut() {
        let boundary = loop_inputs.get(&group.id);
        for input in group.in_ports.iter_mut() {
            match boundary.and_then(|inputs| inputs.iter().find(|i| i.name == input.name)) {
                Some(stamped) => {
                    input.accepts = stamped.accepts;
                    input.widget = stamped.widget.clone();
                }
                None => {
                    input.accepts = Accepts::for_type(&input.port_type);
                    input.widget = Some(Widget::default_for_type(&input.port_type));
                }
            }
        }
    }
    mark_per_instance_slice(project);
    errors
}

/// Everything that reads a per-instance value becomes per-instance too.
///
/// The author writes only the starting points (`@per_instance` on an infra
/// node, `@instance_filled` on a field); whatever sits downstream of one
/// (`places::per_instance_reach`, the walk and its rules) reads that
/// instance's value, so it exists per instance as well: a trigger reading
/// an instance's bridge address is armed once per instance, and a node
/// reading an instance's connection runs in that instance's runs. The
/// walk is over places, so a file included where an instance's value
/// reaches it and where none does is per instance at the first site and
/// shared at the second. A node per instance at every place it runs is
/// marked `Derived`; one per instance at some of its places keeps those
/// places (`per_instance_paths`).
///
/// Derived and filled marks are recomputed from scratch each time, so a
/// stale one can never outlive what it came from.
pub fn mark_per_instance_slice(project: &mut ProjectDefinition) {
    use weft_core::frames::Located;
    use weft_core::instance::PerInstance;
    use weft_core::project::graph::{GraphView, ProjectGraph};
    use weft_core::project::places;
    for node in project.nodes.iter_mut() {
        if matches!(node.per_instance, Some(PerInstance::Derived | PerInstance::Filled)) {
            node.per_instance = None;
        }
        node.per_instance_paths.clear();
        // The second starting point: a node with a field each instance fills.
        if node.per_instance.is_none() && weft_core::instance::instance_filled_fields(node).next().is_some() {
            node.per_instance = Some(PerInstance::Filled);
        }
    }
    // Each node's places, and the ones the walk reached.
    let (every, reached) = {
        let g = ProjectGraph::new(project);
        let every = places::every_place_in(&g);
        let starts: Vec<Located> = every
            .iter()
            .filter(|place| g.node(&place.id).is_some_and(|n| matches!(n.per_instance, Some(PerInstance::Marked | PerInstance::Filled))))
            .cloned()
            .collect();
        let reached = places::per_instance_reach(&g, starts);
        (every, reached)
    };
    let mut places_of: std::collections::HashMap<&str, Vec<&Located>> = std::collections::HashMap::new();
    for place in &every {
        places_of.entry(place.id.as_str()).or_default().push(place);
    }
    for node in project.nodes.iter_mut().filter(|n| n.per_instance.is_none()) {
        let here = places_of.get(node.id.as_str()).map(Vec::as_slice).unwrap_or_default();
        let derived: std::collections::BTreeSet<Vec<String>> =
            here.iter().filter(|place| reached.contains(**place)).map(|place| place.path.clone()).collect();
        if derived.is_empty() {
            continue;
        }
        if derived.len() == here.len() {
            node.per_instance = Some(PerInstance::Derived);
        } else {
            node.per_instance_paths = derived;
        }
    }
}

/// Literal lenience: a written literal whose JSON shape doesn't match
/// its input's declared type but UNAMBIGUOUSLY converts (a `"18"` on a
/// Number input, a JSON-in-a-string on a structural input) is cast in
/// place at compile time, in the compiled definition only (source keeps
/// what the author wrote). One cast site: validate, the runtime, and
/// the editor all read the cast value. A value that cannot cast is left
/// untouched, so validate reports the genuine mismatch
/// (`config-type-mismatch`). Every constant is a candidate, whatever
/// spelling wrote it; a marker's type is the type it declares (see
/// `file_ref::literal_type`), so a file marker never looks like a
/// String to cast. A port whose type is still open (an unbound
/// variable) has nothing to cast toward yet.
fn cast_literals(node: &mut weft_core::project::NodeDefinition) {
    for input in &node.inputs {
        if input.port_type.is_unresolved() {
            continue;
        }
        let Some(value) = node.port_literals.get(&input.name).cloned() else { continue };
        // A `@instance_filled` field casts its fallback, inside the marker;
        // the marker itself is never a value to cast.
        if let Some(filled) = weft_core::instance::as_instance_filled(&value) {
            let Some(fallback) = filled.fallback.cloned() else { continue };
            if WeftType::is_compatible(&crate::file_ref::literal_type(&fallback), &input.port_type) {
                continue;
            }
            if let Ok(cast) = input.port_type.cast_value(&fallback) {
                node.port_literals.insert(input.name.clone(), weft_core::instance::instance_filled_literal(Some(cast)));
            }
            continue;
        }
        if WeftType::is_compatible(&crate::file_ref::literal_type(&value), &input.port_type) {
            continue;
        }
        if let Ok(cast) = input.port_type.cast_value(&value) {
            node.port_literals.insert(input.name.clone(), cast);
        }
    }
}

/// Whether `Empty` (the item type of an empty list or object) sits
/// anywhere in `ty`: a type read off such a constant says nothing about
/// what that place holds.
fn holds_empty(ty: &WeftType) -> bool {
    match ty {
        WeftType::Primitive(weft_core::weft_type::WeftPrimitive::Empty) => true,
        WeftType::List(inner) | WeftType::Dict(inner) | WeftType::Generator(inner) | WeftType::Secret(inner) => holds_empty(inner),
        WeftType::Union(members) => members.iter().any(holds_empty),
        WeftType::Record { fields, .. } => fields.iter().any(|f| holds_empty(&f.ty)),
        WeftType::Named { body, .. } => holds_empty(body),
        _ => false,
    }
}

/// Work out every type variable from what is connected, at every place
/// a node or a group runs. A node inside an included file runs once per
/// site that includes it (however deep), and each place resolves its
/// variables on its own: `blur` included once for an Image and once for
/// a Video holds `T = Image` at one place and `T = Video` at the other.
/// The node stays one node; where its places disagree, it carries each
/// place's types ([`weft_core::project::NodeDefinition::place_types`]).
/// A group's ports are typed the same way, place by place (a group inside
/// an included file, the file's own body among them, is one group run at
/// every place a site reaches it): a wire through group ports is a chain
/// of stretches, from its source through each group port it passes to its
/// target, and each stretch binds its two ends against each other, so a
/// port that declares a concrete type is what both sides of it agree to
/// and a port typed by a variable takes what reaches it and hands it on.
///
/// `added_inputs` are the nodes whose type types the inputs a program
/// adds: the types written on those say what the node's variables are,
/// and once everything is worked out each one is held to it, at every
/// place ([`AddedInputs::misfits`], reported into `errors`).
fn resolve_type_vars(
    project: &mut ProjectDefinition,
    added_inputs: &std::collections::HashMap<String, AddedInputs>,
    errors: &mut Vec<EnrichError>,
) {
    use weft_core::frames::Located;
    use weft_core::project::graph::GraphView;
    let graph = weft_core::project::graph::ProjectGraph::new(project);
    let position: std::collections::HashMap<String, usize> =
        project.nodes.iter().enumerate().map(|(at, n)| (n.id.clone(), at)).collect();
    // Each place's own copy of what resolution changes: the port types and
    // the type parameters, nothing else of the node or the group. A loop's
    // ports are its two boundaries', which are nodes.
    let mut typed: std::collections::BTreeMap<Located, PlacePorts> = weft_core::project::places::every_place(project)
        .into_iter()
        .filter_map(|at| {
            let node = &project.nodes[*position.get(&at.id)?];
            Some((at, PlacePorts::of(node, added_inputs.get(&node.id).cloned())))
        })
        .collect();
    for at in weft_core::project::places::every_group_place(project) {
        let Some(group) = graph.group(&at.id) else { continue };
        if matches!(group.kind, weft_core::project::GroupKind::Loop { .. }) { continue; }
        typed.insert(at, PlacePorts::of_group(group));
    }
    // Each wire at every place it runs, as its stretches: the port each
    // starts at, the keys it reads on the way, the port it lands at.
    let mut stretches: Vec<(Slot, Vec<String>, Slot)> = Vec::new();
    // A wire that stops at a group port nobody reads still types the
    // ports it passes.
    for (edge, source, target) in weft_core::project::places::wires_at_places(project) {
        let places = weft_core::project::places::crossing_places(&graph, edge, &source);
        let mut from: Option<Slot> = (!edge.from_group_port())
            .then(|| (source.clone(), weft_core::project::CrossingSide::Out, edge.source_port().to_string()));
        let mut keys: Vec<String> = Vec::new();
        for (crossing, at) in edge.via.iter().zip(places) {
            keys.extend(crossing.path.iter().cloned());
            if !typed.contains_key(&at) { continue; }
            let here: Slot = (at, crossing.side, crossing.port.clone());
            if let Some(start) = from.take() {
                stretches.push((start, std::mem::take(&mut keys), here.clone()));
            }
            keys.clear();
            from = Some(here);
        }
        let (Some(start), Some(target)) = (from, target) else { continue };
        let keys = match edge.via.len() {
            0 => edge.path.clone(),
            n => { let mut rest = keys; rest.extend(edge.path_after(n - 1)); rest }
        };
        stretches.push((start, keys, (target, weft_core::project::CrossingSide::In, edge.target_port().to_string())));
    }
    // The other half of a loop's boundary, at the same place: the two
    // share the loop's variables.
    let sibling = |at: &Located| -> Option<Located> {
        let boundary = project.nodes[*position.get(&at.id)?].group_boundary.as_ref()?;
        let id = match boundary.role {
            weft_core::project::GroupBoundaryRole::In => weft_core::project::loop_out_id(&boundary.group_id),
            weft_core::project::GroupBoundaryRole::Out => weft_core::project::loop_in_id(&boundary.group_id),
        };
        Some(Located::new(id, at.path.clone()))
    };
    let substitute = |typed: &mut std::collections::BTreeMap<Located, PlacePorts>, at: &Located, var: &str, concrete: &WeftType| {
        let mut changed = typed.get_mut(at).is_some_and(|ports| ports.substitute(var, concrete));
        if let Some(ports) = sibling(at).and_then(|other| typed.get_mut(&other)) {
            changed |= ports.substitute(var, concrete);
        }
        changed
    };

    // Added inputs whose types are all known say what the node's variables
    // are: the union of those types. The ones the program wrote say it
    // before any wire does, so what reads the output is held to it; one
    // whose type its own wire tells says it as soon as that is known. An
    // input nothing is wired to or written on brings no value, so it is
    // not waited for.
    let wired: std::collections::HashSet<(&Located, &str)> = stretches
        .iter()
        .filter(|(_, _, (_, side, _))| *side == weft_core::project::CrossingSide::In)
        .map(|(_, _, (at, _, port))| (at, port.as_str()))
        .collect();
    // Whether something reaches an input that its type could still come from.
    let waits = |at: &Located, node: usize, name: &str| {
        wired.contains(&(at, name)) || project.nodes[node].port_literals.contains_key(name)
    };
    let settle_added = |typed: &mut std::collections::BTreeMap<Located, PlacePorts>| {
        let mut named: Vec<(Located, String, WeftType)> = Vec::new();
        for (at, ports) in typed.iter() {
            let (Some(added), Some(&node)) = (&ports.added, position.get(&at.id)) else { continue };
            if !added.takes.contains_unresolved_leaf() {
                continue;
            }
            if added.names.iter().any(|name| ports.open_input(name) && waits(at, node, name)) {
                continue;
            }
            let made = added.made(ports, &project.nodes[node]);
            named.extend(made.into_iter().map(|(var, ty)| (at.clone(), var, ty)));
        }
        let mut changed = false;
        for (at, var, concrete) in &named {
            changed |= substitute(&mut *typed, at, var, concrete);
        }
        changed
    };
    settle_added(&mut typed);

    // A constant written on a port pins the variables of its type the
    // way a wire would (`KeepFile { file: @asset("cat.png", Image) }`
    // makes `T` an Image, so the `T` it hands out is one too): the
    // constant IS what arrives. A value each instance or install fills
    // later says nothing yet, and neither does an empty list or object
    // about its items (`[]` pins no `T` in `List[T]`; a wire may still).
    // A constant a metadata wire wrote is of its metadata port's type,
    // which it states (`port_literal_types`), never the record its JSON
    // reads as.
    let mut constants: Vec<(Located, String, WeftType, &serde_json::Value)> = Vec::new();
    for (at, ports) in &typed {
        let (literals, stated) = match position.get(&at.id) {
            Some(&node) => (&project.nodes[node].port_literals, &project.nodes[node].port_literal_types),
            None => match graph.group(&at.id) {
                Some(group) => (&group.port_literals, &group.port_literal_types),
                None => continue,
            },
        };
        for (name, port_type) in &ports.inputs {
            if !port_type.contains_unresolved_leaf() {
                continue;
            }
            let Some(value) = literals.get(name) else { continue };
            if weft_core::picks::fills_later(value) {
                continue;
            }
            let literal = stated.get(name).cloned().unwrap_or_else(|| crate::file_ref::literal_type(value));
            if !literal.contains_unresolved_leaf() {
                constants.push((at.clone(), name.clone(), literal, value));
            }
        }
    }
    // An added input the header names with no type has its own, which its
    // wire tells, while one a wire or a key made is typed by the node's
    // variable: a node with both waits for the first kind, so the variable
    // holds them all whichever line comes first. `forced` once nothing else
    // moves: what is waited for may itself wait for this node.
    let mut forced = false;
    loop {
        let mut changed = false;
        let held: std::collections::HashSet<Located> = typed
            .iter()
            .filter(|(at, ports)| {
                let (Some(added), Some(&node)) = (&ports.added, position.get(&at.id)) else { return false };
                let (untyped, others): (Vec<&String>, Vec<&String>) =
                    added.names.iter().filter(|name| ports.open_input(name)).partition(|name| added.untyped.contains(name));
                !forced && !others.is_empty() && untyped.iter().any(|name| waits(at, node, name))
            })
            .map(|(at, _)| at.clone())
            .collect();
        let waiting = |typed: &std::collections::BTreeMap<Located, PlacePorts>, at: &Located, var: &str| {
            held.contains(at)
                && typed.get(at).and_then(|ports| ports.added.as_ref()).is_some_and(|added| added.takes_names(var))
        };
        for (at, name, literal, value) in &constants {
            let Some(port_type) = typed.get(at).and_then(|ports| ports.on(weft_core::project::CrossingSide::In, name)).cloned() else {
                continue;
            };
            let mut bindings = Vec::new();
            collect_type_var_bindings(&port_type, literal, &mut bindings);
            for (var, ty) in bindings {
                if holds_empty(&ty) || waiting(&typed, at, &var) {
                    continue;
                }
                let ty = match (typed.get(at), position.get(&at.id)) {
                    (Some(ports), Some(&node)) => ports.beside_others(&project.nodes[node], name, &var, ty, Some(*value)),
                    _ => ty,
                };
                changed |= substitute(&mut typed, at, &var, &ty);
            }
        }
        for ((from, from_side, from_port), keys, (to, to_side, to_port)) in &stretches {
            let Some(from_type) = typed.get(from).and_then(|ports| ports.on(*from_side, from_port)).cloned() else { continue };
            let Some(to_type) = typed.get(to).and_then(|ports| ports.on(*to_side, to_port)).cloned() else { continue };
            // What the stretch DELIVERS: its start's type with the keys
            // read on the way. A path that does not fit binds nothing;
            // validate names the problem.
            let Ok(delivered) = weft_core::deref::walk_path(&from_type, keys) else { continue };
            // Bind typevars at ANY depth (a `List[T]` port wired to a
            // `List[Number]` binds `T = Number`), matching what the
            // validator counts as unresolved; a bare-`T`-only binder
            // would leave nested vars unresolved forever.
            let mut bindings = Vec::new();
            collect_type_var_bindings(&to_type, &delivered, &mut bindings);
            for (name, concrete) in bindings {
                if waiting(&typed, to, &name) {
                    continue;
                }
                let concrete = match (typed.get(to), position.get(&to.id)) {
                    (Some(ports), Some(&node)) => ports.beside_others(&project.nodes[node], to_port, &name, concrete, None),
                    _ => concrete,
                };
                changed |= substitute(&mut typed, to, &name, &concrete);
            }
            let mut bindings = Vec::new();
            collect_type_var_bindings(&delivered, &to_type, &mut bindings);
            for (name, concrete) in &bindings {
                if waiting(&typed, from, name) {
                    continue;
                }
                changed |= substitute(&mut typed, from, name, concrete);
            }
        }
        if changed || settle_added(&mut typed) {
            forced = false;
        } else if held.is_empty() {
            break;
        } else {
            forced = true;
        }
    }

    // A constant is what its input takes when it can be: one the header
    // names with no type is read as the type the node ended up with, and
    // cast to it below like any other (`cast_literals`), rather than held
    // to the shape its JSON happens to have.
    for (at, ports) in typed.iter_mut() {
        let (Some(added), Some(&node)) = (&ports.added, position.get(&at.id)) else { continue };
        if added.takes.contains_unresolved_leaf() {
            continue;
        }
        for (name, ty) in &mut ports.inputs {
            let Some(value) = added.constant(name, &project.nodes[node]) else { continue };
            if !wired.contains(&(at, name.as_str()))
                && constant_fits(value, &added.takes, |ty, value| ty.cast_value(value).is_ok())
            {
                *ty = added.takes.clone();
            }
        }
    }

    // The same finding at two places is reported once.
    let mut reported: std::collections::HashSet<(&str, String)> = std::collections::HashSet::new();
    for (at, ports) in &typed {
        let (Some(added), Some(&node)) = (&ports.added, position.get(&at.id)) else { continue };
        let node = &project.nodes[node];
        for message in added.misfits(node, ports) {
            if reported.insert((node.id.as_str(), message.clone())) {
                errors.push(EnrichError {
                    code: "enrich",
                    span: node.header_span_or_default(),
                    file: node.source_file.clone(),
                    subjects: vec![node.id.clone()],
                    message,
                });
            }
        }
    }

    // Back onto the nodes and the groups: one set of types where every
    // place agrees, and each place's where they do not.
    let mut by_owner: std::collections::HashMap<String, Vec<(Located, PlacePorts)>> = std::collections::HashMap::new();
    for (at, ports) in typed {
        by_owner.entry(at.id.clone()).or_default().push((at, ports));
    }
    let per_place = |places: Vec<(Located, PlacePorts)>| -> Vec<weft_core::project::PlaceTypes> {
        let first = &places[0].1;
        if places.iter().all(|(_, ports)| ports == first) {
            return Vec::new();
        }
        places
            .into_iter()
            .map(|(at, ports)| weft_core::project::PlaceTypes {
                place: at.path,
                inputs: ports.inputs.into_iter().collect(),
                outputs: ports.outputs.into_iter().collect(),
                stored: ports.stored.into_iter().collect(),
                type_params: ports.type_params,
            })
            .collect()
    };
    for node in project.nodes.iter_mut() {
        let Some(places) = by_owner.remove(&node.id) else { continue };
        let first = places[0].1.clone();
        for (input, (_, resolved)) in node.inputs.iter_mut().zip(&first.inputs) {
            input.port_type = resolved.clone();
        }
        for (output, (_, resolved)) in node.outputs.iter_mut().zip(&first.outputs) {
            output.port_type = resolved.clone();
        }
        for (port, resolved) in first.stored {
            node.output_shapes.insert(port, OutputShape::StoredWhole(resolved));
        }
        node.type_params = first.type_params;
        node.place_types = per_place(places);
    }
    for group in project.groups.iter_mut() {
        let Some(places) = by_owner.remove(&group.id) else { continue };
        let first = places[0].1.clone();
        for (port, (_, resolved)) in group.in_ports.iter_mut().zip(&first.inputs) {
            port.port_type = resolved.clone();
        }
        for (port, (_, resolved)) in group.out_ports.iter_mut().zip(&first.outputs) {
            port.port_type = resolved.clone();
        }
        group.type_params = first.type_params;
        group.place_types = per_place(places);
    }
}

/// An output declared `File` whose type a wire only now told: weft stores
/// data, so what turned out to hold a secret or a live handle at any place
/// is refused, as it is where the node's type says so itself.
fn refuse_unstorable(project: &ProjectDefinition, errors: &mut Vec<EnrichError>) {
    for node in &project.nodes {
        let own = node.output_shapes.iter().filter_map(|(port, shape)| match shape {
            OutputShape::StoredWhole(sent) => Some((port, sent)),
            _ => None,
        });
        let placed = node.place_types.iter().flat_map(|place| &place.stored);
        let refused: std::collections::BTreeMap<&String, &WeftType> =
            own.chain(placed).filter(|(_, sent)| !sent.contains_unresolved_leaf() && !sent.storable_whole()).collect();
        for (port, sent) in refused {
            errors.push(EnrichError {
                code: "enrich",
                span: node.header_span_or_default(),
                file: node.source_file.clone(),
                subjects: vec![node.id.clone()],
                message: format!(
                    "output '{port}' of '{}' is declared `File`, but what is wired into the node makes it {sent}, which holds a \
                     secret or a live handle, and weft stores neither in a file: leave the declaration out",
                    node.id
                ),
            });
        }
    }
}

/// One end of a stretch of wire in type resolution: the place (a node's
/// or a group's), which side of it, and the port.
type Slot = (weft_core::frames::Located, weft_core::project::CrossingSide, String);

/// The inputs a program added to a node whose type types them
/// (`customInputType`), and what holds them together: a variable that type
/// names is one type across all of them and the outputs it is on. Types
/// are matched and never the node's name, so every node with the same
/// metadata gets the same rule.
#[derive(Clone, PartialEq)]
struct AddedInputs {
    /// The added inputs, in written order.
    names: Vec<String>,
    /// `customInputType` as the metadata writes it.
    pattern: WeftType,
    /// The same, with what each variable turned out to be: what every
    /// added input has to fit.
    takes: WeftType,
    /// The ones the header names with no type.
    untyped: Vec<String>,
    /// The node type's outputs that use one of those variables.
    outputs: Vec<AddedInputsOutput>,
}

/// An output typed by what the added inputs hold.
#[derive(Clone, PartialEq)]
struct AddedInputsOutput {
    name: String,
    /// Its type in the metadata, variables and all.
    own: WeftType,
    declared: OutputDeclaration,
}

/// What the program wrote on such an output.
#[derive(Clone, Copy, PartialEq)]
enum OutputDeclaration {
    /// No type of its own, or `File` for weft to store what the node sends.
    None,
    /// A type that names the variables (`List[Image]` on a `List[T]`).
    NamesThem,
    /// A type that names none of them, though it may be one (`List[Image]
    /// | List[Video]` on a `List[T]`).
    NamesNone,
}

impl AddedInputs {
    /// `None` when the program added no input: the ones the node type
    /// declares or makes from the node's config (`portsFromConfig`) have
    /// their own types. Read off the merged node, before anything is
    /// substituted into its ports.
    fn of(
        pattern: &WeftType,
        node: &weft_core::project::NodeDefinition,
        catalog_inputs: &[InputDefinition],
        catalog_outputs: &[PortDefinition],
    ) -> Option<Self> {
        let added: Vec<&InputDefinition> =
            node.inputs.iter().filter(|p| !catalog_inputs.iter().any(|own| own.name == p.name)).collect();
        if added.is_empty() {
            return None;
        }
        let mut variables = std::collections::BTreeSet::new();
        pattern.collect_type_vars(&mut variables);
        let outputs = catalog_outputs
            .iter()
            .filter_map(|own| {
                let mut used = std::collections::BTreeSet::new();
                own.port_type.collect_type_vars(&mut used);
                used.retain(|var| variables.contains(var));
                if used.is_empty() {
                    return None;
                }
                let port = node.outputs.iter().find(|p| p.name == own.name)?;
                let stored = matches!(node.output_shapes.get(&own.name), Some(OutputShape::StoredWhole(_)));
                let mut bindings = Vec::new();
                collect_type_var_bindings(&own.port_type, &port.port_type, &mut bindings);
                let declared = if stored || port.port_type == own.port_type {
                    OutputDeclaration::None
                } else if used.iter().all(|var| bindings.iter().any(|(named, _)| named == var)) {
                    OutputDeclaration::NamesThem
                } else {
                    OutputDeclaration::NamesNone
                };
                Some(AddedInputsOutput { name: own.name.clone(), own: own.port_type.clone(), declared })
            })
            .collect();
        Some(Self {
            names: added.iter().map(|p| p.name.clone()).collect(),
            pattern: pattern.clone(),
            takes: pattern.clone(),
            untyped: added
                .iter()
                .filter(|p| p.is_untyped(weft_core::weft_type::PortSide::Input))
                .map(|p| p.name.clone())
                .collect(),
            outputs,
        })
    }

    /// Each added input whose type is known at this place, with it.
    fn held<'a>(&'a self, ports: &'a PlacePorts) -> Vec<(&'a str, &'a WeftType)> {
        self.names
            .iter()
            .filter_map(|name| Some((name.as_str(), ports.on(weft_core::project::CrossingSide::In, name)?)))
            .filter(|(_, ty)| !ty.contains_unresolved_leaf())
            .collect()
    }

    /// The constant written on an added input the header names with no
    /// type. One an instance or the install fills later is not known yet.
    fn constant<'n>(&self, name: &str, node: &'n weft_core::project::NodeDefinition) -> Option<&'n serde_json::Value> {
        let value = self.untyped.iter().any(|untyped| untyped == name).then(|| node.port_literals.get(name)).flatten()?;
        (!weft_core::picks::fills_later(value)).then_some(value)
    }

    /// Whether `var` is a variable of the node type still to be worked out.
    fn takes_names(&self, var: &str) -> bool {
        let mut open = std::collections::BTreeSet::new();
        self.takes.collect_type_vars(&mut open);
        open.contains(var)
    }

    /// What `types`, written on added inputs, say the variables are. A
    /// variable never stands for a stream, so one written where a whole
    /// value goes (refused, [`Self::misfits`]) says what its items are, and
    /// the output is not left open over the same mistake.
    fn named<'a>(&self, types: impl Iterator<Item = &'a WeftType>) -> Vec<(String, WeftType)> {
        let streams = self.pattern.as_generator().is_some();
        variables_named(&self.pattern, types.map(|ty| if streams { ty } else { ty.as_generator().unwrap_or(ty) }))
    }

    /// What the added inputs whose types are known make each variable. A
    /// constant that already is a value of what the others make adds
    /// nothing: only one that is not brings the type its JSON reads as.
    fn made(&self, ports: &PlacePorts, node: &weft_core::project::NodeDefinition) -> Vec<(String, WeftType)> {
        let (constants, typed): (Vec<_>, Vec<_>) = self
            .held(ports)
            .into_iter()
            .map(|(name, ty)| (ty, self.constant(name, node)))
            .partition(|(_, constant)| constant.is_some());
        let mut made = self.named(typed.into_iter().map(|(ty, _)| ty));
        for (ty, constant) in constants {
            let takes = with_variables(&self.pattern, &made);
            let fits = |value| constant_fits(value, &takes, |ty, value| ty.validate_value(value).is_ok());
            if !takes.contains_unresolved_leaf() && (WeftType::is_compatible(ty, &takes) || constant.is_some_and(fits)) {
                continue;
            }
            join_variables(&mut made, self.named(std::iter::once(ty)));
        }
        made
    }

    /// Whether an added input of type `given` is one the node takes. Where
    /// the node type names a variable, its values are values of what every
    /// added input holds; a stream is one only where the added inputs are
    /// streams, item by item, since a variable never stands for one. Where
    /// it is a plain type, nothing else is typed by the input, so a type
    /// that may hold one is taken: the run holds the value to the type the
    /// program wrote, not to the node's, and the node's code meets the rest
    /// (a null on `String | Null`). A type that never holds one is refused,
    /// and so is one that may bring a secret the node's type does not
    /// declare, which would reach the node as a sealed marker.
    fn takes(&self, given: &WeftType) -> bool {
        if !self.pattern.contains_unresolved_leaf() {
            return given.may_share_a_value(&self.takes) && !given.may_hold_a_secret_undeclared_in(&self.takes);
        }
        match (given.as_generator(), self.takes.as_generator()) {
            (Some(given), Some(takes)) => WeftType::is_compatible(given, takes),
            (Some(_), None) if self.takes.is_unresolved() => false,
            _ => WeftType::is_compatible(given, &self.takes),
        }
    }

    /// What is wrong at one place once every type is worked out: each
    /// added input the node does not take, or else each output declared as
    /// something the added inputs do not make.
    fn misfits(&self, node: &weft_core::project::NodeDefinition, ports: &PlacePorts) -> Vec<String> {
        let (id, node_type) = (&node.id, &node.node_type);
        let held = self.held(ports);
        // The output that would hold every one of them, to write instead.
        let holds_all = self.named(held.iter().map(|(_, ty)| *ty));
        let mut wrong = Vec::new();
        for (name, given) in &held {
            if self.takes(given) {
                continue;
            }
            let takes = &self.takes;
            let pinned = self.outputs.iter().find(|output| output.declared == OutputDeclaration::NamesThem);
            let written = !self.untyped.iter().any(|untyped| untyped == name);
            let or_else = if written {
                format!("write `{name}: {takes}`")
            } else {
                format!("give '{name}' a value of type {takes}")
            };
            wrong.push(if given.as_generator().is_some() && takes.as_generator().is_none() {
                format!(
                    "node '{id}': input '{name}' is {given}, a stream, and {node_type} takes one whole value on each \
                     input a program adds: read the stream in a node of its own, and wire what that node sends into '{name}'"
                )
            } else if self.named(std::iter::once(*given)).is_empty() {
                // A shape still open is shown by one type of it.
                let mut variables = std::collections::BTreeSet::new();
                takes.collect_type_vars(&mut variables);
                let text = WeftType::primitive(weft_core::weft_type::WeftPrimitive::String);
                let example = with_variables(takes, &variables.iter().map(|var| (var.clone(), text.clone())).collect::<Vec<_>>());
                let like = if variables.is_empty() { "" } else { "a type like " };
                let instead = if given.may_hold_a_secret_undeclared_in(takes) {
                    "wire what goes into it through a node that takes the secret and reveals it (ctx.reveal), since a \
                     secret stays sealed on its way"
                } else {
                    "convert what you wire into it if it is something else"
                };
                format!(
                    "node '{id}': input '{name}' is {given}, and {node_type} takes {like}{example} on each input a program \
                     adds: declare it `{name}: {example}`, and {instead}"
                )
            } else if let Some(output) = pinned {
                let declared = ports
                    .on(weft_core::project::CrossingSide::Out, &output.name)
                    .unwrap_or(&output.own);
                format!(
                    "node '{id}': input '{name}' is {given}, which does not fit in {takes}: the output '{out}' is declared \
                     {declared}, so each input the program adds has to be {takes}. Declare an output that holds them all, \
                     `-> ({out}: {all})`, or {or_else}",
                    out = output.name,
                    all = output.holding(&holds_all),
                )
            } else {
                let here = if written { String::new() } else { format!(" (here `{name}: {given}`)") };
                format!(
                    "node '{id}': input '{name}' is {given}, which does not fit in {takes}, the type everything else declared \
                     on '{id}' or wired to it gives the inputs the program adds. Write a type on every input you add{here}, \
                     and {node_type} takes them all, or {or_else}"
                )
            });
        }
        if !wrong.is_empty() {
            return wrong;
        }
        let mut resolved = Vec::new();
        collect_type_var_bindings(&self.pattern, &self.takes, &mut resolved);
        for output in self.outputs.iter().filter(|output| output.declared == OutputDeclaration::NamesNone) {
            let Some(declared) = ports.on(weft_core::project::CrossingSide::Out, &output.name) else { continue };
            let made = output.holding(&resolved);
            // Read through a declared name, which is nominal: the node
            // makes the shape, and the program's name for it is the program's.
            if made.contains_unresolved_leaf()
                || declared.contains_unresolved_leaf()
                || WeftType::is_compatible(&made, declared.structural())
            {
                continue;
            }
            wrong.push(format!(
                "node '{id}': the output '{out}' is declared {declared}, and the inputs the program adds make it {made}, \
                 which does not fit: declare it `-> ({out}: {made})`",
                out = output.name,
            ));
        }
        wrong
    }
}

impl AddedInputsOutput {
    /// This output's type with each variable in `types` put in.
    fn holding(&self, types: &[(String, WeftType)]) -> WeftType {
        with_variables(&self.own, types)
    }
}

/// `ty` with each variable in `types` put in.
fn with_variables(ty: &WeftType, types: &[(String, WeftType)]) -> WeftType {
    let mut ty = ty.clone();
    for (var, concrete) in types {
        ty.substitute_var(var, concrete);
    }
    ty
}

/// Whether the constant `value` fits `ty`: by the type it reads as, or
/// because `holds` says `ty` takes the value itself (`{ role: "x" }` where
/// a declared record goes). A file marker only ever counts as the type it
/// declares, since its text is not the value.
fn constant_fits(value: &serde_json::Value, ty: &WeftType, holds: impl Fn(&WeftType, &serde_json::Value) -> bool) -> bool {
    let read = crate::file_ref::literal_type(value);
    WeftType::is_compatible(&read, ty) || (read == WeftType::infer(value) && holds(ty, value))
}

/// What `types`, each written where `pattern` is expected, say its
/// variables are: for each variable, the union of what they name for it.
/// A type still open names nothing.
fn variables_named<'a>(pattern: &WeftType, types: impl Iterator<Item = &'a WeftType>) -> Vec<(String, WeftType)> {
    let mut named: Vec<(String, WeftType)> = Vec::new();
    for ty in types {
        let mut bindings = Vec::new();
        collect_type_var_bindings(pattern, ty, &mut bindings);
        join_variables(&mut named, bindings);
    }
    named
}

/// Put `more` into `named`, each variable the union of what both say.
fn join_variables(named: &mut Vec<(String, WeftType)>, more: Vec<(String, WeftType)>) {
    for (var, concrete) in more {
        match named.iter_mut().find(|(known, _)| *known == var) {
            Some((_, held)) => *held = WeftType::union(vec![held.clone(), concrete]),
            None => named.push((var, concrete)),
        }
    }
}

/// One place's copy of what type resolution works out: a node's port
/// types, in the node's port order, what it sends on each output weft
/// stores whole (whose port is typed `File`), its type parameters, and
/// what its type takes on the inputs the program added.
#[derive(Clone, PartialEq)]
struct PlacePorts {
    inputs: Vec<(String, WeftType)>,
    outputs: Vec<(String, WeftType)>,
    stored: Vec<(String, WeftType)>,
    type_params: Vec<weft_core::weft_type::TypeParam>,
    added: Option<AddedInputs>,
}

impl PlacePorts {
    fn of(node: &weft_core::project::NodeDefinition, added: Option<AddedInputs>) -> Self {
        Self {
            inputs: node.inputs.iter().map(|p| (p.name.clone(), p.port_type.clone())).collect(),
            outputs: node.outputs.iter().map(|p| (p.name.clone(), p.port_type.clone())).collect(),
            stored: node
                .output_shapes
                .iter()
                .filter_map(|(port, shape)| match shape {
                    OutputShape::StoredWhole(sent) => Some((port.clone(), sent.clone())),
                    _ => None,
                })
                .collect(),
            type_params: node.type_params.clone(),
            added,
        }
    }

    fn of_group(group: &weft_core::project::GroupDefinition) -> Self {
        Self {
            inputs: group.in_ports.iter().map(|p| (p.name.clone(), p.port_type.clone())).collect(),
            outputs: group.out_ports.iter().map(|p| (p.name.clone(), p.port_type.clone())).collect(),
            stored: Vec::new(),
            type_params: group.type_params.clone(),
            added: None,
        }
    }

    /// The type of `port` on one side: a node's input or a group's in
    /// port (`In`), a node's output or a group's out port (`Out`).
    fn on(&self, side: weft_core::project::CrossingSide, port: &str) -> Option<&WeftType> {
        let ports = match side {
            weft_core::project::CrossingSide::In => &self.inputs,
            weft_core::project::CrossingSide::Out => &self.outputs,
        };
        ports.iter().find(|(name, _)| name == port).map(|(_, ty)| ty)
    }

    /// Whether the type of the input `name` is still to be worked out.
    fn open_input(&self, name: &str) -> bool {
        self.on(weft_core::project::CrossingSide::In, name).is_some_and(WeftType::contains_unresolved_leaf)
    }

    /// What `var` is once a value of type `concrete` reaches the input
    /// `port`: on an added input, what the others hold is in it too,
    /// whichever line comes first. A `constant` that already is a value of
    /// what they hold adds nothing.
    fn beside_others(
        &self,
        node: &weft_core::project::NodeDefinition,
        port: &str,
        var: &str,
        concrete: WeftType,
        constant: Option<&serde_json::Value>,
    ) -> WeftType {
        let Some(added) = self.added.as_ref().filter(|added| added.names.iter().any(|name| name == port)) else {
            return concrete;
        };
        if !added.takes_names(var) {
            return concrete;
        }
        let made = added.made(self, node);
        let Some((_, others)) = made.iter().find(|(named, _)| named == var) else { return concrete };
        let takes = with_variables(&added.takes, &made);
        let typed_by_node = self.on(weft_core::project::CrossingSide::In, port) == Some(&added.takes);
        let fits = |value| constant_fits(value, &takes, |ty, value| ty.validate_value(value).is_ok());
        if typed_by_node && !takes.contains_unresolved_leaf() && constant.is_some_and(fits) {
            return others.clone();
        }
        WeftType::union(vec![others.clone(), concrete])
    }

    fn substitute(&mut self, var_name: &str, concrete: &WeftType) -> bool {
        let types = self
            .inputs
            .iter_mut()
            .chain(self.outputs.iter_mut())
            .chain(self.stored.iter_mut())
            .map(|(_, ty)| ty)
            .chain(self.added.iter_mut().map(|added| &mut added.takes));
        substitute_in(types, &mut self.type_params, var_name, concrete)
    }
}

/// Walk `port` and `other` in parallel and record every typevar in
/// `port` that lines up with a RESOLVED subtree of `other`. Containers
/// recurse positionally, records by field name; a union is never
/// descended (which member aligns is ambiguous). Nominal aliases peel
/// (`structural()`) on both sides here, so an alias over a container
/// binds exactly like the spelled-out type; substitution never needs
/// to descend one, because a declared body is concrete by
/// construction (the registry and the wire parser both refuse a type
/// variable inside one).
// SYNC: collect_type_var_bindings <-> packages/weft-graph/src/webview/lib/types/index.ts collectTypeVarBindings,
// packages/weft-graph/src/webview/lib/projection/header-ports.ts pinnedBoundProblem
fn collect_type_var_bindings(
    port: &WeftType,
    other: &WeftType,
    out: &mut Vec<(String, WeftType)>,
) {
    // Match on the STRUCTURAL types so a nominal alias behaves like
    // its spelled-out body (`Feed = Generator[Number]` feeding a
    // `Generator[T]` port binds `T = Number`); what gets BOUND is the
    // unpeeled type, so the nominal name survives into the enriched
    // shape.
    match (port.structural(), other.structural()) {
        (WeftType::TypeVar(name), _) => {
            // A stream never instantiates a type variable, in either
            // direction: a generic port receiving a whole stream would
            // get the raw live-handle marker it cannot pull from, and
            // a generic source cannot produce the live stream a
            // Generator input needs. Validate's
            // `generator-into-generic-port` rule reports both edges;
            // leaving the var unbound here is what keeps the bad
            // binding out of the enriched shape. (Element-wise binding
            // through matching Generator ports happens below.)
            if !other.contains_unresolved_leaf() && other.as_generator().is_none() {
                out.push((name.clone(), other.clone()));
            }
        }
        (WeftType::List(a), WeftType::List(b)) => collect_type_var_bindings(a, b, out),
        // Element-wise: `Generator[T]` wired to `Generator[Number]`
        // binds `T = Number` (a generic stream CONSUMER is well-typed;
        // only a bare `T` receiving a whole stream is refused above).
        (WeftType::Generator(a), WeftType::Generator(b)) => {
            collect_type_var_bindings(a, b, out)
        }
        (WeftType::Secret(a), WeftType::Secret(b)) => collect_type_var_bindings(a, b, out),
        (WeftType::Dict(a), WeftType::Dict(b)) => collect_type_var_bindings(a, b, out),
        (WeftType::Record { fields: af, .. }, WeftType::Record { fields: bf, .. }) => {
            for fa in af {
                if let Some(fb) = bf.iter().find(|f| f.name == fa.name) {
                    collect_type_var_bindings(&fa.ty, &fb.ty, out);
                }
            }
        }
        _ => {}
    }
}

/// Replace every occurrence of `var_name` on ONE node's ports, at any
/// depth, and say whether anything moved. The single substitution
/// step: the edge-driven fixed point above and the declared-narrowing
/// pass in `enrich_collecting` both go through it. A bound on the
/// variable records what it resolved to, and every bound naming it
/// gets it substituted, so validate holds each bound to its variable
/// with the others already in.
fn substitute_type_var_on(
    node: &mut weft_core::project::NodeDefinition,
    var_name: &str,
    concrete: &WeftType,
) -> bool {
    // What an output weft stores whole sends is typed like its port.
    let stored = node.output_shapes.values_mut().filter_map(|shape| match shape {
        OutputShape::StoredWhole(sent) => Some(sent),
        _ => None,
    });
    let types = node
        .inputs
        .iter_mut()
        .map(|p| &mut p.port.port_type)
        .chain(node.outputs.iter_mut().map(|p| &mut p.port_type))
        .chain(stored);
    substitute_in(types, &mut node.type_params, var_name, concrete)
}

/// The substitution step over a set of port types and the type
/// parameters beside them.
fn substitute_in<'a>(
    types: impl Iterator<Item = &'a mut WeftType>,
    type_params: &mut [weft_core::weft_type::TypeParam],
    var_name: &str,
    concrete: &WeftType,
) -> bool {
    let mut changed = false;
    for ty in types {
        changed |= ty.substitute_var(var_name, concrete);
    }
    for param in type_params.iter_mut() {
        if param.name == var_name && param.resolved.is_none() {
            param.resolved = Some(concrete.clone());
        }
        param.bound.substitute_var(var_name, concrete);
    }
    changed
}

/// One wire arriving at a node: which of its ports it feeds, and where
/// the line that wrote it is. Enough to create the port the wire lands
/// on when that port does not exist yet.
struct IncomingWire {
    /// The part the wire comes from (`validate::part_by_id`: a loop's
    /// boundary reads as its loop), so an error about the wire names both
    /// of its ends.
    source: String,
    target_port: String,
    span: Span,
    /// The file the span is a position IN. The wire's own, not the
    /// node's: `site.port = x` is written where the site is, and the
    /// node it lands on may have been spliced in from an included file.
    /// Pairing this span with that node's file points a squiggle at a
    /// line number in the wrong buffer.
    source_file: Option<String>,
}

/// Every wire's landing point, keyed by target node id. Built once
/// before the enrich loop, which holds the node list mutably.
fn incoming_wires_by_node(
    project: &ProjectDefinition,
) -> std::collections::HashMap<String, Vec<IncomingWire>> {
    let mut by_node: std::collections::HashMap<String, Vec<IncomingWire>> =
        std::collections::HashMap::new();
    for edge in &project.edges {
        let Some(target_port) = &edge.target_handle else { continue };
        by_node.entry(edge.target.clone()).or_default().push(IncomingWire {
            source: crate::validate::part_by_id(project, &edge.source).to_string(),
            target_port: target_port.clone(),
            span: edge.span.unwrap_or_default(),
            source_file: edge.source_file.clone(),
        });
    }
    by_node
}

/// The input ports a node's own config CREATES: one per config key (or
/// arriving wire) that names no declared port, on a node type that
/// accepts custom inputs.
///
/// Ordered by SOURCE POSITION, because a node whose behaviour depends on
/// the order of its inputs (`FirstInOrder`) reads them in the order they
/// were written. Config lands in a sorted map, so map order is
/// alphabetical and useless; the span of each field (or of the wire that
/// feeds it) is the only record of what the author wrote first.
///
/// A wired port takes the `T_Auto` sentinel by default, which resolves
/// against the edge like any other type variable, so the port ends up
/// with the source port's type. A node type that wants every created
/// input to share ONE type (a join) says so with `customInputType`
/// ([`AddedInputs`]).
/// A port fed by a LITERAL has no edge to resolve against, so its type
/// is inferred from the literal; a `null` literal infers nothing and is
/// refused rather than guessed.
///
/// A name that is one of the node's OUTPUTS (catalog or signature) and
/// no input creates nothing: an output takes no value, a firing emits
/// on it, so a key or a wire aimed at it is a mistake named as such
/// rather than a port quietly added beside the output.
fn created_input_ports(
    node: &weft_core::project::NodeDefinition,
    catalog_inputs: &[InputDefinition],
    weft_inputs: &[InputDefinition],
    catalog_outputs: &[PortDefinition],
    weft_outputs: &[PortDefinition],
    features: &weft_core::NodeFeatures,
    incoming: &[IncomingWire],
    errors: &mut Vec<EnrichError>,
) -> Vec<InputDefinition> {
    let declared = |name: &str| {
        catalog_inputs.iter().any(|p| p.name == name) || weft_inputs.iter().any(|p| p.name == name)
    };
    let is_output = |name: &str| {
        catalog_outputs.iter().any(|p| p.name == name) || weft_outputs.iter().any(|p| p.name == name)
    };
    let output_takes_no_value = |name: &str| {
        format!(
            "node '{}': '{}' is an output port, and an output takes no value: a firing emits \
             on it. Read it with `{}.{}`; to hand the node a value, declare an input",
            node.id, name, node.id, name,
        )
    };

    // (span, name, type) per created port, gathered from the two forms a
    // config key can take, then ordered by where it was written.
    let mut created: Vec<(Span, String, WeftType)> = Vec::new();
    for wire in incoming {
        if declared(&wire.target_port) {
            continue;
        }
        if is_output(&wire.target_port) {
            // Both anchor halves from the WIRE, for the same reason the
            // config branch below takes both from the entry: a span and
            // a file that came from different places name a line in a
            // buffer the line is not in.
            errors.push(EnrichError {
                code: "enrich",
                span: wire.span,
                file: wire.source_file.clone(),
                subjects: vec![wire.source.clone(), node.id.clone()],
                message: output_takes_no_value(&wire.target_port),
            });
            continue;
        }
        let port_type = features
            .custom_input_type
            .clone()
            .unwrap_or_else(|| WeftType::type_var(AUTO_TYPE_VAR));
        created.push((wire.span, wire.target_port.clone(), port_type));
    }
    if let Some(config) = node.config.as_object() {
        for (key, value) in config {
            if weft_core::project::is_internal_config_key(key) || declared(key) {
                continue;
            }
            // Both anchor halves from the ENTRY: on a node spliced from an
            // included file the key's line lives in that file, and a span
            // paired with the node's own file would jump the wrong buffer.
            let (span, file) = match node.config_spans.get(key) {
                Some(s) => (s.span, s.source_file.clone()),
                None => (Span::default(), node.source_file.clone()),
            };
            if is_output(key) {
                errors.push(EnrichError { code: "enrich", span, file, subjects: vec![node.id.clone()], message: output_takes_no_value(key) });
                continue;
            }
            if value.is_null() {
                errors.push(EnrichError { code: "enrich", span, file, subjects: vec![node.id.clone()], message: format!(
                    "node '{}': config key '{}' creates a port, and `null` says nothing about \
                     its type. Declare it (`{}: Type` in the signature) or give it a value",
                    node.id, key, key,
                )});
                continue;
            }
            // The node's type for what it creates, as for a wired key; else
            // the type the value states (a metadata wire's), else the
            // type its JSON reads as.
            let port_type = features.custom_input_type.clone()
                .or_else(|| node.port_literal_types.get(key).cloned())
                .unwrap_or_else(|| WeftType::infer(value));
            created.push((span, key.clone(), port_type));
        }
    }
    created.sort_by_key(|(span, _, _)| (span.start_line, span.start_column));
    // One port per NAME, first written wins. Two lines can name the same
    // port (a wire and a literal, or two wires): that is a real mistake,
    // and validate names it (`duplicate-input-port` /
    // `port-double-driven`). Creating the port twice on top of it would
    // bury that message under a second one about the port list.
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
    created.retain(|(_, name, _)| seen.insert(name.clone()));

    created
        .into_iter()
        .map(|(_, name, port_type)| {
            let port_type = materialize_auto_type_vars(&port_type, &name);
            // Required unless the node type says its created inputs are
            // optional by nature, or this key carries the `?` marker.
            let required =
                !features.join && !node.optional_ports.contains(&name);
            InputDefinition::from_wire_port(PortDefinition {
                name,
                port_type,
                required,
                description: None,
                synthesized_from_carry: false,
                // Created by a config KEY, not the header: must never
                // round-trip into the signature.
                declared_type: None,
            })
            // A key's `?` (or a join's branch) runs without it even when
            // its wire closed.
            .with_optional(!required)
        })
        .collect()
}

#[cfg(test)]
mod binding_tests {
    use super::*;

    fn parse(s: &str) -> WeftType {
        weft_core::weft_type::WeftType::parse(s).expect("type parses")
    }

    /// Layer-1: element-wise binding through Generator ports, and
    /// through a NOMINAL ALIAS of one (the match peels `structural()`,
    /// and what binds is the unpeeled type so the alias name survives).
    #[test]
    fn generator_element_binds_through_nominal_aliases() {
        // Bare: Generator[T] <- Generator[Number] binds T = Number.
        let mut out = Vec::new();
        collect_type_var_bindings(
            &parse("Generator[T]"),
            &parse("Generator[Number]"),
            &mut out,
        );
        assert_eq!(out, vec![("T".to_string(), parse("Number"))]);

        // Aliased source: Feed = Generator[Number] binds the same.
        let feed = WeftType::Named {
            name: "Feed".into(),
            body: Box::new(parse("Generator[Number]")),
        };
        let mut out = Vec::new();
        collect_type_var_bindings(&parse("Generator[T]"), &feed, &mut out);
        assert_eq!(out, vec![("T".to_string(), parse("Number"))]);

        // Aliased LIST source into List[T] binds T to the alias's
        // element too (same peel, and the UNPEELED element binds).
        let history = WeftType::Named {
            name: "ChatHistory".into(),
            body: Box::new(parse("List[Number]")),
        };
        let mut out = Vec::new();
        collect_type_var_bindings(&parse("List[T]"), &history, &mut out);
        assert_eq!(out, vec![("T".to_string(), parse("Number"))]);

        // A bare T never binds from a WHOLE stream, aliased or not.
        let mut out = Vec::new();
        collect_type_var_bindings(&parse("T"), &feed, &mut out);
        assert!(out.is_empty(), "a whole stream never instantiates a typevar: {out:?}");
    }
}
