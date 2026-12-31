// The connection vocabulary: a service's recipe as the connect surfaces
// read it, a stored connection as the store lists it, and whose credential
// a connection is. Shared by the editor's connection picker (through the
// graph protocol, which re-exports it) and an instance's connect page.

/** The credentials of a service's OAuth app: a mandatory display
 *  label (the connection list's middle column), client id, secret
 *  (absent for a public PKCE client, and FORBIDDEN on project-declared
 *  apps: metadata is source), and any registrationFields extras. */
// SYNC: AppRegistration <-> crates/weft-core/src/access/spec.rs AppRegistration
export interface AppRegistration {
  label: string;
  client_id: string;
  client_secret?: string;
  /** registrationFields extras, flattened alongside id + secret. */
  [key: string]: string | undefined;
}

/** How grants coexist across projects (a provider property). */
// SYNC: GrantCoexistence <-> crates/weft-core/src/access/spec.rs GrantCoexistence
export type GrantCoexistence = 'coexisting' | 'exclusive';

/** One pasted credential field on the connect form. */
// SYNC: CredentialFieldWire <-> crates/weft-core/src/access/spec.rs CredentialField
export interface CredentialFieldWire {
  name: string;
  label?: string;
  /** The connect accepts this field empty (an app-level token only
   *  some uses of the service need); default false. */
  optional?: boolean;
  /** Render as a password field; default true. */
  secret?: boolean;
  placeholder?: string;
  /** The values the field takes, when it is a choice: the form draws a
   *  dropdown of the labels and stores the chosen value. Absent or
   *  empty for a field the person types. */
  options?: FieldOptionWire[];
}

/** One choice of a field with `options`. */
// SYNC: FieldOptionWire <-> crates/weft-core/src/access/spec.rs FieldOption
export interface FieldOptionWire {
  /** What is stored when this choice is made. */
  value: string;
  /** What the form shows; the value itself when absent. */
  label?: string;
}

/** A how-to-get-it guide: a pre-filled creation link and ordered steps.
 *  Both may embed `{permissions}` (see `guideSteps` / `guideLink`). */
// SYNC: GuideWire <-> crates/weft-core/src/access/spec.rs Guide
export interface GuideWire {
  link?: string;
  steps: string[];
}

/** One way to sign in to a pasted-credential service: what the person
 *  pastes, how they get it, and where it may be used. A service offers
 *  one (an API key) or a choice (a subscription's token or an API key). */
// SYNC: LoginWayWire <-> crates/weft-core/src/access/spec.rs LoginWay
export interface LoginWayWire {
  /** What the connection records (`GrantSummary.way`); `DEFAULT_WAY`
   *  when left out, which only a service offering one way does. */
  id?: string;
  /** What the choice shows; set whenever the service offers several. */
  label?: string;
  fields: CredentialFieldWire[];
  guide?: GuideWire;
  /** Offered only on a local install; default false. */
  localOnly?: boolean;
  /** A pasted sign-in weft keeps alive (how the paste is read, and the
   *  call that renews it). The editor never reads inside: the store does. */
  renewal?: unknown;
}

/** The id of a way whose recipe names none. */
// SYNC: DEFAULT_WAY <-> crates/weft-core/src/access/spec.rs DEFAULT_WAY
export const DEFAULT_WAY = 'default';

/** One connect door. */
// SYNC: Door <-> crates/weft-core/src/access/spec.rs Door
export type Door = 'shared' | 'own';

/** One entry of a service's permission catalogue. */
// SYNC: Permission <-> crates/weft-core/src/access/spec.rs Permission
export interface Permission {
  id: string;
  label: string;
  description: string;
  default?: boolean;
  /** Asked for on every consent, whatever is ticked, and never shown to
   *  tick: what the service's test call needs to learn who the account
   *  is. */
  always?: boolean;
  /** This capability creates or reads things INSIDE the credential's
   *  own account, so a runtime-supplied (shared) credential can never
   *  serve it; the editor greys the shared option and resolution
   *  refuses it. */
  ownOnly?: boolean;
  /** The set-up tutorial for this capability, shown as its own
   *  foldable section on the "Your own" page. */
  guide?: GuideWire;
}

// SYNC: VerificationRung <-> crates/weft-core/src/access/spec.rs VerificationRung
export type VerificationRung =
  | 'reports_permissions'
  | 'self_introspect'
  | 'reports_validity'
  | 'probe'
  | 'silent';

// SYNC: VerificationCost <-> crates/weft-core/src/access/spec.rs VerificationCost
export type VerificationCost = 'free' | 'ambiguous' | 'paid';

/** The optional parts of the "Your own" page beyond its paste fields
 *  (which derive from the acquisition; see `ownFields`). */
// SYNC: OwnPage <-> crates/weft-core/src/access/spec.rs OwnPage
export interface OwnPageWire {
  mint?: { url: string; payload: unknown; captures: unknown[] };
  /** How to create the app, for a consent service; a pasted-credential
   *  service's guide lives on each of its ways. */
  guide?: GuideWire;
  /** "I already have a credential": paste it, no app; the server
   *  stores a static-acquisition connection over these fields. */
  paste?: { fields: CredentialFieldWire[] };
}

/** The wire shape of an `AccessSpec` (the parts the editor reads;
 *  auth steps/test calls pass through opaquely to the store). */
// SYNC: AccessSpecWire <-> crates/weft-core/src/access/spec.rs AccessSpec
export interface AccessSpecWire {
  service: string;
  label?: string;
  /** The node runs without a connection picked (a possibly
   *  unauthenticated custom endpoint): no synthesized "no connection
   *  picked" rule, no pinned-open node. Default false: every access
   *  node requires a connection unless it says otherwise. */
  connectionOptional?: boolean;
  grants?: GrantCoexistence;
  /** The connect doors this service offers; default ['own']. */
  doors?: Door[];
  ownPage?: OwnPageWire;
  permissions?: Permission[];
  /** Where the provider's COMPLETE permission list lives, when
   *  `permissions` is a curated subset (Google class); drives the
   *  picker's "missing one? add it to this node's metadata" hint.
   *  Absent = the catalogue is the complete set, no hint. */
  allPermissionsUrl?: string;
  verification?: { rung?: VerificationRung; cost?: VerificationCost };
  acquisition: {
    // SYNC: kind <-> crates/weft-core/src/access/spec.rs Acquisition
    kind: 'static' | 'oauth2' | 'runtime' | 'mint_jwt';
    /** A `static` service's ways to sign in. */
    ways?: LoginWayWire[];
    /** A `mint_jwt` service's key fields. */
    fields?: CredentialFieldWire[];
    registrationFields?: CredentialFieldWire[];
    grant?: { kind: 'authorization_code' | 'client_credentials'; [key: string]: unknown };
    [key: string]: unknown;
  };
  auth?: unknown[];
  test?: unknown;
  identity?: string;
  /** How the service REPORTS events, by named topic. The editor never
   *  reads inside; the blob rides to the server verbatim (the door
   *  probe records it so the events receiver can verify pushes). */
  events?: Record<string, unknown>;
  /** All-or-nothing groups of optional fields, at least one of which a
   *  connect must fill (a mailbox's receiving vs sending servers). The
   *  connect refuses a half-filled or empty choice, naming the fix. */
  // SYNC: Capability <-> crates/weft-core/src/access/spec.rs Capability
  capabilities?: { label: string; fields: string[] }[];
}

/** A connection row as the store lists it: everything the connection
 *  list renders, never a stored value. */
// SYNC: GrantSummary <-> crates/weft-core/src/access/wire.rs GrantSummary
export interface GrantSummary {
  id: string;
  service: string;
  projectId?: string | null;
  identity?: string | null;
  /** The list's middle column: the app's label, or the user's name for
   *  a pasted credential. */
  label?: string | null;
  /** The way a pasted connection was made with (`LoginWayWire.id`);
   *  absent for one signed in any other way. */
  way?: string | null;
  scopes: string[];
  /** Whether `scopes` came from the provider (verified) or the user's
   *  ticks (claimed); only a verified shortfall marks a node. */
  permissionsVerified: boolean;
  /** Whose credential the row resolves to; 'platform' rows spend credits. */
  owner: CredentialOwner;
  /** The instance of `projectId` whose connection this is; absent for
   *  the author's. */
  instance?: string;
  /** Which door created it; drives the shared-door one-time warning. */
  door: Door;
  expiresAt?: string | null;
  /** The NAMES of the values this connection stores (never the values).
   *  What the live `requiresValues` check compares against. */
  valueNames?: string[];
  /** Whether a credential stands behind the row right now: always for
   *  a stored credential; for a 'platform' row, whether the runtime holds
   *  the key it resolves to. False = picked, nothing behind it. */
  hasCredential: boolean;
}

/// Whose credential a measured call spent: the runtime's own key, the
/// author's own connection, or an instance's own connection.
// SYNC: CredentialOwner <-> crates/weft-core/src/access/mod.rs CredentialOwner
export type CredentialOwner = 'platform' | 'author' | { instance: string };

/// The kind of a `CredentialOwner`, instance id dropped: what a firing's
/// cost row says ("own key", "platform key", "instance's key").
export type CredentialOwnerKind = 'platform' | 'author' | 'instance';

export function credentialOwnerKind(owner: CredentialOwner): CredentialOwnerKind {
  return typeof owner === 'string' ? owner : 'instance';
}

/** One registered app the shared door offers: its label and the FIXED
 *  permission set it covers. A person picks an option; they never tick
 *  permissions on the shared door. */
// SYNC: SharedAppChoice <-> crates/weft-core/src/access/wire.rs SharedAppChoice
export interface SharedAppChoice {
  label: string;
  covers: string[];
}

/** Which doors a connect page offers for a service right now: the
 *  shared-door options backed by something (a door with nothing behind
 *  it is hidden), the runtime-credential flag, and the consent facts. */
// SYNC: DoorsStatus <-> crates/weft-core/src/access/wire.rs DoorsStatus, crates/weft-core/src/access/wire.rs DoorsAnswer (its flattened core)
export interface DoorsStatus {
  sharedApps: SharedAppChoice[];
  sharedCredential: boolean;
  redirectUri: string | null;
  /** Why no browser consent can run (the provider only accepts https
   *  callbacks and this weft has none); paste connects still work. */
  consentBlocked?: string;
  /** The ids of the spec's ways to sign in this install offers, in the
   *  spec's order: a `localOnly` way is left out on a cloud install.
   *  Empty for a service that takes no pasted credential, and for one
   *  none of whose ways works here. */
  offeredWays: string[];
}

/** A connection a connect finished with. */
// SYNC: CompletedConnect <-> crates/weft-core/src/access/wire.rs CompletedConnect
export interface CompletedConnect {
  grant: GrantSummary;
}

/** A browser consent started: the page to open and the nonce to poll. */
// SYNC: StartedConsent <-> crates/weft-core/src/access/wire.rs StartedOAuth
export interface StartedConsent {
  consentUrl: string;
  state: string;
}

/** A consent's outcome once it landed (`null` while still pending; the
 *  poll answers 410 once nothing is live under the state). */
// SYNC: ConsentOutcome <-> crates/weft-access-store/src/flows.rs complete_oauth, read_connect_result (the parked result_json), crates/weft-cli/src/commands/connect.rs ConnectOutcome
export type ConsentOutcome = { grant?: GrantSummary; error?: string } | null;

// The ways a `remote_select` field can be filled, in preference order.
// SYNC: ResourceSource <-> crates/weft-core/src/node.rs ResourceSource
export type ResourceSource =
  /** Options recorded on the connection during sign-in; free. */
  | { kind: 'granted'; from: string; label: string; value: string }
  /** Call the service and enumerate; needs `requires` on the
   *  connection, unless the lookup is `public` (credential-free, stands
   *  with no connection). */
  | ({ kind: 'list'; requires?: string[] } & Lookup)
  /** The provider's own chooser, declared entirely by the node, run on a
   *  weft-served page in the person's browser. Choosing GRANTS the
   *  picked resource. */
  | { kind: 'picker'; script: string; code: string; grants?: string[]; mimeTypes?: string[] }
  /** Paste a link; the pattern's first capture group is the id. */
  | { kind: 'from_url'; pattern: string };

// The declarative list request behind a `list` source.
// SYNC: Lookup <-> crates/weft-core/src/node.rs Lookup
export interface Lookup {
  /** GET URL; `{query}` interpolates the search text, `{<parent>}` a
   *  dependsOn parent's picked id. */
  get: string;
  /** Dotted path to the items array in the response. */
  items: string;
  /** Dotted path (per item) for the display label. */
  label: string;
  /** Dotted path (per item) for the stored id. */
  value: string;
  page?: PageSpec;
  /** The endpoint is public: called with no credential. */
  public?: boolean;
  /** Keep only the items holding each value at its dotted path (per
   *  item), compared as JSON; applied server-side. */
  where?: Record<string, unknown>;
  /** Where a refusal answered with a success status sits; read server-side. */
  errorPath?: string;
  /** A success flag (Slack's `ok`): anything there but `true` or `null`
   *  refuses, nothing there passes; read server-side. */
  okPath?: string;
}

// SYNC: PageSpec <-> crates/weft-core/src/node.rs PageSpec
export interface PageSpec {
  cursorParam: string;
  cursorPath: string;
}

/** One option a lookup offers: the id stored, the label shown. */
// SYNC: LookupItem <-> crates/weft-core/src/access/lookup.rs LookupItem
export interface LookupItem {
  id: string;
  label: string;
}

/** One page of a lookup, and where the next one starts. */
// SYNC: LookupPage <-> crates/weft-core/src/access/lookup.rs LookupPage
export interface LookupPage {
  items: LookupItem[];
  nextCursor: string | null;
}

/** A provider chooser's outcome once the person finished it (`null`
 *  while it is still open; the poll answers 410 once nothing is live
 *  under the state). */
// SYNC: PickerOutcome <-> crates/weft-dispatcher/src/api/access.rs picker_result (the parked shapes)
export type PickerOutcome = { picked?: LookupItem; cancelled?: boolean; error?: string } | null;

/** Whose connection signs a `remote_select` field. A `list` lookup runs
 *  server-side, so any connection signs it; a `picker` or `granted`
 *  source hands the connection to the person's own browser, so it only
 *  runs on their OWN connection. */
// SYNC: FieldConnection <-> crates/weft-core/src/instance_door.rs FieldConnection
export type FieldConnection = 'none' | 'own' | 'shared';

/** One field a door fills, at one place of the program: a field each
 *  instance fills, as the instance door lists it, or a connection the
 *  program picks on the install, as the program door lists it (there
 *  `value` is the picked connection's handle, `needed` whether a run is
 *  refused without one, `fallback` is never set and `connection` is
 *  `none`). */
// SYNC: FilledField <-> crates/weft-core/src/instance_door.rs FilledField
export interface FilledField {
  /** The node, spelled the way the program writes it; with `field`, the
   *  key the instance's value is stored under. */
  node: string;
  field: string;
  nodeType: string;
  label?: string;
  /** The input as its node declares it. */
  input: InputDefinition;
  /** What an instance given nothing gets. */
  fallback?: unknown;
  /** Whether a run needs the instance's value here. */
  needed: boolean;
  /** For a connection field, the service's recipe. */
  spec?: AccessSpecWire;
  /** For a `remote_select` field, the connection wired to it for this
   *  instance and whose it is; `none` for any other field. */
  connection: FieldConnection;
  /** What the instance was given (a connection reads as its handle). */
  value?: unknown;
}

/** A value to give one field. */
// SYNC: InstanceValueInput <-> crates/weft-core/src/run_spec.rs InstanceValueInput
export interface InstanceValueInput {
  node: string;
  field: string;
  value: unknown;
}

/** One instance-filled field, named: `field` of the node at `node`. */
// SYNC: InstanceFieldRef <-> crates/weft-core/src/run_spec.rs InstanceFieldRef
export interface InstanceFieldRef {
  node: string;
  field: string;
}

/** `PUT /instance/values`: values to give, and fields to clear, at once. */
// SYNC: ValuesRequest <-> crates/weft-core/src/instance_door.rs ValuesRequest
export interface ValuesRequest {
  set: InstanceValueInput[];
  clear: InstanceFieldRef[];
}

/** `POST /instance/lookup`: which list of which field, by the position of
 *  its source in the field's `sources`. */
// SYNC: InstanceLookupRequest <-> crates/weft-dispatcher/src/api/instance_door.rs LookupRequest
export interface InstanceLookupRequest {
  node: string;
  field: string;
  source: number;
  query?: string;
  parents?: Record<string, string>;
  cursor?: string | null;
}

/** `POST /instance/picker`: which field's chooser to open, by the position
 *  of its `picker` source. */
// SYNC: InstancePickerRequest <-> crates/weft-dispatcher/src/api/instance_door.rs PickerRequest
export interface InstancePickerRequest {
  node: string;
  field: string;
  source: number;
}

/** What a change of the fields a door fills did beyond storing: the
 *  triggers set up again because they read a changed value, and the
 *  connections forgotten because the change left nothing on the install
 *  using them (only the program door forgets any; absent when none). */
// SYNC: ValuesChanged <-> crates/weft-core/src/instance_door.rs ValuesChanged
export interface ValuesChanged {
  rearmed: string[];
  forgotten?: string[];
}

/** `POST /program/connections/direct`'s answer: the connection made, and
 *  what picking it did. */
// SYNC: ProgramConnected <-> crates/weft-core/src/instance_door.rs ProgramConnected
export interface ProgramConnected extends CompletedConnect, ValuesChanged {}

/// One of the two things that can drive an input: a constant written in
/// the source (any spelling: braces, statement, `@file`, `@asset`), or a
/// value another node produces at run time (an edge, a dotted value in
/// the braces, an inline node).
// SYNC: AcceptedForm <-> crates/weft-core/src/node.rs AcceptedForm
export type AcceptedForm = 'literal' | 'wire';

/// Which drivers an input takes, as the list of accepted forms. Absent
/// on an input means both. A port never adds a form; it only removes
/// one, and the compiler resolves the list onto every instance input.
// SYNC: Accepts <-> crates/weft-core/src/node.rs Accepts
export type Accepts = AcceptedForm[];

/// A pure WIRE port on a node instance's output side or a group/loop
/// interface. Inputs are the richer `InputDefinition`.
// SYNC: PortDefinition <-> crates/weft-core/src/project.rs PortDefinition
export interface PortDefinition {
  name: string;
  portType: string;
  /// Whether the node waits for a value here. Inputs only: an output
  /// carries no optionality and is always `true` here.
  required: boolean;
  description?: string;
  /// True iff this port was auto-synthesized by the loop-lowering pass
  /// (the input side of a carry port). The editor renders it as a ghost
  /// mirror of the matching carry output. Never user-editable; the user
  /// changes the output's role to remove the synthesized input.
  synthesizedFromCarry?: boolean;
  /// The type the SOURCE header declares for this port, verbatim (a typo
  /// included); the empty string when the header names the port with no
  /// type (`(x)`, whose type is then its own variable `T__x`); absent
  /// when the header does not declare it (a catalog port, a
  /// config-derived one, a synthesized one). The editor rewrites the header from THIS,
  /// never from `portType`: the rendered type may be an
  /// inference-resolved instantiation of a generic, which must not get
  /// frozen into source as if the author wrote it.
  // Declared once here and inherited by InputDefinition (Rust flattens
  // its PortDefinition into InputDefinition the same way).
  // SYNC: PortDefinition.declaredType <-> crates/weft-core/src/project.rs PortDefinition.declared_type
  declaredType?: string;
}

/// A source range, as the compiler reports it. Lives here, beside the
/// ports, because a metadata port carries one.
export interface Span {
  startLine: number;
  startColumn: number;
  endLine: number;
  endColumn: number;
}

/// A metadata port's value written from other metadata ports: JSON in
/// which a name stands for the named port's value, and `...name` inside a
/// list for that list's items.
// SYNC: MetadataExpr <-> crates/weft-core/src/project.rs MetadataExpr
export type MetadataExpr =
  | { kind: 'literal'; value: unknown }
  | { kind: 'port'; source: string; port: string; path?: string[] }
  | { kind: 'list'; items: { spread?: boolean; value: MetadataExpr }[] }
  | { kind: 'object'; fields: { key: string; value: MetadataExpr }[] };

/// A port whose value is written when the program is written, never
/// computed by a run. It sits on the output side of a node or a group,
/// and is declared in code only; a wire leaving it is a metadata wire, which
/// the compiler resolves when the program compiles, by writing `value`
/// into the input the wire points at. A node type declares its own in
/// `metadata.json`, a group or a loop in its header (`*tool: LlmTool`)
/// with the value written in its body (`self.tool = { ... }`), in full or
/// gathered from other metadata ports (`written`).
// SYNC: MetadataPort <-> crates/weft-core/src/project.rs MetadataPort, packages/weft-graph/src/protocol.ts MetadataPort
export interface MetadataPort {
  name: string;
  /// The type, as a wire type string.
  type: string;
  description?: string;
  /// The value. Absent on a group's until its body writes one, and on an
  /// included file's opaque node when the file takes it from another
  /// metadata port.
  value?: unknown;
  /// The value as a group's body writes it when it takes part of it from
  /// other metadata ports (`self.tools = [...screen.tools, pause.tool]`),
  /// each name scoped to the id it names. Absent on a value written out in
  /// full, and on a node's.
  // SYNC: MetadataPort.written <-> crates/weft-core/src/project.rs MetadataPort.written
  written?: MetadataExpr;
  /// Where a group's body writes the value, so an edit rewrites it in
  /// place. Absent on a node's.
  span?: Span;
  /// The type as a group's header spells it, which a header rewrite
  /// writes back (the same contract as `PortDefinition.declaredType`).
  /// Absent on a node's.
  declaredType?: string;
}

/// One INPUT on a node instance, enriched: accepted drivers resolved and
/// the editor surface (widget/default/label/placeholder) stamped by the
/// compiler, so the editor never re-derives any of it. The optional
/// members are only absent on a locally-added port that has not
/// round-tripped through a parse yet.
// SYNC: InputDefinition <-> crates/weft-core/src/project.rs InputDefinition
export interface InputDefinition extends PortDefinition {
  // SYNC: InputDefinition.accepts <-> crates/weft-core/src/project.rs InputDefinition.accepts
  accepts?: Accepts;
  /// The program wrote `x?:` (or a key creating the port written
  /// `x?:`): the node runs without it even when wired and the wire
  /// closed. Never with `required`. With neither flag, the node runs
  /// without it while unwired and needs it once wired (`inputIsRequired`
  /// in the graph protocol is the one reading).
  // SYNC: InputDefinition.optional <-> crates/weft-core/src/project.rs InputDefinition.optional
  optional?: boolean;
  /// A container's input that holds nothing: every input of a group or
  /// an included file, and a loop's except the ones it iterates (`over`)
  /// or carries (`carry`). It hands what reaches it straight to the nodes
  /// inside, so it is never required or optional itself (the compiler
  /// refuses `x?:` on it, and the editor writes it `x:`); whether it must
  /// be connected is what those nodes need.
  // SYNC: InputDefinition.passesThrough <-> crates/weft-core/src/project.rs InputDefinition.passes_through
  passesThrough?: boolean;
  // SYNC: InputDefinition.widget <-> crates/weft-core/src/project.rs InputDefinition.widget
  widget?: Widget;
  default?: unknown;
  label?: string;
  placeholder?: string;
  /// True when the input comes from the node type's own spec (a
  /// setting), absent for instance-added ports (custom header ports,
  /// form-derived ports).
  // SYNC: InputDefinition.fromSpec <-> crates/weft-core/src/project.rs InputDefinition.from_spec
  fromSpec?: boolean;
  /// The permissions THIS consumer needs on the wired connection
  /// (Access-typed inputs only). The editor's live check compares them
  /// against the picked connection's granted set; the runtime stamps
  /// them onto the marker for the resolve-time backstop.
  // SYNC: InputDefinition.requiresScopes <-> crates/weft-core/src/project.rs InputDefinition.requires_scopes
  requiresScopes?: string[];
  /// The stored VALUES this input needs on the wired connection
  /// (Access-typed inputs only), for a service whose optional fields
  /// decide what a connection can do. Same three check points; unlike
  /// permissions a shortfall is never "unknown", so it always marks.
  // SYNC: InputDefinition.requiresValues <-> crates/weft-core/src/project.rs InputDefinition.requires_values
  requiresValues?: string[];
  /// A blank text on this optional String input is a value (mirrored
  /// from the metadata's `keepsBlank`); without it a blank is absent.
  // SYNC: InputDefinition.keepsBlank <-> crates/weft-core/src/project.rs InputDefinition.keeps_blank
  keepsBlank?: boolean;
}

// The editor control an input renders. Every key a widget object may
// carry, one per Rust variant payload. No index signature: the Rust
// side rejects unknown keys, so a key that is not listed here cannot
// survive a metadata load and must not typecheck.
// A DISCRIMINATED union mirroring the Rust tagged enum, one member per
// variant with only its own payload: an options-less select or a
// sources-less remote_select cannot typecheck (Rust already refuses
// them at metadata load), and adding a Rust variant without a member
// here breaks every exhaustive switch instead of shipping unhandled.
// The languages a code widget can highlight: the one list on the TS
// side. Metadata naming any other word is refused at load by Rust.
// SYNC: CodeLanguage <-> crates/weft-core/src/node.rs CodeLanguage
export type CodeLanguage = 'python' | 'javascript' | 'sql' | 'json';

// SYNC: Widget <-> crates/weft-core/src/node.rs Widget
export type Widget =
  | { kind: 'text' }
  | { kind: 'textarea' }
  /// Syntax highlighting language, one of `CodeLanguage`.
  | { kind: 'code'; language: CodeLanguage }
  /// `step` is the input's granularity (arrow/slider increment).
  | { kind: 'number'; min?: number | null; max?: number | null; step?: number | null }
  | { kind: 'checkbox' }
  /// A calendar-and-clock picker; the stored String is ISO-8601 with
  /// the picker's own zone offset.
  | { kind: 'datetime' }
  /// `freeText`: the options are suggestions (model ids, voices), so
  /// the user may type a value outside them and nothing refuses it.
  | { kind: 'select'; options: string[]; freeText?: boolean }
  | { kind: 'multiselect'; options: string[]; freeText?: boolean }
  | { kind: 'password' }
  /// The connection picker; `service` and `optional` are
  /// compiler-stamped from the node metadata's recipe
  /// (`service.service` / `service.connectionOptional`). `optional` =
  /// the node runs without a connection, so the editor neither pins
  /// the unconnected node open nor gates the run on it.
  | { kind: 'access'; service?: string | null; optional?: boolean }
  /// Pick a resource on the connected service. `access` names this
  /// node's Access input; `sources` are the fill ways in preference
  /// order; `dependsOn` are parent inputs for drill-down.
  | {
      kind: 'remote_select';
      access: string;
      sources: ResourceSource[];
      dependsOn?: string[];
      /// The user may type a value the sources never listed (the
      /// fetched list is suggestions, not a closed set).
      freeText?: boolean;
    }
  /// Build the list of config entries a node's ports come from.
  | { kind: 'entry_list' }
  /// A list of short text values, added and removed one at a time.
  | { kind: 'text_list' }
  /// Editor file picker. `type` is the declared weft file type
  /// (Image/Audio/Video/Blob/File); `accept` optionally narrows the
  /// derived filter; `multiple` means the port holds several files, so
  /// the control keeps a list and writes one marker per file.
  // SYNC: Widget.type <-> crates/weft-core/src/node.rs Widget::FileDrop file_type
  | { kind: 'file_drop'; accept?: string | null; type: string; multiple?: boolean };
