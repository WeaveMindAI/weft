//! ReceiveEmail: fires once for each email that lands in the connected
//! inbox.
//!
//!   - `setup_trigger`: register a held IMAP pipe that keeps its place.
//!     The language owns the connection (dial, sign in with the
//!     mailbox's stored credentials, keep the IDLE alive, reconnect on
//!     drop) and the place: the UID of the last mail handed on, under
//!     the inbox's UIDVALIDITY. On the server's new-mail announcement,
//!     and after every reconnect, it asks the server for the UIDs after
//!     that one and fires once per mail.
//!
//!   - `run`: the fire says which mail (`numbering` is the UIDVALIDITY,
//!     `number` the UID). The body borrows a signed-in IMAP connection
//!     from the worker's pool for that mailbox (`ctx.pool`), reads that
//!     one mail without touching its flags (`BODY.PEEK[]`), so a run
//!     played again reads the same mail again, and gives the connection
//!     back. It applies the from/subject filters, and marks the mail
//!     read only when `markRead` asks for it. Mail servers allow few
//!     connections per account (Gmail: 15, every mail program of the
//!     account counted), which is why runs share a few
//!     ([`MOST_AT_ONCE`]) and never sign in each for itself.

use async_trait::async_trait;
use serde_json::Value;
use tokio::io::{AsyncRead, AsyncWrite};

use weft::signal::{Framing, ScriptStep, SocketFrame, StreamListen, StreamPlace};
use weft::{Access, Node, NodeManifest, RunContext, WeftResult};

#[derive(NodeManifest)]
pub struct ReceiveEmailNode;

/// The largest mail a run reads. A larger one fails its own run,
/// naming its size, and stays in the inbox as it was.
pub const MAX_MAIL_BYTES: u32 = 25 * 1024 * 1024;

/// The most connections one worker keeps signed in to one mailbox for its
/// runs; a run past it waits for one to come back. Three, because the
/// account's allowance (15 on Gmail) is also what the trigger's watch, the
/// person's own mail programs and every other worker of the program draw
/// on, and because a read holds its connection for a few round trips, so
/// three already carry many mails a second.
pub const MOST_AT_ONCE: usize = 3;

/// How long a signed-in connection may sit unused in the pool before it is
/// closed. A minute serves the mails of one burst with one sign-in each
/// lane; longer would keep places of the account's allowance taken while
/// nothing is read, and the pool hands out nothing idle past it either.
pub const IDLE_CLOSE: std::time::Duration = std::time::Duration::from_secs(60);

/// How many times a sign-in is made when the server refuses it for too many
/// connections, and how long the wait is before the second time (twice as
/// long before each one after): 2, 4 and 8 seconds, so a run gives up
/// after about a quarter of a minute.
const SIGN_IN_TRIES: u32 = 4;
const SIGN_IN_WAIT: std::time::Duration = std::time::Duration::from_secs(2);
/// What the server answers the watch's LOGIN (`a1`) with when it refuses
/// the user or the password: a `NO` that speaks of the sign-in, the words
/// [`says_too_many_connections`] also reads as "about signing in". A `NO`
/// for another reason (no room, try later) is a refused step, tried again.
const SIGN_IN_REFUSED: &str = r"(?i)^a1 NO.*(login|log in|authenticat|password|credential)";

#[cfg(feature = "node-tests")]
mod tests;

fn text(body: &str) -> SocketFrame {
    SocketFrame::Text { body: body.into() }
}

#[async_trait]
impl Node for ReceiveEmailNode {
    #[cfg(feature = "node-tests")]
    fn tests(&self) -> Vec<weft::NodeTest> {
        tests::tests()
    }

    async fn setup_trigger(&self, ctx: RunContext) -> WeftResult<()> {
        let account: Access = ctx.inputs.get("account")?;
        // The IMAP watch dialogue: sign in, open the inbox (whose answer
        // says UIDVALIDITY and UIDNEXT), hold an IDLE. The server
        // announces arrivals as "* N EXISTS" (or RECENT). The heartbeat
        // re-issues the IDLE inside the 29-minute window RFC 2177 allows.
        let watch = StreamListen::new(
            "{imapHost}:{imapPort}",
            Framing::Delimiter { bytes: "\r\n".into() },
            r"^\* \d+ (EXISTS|RECENT)",
        )
        .with_access(&account)
        .step(text("a1 LOGIN {user|quoted} {password|quoted}\r\n"), "^a1 OK")
        .step(text("a2 SELECT INBOX\r\n"), "^a2 OK")
        .step(text("a3 IDLE\r\n"), r"^\+")
        // A refused step, or the server leaving, is the reason the node
        // shows. A `NO` to the LOGIN that speaks of the sign-in is the
        // password being wrong: it is not sent again.
        .refused_by(r"^a\d+ (NO|BAD)|^\* BYE", Some(SIGN_IN_REFUSED))
        .with_heartbeat(text("DONE\r\na9 IDLE\r\n"), 25 * 60)
        // Which mails came after the last one handed on: leave the IDLE,
        // list the UIDs from the next one up, idle again. `UID FETCH
        // n:*` always answers with the newest mail even when its UID is
        // below n; the language passes over numbers it already handed on.
        .keeping_place(StreamPlace {
            numbering: r"\[UIDVALIDITY (\d+)\]".into(),
            next: r"\[UIDNEXT (\d+)\]".into(),
            ask: vec![
                ScriptStep { send: text("DONE\r\n"), until: r"^a\d+ OK".into() },
                ScriptStep { send: text("a4 UID FETCH {from}:* (UID)\r\n"), until: "^a4 OK".into() },
                ScriptStep { send: text("a9 IDLE\r\n"), until: r"^\+".into() },
            ],
            // A refused command is no "nothing new": the connection is
            // dropped saying what the server answered, and the next one
            // asks again.
            ask_fails: Some(r"^a\d+ (NO|BAD)".into()),
            item: r"^\* \d+ FETCH \(.*\bUID (\d+)".into(),
        });
        ctx.register_signal(watch).await
    }

    async fn run(&self, ctx: RunContext) -> WeftResult<()> {
        let account: Access = ctx.inputs.get("account")?;
        let conn = ctx.open(&account).await?;
        receive(ctx, &conn, |address| {
            let conn = &conn;
            async move { conn.tls_connect(&address).await }
        })
        .await
    }
}

/// The run: read the mail its fire names in the mailbox `conn` stores, on a
/// connection borrowed from the worker's pool for it, opened by `connect`
/// (given `host:port`) when none is idle.
pub async fn receive<S, C, F>(ctx: RunContext, conn: &weft::access::OpenedConnection, connect: C) -> WeftResult<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + std::fmt::Debug + 'static,
    C: Fn(String) -> F + Send + Sync,
    F: std::future::Future<Output = Result<S, String>> + Send,
{
    let wanted = Wanted {
        from_contains: ctx.inputs.opt("fromContains")?,
        subject_contains: ctx.inputs.opt("subjectContains")?,
        mark_read: ctx.inputs.opt("markRead")?.unwrap_or(false),
    };
    let max_body_chars: usize = ctx.inputs.get("maxBodyChars")?;
    let numbering: String = ctx.wake.get("numbering")?;
    let number: u64 = ctx.wake.get("number")?;

    let imap = super::mailbox::imap(conn)?;
    let failed = |why: String| weft::WeftError::NodeFailed(format!("reading mail {number} of the inbox over IMAP: {why}"));
    let read = loop {
        // Held here, outside the read: a run cancelled while it reads
        // drops it with the read half done, and the pool lets go of a
        // connection dropped by a cancelled run.
        let mut borrowed = borrow(&ctx, &imap, &connect).await.map_err(|e| match e {
            weft::WeftError::NodeFailed(why) => failed(why),
            other => other,
        })?;
        let sat_idle = std::mem::replace(&mut borrowed.sat_idle, true);
        match ctx.cancellation().race(read_mail(&mut borrowed.session, &numbering, number, &wanted)).await? {
            // A mail that could not be marked read was read all the same:
            // the run goes on with it, and says below what was not done.
            Ok(read) => {
                if matches!(read.not_marked, Some(Unread::Broken(_))) {
                    borrowed.discard();
                }
                break read;
            }
            // The connection answered in full: it goes back to the pool.
            Err(Unread::Mail(why)) => return Err(failed(why)),
            // The server closed it while it sat in the pool. Opening the
            // inbox changes nothing, so asking again on another is safe.
            Err(Unread::NoInbox(_)) if sat_idle => borrowed.discard(),
            Err(Unread::NoInbox(why) | Unread::Broken(why)) => {
                borrowed.discard();
                return Err(failed(why));
            }
        }
    };

    if let Some(why) = &read.not_marked {
        ctx.log(
            weft::context::LogLevel::Warn,
            format!("mail {number} was read, but `markRead` could not be done, so it is still unread in the inbox: {}", why.why()),
        )
        .await?;
    }
    // A mail the filters reject ends the run here, with the ports
    // closed.
    let Some(mail) = read.mail else {
        return ctx.pulse_downstream(weft::node::NodeOutput::new()).await;
    };
    ctx.pulse_downstream(ctx.fan_declared(&mail.bounded(max_body_chars))).await
}

/// A signed-in connection to a mailbox, as the worker's pool holds it.
pub struct SignedIn<S: AsyncRead + AsyncWrite + Unpin + Send + std::fmt::Debug> {
    session: async_imap::Session<S>,
    /// What it signed in with, so a connection made before the password
    /// changed is never handed to a run that has the new one.
    password: String,
    /// Whether it has been in the pool: the server may have closed it
    /// there.
    sat_idle: bool,
}

/// A signed-in connection to the mailbox from this worker's pool for it,
/// shared by every run that reads that mailbox (same server, same user),
/// whichever trigger started it: an idle one, else a new sign-in.
async fn borrow<S, C, F>(ctx: &RunContext, imap: &super::mailbox::Imap, connect: &C) -> WeftResult<weft::shared::pool::Lease<SignedIn<S>>>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + std::fmt::Debug + 'static,
    C: Fn(String) -> F + Send + Sync,
    F: std::future::Future<Output = Result<S, String>> + Send,
{
    let mailbox = format!("imap:{}:{}", imap.address, imap.user);
    ctx.pool(mailbox.as_str(), |()| async move {
        let session = ctx
            .cancellation()
            .race(sign_in_patiently(|| connect(imap.address.clone()), SIGN_IN_WAIT, Mailbox { user: &imap.user, password: &imap.password }))
            .await?
            .map_err(weft::WeftError::NodeFailed)?;
        Ok::<_, weft::WeftError>(SignedIn { session, password: imap.password.clone(), sat_idle: false })
    })
    .max(MOST_AT_ONCE)
    .idle_close(IDLE_CLOSE)
    .check(|held: &mut SignedIn<S>| held.password == imap.password)
    .take()
    .await
}

/// What a run wants of its mail.
#[derive(Debug, Default, Clone)]
pub struct Wanted {
    pub from_contains: Option<String>,
    pub subject_contains: Option<String>,
    pub mark_read: bool,
}

impl Wanted {
    /// Whether a mail passes the from and subject filters, read on the
    /// whole of each header, before anything is cut for a port.
    fn passes(&self, mail: &Mail) -> bool {
        let has = |value: &str, wanted: &Option<String>| wanted.as_deref().is_none_or(|w| value.contains(w));
        has(&mail.from.join(", "), &self.from_contains) && has(&mail.subject, &self.subject_contains)
    }
}

/// Who a run signs in to the mailbox as.
#[derive(Clone, Copy)]
pub struct Mailbox<'a> {
    pub user: &'a str,
    pub password: &'a str,
}

/// Why a sign-in failed.
#[derive(Debug, PartialEq)]
pub enum NotSignedIn {
    /// The server refused the sign-in because the mailbox has too many
    /// connections open: one closing makes room, so it is worth another
    /// try.
    TooManyConnections(String),
    /// The server closed the connection in answer to the sign-in, with no
    /// answer to it. What it said as it left (a `* BYE` line) does not
    /// reach this node: the mail library passes over it. It is no refusal
    /// of the password (that is an answer, a `NO`), so it is worth
    /// another try, like any connection that drops.
    HungUp(String),
    /// Anything else: trying again would end the same way.
    Failed(String),
}

impl NotSignedIn {
    pub fn why(&self) -> &str {
        match self {
            NotSignedIn::TooManyConnections(why) | NotSignedIn::HungUp(why) | NotSignedIn::Failed(why) => why,
        }
    }
}

/// Why a mail could not be read, and what that says of the connection it
/// was asked on.
#[derive(Debug, PartialEq)]
pub enum Unread {
    /// The server answered in full, and the answer is that this mail
    /// cannot be read (gone, too large, the inbox numbered afresh). The
    /// connection is as good as before.
    Mail(String),
    /// Opening the inbox, the first thing asked, got no good answer. On a
    /// connection that sat in the pool this is the server having closed
    /// it meanwhile.
    NoInbox(String),
    /// An answer failed or stopped part way: what the server sends next on
    /// this connection may belong to it, so the connection is never used
    /// again.
    Broken(String),
}

impl Unread {
    pub fn why(&self) -> &str {
        match self {
            Unread::Mail(why) | Unread::NoInbox(why) | Unread::Broken(why) => why,
        }
    }
}

/// Whether a server's refusal says the mailbox has too many connections
/// open. Servers word it their own way: Gmail answers `Too many
/// simultaneous connections`, Dovecot `Maximum number of connections from
/// user+IP exceeded`. A refusal that speaks of the login or of
/// authentication is never one (`Too many failed login attempts` locks the
/// account, and another sign-in makes it worse), nor is one that names no
/// connection.
fn says_too_many_connections(refusal: &str) -> bool {
    let said = refusal.to_lowercase();
    let about_signing_in = ["login", "log in", "authenticat", "password", "credential"].iter().any(|words| said.contains(words));
    let too_many = said.contains("too many") || said.contains("maximum number of");
    too_many && said.contains("connection") && !about_signing_in
}

/// [`sign_in`] over a pipe `connect` opens, made again (on a new pipe,
/// after `wait`, then twice as long each time) when the server refuses it
/// for too many connections or closes the connection in answer to it,
/// [`SIGN_IN_TRIES`] times in all. Every other failure fails at once.
pub async fn sign_in_patiently<S, C, F>(mut connect: C, mut wait: std::time::Duration, mailbox: Mailbox<'_>) -> Result<async_imap::Session<S>, String>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + std::fmt::Debug,
    C: FnMut() -> F,
    F: std::future::Future<Output = Result<S, String>>,
{
    /// What to do about a mailbox with no room left, said to the person.
    const NO_ROOM: &str = "close other mail programs signed in to it (weft keeps one connection for the trigger's watch, and each worker a few for its runs)";
    let mut tries = 1;
    loop {
        match sign_in(connect().await?, mailbox).await {
            Ok(session) => return Ok(session),
            Err(NotSignedIn::Failed(why)) => return Err(why),
            Err(NotSignedIn::TooManyConnections(why)) if tries == SIGN_IN_TRIES => {
                return Err(format!("{why} (tried {SIGN_IN_TRIES} times). The mailbox has too many connections open: {NO_ROOM}"));
            }
            Err(NotSignedIn::HungUp(why)) if tries == SIGN_IN_TRIES => {
                return Err(format!("{why} (tried {SIGN_IN_TRIES} times). If the mailbox has too many connections open, {NO_ROOM}"));
            }
            Err(NotSignedIn::TooManyConnections(_) | NotSignedIn::HungUp(_)) => {
                tokio::time::sleep(wait).await;
                wait *= 2;
                tries += 1;
            }
        }
    }
}

/// Sign in to the mailbox over an open pipe to its IMAP server.
pub async fn sign_in<S>(pipe: S, mailbox: Mailbox<'_>) -> Result<async_imap::Session<S>, NotSignedIn>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + std::fmt::Debug,
{
    let mut client = async_imap::Client::new(pipe);
    // The server speaks first; its greeting must be consumed before
    // the first command or every later reply is read one answer off.
    match client.read_response().await {
        // A server with no room may say so in place of greeting (`* BYE
        // Too many connections`) and hang up.
        Ok(Some(greeting)) => {
            if let async_imap::imap_proto::Response::Data { status: async_imap::imap_proto::Status::Bye, outcome } = greeting.parsed() {
                let said = outcome.information.as_deref().unwrap_or("it gave no reason");
                let why = format!("the mail server turned the connection away: {said}");
                return Err(match says_too_many_connections(said) {
                    true => NotSignedIn::TooManyConnections(why),
                    false => NotSignedIn::Failed(why),
                });
            }
        }
        Err(e) => return Err(NotSignedIn::Failed(format!("reading the server's greeting: {e}"))),
        Ok(None) => return Err(NotSignedIn::Failed("the server closed the connection before greeting".into())),
    }
    client.login(mailbox.user, mailbox.password).await.map_err(|(e, _)| {
        if matches!(e, async_imap::error::Error::ConnectionLost) {
            return NotSignedIn::HungUp(
                "the mail server closed the connection in answer to the sign-in, and the reason it gave did not reach weft".into(),
            );
        }
        // What the server said is judged, never these words around it.
        let said = e.to_string();
        let why = format!("the mailbox refused the sign-in: {said}");
        match says_too_many_connections(&said) {
            true => NotSignedIn::TooManyConnections(why),
            false => NotSignedIn::Failed(why),
        }
    })
}

/// How a command ended, as the line that ends its answer says.
enum Ended {
    Well,
    Refused(String),
    Closing(String),
}

/// Send one command and read its whole answer, to the line that ends it
/// and says how it went, keeping what `of` reads from the lines about
/// mail `uid`. Read here, line by line, because `async-imap`'s own fetch
/// and store end at that line without looking at it, and end the same
/// way when the connection closes: a refusal, a closed connection and
/// "nothing to send" would all read as an empty answer. `Ok(None)` is the
/// server saying it went well and sending nothing about the mail. A
/// command the server refuses is an [`Unread::Mail`] saying so (the
/// answer came in full); one whose answer failed or stopped is
/// [`Unread::Broken`].
async fn ask<S, T>(
    session: &mut async_imap::Session<S>,
    command: String,
    doing: &str,
    uid: u32,
    of: impl Fn(&async_imap::imap_proto::AttributeValue<'_>) -> Option<T>,
) -> Result<Option<T>, Unread>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + std::fmt::Debug,
{
    use async_imap::imap_proto::{AttributeValue, Response, Status};
    let tag = session.run_command(&command).await.map_err(|e| Unread::Broken(format!("{doing}: {e}")))?;
    let mut read = None;
    loop {
        let line = match session.read_response().await {
            Ok(Some(line)) => line,
            Ok(None) => return Err(Unread::Broken(format!("{doing}: the connection to the mail server closed while the mail was being read"))),
            Err(e) => return Err(Unread::Broken(format!("{doing}: {e}"))),
        };
        let ended = match line.parsed() {
            Response::Done { tag: of, status, outcome } if *of == tag => {
                let said = outcome.information.as_deref().unwrap_or("it gave no reason").to_string();
                Some(match status {
                    Status::Ok => Ended::Well,
                    Status::No => Ended::Refused(format!("the mail server refused (NO: {said})")),
                    Status::Bad => Ended::Refused(format!("the mail server did not accept the command (BAD: {said})")),
                    Status::PreAuth | Status::Bye => Ended::Closing(said),
                })
            }
            Response::Fetch(_, said) if said.iter().any(|a| matches!(a, AttributeValue::Uid(u) if *u == uid)) => {
                read = read.or_else(|| said.iter().find_map(&of));
                None
            }
            _ => None,
        };
        match ended {
            None => {}
            Some(Ended::Well) => return Ok(read),
            Some(Ended::Refused(why)) => return Err(Unread::Mail(format!("{doing}: {why}"))),
            Some(Ended::Closing(said)) => return Err(Unread::Broken(format!("{doing}: the mail server ended the connection ({said})"))),
        }
    }
}

/// Why a mail the server answered nothing about cannot be read: its
/// answer came in full and said it went well, so the mail is not there.
fn gone() -> Unread {
    Unread::Mail("it is no longer in the inbox (moved or deleted before this run could read it)".into())
}

/// A mail as [`read_mail`] read it.
#[derive(Debug, PartialEq)]
pub struct Reading {
    /// The mail, or nothing when the filters reject it.
    pub mail: Option<Mail>,
    /// `markRead` was asked and the mail could not be marked: why, and
    /// what that says of the connection. The mail was read all the same.
    pub not_marked: Option<Unread>,
}

/// Read the mail `number` of the inbox whose UIDVALIDITY is `numbering`,
/// on a signed-in connection. The mail's flags are left as they were,
/// except `\\Seen` when `wanted.mark_read` is set and the mail passes the
/// filters; a mail that could not be marked is still the mail that was
/// read ([`Reading::not_marked`]). Every answer is read to its end before
/// this returns `Ok` or [`Unread::Mail`], so the connection is then fit
/// for the next read, unless `not_marked` is [`Unread::Broken`].
pub async fn read_mail<S>(session: &mut async_imap::Session<S>, numbering: &str, number: u64, wanted: &Wanted) -> Result<Reading, Unread>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + std::fmt::Debug,
{
    let uid = u32::try_from(number).map_err(|_| Unread::Mail(format!("{number} is no IMAP UID")))?;
    // Opened by every read: its answer says the numbering the inbox has
    // now, and a connection the server closed while it sat idle fails
    // here, before anything else is asked of it.
    let inbox = session.select("INBOX").await.map_err(|e| Unread::NoInbox(format!("opening the inbox: {e}")))?;
    let now = inbox.uid_validity.map(|v| v.to_string());
    if now.as_deref() != Some(numbering) {
        return Err(Unread::Mail(format!(
            "the mail server numbered the inbox afresh since this mail was announced (UIDVALIDITY was {numbering} and is now {}), \
             so its number no longer says which mail it was. The trigger goes on with the mail that arrives from now, and \
             `weft status` says on its line that some may have been missed",
            now.as_deref().unwrap_or("not given"),
        )));
    }

    use async_imap::imap_proto::AttributeValue;
    // Its size first, so a mail too large is never pulled into memory.
    let size = ask(session, format!("UID FETCH {uid} (UID RFC822.SIZE)"), "asking the mail's size", uid, |said| match said {
        AttributeValue::Rfc822Size(size) => Some(*size),
        _ => None,
    })
    .await?;
    let Some(size) = size else { return Err(gone()) };
    if size > MAX_MAIL_BYTES {
        return Err(Unread::Mail(too_large(size)));
    }

    let raw = ask(session, format!("UID FETCH {uid} (UID BODY.PEEK[])"), "fetching the mail", uid, |said| match said {
        AttributeValue::BodySection { section: None, data: Some(data), .. } => Some(data.to_vec()),
        _ => None,
    })
    .await?;
    let Some(raw) = raw else { return Err(gone()) };
    let mail = parse_message(&raw);
    if !wanted.passes(&mail) {
        return Ok(Reading { mail: None, not_marked: None });
    }
    let not_marked = match wanted.mark_read {
        true => ask(session, format!("UID STORE {uid} +FLAGS (\\Seen)"), "marking the mail read", uid, |_| None::<()>).await.err(),
        false => None,
    };
    Ok(Reading { mail: Some(mail), not_marked })
}

/// Why a run fails on a mail larger than [`MAX_MAIL_BYTES`].
fn too_large(size: u32) -> String {
    const MB: u32 = 1024 * 1024;
    format!(
        "it is {} MB, more than the {} MB this node reads. It stays in the inbox as it was, and the mails after it are not affected",
        size.div_ceil(MB),
        MAX_MAIL_BYTES / MB,
    )
}

/// The most characters of `from`, `to`, `subject` or `messageId` a port
/// carries. A mail to thousands of people has a `To` header far past what
/// one port takes (100 KB), so each is cut here, well under it.
pub const MAX_HEADER_CHARS: usize = 20_000;

/// One mail as read from the mailbox, whole: the addressing headers
/// decoded, one entry per mailbox, and its text: the first plain-text
/// part, or the first HTML part turned into text when it has none.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct Mail {
    pub from: Vec<String>,
    pub to: Vec<String>,
    pub subject: String,
    pub body: String,
    pub message_id: String,
}

impl Mail {
    /// The mail as the node's ports carry it, each one inside what a port
    /// takes: the body cut at `max_body_chars`, with `bodyTruncated`
    /// saying whether it was, and the headers at [`MAX_HEADER_CHARS`], an
    /// address list at a whole address.
    pub fn bounded(&self, max_body_chars: usize) -> Value {
        let header = |text: &str| weft::storage::cap_text(text, MAX_HEADER_CHARS).0.to_string();
        let (body, body_truncated) = weft::storage::cap_text(&self.body, max_body_chars);
        serde_json::json!({
            "from": addresses(&self.from),
            "to": addresses(&self.to),
            "subject": header(&self.subject),
            "body": body,
            "bodyTruncated": body_truncated,
            "messageId": header(&self.message_id),
        })
    }
}

/// An address header as display text, comma-joined: every address that
/// fits in [`MAX_HEADER_CHARS`] whole, and the start of the first one when
/// it alone is longer than that.
fn addresses(list: &[String]) -> String {
    let mut text = String::new();
    let mut chars = 0;
    for (nth, address) in list.iter().enumerate() {
        let more = address.chars().count() + if nth == 0 { 0 } else { 2 };
        if chars + more > MAX_HEADER_CHARS {
            break;
        }
        if nth > 0 {
            text.push_str(", ");
        }
        text.push_str(address);
        chars += more;
    }
    if text.is_empty() {
        text = list.first().cloned().unwrap_or_default();
    }
    // Whole addresses can still weigh more than a port takes (every
    // character of one may be four bytes): the weight has the last word.
    weft::storage::cap_text(&text, MAX_HEADER_CHARS).0.to_string()
}

/// One raw RFC 822 message as a [`Mail`].
fn parse_message(raw: &[u8]) -> Mail {
    let Some(message) = mail_parser::MessageParser::default().parse(raw) else {
        // An unparsable message still fired the trigger; surface what
        // little is knowable instead of dropping it silently.
        return Mail { subject: "(unparsable message)".into(), body: String::from_utf8_lossy(raw).into_owned(), ..Mail::default() };
    };
    Mail {
        from: address_list(message.from()),
        to: address_list(message.to()),
        subject: message.subject().unwrap_or_default().to_string(),
        body: message.body_text(0).unwrap_or_default().into_owned(),
        message_id: message.message_id().unwrap_or_default().to_string(),
    }
}

/// An address header's mailboxes, each as `Name <box@host>`.
fn address_list(header: Option<mail_parser::AddressList<'_>>) -> Vec<String> {
    let Some(header) = header else { return Vec::new() };
    header
        .mailboxes()
        .map(|a| match (a.name(), a.address()) {
            (Some(name), Some(addr)) => format!("{name} <{addr}>"),
            (None, Some(addr)) => addr.to_string(),
            (Some(name), None) => name.to_string(),
            (None, None) => String::new(),
        })
        .collect()
}
