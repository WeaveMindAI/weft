//! SendEmail: send an email as the connected mailbox, over SMTP.
//! This body gathers inputs, builds the message, and hands it over once,
//! on a signed-in connection borrowed from the worker's pool for that
//! mailbox (`ctx.pool`); the connection's stored servers and credentials
//! say where and as whom.
//!
//! A mail is never sent twice. A borrowed connection that sat in the pool
//! is asked whether it is still there (`NOOP`) before the message goes
//! out, so one the server closed meanwhile is replaced while nothing has
//! been handed over yet. Once the handing over has begun, nothing here
//! hands the message over a second time. A program's `_retry` runs the node
//! again only when the mail was never handed over, or the server turned it
//! away for now (a 4xx answer).

use std::time::Duration;

use async_trait::async_trait;
use lettre::message::Mailbox;
use lettre::transport::smtp::authentication::{Credentials, DEFAULT_MECHANISMS};
use lettre::transport::smtp::client::{AsyncSmtpConnection, TlsParameters};
use lettre::transport::smtp::extension::ClientId;
use lettre::Message;

use weft::node::NodeOutput;
use weft::{Access, RunContext, Node, NodeErrExt, NodeManifest, WeftError, WeftResult};

use super::mailbox::Smtp;

#[derive(NodeManifest)]
pub struct SendEmailNode;

#[cfg(feature = "node-tests")]
mod tests;

#[async_trait]
impl Node for SendEmailNode {
    #[cfg(feature = "node-tests")]
    fn tests(&self) -> Vec<weft::NodeTest> {
        tests::tests()
    }

    async fn run(&self, ctx: RunContext) -> WeftResult<()> {
        let account: Access = ctx.inputs.get("account")?;
        let conn = ctx.open(&account).await?;
        send(ctx, &conn, |host, port| {
            let conn = &conn;
            // The connection checks where its server is before lettre
            // dials it, so lettre is handed the checked addresses.
            async move { open(&conn.addresses(&host, port).await?, &host, port).await }
        })
        .await
    }
}

/// The run: build the mail and hand it over once, as the mailbox `conn`
/// stores, on a connection borrowed from the worker's pool for it, opened by
/// `dial` (given the server's host and port) when none is idle.
pub async fn send<D, F>(ctx: RunContext, conn: &weft::access::OpenedConnection, dial: D) -> WeftResult<()>
where
    D: Fn(String, u16) -> F + Send + Sync,
    F: std::future::Future<Output = WeftResult<AsyncSmtpConnection>> + Send,
{
    let to = weft::comma_list(ctx.inputs.list::<String>("to")?);
    let subject: String = ctx.inputs.get("subject")?;
    let body: String = ctx.inputs.get("body")?;
    let cc = weft::comma_list(ctx.inputs.list::<String>("cc")?);
    let bcc = weft::comma_list(ctx.inputs.list::<String>("bcc")?);
    let reply_to: Option<String> = ctx.inputs.opt("replyToMessageId")?;

    let server = super::mailbox::smtp(conn)?;

    let mut builder = Message::builder()
        .from(mailbox(&server.sender, "the connection's send-as address")?)
        .subject(subject);
    for addr in &to {
        builder = builder.to(mailbox(addr, "a To address")?);
    }
    for addr in &cc {
        builder = builder.cc(mailbox(addr, "a Cc address")?);
    }
    for addr in &bcc {
        builder = builder.bcc(mailbox(addr, "a Bcc address")?);
    }
    if let Some(id) = reply_to {
        builder = builder.in_reply_to(id.clone()).references(id);
    }
    // `None` = mint a fresh Message-ID; read back below so
    // downstream can thread replies to what was just sent.
    let email = match builder.message_id(None).body(body) {
        Ok(email) => email,
        Err(e) => weft::input_bail!("building the email: {e}"),
    };
    let message_id = email
        .headers()
        .get_raw("Message-ID")
        .unwrap_or_default()
        .to_string();

    // Held here, outside the send: a run cancelled while it sends drops
    // it part way through, and the pool lets go of a connection dropped
    // by a cancelled run.
    let mut borrowed = loop {
        let mut borrowed = borrow(&ctx, &server, &dial).await?;
        // One just signed in is known to be there. One that sat in the
        // pool is asked first: the server may have closed it meanwhile,
        // and that must be found out before the message is handed over.
        let sat_idle = std::mem::replace(&mut borrowed.sat_idle, true);
        if !sat_idle || ctx.cancellation().race(borrowed.connection.test_connected()).await? {
            break borrowed;
        }
        borrowed.discard();
    };
    // Once, whatever comes back.
    let sent = ctx
        .do_outside("sent the mail", async {
            ctx.cancellation().race(borrowed.connection.send(email.envelope(), &email.formatted())).await?.map_err(|e| not_sent(&e))
        })
        .await;
    if let Err(e) = sent {
        borrowed.discard();
        return Err(e);
    }
    // Back to the pool before the pulse, so the next send of this worker
    // does not wait on whatever the pulse waits on.
    drop(borrowed);

    ctx.pulse_downstream(NodeOutput::new().set("messageId", message_id)).await
}

/// The most connections one worker keeps signed in to one mailbox's SMTP
/// server for its runs; a run past it waits for one to come back. Three,
/// because a send holds its connection only while the message goes over,
/// so three carry many mails a second, and whatever the server allows the
/// account is also what the program's other workers and the person's own
/// mail programs draw on.
pub const MOST_AT_ONCE: usize = 3;

/// How long a signed-in connection may sit unused in the pool before it is
/// closed: long enough that the mails of one burst share a sign-in, and
/// well under the five minutes RFC 5321 has a server wait for the next
/// command. A server that waits less is found out by the question every
/// borrowed connection is asked before a message goes over it.
pub const IDLE_CLOSE: Duration = Duration::from_secs(60);

/// How long the dial may take. lettre's own default for a transport.
const DIAL_WITHIN: Duration = Duration::from_secs(60);

/// A signed-in connection to a mailbox's SMTP server, as the worker's pool
/// holds it.
pub struct SignedIn {
    connection: AsyncSmtpConnection,
    /// What it signed in with, so a connection made before the password
    /// changed is never handed to a run that has the new one.
    password: String,
    /// Whether it has been in the pool: the server may have closed it
    /// there.
    sat_idle: bool,
}

/// A signed-in connection to the mailbox's SMTP server from this worker's
/// pool for it, shared by every run that sends as that mailbox (same
/// server, same user): an idle one, else a new one dialed and signed in.
async fn borrow<D, F>(ctx: &RunContext, server: &Smtp, dial: &D) -> WeftResult<weft::shared::pool::Lease<SignedIn>>
where
    D: Fn(String, u16) -> F + Send + Sync,
    F: std::future::Future<Output = WeftResult<AsyncSmtpConnection>> + Send,
{
    let mailbox = format!("smtp:{}:{}:{}", server.host, server.port, server.user);
    ctx.pool(mailbox.as_str(), |()| async move {
        let signing_in = async {
            let mut connection = dial(server.host.clone(), server.port).await?;
            let credentials = Credentials::new(server.user.clone(), server.password.clone());
            connection.auth(DEFAULT_MECHANISMS, &credentials).await.map_err(|e| before_the_mail("the SMTP server refused the sign-in", &e))?;
            Ok::<_, WeftError>(connection)
        };
        let connection = ctx.cancellation().race(signing_in).await??;
        Ok::<_, WeftError>(SignedIn { connection, password: server.password.clone(), sat_idle: false })
    })
    .max(MOST_AT_ONCE)
    .idle_close(IDLE_CLOSE)
    .check(|held: &mut SignedIn| held.password == server.password)
    .take()
    .await
}

/// Dial the SMTP server `host`, at the addresses `at`, and encrypt the
/// connection, ready for the sign-in.
/// 465 is the one implicit-TLS port (RFC 8314): TLS from the first byte.
/// Every other port (587 submission, 25 relay, 2525 and other custom ones)
/// opens in plain text and upgrades with STARTTLS, which is required, so
/// the session is never left unencrypted.
async fn open(at: &[std::net::SocketAddr], host: &str, port: u16) -> WeftResult<AsyncSmtpConnection> {
    let tls = TlsParameters::new(host.into()).node_err("the SMTP server address is unusable")?;
    let hello = ClientId::default();
    let no_dial = |e| before_the_mail("connecting to the SMTP server", &e);
    if port == IMPLICIT_TLS_PORT {
        return AsyncSmtpConnection::connect_tokio1(at, Some(DIAL_WITHIN), &hello, Some(tls), None).await.map_err(no_dial);
    }
    let mut connection = AsyncSmtpConnection::connect_tokio1(at, Some(DIAL_WITHIN), &hello, None, None).await.map_err(no_dial)?;
    connection
        .starttls(tls, &hello)
        .await
        .map_err(|e| before_the_mail("the SMTP server did not encrypt the connection (STARTTLS)", &e))?;
    Ok(connection)
}

/// A failure met before the mail was handed over, so nothing was sent. One
/// the server gave for good (a wrong password), or that weft's side made,
/// is final; the rest may pass (a 4xx answer, a connection that broke).
fn before_the_mail(doing: &str, e: &lettre::transport::smtp::Error) -> WeftError {
    let said = format!("{doing}: {e}");
    match e.is_permanent() || e.is_client() || e.is_tls() {
        true => WeftError::NodeFailed(said),
        false => weft::error::temporary(said),
    }
}

/// Why a run fails on a message the server did not take, said so that the
/// person knows whether it may have gone out anyway.
fn not_sent(e: &lettre::transport::smtp::Error) -> WeftError {
    // The server's own no, or a message that never left: it was not sent.
    let refused = format!("the SMTP server refused the send: {e}");
    if e.is_transient() {
        return weft::error::temporary(refused);
    }
    if e.is_permanent() || e.is_client() {
        return WeftError::NodeFailed(refused);
    }
    weft::retry::Temporary::maybe_done().failure(format!(
        "the connection to the SMTP server failed while the mail was being handed over ({e}), so weft cannot tell whether it was \
         sent. It is not sent again: look in the mailbox's sent mail, or ask the recipient, before running this again"
    ))
}

/// The SMTP port that speaks TLS from the first byte (RFC 8314).
const IMPLICIT_TLS_PORT: u16 = 465;

fn mailbox(addr: &str, what: &str) -> WeftResult<Mailbox> {
    match addr.parse() {
        Ok(mailbox) => Ok(mailbox),
        Err(e) => weft::input_bail!("{what} ('{addr}') is not a valid email address: {e}"),
    }
}
