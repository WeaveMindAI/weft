//! SendEmail: send an email as the connected mailbox, over SMTP.
//! This body only gathers inputs, builds the message, and makes the
//! one submission; the connection's stored servers and credentials
//! say where and as whom.

use async_trait::async_trait;
use lettre::message::Mailbox;
use lettre::transport::smtp::authentication::{Credentials, DEFAULT_MECHANISMS};
use lettre::transport::smtp::client::{AsyncSmtpConnection, TlsParameters};
use lettre::transport::smtp::extension::ClientId;
use lettre::Message;

use weft::node::NodeOutput;
use weft::{Access, RunContext, Node, NodeManifest, WeftResult};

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
        let to = weft::comma_list(ctx.inputs.list::<String>("to")?);
        let subject: String = ctx.inputs.get("subject")?;
        let body: String = ctx.inputs.get("body")?;
        let cc = weft::comma_list(ctx.inputs.list::<String>("cc")?);
        let bcc = weft::comma_list(ctx.inputs.list::<String>("bcc")?);
        let reply_to: Option<String> = ctx.inputs.opt("replyToMessageId")?;

        let conn = ctx.open(&account).await?;
        let server = super::mailbox::smtp(&conn)?;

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

        ctx.cancellation()
            .race(async {
                // The connection checks where its server is before lettre
                // dials it, so lettre is handed the checked addresses.
                let at = conn.addresses(&server.host, server.port).await?;
                let sending = async {
                    let mut smtp = open(&at, &server.host, server.port).await?;
                    smtp.auth(DEFAULT_MECHANISMS, &Credentials::new(server.user, server.password)).await?;
                    smtp.send(email.envelope(), &email.formatted()).await?;
                    // Sent: how the goodbye goes changes nothing.
                    let _ = smtp.quit().await;
                    Ok::<_, lettre::transport::smtp::Error>(())
                };
                sending.await.map_err(|e| weft::WeftError::NodeFailed(format!("the SMTP server refused the send: {e}")))
            })
            .await??;

        ctx.pulse_downstream(NodeOutput::new().set("messageId", message_id)).await
    }
}

/// How long the dial may take. lettre's own default for a transport.
const DIAL_WITHIN: std::time::Duration = std::time::Duration::from_secs(60);

/// An encrypted connection to the SMTP server `host`, at the addresses
/// `at`, before the sign-in. 465 is the one implicit-TLS port (RFC 8314):
/// TLS from the first byte. Every other port (587 submission, 25 relay,
/// 2525 and other custom ones) opens in plain text and upgrades with
/// STARTTLS, which is required, so the session is never left unencrypted.
async fn open(at: &[std::net::SocketAddr], host: &str, port: u16) -> Result<AsyncSmtpConnection, lettre::transport::smtp::Error> {
    let tls = TlsParameters::new(host.into())?;
    let hello = ClientId::default();
    if port == IMPLICIT_TLS_PORT {
        return AsyncSmtpConnection::connect_tokio1(at, Some(DIAL_WITHIN), &hello, Some(tls), None).await;
    }
    let mut smtp = AsyncSmtpConnection::connect_tokio1(at, Some(DIAL_WITHIN), &hello, None, None).await?;
    smtp.starttls(tls, &hello).await?;
    Ok(smtp)
}

/// The SMTP port that speaks TLS from the first byte (RFC 8314).
const IMPLICIT_TLS_PORT: u16 = 465;

fn mailbox(addr: &str, what: &str) -> WeftResult<Mailbox> {
    match addr.parse() {
        Ok(mailbox) => Ok(mailbox),
        Err(e) => weft::input_bail!("{what} ('{addr}') is not a valid email address: {e}"),
    }
}
