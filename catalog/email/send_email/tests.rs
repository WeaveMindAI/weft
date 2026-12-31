//! SendEmail self-tests: everything that must refuse BEFORE the SMTP
//! submission, the connections its runs share and the one hand-over of
//! each mail (fake, against a scripted SMTP server on a loopback port),
//! and one real send-to-self (live).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use lettre::transport::smtp::client::AsyncSmtpConnection;
use lettre::transport::smtp::extension::ClientId;
use serde_json::json;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

use weft::{fixture_spec, FakeRig, LiveRig, Node, NodeManifest, NodeTest, RunContext, WeftError, WeftResult};

use super::{send, SendEmailNode};

pub fn tests() -> Vec<NodeTest> {
    vec![
        NodeTest::fake("an_unparseable_address_refuses_before_sending", bad_address),
        NodeTest::fake("a_non_numeric_smtp_port_refuses_before_sending", bad_port),
        NodeTest::fake("an_unreachable_server_fails_the_run_when_error_is_unwired", refused_unwired),
        NodeTest::fake("an_unreachable_server_comes_out_on_error_when_it_is_wired", refused_wired),
        NodeTest::fake("a_bad_address_still_fails_the_run_when_error_is_wired", bad_address_wired),
        NodeTest::fake("runs_of_a_worker_share_one_signed_in_connection", runs_share_a_connection),
        NodeTest::fake("a_connection_closed_while_idle_is_found_out_before_the_mail_is_handed_over", finds_a_closed_connection_first),
        NodeTest::fake("a_send_whose_outcome_is_unknown_fails_and_is_never_made_again", never_sends_twice),
        NodeTest::fake("only_a_mail_that_was_not_sent_may_be_tried_again", tried_again),
        NodeTest::live("one_real_send_to_self", "email", live_send).with_fixture(fixture_spec(
            "EMAIL_TO",
            "Recipient address",
            "The address the test sends to; the connected mailbox's own address \
             keeps the send self-contained.",
        )),
    ]
}

fn connection(rig: &FakeRig) {
    rig.connection_value("email", "user", "sender@example.com");
    rig.connection_value("email", "password", "secret");
    rig.connection_value("email", "smtpHost", "smtp.example.com");
}

async fn bad_address(rig: FakeRig) -> WeftResult<()> {
    connection(&rig);
    rig.connection_value("email", "smtpPort", "587");
    let outcome = rig
        .run(
            &SendEmailNode,
            json!({
                "account": rig.access("email"),
                "to": "not an address",
                "subject": "s",
                "body": "b",
            }),
        )
        .await;
    let err = outcome.result.expect_err("a bad To must refuse").to_string();
    assert!(err.contains("To address"), "{err}");
    assert!(rig.requests().is_empty(), "nothing was sent");
    Ok(())
}

async fn bad_port(rig: FakeRig) -> WeftResult<()> {
    connection(&rig);
    rig.connection_value("email", "smtpPort", "not-a-port");
    let outcome = rig
        .run(
            &SendEmailNode,
            json!({
                "account": rig.access("email"),
                "to": "someone@example.com",
                "subject": "s",
                "body": "b",
            }),
        )
        .await;
    let err = outcome.result.expect_err("a bad port must refuse").to_string();
    assert!(err.contains("not a number"), "{err}");
    Ok(())
}

/// A server that hangs up on every connection, so the SMTP send fails
/// at once without leaving the machine.
fn unreachable_server(rig: &FakeRig) {
    rig.connection_value("email", "user", "sender@example.com");
    rig.connection_value("email", "password", "secret");
    rig.connection_value("email", "smtpHost", "127.0.0.1");
    rig.connection_value("email", "smtpPort", &rig.hang_up_server().to_string());
}

fn send_inputs(rig: &FakeRig, to: &str) -> serde_json::Value {
    json!({ "account": rig.access("email"), "to": to, "subject": "s", "body": "b" })
}

async fn refused_unwired(rig: FakeRig) -> WeftResult<()> {
    unreachable_server(&rig);
    let err = rig.run(&SendEmailNode, send_inputs(&rig, "someone@example.com")).await.failure()?;
    assert!(err.contains("SMTP server"), "{err}");
    Ok(())
}

async fn refused_wired(rig: FakeRig) -> WeftResult<()> {
    unreachable_server(&rig);
    rig.wire_output("_error");
    let outcome = rig.run(&SendEmailNode, send_inputs(&rig, "someone@example.com")).await.ok()?;
    let error = outcome.output("_error")?.as_str().expect("error is a string").to_string();
    assert!(error.contains("SMTP server"), "{error}");
    assert!(!outcome.outputs.contains_key("messageId"), "a caught failure emits no messageId");
    Ok(())
}

/// A malformed address is a mistake in the program, never a value for
/// `_error`.
async fn bad_address_wired(rig: FakeRig) -> WeftResult<()> {
    unreachable_server(&rig);
    rig.wire_output("_error");
    let err = rig.run(&SendEmailNode, send_inputs(&rig, "not an address")).await.failure()?;
    assert!(err.starts_with("input error"), "{err}");
    Ok(())
}

async fn live_send(rig: LiveRig) -> WeftResult<()> {
    // A mailbox cannot be created from here: the recipient (the
    // connected account's own address) is a fixture.
    let to = rig.fixture("EMAIL_TO")?;
    let outcome = rig
        .run(
            &SendEmailNode,
            json!({
                "account": rig.access("email"),
                "to": to,
                "subject": "weft node test",
                "body": "sent by the SendEmail live self-test",
            }),
        )
        .await
        .ok()?;
    let id = outcome.output("messageId")?.as_str().expect("message id");
    assert!(!id.is_empty(), "the send minted a Message-ID");
    Ok(())
}

/// What the scripted SMTP server does once it holds a whole message.
#[derive(Clone, Copy, PartialEq)]
enum Having {
    /// Takes it, and stays for the next.
    Taken,
    /// Takes it, then closes the connection without a word, as a server
    /// does to one that sat idle too long.
    TakenThenGone,
    /// Closes the connection without saying whether it took it.
    Silent,
    /// Turns it away for now.
    TurnedAway,
}

/// SendEmail as it runs, with every connection it opens going to a
/// scripted SMTP server on a loopback port, in plain text.
struct Scripted {
    port: u16,
    /// What each connection heard, in the order they were opened: the
    /// commands, and `(message)` for each whole message.
    heard: Arc<Mutex<Vec<Arc<Mutex<Vec<String>>>>>>,
}

impl Scripted {
    async fn start(having: Having) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind a loopback port");
        let port = listener.local_addr().expect("a bound port").port();
        let heard: Arc<Mutex<Vec<Arc<Mutex<Vec<String>>>>>> = Arc::default();
        let all = heard.clone();
        tokio::spawn(async move {
            while let Ok((pipe, _)) = listener.accept().await {
                let heard: Arc<Mutex<Vec<String>>> = Arc::default();
                all.lock().unwrap().push(heard.clone());
                tokio::spawn(smtp_server(pipe, having, heard));
            }
        });
        Self { port, heard }
    }

    fn heard(&self, connection: usize) -> Vec<String> {
        self.heard.lock().unwrap()[connection].lock().unwrap().clone()
    }

    fn connections(&self) -> usize {
        self.heard.lock().unwrap().len()
    }

    /// How many whole messages the server was handed, over every
    /// connection.
    fn messages(&self) -> usize {
        (0..self.connections()).map(|c| self.heard(c).iter().filter(|line| *line == "(message)").count()).sum()
    }

    async fn send(&self, rig: &FakeRig) -> weft::RigOutcome {
        rig.run(self, send_inputs(rig, "someone@example.com")).await
    }
}

async fn smtp_server(pipe: tokio::net::TcpStream, having: Having, heard: Arc<Mutex<Vec<String>>>) {
    let (reading, mut writing) = pipe.into_split();
    let mut lines = BufReader::new(reading).lines();
    let mut say = async |line: &str| writing.write_all(format!("{line}\r\n").as_bytes()).await.is_ok();
    if !say("220 scripted ESMTP").await {
        return;
    }
    while let Ok(Some(line)) = lines.next_line().await {
        let verb = line.split(' ').next().unwrap_or_default().to_uppercase();
        heard.lock().unwrap().push(verb.clone());
        let answered = match verb.as_str() {
            "EHLO" => say("250-scripted\r\n250 AUTH PLAIN").await,
            "AUTH" => say("235 2.7.0 signed in").await,
            "DATA" => {
                if !say("354 go on").await {
                    return;
                }
                loop {
                    match lines.next_line().await {
                        Ok(Some(line)) if line == "." => break,
                        Ok(Some(_)) => {}
                        _ => return,
                    }
                }
                heard.lock().unwrap().push("(message)".into());
                match having {
                    Having::Silent => return,
                    Having::Taken => say("250 2.0.0 queued").await,
                    Having::TurnedAway => say("451 4.3.0 try again later").await,
                    Having::TakenThenGone => {
                        let _ = say("250 2.0.0 queued").await;
                        return;
                    }
                }
            }
            "QUIT" => {
                let _ = say("221 bye").await;
                return;
            }
            _ => say("250 ok").await,
        };
        if !answered {
            return;
        }
    }
}

impl NodeManifest for Scripted {
    fn manifest(&self) -> &'static weft::NodeMetadata {
        SendEmailNode.manifest()
    }
}

#[async_trait::async_trait]
impl Node for Scripted {
    async fn run(&self, ctx: RunContext) -> WeftResult<()> {
        let port = self.port;
        let conn = ctx.open(&ctx.inputs.get("account")?).await?;
        send(ctx, &conn, move |_host, _port| async move {
            AsyncSmtpConnection::connect_tokio1(("127.0.0.1", port), Some(Duration::from_secs(5)), &ClientId::default(), None, None)
                .await
                .map_err(|e| WeftError::NodeFailed(format!("connecting to the SMTP server: {e}")))
        })
        .await
    }
}

/// Every run of the worker hands its mail over on the one connection the
/// first signed in, which is asked whether it is still there each time it
/// comes out of the pool.
async fn runs_share_a_connection(rig: FakeRig) -> WeftResult<()> {
    connection(&rig);
    rig.connection_value("email", "smtpPort", "587");
    let server = Scripted::start(Having::Taken).await;
    for _ in 0..3 {
        let sent = server.send(&rig).await.ok()?;
        assert!(!sent.output("messageId")?.as_str().unwrap_or_default().is_empty());
    }
    assert_eq!(server.connections(), 1, "three runs, one connection");
    let heard = server.heard(0);
    assert_eq!(heard.iter().filter(|c| *c == "AUTH").count(), 1, "one sign-in: {heard:?}");
    assert_eq!(heard.iter().filter(|c| *c == "(message)").count(), 3, "{heard:?}");
    assert_eq!(heard.iter().filter(|c| *c == "NOOP").count(), 2, "asked each time it came out of the pool: {heard:?}");
    Ok(())
}

/// A connection the server closed while it sat in the pool is found out
/// by the question asked before the message goes over, so the mail goes
/// out once, on a new connection, and the run does not fail.
async fn finds_a_closed_connection_first(rig: FakeRig) -> WeftResult<()> {
    connection(&rig);
    rig.connection_value("email", "smtpPort", "587");
    let server = Scripted::start(Having::TakenThenGone).await;
    server.send(&rig).await.ok()?;
    server.send(&rig).await.ok()?;
    assert_eq!(server.connections(), 2, "the closed one was let go, and a new one signed in");
    assert_eq!(server.messages(), 2, "each mail handed over once");
    Ok(())
}

/// What a program's `_retry` is told: a server nobody could sign in to
/// and one that turned the mail away for now sent nothing; one that went
/// away with the mail in hand may have sent it, and one that took it did.
async fn tried_again(rig: FakeRig) -> WeftResult<()> {
    let refused = |failed: &WeftError| failed.temporary().is_some_and(weft::retry::Temporary::is_refusal);
    rig.with_retry();
    unreachable_server(&rig);
    let failed = rig.run(&SendEmailNode, send_inputs(&rig, "someone@example.com")).await.result.expect_err("nobody answers");
    assert!(refused(&failed) && rig.would_repeat().is_none(), "{failed:?}");

    connection(&rig);
    // Each on a port of its own, so no run is handed another's connection.
    rig.connection_value("email", "smtpPort", "587");
    let failed = Scripted::start(Having::TurnedAway).await.send(&rig).await.result.expect_err("turned away");
    assert!(refused(&failed) && failed.to_string().contains("try again later"), "{failed:?}");
    assert_eq!(rig.would_repeat(), None);

    rig.connection_value("email", "smtpPort", "588");
    let failed = Scripted::start(Having::Silent).await.send(&rig).await.result.expect_err("no answer");
    assert!(failed.temporary().is_some_and(|fact| !fact.is_refusal()), "{failed:?}");
    assert!(rig.would_repeat().is_some_and(|did| did.starts_with("sent the mail, and it failed")));

    rig.connection_value("email", "smtpPort", "589");
    Scripted::start(Having::Taken).await.send(&rig).await.ok()?;
    assert_eq!(rig.would_repeat().as_deref(), Some("sent the mail"));
    Ok(())
}

/// A server that goes away without saying whether it took the message
/// fails the run, saying the mail may have been sent, and the message is
/// never handed over a second time.
async fn never_sends_twice(rig: FakeRig) -> WeftResult<()> {
    connection(&rig);
    rig.connection_value("email", "smtpPort", "587");
    let server = Scripted::start(Having::Silent).await;
    let why = server.send(&rig).await.failure()?;
    assert!(why.contains("cannot tell whether it was sent") && why.contains("not sent again"), "{why}");
    assert_eq!((server.connections(), server.messages()), (1, 1), "handed over once, on one connection");
    // The next run is a new mail, on a new connection: the one that
    // failed is never used again.
    let _ = server.send(&rig).await.failure()?;
    assert_eq!((server.connections(), server.messages()), (2, 2));
    Ok(())
}
