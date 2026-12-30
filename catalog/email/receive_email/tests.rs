//! ReceiveEmail self-tests: the registered IMAP watch (the trigger's
//! language-facing contract), the run's IMAP dialogue against a scripted
//! mailbox on an in-memory pipe, and the connections its runs share.

use std::sync::{Arc, Mutex};

use serde_json::json;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, DuplexStream};

use weft::{FakeRig, Node, NodeManifest, NodeTest, RunContext, WeftResult};

use super::{read_mail, receive, sign_in, sign_in_patiently, Mail as Read, Mailbox, ReceiveEmailNode, Wanted, MAX_HEADER_CHARS, MAX_MAIL_BYTES};

const Q: Mailbox<'static> = Mailbox { user: "q@acme.com", password: "secret" };

pub fn tests() -> Vec<NodeTest> {
    vec![
        NodeTest::fake("setup_registers_the_imap_watch_that_keeps_its_place", setup_registers),
        NodeTest::fake("a_mail_is_read_without_touching_the_inbox", reads_without_touching),
        NodeTest::fake("mark_read_marks_only_a_mail_the_filters_pass", marks_only_what_passes),
        NodeTest::fake("a_mail_that_cannot_be_read_fails_saying_why", fails_saying_why),
        NodeTest::fake("a_sign_in_refused_for_too_many_connections_is_tried_again", tries_a_busy_mailbox_again),
        NodeTest::fake("every_port_of_the_largest_mail_fits_a_wire", the_largest_mail_fits),
        NodeTest::fake("runs_of_a_worker_share_one_signed_in_connection", runs_share_a_connection),
        NodeTest::fake("a_connection_the_server_closed_while_idle_is_replaced", replaces_a_closed_connection),
        NodeTest::fake("a_connection_whose_answer_failed_is_never_used_again", never_reuses_a_failed_answer),
        NodeTest::fake("a_connection_that_closed_under_a_read_is_not_called_a_missing_mail", a_closed_connection_is_not_a_missing_mail),
        NodeTest::fake("a_fetch_the_server_refuses_is_not_called_a_missing_mail", a_refused_fetch_is_not_a_missing_mail),
        NodeTest::fake("a_mail_that_cannot_be_marked_read_is_still_handed_on_with_a_warning", a_refused_mark_is_said),
        NodeTest::fake("a_run_cancelled_while_it_reads_closes_its_connection", a_cancelled_read_closes),
    ]
}

async fn setup_registers(rig: FakeRig) -> WeftResult<()> {
    rig.run_setup_trigger(&ReceiveEmailNode, json!({ "account": rig.access("email") }))
        .await
        .ok()?;
    let registered = rig.registered_signals();
    assert_eq!(registered.len(), 1, "one watch signal");
    let spec = &registered[0].0;
    assert_eq!(spec.kind, "stream_listen");
    let config = &spec.config;
    assert_eq!(
        config["address"],
        json!("{imapHost}:{imapPort}"),
        "the address resolves from the connection's stored values"
    );
    assert_eq!(
        config["fire"],
        json!(r"^\* \d+ (EXISTS|RECENT)"),
        "asks for what came on the server's arrival announcement"
    );
    // The connect dialogue: sign in, open the inbox, hold an IDLE.
    let script = config["script"].as_array().expect("connect script");
    let sends = |steps: &[serde_json::Value]| steps.iter().map(|s| s["send"]["body"].as_str().expect("a text frame").to_string()).collect::<Vec<_>>();
    let dialogue = sends(script);
    assert_eq!(dialogue.len(), 3);
    assert!(dialogue[0].contains("LOGIN"), "{dialogue:?}");
    assert!(dialogue[1].contains("SELECT INBOX"), "{dialogue:?}");
    assert!(dialogue[2].contains("IDLE"), "{dialogue:?}");
    // The heartbeat re-issues the IDLE inside RFC 2177's 29-minute window.
    assert!(
        config["heartbeat"]["body"].as_str().expect("heartbeat frame").contains("IDLE"),
        "{config}"
    );
    assert_eq!(config["heartbeat_secs"], json!(25 * 60));
    // The place: the inbox's UIDVALIDITY names the numbering, and the
    // ask leaves the IDLE, lists the UIDs after the last one handed on
    // (flags untouched: it fetches the UID alone), and idles again.
    let place = &config["place"];
    assert_eq!(place["numbering"], json!(r"\[UIDVALIDITY (\d+)\]"));
    assert_eq!(place["next"], json!(r"\[UIDNEXT (\d+)\]"));
    let ask = sends(place["ask"].as_array().expect("the ask"));
    assert_eq!(ask, vec!["DONE\r\n", "a4 UID FETCH {from}:* (UID)\r\n", "a9 IDLE\r\n"]);
    // A command the server refuses never completes a step: it is what
    // ends the cycle, so "the fetch was refused" never reads as "no mail".
    let fails = regex::Regex::new(place["ask_fails"].as_str().expect("what a refused ask looks like")).expect("it compiles");
    for refused in ["a4 NO [UNAVAILABLE] try later", "a4 BAD could not parse", "a9 NO not now"] {
        assert!(fails.is_match(refused), "{refused}");
        for step in place["ask"].as_array().expect("the ask") {
            let until = regex::Regex::new(step["until"].as_str().expect("a pattern")).expect("it compiles");
            assert!(!until.is_match(refused), "{refused} completes {until}");
        }
    }
    assert!(!fails.is_match("a4 OK done") && !fails.is_match("* 7 FETCH (UID 42)"));
    // The connect dialogue: a refused step is said as it is, and a `NO`
    // to the LOGIN that speaks of the sign-in is the password refused,
    // which is not sent again. No room is no refused password.
    let step_fails = regex::Regex::new(config["script_fails"].as_str().expect("what a refused step looks like")).expect("it compiles");
    let password_refused = regex::Regex::new(config["credential_refused"].as_str().expect("what a refused password looks like")).expect("it compiles");
    for refused in ["a1 NO [AUTHENTICATIONFAILED] Invalid credentials (Failure)", "a1 NO LOGIN failed.", "a1 NO Too many failed login attempts"] {
        assert!(password_refused.is_match(refused) && step_fails.is_match(refused), "{refused}");
    }
    for busy in ["a1 NO [ALERT] Too many simultaneous connections. (Failure)", "a2 NO [UNAVAILABLE] try later", "* BYE Server shutting down"] {
        assert!(step_fails.is_match(busy) && !password_refused.is_match(busy), "{busy}");
    }
    for fine in ["a1 OK done", "* OK [UIDVALIDITY 385] ok", "+ idling"] {
        assert!(!step_fails.is_match(fine) && !password_refused.is_match(fine), "{fine}");
    }
    let item = regex::Regex::new(place["item"].as_str().expect("the item pattern")).expect("it compiles");
    for line in ["* 7 FETCH (UID 42)", r"* 7 FETCH (FLAGS (\Seen) UID 42)"] {
        assert_eq!(&item.captures(line).expect(line)[1], "42");
    }
    assert!(item.captures("* 7 EXISTS").is_none());
    Ok(())
}

/// One mail of the scripted mailbox: its UID, the size the server says
/// it has, and its raw text.
struct Mail {
    uid: u32,
    size: u32,
    raw: &'static str,
}

const HELLO: &str = "From: Ada <ada@acme.com>\r\nTo: q@acme.com\r\nSubject: Hello there\r\nMessage-ID: <m1@acme.com>\r\n\r\nFirst line.\r\n";

fn hello(uid: u32) -> Mail {
    Mail { uid, size: HELLO.len() as u32, raw: HELLO }
}

/// A scripted IMAP server on one end of an in-memory pipe: it answers
/// the commands the run sends and keeps each one (without its tag).
/// With `refuses`, it answers the sign-in with that refusal, or, when the
/// refusal starts with `BYE `, says it in place of greeting and hangs up,
/// or, when it starts with `LEAVES `, says the rest as a `* BYE` in answer
/// to the sign-in and hangs up. It hangs up when asked the size of mail
/// [`NO_SIZE`], garbles the size of mail [`GARBLED`], never answers when asked for the body of mail
/// [`NO_ANSWER`], and keeps `(closed)` once the other end is gone.
async fn mailbox(pipe: DuplexStream, validity: u32, mails: Vec<Mail>, heard: Arc<Mutex<Vec<String>>>, refuses: Option<&'static str>) {
    mailbox_until_closed(pipe, validity, mails, heard.clone(), refuses).await;
    heard.lock().unwrap().push("(closed)".into());
}

/// The mail the scripted mailbox hangs up on when asked its size.
const NO_SIZE: u32 = 13;
/// The mail whose size the scripted mailbox answers with a line no IMAP
/// reader can make sense of, staying connected.
const GARBLED: u32 = 15;
/// The mail the scripted mailbox refuses to send the body of (a `NO`),
/// staying connected.
const REFUSED: u32 = 16;
/// The mail the scripted mailbox refuses to mark (a `NO` to the store),
/// staying connected.
const NOT_MARKED: u32 = 17;
/// The mail whose marking the scripted mailbox answers with a line no
/// IMAP reader can make sense of, staying connected.
const GARBLED_MARK: u32 = 18;
/// The mail whose body the scripted mailbox never sends.
const NO_ANSWER: u32 = 14;

async fn mailbox_until_closed(pipe: DuplexStream, validity: u32, mails: Vec<Mail>, heard: Arc<Mutex<Vec<String>>>, refuses: Option<&'static str>) {
    let (reading, mut writing) = tokio::io::split(pipe);
    let mut lines = BufReader::new(reading).lines();
    if let Some(bye) = refuses.filter(|refusal| refusal.starts_with("BYE ")) {
        let _ = writing.write_all(format!("* {bye}\r\n").as_bytes()).await;
        return;
    }
    writing.write_all(b"* OK ready\r\n").await.expect("greeting");
    while let Ok(Some(line)) = lines.next_line().await {
        let (tag, command) = line.split_once(' ').expect("a tagged command");
        heard.lock().unwrap().push(command.to_string());
        if let (true, Some(refusal)) = (command.starts_with("LOGIN"), refuses) {
            if let Some(leaving) = refusal.strip_prefix("LEAVES ") {
                let _ = writing.write_all(format!("* BYE {leaving}\r\n").as_bytes()).await;
                return;
            }
            if writing.write_all(format!("{tag} NO {refusal}\r\n").as_bytes()).await.is_err() {
                return;
            }
            continue;
        }
        let asked = |uid: u32| command.split(' ').nth(2) == Some(uid.to_string().as_str());
        if command.starts_with("UID FETCH") && command.contains("RFC822.SIZE") && asked(NO_SIZE) {
            return;
        }
        if command.starts_with("UID FETCH") && command.contains("RFC822.SIZE") && asked(GARBLED) {
            if writing.write_all(b")( this is no IMAP\r\n").await.is_err() {
                return;
            }
            continue;
        }
        if command.starts_with("UID FETCH") && command.contains("BODY") && asked(NO_ANSWER) {
            continue;
        }
        if command.starts_with("UID STORE") && asked(GARBLED_MARK) {
            if writing.write_all(b")( this is no IMAP\r\n").await.is_err() {
                return;
            }
            continue;
        }
        let refused = match () {
            () if command.starts_with("UID FETCH") && command.contains("BODY") && asked(REFUSED) => Some("the mailbox is over its limit"),
            () if command.starts_with("UID STORE") && asked(NOT_MARKED) => Some("this mailbox is read-only"),
            () => None,
        };
        if let Some(why) = refused {
            if writing.write_all(format!("{tag} NO {why}\r\n").as_bytes()).await.is_err() {
                return;
            }
            continue;
        }
        let mut answer: Vec<u8> = Vec::new();
        if command.starts_with("SELECT") {
            answer.extend(format!("* {} EXISTS\r\n* OK [UIDVALIDITY {validity}] ok\r\n* OK [UIDNEXT 99] ok\r\n", mails.len()).into_bytes());
        } else if command.starts_with("UID FETCH") && command.contains("RFC822.SIZE") {
            for mail in mails.iter().filter(|m| asked(m.uid)) {
                answer.extend(format!("* 1 FETCH (UID {} RFC822.SIZE {})\r\n", mail.uid, mail.size).into_bytes());
            }
        } else if command.starts_with("UID FETCH") {
            for mail in mails.iter().filter(|m| asked(m.uid)) {
                answer.extend(format!("* 1 FETCH (UID {} BODY[] {{{}}}\r\n{})\r\n", mail.uid, mail.raw.len(), mail.raw).into_bytes());
            }
        } else if command.starts_with("UID STORE") {
            for mail in mails.iter().filter(|m| asked(m.uid)) {
                answer.extend(format!("* 1 FETCH (UID {} FLAGS (\\Seen))\r\n", mail.uid).into_bytes());
            }
        } else if command.starts_with("LOGOUT") {
            answer.extend(b"* BYE\r\n");
        }
        answer.extend(format!("{tag} OK done\r\n").into_bytes());
        if writing.write_all(&answer).await.is_err() {
            return;
        }
    }
}

/// Sign in and run `read_mail` for mail `number` under numbering
/// `numbering` against a scripted mailbox; answers what it read and the
/// commands it sent.
async fn read_from(validity: u32, mails: Vec<Mail>, numbering: &str, number: u64, wanted: Wanted) -> (Result<Option<serde_json::Value>, String>, Vec<String>) {
    let (ours, theirs) = tokio::io::duplex(64 * 1024);
    let heard = Arc::new(Mutex::new(Vec::new()));
    let server = tokio::spawn(mailbox(theirs, validity, mails, heard.clone(), None));
    let mut session = sign_in(ours, Q).await.expect("the scripted mailbox takes the sign-in");
    let read = read_mail(&mut session, numbering, number, &wanted)
        .await
        .map(|read| read.mail.map(|mail| mail.bounded(50_000)))
        .map_err(|unread| unread.why().to_string());
    server.abort();
    let heard = heard.lock().unwrap().clone();
    (read, heard)
}

/// A sign-in the server refuses for too many connections is made again
/// on a new connection, and the mail is read once the server has room; a
/// server that never has room fails the run after four tries, saying what
/// to change; any other refusal fails at the first.
async fn tries_a_busy_mailbox_again(_rig: FakeRig) -> WeftResult<()> {
    const BUSY: &str = "[ALERT] Too many simultaneous connections. (Failure)";
    // Reads mail 42 from a mailbox that refuses each sign-in as `refusals`
    // says, one entry per connection, the last one for every later one.
    async fn read_through(refusals: &'static [Option<&'static str>]) -> (Result<Option<serde_json::Value>, String>, usize) {
        let connections = Arc::new(Mutex::new(0usize));
        let servers: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>> = Arc::default();
        let connect = || {
            let (connections, servers) = (connections.clone(), servers.clone());
            async move {
                let nth = {
                    let mut connections = connections.lock().unwrap();
                    *connections += 1;
                    *connections - 1
                };
                let refuses = refusals[nth.min(refusals.len() - 1)];
                let (ours, theirs) = tokio::io::duplex(64 * 1024);
                servers.lock().unwrap().push(tokio::spawn(mailbox(theirs, 385, vec![hello(42)], Arc::default(), refuses)));
                Ok::<_, String>(ours)
            }
        };
        let read = match sign_in_patiently(connect, std::time::Duration::from_millis(1), Q).await {
            Ok(mut session) => read_mail(&mut session, "385", 42, &Wanted::default())
                .await
                .map(|read| read.mail.map(|mail| mail.bounded(50_000)))
                .map_err(|unread| unread.why().to_string()),
            Err(why) => Err(why),
        };
        for server in servers.lock().unwrap().drain(..) {
            server.abort();
        }
        let connections = *connections.lock().unwrap();
        (read, connections)
    }

    let (read, connections) = read_through(&[Some(BUSY), Some(BUSY), None]).await;
    assert!(read.expect("read once the server had room").is_some());
    assert_eq!(connections, 3, "two refusals, then the one that read it");

    let (read, connections) = read_through(&[Some(BUSY)]).await;
    let why = read.expect_err("the server never had room");
    assert_eq!(connections, 4, "{why}");
    assert!(why.contains("Too many simultaneous connections") && why.contains("tried 4 times") && why.contains("close other mail programs"), "{why}");

    let (read, connections) = read_through(&[Some("[AUTHENTICATIONFAILED] Invalid credentials (Failure)")]).await;
    let why = read.expect_err("a wrong password");
    assert_eq!(connections, 1, "any other refusal fails at once: {why}");
    assert!(why.contains("the mailbox refused the sign-in") && why.contains("Invalid credentials"), "{why}");

    // A lockout says "too many" too: another sign-in would make it worse.
    let (read, connections) = read_through(&[Some("[ALERT] Too many failed login attempts, try again later")]).await;
    let why = read.expect_err("a locked account");
    assert_eq!(connections, 1, "a refusal about the login is never tried again: {why}");
    let (read, connections) = read_through(&[Some("[LIMIT] Too many commands")]).await;
    assert_eq!((read.is_err(), connections), (true, 1), "nor is one that names no connection");

    // A server with no room that says so in place of greeting.
    let (read, connections) = read_through(&[Some("BYE Too many connections from your address"), None]).await;
    assert!(read.expect("read once the server greeted").is_some());
    assert_eq!(connections, 2);
    let (read, connections) = read_through(&[Some("BYE Server shutting down")]).await;
    let why = read.expect_err("a server going down");
    assert_eq!(connections, 1, "{why}");
    assert!(why.contains("turned the connection away") && why.contains("Server shutting down"), "{why}");

    // A server that leaves in answer to the sign-in: what it said is not
    // kept by the mail library, so it is a closed connection, tried again,
    // and never called a refused sign-in.
    let (read, connections) = read_through(&[Some("LEAVES Too many connections"), None]).await;
    assert!(read.expect("read once the server stayed").is_some());
    assert_eq!(connections, 2);
    let (read, connections) = read_through(&[Some("LEAVES go away")]).await;
    let why = read.expect_err("a server that always leaves");
    assert_eq!(connections, 4, "{why}");
    assert!(why.contains("closed the connection in answer to the sign-in") && why.contains("tried 4 times"), "{why}");
    assert!(!why.contains("refused the sign-in"), "{why}");
    Ok(())
}

/// Reading a mail asks for it with `BODY.PEEK[]` and stores no flag, so
/// the inbox stays as it was.
async fn reads_without_touching(_rig: FakeRig) -> WeftResult<()> {
    let (read, heard) = read_from(385, vec![hello(41), hello(42)], "385", 42, Wanted::default()).await;
    let mail = read.expect("the mail reads").expect("no filter rejects it");
    assert_eq!(mail["from"], json!("Ada <ada@acme.com>"));
    assert_eq!(mail["to"], json!("q@acme.com"));
    assert_eq!(mail["subject"], json!("Hello there"));
    assert_eq!(mail["body"].as_str().expect("a text body").trim(), "First line.");
    assert_eq!(mail["messageId"], json!("m1@acme.com"));
    assert!(heard.iter().any(|c| c == "UID FETCH 42 (UID BODY.PEEK[])"), "{heard:?}");
    assert!(!heard.iter().any(|c| c.contains("STORE") || c.contains("RFC822)") || c.contains("BODY[]")), "nothing that marks it read: {heard:?}");
    Ok(())
}

/// `markRead` marks the mail the filters pass, and never one they
/// reject.
async fn marks_only_what_passes(_rig: FakeRig) -> WeftResult<()> {
    let marking = |subject: &str| Wanted { subject_contains: Some(subject.into()), mark_read: true, ..Wanted::default() };

    let (read, heard) = read_from(385, vec![hello(42)], "385", 42, marking("Hello")).await;
    assert!(read.expect("the mail reads").is_some());
    assert!(heard.iter().any(|c| c == r"UID STORE 42 +FLAGS (\Seen)"), "{heard:?}");

    let (read, heard) = read_from(385, vec![hello(42)], "385", 42, marking("Invoice")).await;
    assert_eq!(read.expect("the mail reads"), None, "the subject filter rejects it");
    assert!(!heard.iter().any(|c| c.contains("STORE")), "a rejected mail is not marked: {heard:?}");

    let from_other = Wanted { from_contains: Some("bob@".into()), ..Wanted::default() };
    let (read, _) = read_from(385, vec![hello(42)], "385", 42, from_other).await;
    assert_eq!(read.expect("the mail reads"), None, "the from filter rejects it");
    Ok(())
}

/// A mail too large, a mail gone, and an inbox numbered afresh each fail
/// the read in plain words, and a mail too large is never fetched.
async fn fails_saying_why(_rig: FakeRig) -> WeftResult<()> {
    let huge = Mail { uid: 42, size: MAX_MAIL_BYTES + 1, raw: HELLO };
    let (read, heard) = read_from(385, vec![huge], "385", 42, Wanted::default()).await;
    let why = read.expect_err("too large");
    assert!(why.contains("it is 26 MB, more than the 25 MB this node reads"), "{why}");
    assert!(!heard.iter().any(|c| c.contains("BODY")), "its body is never asked for: {heard:?}");

    let (read, _) = read_from(385, vec![hello(41)], "385", 42, Wanted::default()).await;
    let why = read.expect_err("gone");
    assert!(why.contains("no longer in the inbox"), "{why}");

    let (read, heard) = read_from(386, vec![hello(42)], "385", 42, Wanted::default()).await;
    let why = read.expect_err("numbered afresh");
    assert!(why.contains("UIDVALIDITY was 385 and is now 386"), "{why}");
    assert!(!heard.iter().any(|c| c.contains("FETCH")), "a number of the old numbering reads no mail: {heard:?}");
    Ok(())
}

/// ReceiveEmail as it runs, with every connection it opens going to a
/// scripted mailbox on an in-memory pipe in place of the mail server.
#[derive(Default)]
struct Scripted {
    /// What each connection heard, in the order they were opened.
    heard: Arc<Mutex<Vec<Arc<Mutex<Vec<String>>>>>>,
    servers: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>,
    /// Press stop on the run once a connection heard this.
    stop_on: Option<&'static str>,
}

impl Scripted {
    fn heard(&self, connection: usize) -> Vec<String> {
        self.heard.lock().unwrap()[connection].lock().unwrap().clone()
    }

    fn connections(&self) -> usize {
        self.heard.lock().unwrap().len()
    }

    /// Run the node for mail `number` of the numbering the scripted
    /// mailbox has.
    async fn read(&self, rig: &FakeRig, number: u32, mark_read: bool) -> weft::RigOutcome {
        rig.wake(json!({ "numbering": "385", "number": number }));
        rig.run(self, json!({ "account": rig.access("email"), "markRead": mark_read, "maxBodyChars": 50_000 })).await
    }
}

impl NodeManifest for Scripted {
    fn manifest(&self) -> &'static weft::NodeMetadata {
        ReceiveEmailNode.manifest()
    }
}

#[async_trait::async_trait]
impl Node for Scripted {
    async fn run(&self, ctx: RunContext) -> WeftResult<()> {
        if let Some(stop_on) = self.stop_on {
            let (flag, heard) = (ctx.cancellation(), self.heard.clone());
            tokio::spawn(async move {
                loop {
                    let said = heard.lock().unwrap().iter().any(|c| c.lock().unwrap().iter().any(|line| line.contains(stop_on)));
                    if said {
                        return flag.cancel_because(weft::run::CancelCause::User);
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
            });
        }
        let (all, servers) = (self.heard.clone(), self.servers.clone());
        let conn = ctx.open(&ctx.inputs.get("account")?).await?;
        receive(ctx, &conn, move |_address| {
            let heard: Arc<Mutex<Vec<String>>> = Arc::default();
            all.lock().unwrap().push(heard.clone());
            let (ours, theirs) = tokio::io::duplex(64 * 1024);
            let mails = vec![hello(41), hello(42), hello(NO_SIZE), hello(NO_ANSWER), hello(REFUSED), hello(NOT_MARKED), hello(GARBLED_MARK)];
            servers.lock().unwrap().push(tokio::spawn(mailbox(theirs, 385, mails, heard, None)));
            async move { Ok::<_, String>(ours) }
        })
        .await
    }
}

fn email_connection(rig: &FakeRig, password: &str) {
    rig.connection_value("email", "imapHost", "imap.acme.com");
    rig.connection_value("email", "imapPort", "993");
    rig.connection_value("email", "user", "q@acme.com");
    rig.connection_value("email", "password", password);
}

/// Every run of the worker reads its mail on the one connection the first
/// signed in, a mail that cannot be read leaves it fit for the next, and a
/// connection signed in with an old password is never handed out.
async fn runs_share_a_connection(rig: FakeRig) -> WeftResult<()> {
    email_connection(&rig, "secret");
    let node = Scripted::default();
    let first = node.read(&rig, 41, false).await.ok()?;
    assert_eq!(first.output("subject")?, &json!("Hello there"));
    node.read(&rig, 42, true).await.ok()?;
    let gone = node.read(&rig, 77, false).await.failure()?;
    assert!(gone.contains("reading mail 77") && gone.contains("no longer in the inbox"), "{gone}");
    node.read(&rig, 41, false).await.ok()?;
    assert_eq!(node.connections(), 1, "four runs, one connection");
    let heard = node.heard(0);
    assert_eq!(heard.iter().filter(|c| c.starts_with("LOGIN")).count(), 1, "one sign-in: {heard:?}");
    assert_eq!(heard.iter().filter(|c| c.contains("BODY.PEEK[]")).count(), 3, "{heard:?}");
    assert_eq!(heard.iter().filter(|c| c.starts_with("SELECT")).count(), 4, "each run opens the inbox, to learn its numbering: {heard:?}");
    assert_eq!(heard.iter().filter(|c| c.contains("STORE")).count(), 1, "only the run that asked marks its mail read: {heard:?}");
    assert!(!heard.iter().any(|c| c.starts_with("LOGOUT") || c == "(closed)"), "kept signed in for the next run: {heard:?}");

    email_connection(&rig, "a new password");
    node.read(&rig, 42, false).await.ok()?;
    assert_eq!(node.connections(), 2, "a new password signs in anew");
    assert!(node.heard(1).iter().any(|c| c.contains("a new password")), "{:?}", node.heard(1));
    Ok(())
}

/// A connection the server closed while it sat in the pool is found out
/// when the next run opens the inbox on it, and that run reads its mail
/// on a new one.
async fn replaces_a_closed_connection(rig: FakeRig) -> WeftResult<()> {
    email_connection(&rig, "secret");
    let node = Scripted::default();
    node.read(&rig, 41, false).await.ok()?;
    let servers: Vec<_> = node.servers.lock().unwrap().drain(..).collect();
    for server in servers {
        server.abort();
        let _ = server.await;
    }
    let read = node.read(&rig, 42, false).await.ok()?;
    assert_eq!(read.output("subject")?, &json!("Hello there"));
    assert_eq!(node.connections(), 2, "the closed one was let go, and a new one signed in");
    Ok(())
}

/// A connection on which an answer failed is let go: the next run signs
/// in anew, and nothing more is asked on the old one.
async fn never_reuses_a_failed_answer(rig: FakeRig) -> WeftResult<()> {
    email_connection(&rig, "secret");
    let node = Scripted::default();
    let why = node.read(&rig, GARBLED, false).await.failure()?;
    assert!(why.contains("asking the mail's size"), "{why}");
    let asked = node.heard(0).iter().filter(|c| *c != "(closed)").count();
    node.read(&rig, 42, false).await.ok()?;
    assert_eq!(node.connections(), 2, "the next run signed in anew");
    assert_eq!(node.heard(0).iter().filter(|c| *c != "(closed)").count(), asked, "nothing more was asked on it: {:?}", node.heard(0));
    Ok(())
}

/// The server hanging up under a read ends its answer the way a mail that
/// is gone does. The run says the connection closed, never that the mail
/// was moved or deleted.
async fn a_closed_connection_is_not_a_missing_mail(rig: FakeRig) -> WeftResult<()> {
    email_connection(&rig, "secret");
    let node = Scripted::default();
    let why = node.read(&rig, NO_SIZE, false).await.failure()?;
    assert!(why.contains("closed while the mail was being read") && !why.contains("no longer in the inbox"), "{why}");
    Ok(())
}

/// A server that refuses to send a mail answers nothing about it, as it
/// does for a mail that is gone. The run says the server refused, with
/// the server's reason, never that the mail was moved or deleted, and the
/// connection, whose answer came in full, serves the next run.
async fn a_refused_fetch_is_not_a_missing_mail(rig: FakeRig) -> WeftResult<()> {
    email_connection(&rig, "secret");
    let node = Scripted::default();
    let why = node.read(&rig, REFUSED, false).await.failure()?;
    assert!(why.contains("the mail server refused (NO: the mailbox is over its limit)") && !why.contains("no longer in the inbox"), "{why}");
    node.read(&rig, 42, false).await.ok()?;
    assert_eq!(node.connections(), 1, "a refusal answered in full leaves the connection good");

    // A mail that is gone is still said to be gone.
    let why = node.read(&rig, 77, false).await.failure()?;
    assert!(why.contains("no longer in the inbox"), "{why}");
    Ok(())
}

/// `markRead` the server refuses, or whose answer failed, does not lose
/// the run: the mail was read, so it is handed on, with a warning saying
/// it is still unread and why. A connection whose answer failed there is
/// not used again.
async fn a_refused_mark_is_said(rig: FakeRig) -> WeftResult<()> {
    email_connection(&rig, "secret");
    let node = Scripted::default();
    let warnings = || rig.logs().into_iter().filter(|(level, _)| matches!(level, weft::context::LogLevel::Warn)).map(|(_, line)| line).collect::<Vec<_>>();

    let read = node.read(&rig, 42, true).await.ok()?;
    assert_eq!(read.output("subject")?, &json!("Hello there"));
    assert!(warnings().is_empty(), "a mail that was marked warns of nothing: {:?}", warnings());

    let read = node.read(&rig, NOT_MARKED, true).await.ok()?;
    assert_eq!(read.output("subject")?, &json!("Hello there"), "the mail is handed on");
    let said = warnings();
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(said[0].contains("still unread in the inbox") && said[0].contains("the mail server refused (NO: this mailbox is read-only)"), "{said:?}");
    assert_eq!(node.connections(), 1, "a refusal answered in full leaves the connection good");

    let read = node.read(&rig, GARBLED_MARK, true).await.ok()?;
    assert_eq!(read.output("subject")?, &json!("Hello there"), "the mail is handed on");
    assert!(warnings().last().is_some_and(|line| line.contains("still unread in the inbox: marking the mail read")), "{:?}", warnings());
    let asked = node.heard(0).iter().filter(|c| *c != "(closed)").count();
    node.read(&rig, 42, false).await.ok()?;
    assert_eq!(node.connections(), 2, "the connection whose answer failed is not used again");
    assert_eq!(node.heard(0).iter().filter(|c| *c != "(closed)").count(), asked, "nothing more was asked on it: {:?}", node.heard(0));
    Ok(())
}

/// A run cancelled while the server is still sending its mail closes the
/// connection: it never goes back to the pool half read.
async fn a_cancelled_read_closes(rig: FakeRig) -> WeftResult<()> {
    email_connection(&rig, "secret");
    let node = Scripted { stop_on: Some("BODY.PEEK[]"), ..Scripted::default() };
    let cancelled = node.read(&rig, NO_ANSWER, false).await;
    assert!(cancelled.result.is_err(), "the run ends cancelled");
    let server = node.servers.lock().unwrap().pop().expect("one connection");
    tokio::time::timeout(std::time::Duration::from_secs(5), server).await.expect("the connection is closed, not kept").expect("the mailbox ends");
    assert_eq!(node.heard(0).last().map(String::as_str), Some("(closed)"));
    Ok(())
}

/// The largest value each bound allows fits what a wire carries: a body
/// and headers of the characters that weigh the most, far past every
/// bound.
async fn the_largest_mail_fits(_rig: FakeRig) -> WeftResult<()> {
    // Four bytes each, so a bound counted in characters alone would let
    // through four times its number in bytes.
    let heavy = |chars: usize| "\u{1F4E7}".repeat(chars);
    let people: Vec<String> = (0..3000).map(|n| format!("{} <person{n}@acme.com>", heavy(8))).collect();
    let mail = Read {
        from: vec![format!("{} <ada@acme.com>", heavy(MAX_HEADER_CHARS))],
        to: people.clone(),
        subject: heavy(MAX_HEADER_CHARS * 2),
        body: heavy(1_000_000),
        message_id: heavy(MAX_HEADER_CHARS * 2),
    };
    // The body's bound as high as a person can set it: the wire's own
    // limit is then what cuts.
    let ports = mail.bounded(usize::MAX);
    for (port, value) in ports.as_object().expect("the ports") {
        let weight = weft::storage::wire_weight(value);
        assert!(weight <= weft::storage::MAX_WIRE_VALUE_BYTES, "`{port}` weighs {weight} bytes");
    }
    assert_eq!(ports["bodyTruncated"], json!(true));
    // An address list ends on a whole address, and holds as many as fit.
    let to = ports["to"].as_str().expect("a string");
    assert!(to.ends_with("@acme.com>") && to.starts_with(&people[0]), "cut inside an address: ...{:?}", to.chars().rev().take(30).collect::<String>());
    assert!(to.matches("@acme.com>").count() > 100, "most of what fits is kept");
    // A mail under every bound goes out whole.
    let small = Read { from: vec!["Ada <ada@acme.com>".into()], to: people[..2].to_vec(), subject: "Hi".into(), body: "First line.".into(), message_id: "m1@acme.com".into() };
    let ports = small.bounded(50_000);
    assert_eq!(ports["to"], json!(people[..2].join(", ")));
    assert_eq!((&ports["body"], &ports["bodyTruncated"]), (&json!("First line."), &json!(false)));
    // The body's own setting cuts first.
    assert_eq!(small.bounded(5)["body"], json!("First"));
    assert_eq!(small.bounded(5)["bodyTruncated"], json!(true));
    Ok(())
}
