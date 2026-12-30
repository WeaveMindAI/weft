//! The example pushes written beside a push recipe's `verify` block
//! (`service.events.<topic>.webhook.verifyExamples`), run the way the
//! receiving side runs a real push.
//!
//! A `verify` block is written from a provider's documentation and used
//! to be proven only by a live push. With examples beside it (the
//! request the provider documents, the same one tampered with), a block
//! that would refuse genuine pushes, or accept forged ones, fails where
//! it is written, when the catalog loads the recipe.

use weft_core::access::events::{ExampleOutcome, VerifyExample, VerifyKind, WebhookRecipe};
use weft_core::access::spec::AccessSpec;
use weft_core::access::verify::{bearer_token, check_identity_claims, IdentityClaims, VerifyError, VerifySecrets};

/// The first example of `spec` that did not end as it expects, worded
/// for the file it is written in.
pub(crate) fn first_failure(spec: &AccessSpec) -> Option<String> {
    spec.events.iter().find_map(|(topic, events)| {
        let webhook = events.webhook.as_ref()?;
        run_recipe(webhook).into_iter().find_map(|outcome| {
            let why = outcome.result.err()?;
            Some(format!(
                "service.events.{topic}.webhook.verifyExamples: the example \"{}\" did not end as it expects under the `{}` block beside it: {why}",
                outcome.name,
                webhook.verify.tag()
            ))
        })
    })
}

fn run_recipe(webhook: &WebhookRecipe) -> Vec<ExampleOutcome> {
    if let Some(outcomes) = webhook.run_verify_examples() {
        return outcomes;
    }
    webhook.verify_examples.0.iter().map(|example| ExampleOutcome::of(example, identity_token(&webhook.verify, example))).collect()
}

/// An `oidc` example: the token in the request's `Authorization` header
/// against the example's own key set (the one the issuer would publish
/// at `jwksUrl`), then the claims, at the example's clock.
fn identity_token(verify: &VerifyKind, example: &VerifyExample) -> Result<(), String> {
    let VerifyKind::Oidc { issuers, .. } = verify else {
        unreachable!("every scheme but oidc is run by weft-core");
    };
    let keys = example.secrets.jwks.clone().ok_or("an oidc example needs `secrets.jwks`: the key set its token is signed under")?;
    let keys: weft_jwt::jwk::JwkSet = serde_json::from_value(keys).map_err(|e| format!("`secrets.jwks` is not a key set: {e}"))?;
    let audience = example.secrets.audience.clone().ok_or("an oidc example needs `secrets.audience`")?;
    let headers: Vec<(String, String)> = example.request.headers.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    let token = bearer_token(&headers).ok_or_else(|| VerifyError::Missing("Authorization header".into()).to_string())?;
    let issuers: Vec<&str> = issuers.iter().map(|t| t.0.as_str()).collect();
    let now = u64::try_from(example.now).map_err(|_| "`now` is before 1970".to_string())?;
    let claims: IdentityClaims = weft_jwt::decode_identity(token, &keys, &issuers, &[&audience], now)
        .map_err(|why| VerifyError::BadIdentityToken(why.to_string()).to_string())?;
    let expected = VerifySecrets {
        audience: Some(audience),
        expected_email: example.secrets.push_email.clone(),
        ..Default::default()
    };
    check_identity_claims(&claims, &expected).map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn spec(webhook: serde_json::Value) -> AccessSpec {
        serde_json::from_value(json!({
            "service": "example",
            "acquisition": { "kind": "static", "ways": [{ "fields": [{ "name": "signingSecret", "label": "Signing secret" }] }] },
            "events": { "events": {
                "fields": { "kind": "type" },
                "account": { "value": "account", "path": "account_id" },
                "webhook": webhook
            } }
        }))
        .expect("the example recipe parses")
    }

    /// A key made for these tests alone (`openssl genpkey -algorithm
    /// RSA`); it signs nothing anywhere else.
    const EXAMPLE_KEY: &str = "
-----BEGIN PRIVATE KEY-----
MIIEvAIBADANBgkqhkiG9w0BAQEFAASCBKYwggSiAgEAAoIBAQDHII5RM2XigtMc
wAdcsf/o+4KZc6MFDZ8HBu2fmN0aGX60lkbKUXMBEUyCrVVsT2YxpiJBob/MOqLY
vHEfzJYURmxiRXDjhV7mndJd48QY7yzVcDnsYABJZ66EQN1/l3AI4BSD5r0fZMpC
1ssgZAGxU8UydHMhBTnqBs3KBmf2weVEhkZk9DQdLkuWdwKqNojX8CfMbvD1sobi
pNTgiXnbVIbI5UT72hkuBitnlkDwhMe3cpoOF0NooYV5eriAs0UIoFyn9JhhJMfI
7XQ1SagsYJ4TFlpfRaTQfiobth+GXzOIOkoxzkQ6waR6LzGv1PaIpV5ItUw+B9bN
hpV+YkGtAgMBAAECggEAE5LFqoGs4CkP62GM17W/e/1NBxxwx8xg92Xc8bUq9qfO
5p1m8/gxn8c9iBLVtMHRP8wezejCW6bf3wIW9JM9pVyOxtIgmJzBiVW2GfiLjA/m
jkxrxSpinNSOOP3PR/1wy86K9bQ2nuFfaFaIvPRXnkCnv5/muTY0TSbCD7u1eHHG
Uh/gl2rIdoYNokGX+ZyuokaCSzusK+ufxubv0X16YjscRZ7WWGgUHytwcFHbZys+
qt1KoXeUX9wnF5XvUp1VLp7kKDab8cTtEgqadZDXhXpRAAV0u/Njsk0ZdgD4yWRt
facleaBeRkGA3ytHxrJmK21mGi5COVdksmzbt8YrWQKBgQDsi45Q/kXkjOKM0PE+
nUTIvj6WJNjAue+5HLlC9CnndUO2UeN0nzpZR8gSKufnZZaivCtCUBgKCWwu4cnY
RgM7Dkk6xdoxGZywluK8MuJHWFELBtHarKTG6w4YpX+Bltx3EBtwX8FsraUTki+i
3n++mQr+AFLDGpUwauAVDPNSKwKBgQDXgSq3g/QtVgSGuhu7f5sHl8fM4FXp/Z3w
Fj6YqXr/N1o7fkZnuAHibEK5UO+xKqf4tS4rC48+zHhhVSBtcMlSOcLfyvHIoB2O
X+n0Kvcw4+IsWS8/gLYFpdLKNIwGWxOCw8I2szgAsjyhaTlhb7n2c99NdowqkzWw
P3WJjthHhwKBgASWZEkv1T0sekxO1Q7oz+ewwNf6mPWL5ZlKdFFXGOTzQj/r8KRX
XjNTEA9CI8M6FiTLz272zLCNJDr4iAiYuwFPMp5gLe4b2A0YsAcEWZ0WmmPDWxiJ
lpyA/IH/26wwt8/bURzpzn+EEpqBkEjxVbrljvAEI5bDEjehKv1dhe6HAoGAc0fj
g/wQeNgU38Va5HgkhHFLLmurSdqjzDT6E0xGQZRorn6kRwOF7oufPebv8cQxyreR
FPHAFQXoN5kEGcdFyrifaHv1zy7n4KuqSTVaukqNSNAEmGHP/UFxez2U0imSTFdP
41cH1EeEa4wQZ/EOd6oQgC20WWoaREgOJiHFzK0CgYBVw8DOGIx7g3YXZtUx3JgF
DgMNG6zwUxdkEwQ/JMEEWZ2g7N5aKmaKTIKeWfnj8DwDJVr0pFIt47lDr4cZ4Y6E
zpceuuT0zy1CoMppZ86hgtDm6qcmyEppNdGNeB5uJeqKQrq/SnIYQ1cXWRN4nISv
Gxtdk2xVwLCMhYzekd2+kQ==
-----END PRIVATE KEY-----
";

    /// The signature the block of [`signed_webhook`] expects, or (with
    /// no timestamp) one over the body alone.
    fn hex_hmac(secret: &str, timestamp: Option<&str>, body: &str) -> String {
        let concat = if timestamp.is_some() { "{timestamp}.{body}" } else { "{body}" };
        let kind: VerifyKind =
            serde_json::from_value(json!({ "kind": "hmac", "signature": { "in": "header:X-Sig" }, "concat": concat })).unwrap();
        let push = weft_core::access::verify::PushParts { body: body.as_bytes(), headers: &[], url: None, method: "POST" };
        weft_core::access::verify::hmac_digest(&kind, secret, timestamp, &push).unwrap()
    }

    fn signed_webhook(examples: serde_json::Value) -> serde_json::Value {
        json!({
            "verify": { "kind": "hmac",
                        "signature": { "in": "header:X-Sig" },
                        "timestamp": { "in": "header:X-Time" },
                        "concat": "{timestamp}.{body}" },
            "verifyExamples": examples
        })
    }

    /// An accepted example, a tampered one and a replayed one each end
    /// as written, on the clock the example gives.
    #[test]
    fn examples_are_run_as_a_real_push_at_their_own_clock() {
        let signature = hex_hmac("s3cret", Some("1700000000"), "{\"a\":1}");
        let request = |body: &str| json!({ "headers": { "X-Sig": signature, "X-Time": "1700000000" }, "body": body });
        let spec = spec(signed_webhook(json!([
            { "name": "genuine", "request": request("{\"a\":1}"), "secrets": { "signingSecret": "s3cret" },
              "now": 1700000010, "expect": "accepted" },
            { "name": "body changed", "request": request("{\"a\":2}"), "secrets": { "signingSecret": "s3cret" },
              "now": 1700000010, "expect": { "refused": "does not match" } },
            { "name": "replayed a day later", "request": request("{\"a\":1}"), "secrets": { "signingSecret": "s3cret" },
              "now": 1700086400, "expect": { "refused": "replay window" } }
        ])));
        assert_eq!(first_failure(&spec), None);
        assert_eq!(run_recipe(spec.events["events"].webhook.as_ref().unwrap()).len(), 3);
    }

    /// A block that does not match the provider's real layout (here the
    /// example is signed without the timestamp the block prepends) fails
    /// naming the topic, the example and why.
    #[test]
    fn a_block_that_refuses_the_providers_own_request_fails_by_name() {
        let signature = hex_hmac("s3cret", None, "{\"a\":1}");
        let spec = spec(signed_webhook(json!([
            { "name": "the documented request",
              "request": { "headers": { "X-Sig": signature, "X-Time": "1700000000" }, "body": "{\"a\":1}" },
              "secrets": { "signingSecret": "s3cret" }, "now": 1700000010, "expect": "accepted" }
        ])));
        let failure = first_failure(&spec).expect("the example fails");
        assert!(failure.contains("service.events.events.webhook.verifyExamples"), "{failure}");
        assert!(failure.contains("\"the documented request\""), "{failure}");
        assert!(failure.contains("expected to be accepted, and was refused: the request's signature does not match"), "{failure}");
    }

    /// A forged push the block lets through is a failure too.
    #[test]
    fn an_example_expected_refused_that_passes_fails() {
        let signature = hex_hmac("s3cret", Some("1700000000"), "{\"a\":1}");
        let spec = spec(signed_webhook(json!([
            { "name": "forged",
              "request": { "headers": { "X-Sig": signature, "X-Time": "1700000000" }, "body": "{\"a\":1}" },
              "secrets": { "signingSecret": "s3cret" }, "now": 1700000010, "expect": { "refused": "does not match" } }
        ])));
        assert!(first_failure(&spec).expect("fails").contains("and was accepted"));
    }

    /// A token echo reads the token where the recipe says it rides.
    #[test]
    fn a_token_echo_example_reads_the_token_at_the_recipes_path() {
        let webhook = |examples: serde_json::Value| {
            json!({
                "verify": { "kind": "token_echo" },
                "routeBy": "subscription",
                "idPath": "header:X-Channel-Id",
                "tokenPath": "header:X-Channel-Token",
                "subscribe": { "subscribe": { "url": "https://api.example.com/watch", "method": "POST",
                    "body": { "id": "{subscriptionId}", "address": "{receiverUrl}", "token": "{subscriptionToken}" },
                    "captures": [] } },
                "verifyExamples": examples
            })
        };
        let good = spec(webhook(json!([
            { "name": "echoed", "request": { "headers": { "X-Channel-Token": "tok" } },
              "secrets": { "subscriptionToken": "tok" }, "now": 0, "expect": "accepted" },
            { "name": "another token", "request": { "headers": { "X-Channel-Token": "other" } },
              "secrets": { "subscriptionToken": "tok" }, "now": 0, "expect": { "refused": "does not match" } }
        ])));
        assert_eq!(first_failure(&good), None);
    }

    /// An oidc example: a token signed by a key made for this test,
    /// checked against the key set the example carries, at the
    /// example's clock (the token expired long ago by the real one).
    #[test]
    fn an_oidc_example_is_checked_against_its_own_key_set() {
        let pem = EXAMPLE_KEY.trim();
        let der: Vec<u8> = {
            use base64::Engine as _;
            let body: String = pem.lines().filter(|l| !l.starts_with("-----")).collect();
            base64::engine::general_purpose::STANDARD.decode(body).unwrap()
        };
        let pair = ring::signature::RsaKeyPair::from_pkcs8(&der).unwrap();
        let b64 = |bytes: &[u8]| {
            use base64::Engine as _;
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
        };
        let public = ring::rsa::PublicKeyComponents::<Vec<u8>>::from(pair.public());
        let jwks = json!({ "keys": [{
            "kty": "RSA", "alg": "RS256", "use": "sig", "kid": "k1",
            "n": b64(&public.n),
            "e": b64(&public.e)
        }] });
        let mut header = weft_jwt::Header::new(weft_jwt::Algorithm::RS256);
        header.kid = Some("k1".into());
        let token = |audience: &str| {
            weft_jwt::encode(
                &header,
                &json!({ "iss": "https://issuer.example", "aud": audience, "email": "push@example.com",
                         "email_verified": true, "exp": 1_600_000_600u64 }),
                &weft_jwt::EncodingKey::from_rsa_pem(pem.as_bytes()).unwrap(),
            )
            .unwrap()
        };
        let example = |name: &str, token: String, now: u64, expect: serde_json::Value| {
            json!({ "name": name, "request": { "headers": { "Authorization": format!("Bearer {token}") } },
                    "secrets": { "jwks": jwks, "audience": "https://weft.example/events", "pushEmail": "push@example.com" },
                    "now": now, "expect": expect })
        };
        let spec = spec(json!({
            "verify": { "kind": "oidc", "issuers": ["https://issuer.example"], "jwksUrl": "https://issuer.example/certs" },
            "verifyExamples": [
                example("a token for this receiver", token("https://weft.example/events"), 1_600_000_000, json!("accepted")),
                example("the same token after it expired", token("https://weft.example/events"), 1_600_009_000,
                        json!({ "refused": "ExpiredSignature" })),
                example("a token for another receiver", token("https://elsewhere.example"), 1_600_000_000,
                        json!({ "refused": "InvalidAudience" }))
            ]
        }));
        assert_eq!(first_failure(&spec), None);
    }
}
