//! generic sink: POST one json object per fresh visitor to any url
//!   {"event":"accept","t":1760000000,"ip":"1.2.3.4","port":51234}

use crate::sinks::{is_success, Backoff, Outcome, Sink, Visit};
use std::time::{Duration, Instant};
use ureq::{Agent, AgentBuilder, Error};

/// at most this many posts a second: one fresh v6 /48 per connection must not become a flood of posts
const PER_SECOND: u32 = 10;

pub struct Webhook {
    agent: Agent,
    url: String,
    auth: Option<String>, // full Authorization header value, e.g. "Bearer abc"
    backoff: Backoff,
    window: (Instant, u32), // when the current second began, and the posts in it
}

impl Webhook {
    pub fn new(url: String, auth: Option<String>, timeout: Duration) -> Self {
        let agent = AgentBuilder::new()
            .timeout_connect(Duration::from_secs(5))
            .timeout(timeout)
            .redirects(0)
            .build();
        Self {
            agent,
            url,
            auth,
            backoff: Backoff::default(),
            window: (Instant::now(), 0),
        }
    }

    fn allow(&mut self) -> bool {
        let now = Instant::now();
        if now.duration_since(self.window.0) >= Duration::from_secs(1) {
            self.window = (now, 0);
        }
        let left = self.window.1 < PER_SECOND;
        self.window.1 += u32::from(left);
        left
    }

    fn fail(&mut self, code: u16, why: &str) -> Outcome {
        log!("webhook {why}, pausing 30s");
        self.backoff.set(30);
        Outcome::Failed(code)
    }
}

pub fn body(v: &Visit) -> String {
    // every value is a number or a formatted ip, so no json escaping is needed
    format!(
        "{{\"event\":\"accept\",\"t\":{},\"ip\":\"{}\",\"port\":{}}}",
        v.t, v.ip, v.port
    )
}

impl Sink for Webhook {
    fn name(&self) -> &'static str {
        "webhook"
    }

    fn send(&mut self, v: &Visit) -> Outcome {
        if let Some(left) = self.backoff.remaining() {
            return Outcome::Paused(left);
        }
        if !self.allow() {
            return Outcome::Paused(1);
        }
        let mut req = self
            .agent
            .post(&self.url)
            .set("Content-Type", "application/json");
        if let Some(a) = &self.auth {
            req = req.set("Authorization", a);
        }
        // log status codes only: the url itself may carry a secret
        match req.send_string(&body(v)) {
            Ok(r) if is_success(r.status()) => Outcome::Delivered,
            Ok(r) => self.fail(r.status(), &format!("answered HTTP {}", r.status())),
            Err(Error::Status(c, _)) => self.fail(c, &format!("answered HTTP {c}")),
            Err(e) => self.fail(0, &format!("unreachable ({})", e.kind())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn body_is_valid_shape() {
        let v = Visit {
            t: 5,
            ip: "2001:db8::1".parse().unwrap(),
            port: 4242,
        };
        assert_eq!(
            body(&v),
            r#"{"event":"accept","t":5,"ip":"2001:db8::1","port":4242}"#
        );
    }

    #[test]
    fn at_most_ten_posts_a_second() {
        let mut w = Webhook::new("http://127.0.0.1:1/x".into(), None, Duration::from_secs(1));
        assert!((0..10).all(|_| w.allow()));
        assert!(!w.allow(), "the eleventh in the same second waits");
        w.window.0 = Instant::now() - Duration::from_secs(1);
        assert!(w.allow(), "a new second is a new budget");
    }
}
