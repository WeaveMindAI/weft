//! What wakes a role's background loop.

/// Which notifications wake a loop: those on `channel` whose payload
/// `concerns` says are its business.
#[derive(Clone, Copy)]
pub struct WakeOn {
    pub channel: &'static str,
    pub concerns: fn(&str) -> bool,
}

impl WakeOn {
    /// Every notification on `channel`.
    pub const fn any(channel: &'static str) -> Self {
        Self { channel, concerns: |_| true }
    }

    /// Whether a notification on `channel` saying `payload` wakes this.
    pub fn hears(&self, channel: &str, payload: &str) -> bool {
        self.channel == channel && (self.concerns)(payload)
    }
}
