use std::fmt;

/// API key and secret. `Debug` never prints the secret.
#[derive(Clone)]
pub struct Credentials {
    pub api_key: String,
    secret: String,
}

impl Credentials {
    pub fn new(api_key: impl Into<String>, secret: impl Into<String>) -> Self {
        Self {
            api_key: api_key.into(),
            secret: secret.into(),
        }
    }

    /// Reads `{PREFIX}_API_KEY` and `{PREFIX}_API_SECRET`. Returns `None`
    /// unless both are set and non-empty.
    pub fn from_env(prefix: &str) -> Option<Self> {
        let key = std::env::var(format!("{prefix}_API_KEY")).ok()?;
        let secret = std::env::var(format!("{prefix}_API_SECRET")).ok()?;
        (!key.is_empty() && !secret.is_empty()).then(|| Self::new(key, secret))
    }

    pub fn secret(&self) -> &str {
        &self.secret
    }
}

impl fmt::Debug for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let shown: String = self.api_key.chars().take(4).collect();
        f.debug_struct("Credentials")
            .field("api_key", &format_args!("{shown}…"))
            .field("secret", &"<redacted>")
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_hides_secret() {
        let c = Credentials::new("abcdefgh", "topsecret");
        let s = format!("{c:?}");
        assert!(!s.contains("topsecret") && !s.contains("efgh"), "{s}");
    }
}
