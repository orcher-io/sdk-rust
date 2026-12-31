//! Where a client or worker finds the engine when the code does not say.
//!
//! A value set in code always wins. An empty one counts as not set, and so
//! does a variable that is unset or blank. Every Orcher SDK reads the same
//! variables in the same way.

/// The engine's address: `ORCHER_SERVER_URL`.
pub const SERVER_URL_ENV: &str = "ORCHER_SERVER_URL";

/// The namespace: `ORCHER_NAMESPACE`.
pub const NAMESPACE_ENV: &str = "ORCHER_NAMESPACE";

/// The API key: `ORCHER_API_KEY`.
pub const API_KEY_ENV: &str = "ORCHER_API_KEY";

/// The address used when neither the code nor [`SERVER_URL_ENV`] gives one.
pub const DEFAULT_SERVER_URL: &str = "http://localhost:50051";

/// The namespace used when neither the code nor [`NAMESPACE_ENV`] gives one.
pub const DEFAULT_NAMESPACE: &str = "default";

/// A variable's value, trimmed, or None when it is unset or blank.
pub(crate) fn variable(name: &str) -> Option<String> {
    trimmed(std::env::var(name).ok())
}

fn trimmed(value: Option<String>) -> Option<String> {
    value
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

/// `given` unless it is blank, else [`SERVER_URL_ENV`], else
/// [`DEFAULT_SERVER_URL`].
pub(crate) fn server_url(given: &str) -> String {
    given_or(given, variable(SERVER_URL_ENV), DEFAULT_SERVER_URL)
}

/// `given` unless it is blank, else [`NAMESPACE_ENV`], else
/// [`DEFAULT_NAMESPACE`].
pub(crate) fn namespace(given: &str) -> String {
    given_or(given, variable(NAMESPACE_ENV), DEFAULT_NAMESPACE)
}

/// `given` unless it is blank, else [`API_KEY_ENV`], else no key. With
/// `no_api_key` there is no key, whatever the variable holds; a key given
/// with it is an error.
pub(crate) fn api_key(given: Option<&str>, no_api_key: bool) -> Result<Option<String>, String> {
    if no_api_key {
        return match trimmed(given.map(str::to_string)) {
            Some(_) => Err("give api_key or no_api_key, not both".to_string()),
            None => Ok(None),
        };
    }
    Ok(key_or(given, variable(API_KEY_ENV)))
}

fn given_or(given: &str, from_environment: Option<String>, default: &str) -> String {
    trimmed(Some(given.to_string()))
        .or(from_environment)
        .unwrap_or_else(|| default.to_string())
}

fn key_or(given: Option<&str>, from_environment: Option<String>) -> Option<String> {
    trimmed(given.map(str::to_string)).or(from_environment)
}

#[cfg(test)]
mod tests {
    use super::*;

    // The rules are tested with the variable's value passed in: setting
    // variables would change what other tests in this process see.
    #[test]
    fn code_wins_then_the_environment_then_the_default() {
        let env = |value: &str| trimmed(Some(value.to_string()));

        assert_eq!(
            given_or("http://code:1", env("http://env:2"), DEFAULT_SERVER_URL),
            "http://code:1"
        );
        assert_eq!(
            given_or("", env(" http://env:2 "), DEFAULT_SERVER_URL),
            "http://env:2"
        );
        assert_eq!(given_or("  ", None, DEFAULT_SERVER_URL), DEFAULT_SERVER_URL);
        assert_eq!(
            given_or("", env("   "), DEFAULT_NAMESPACE),
            DEFAULT_NAMESPACE,
            "a blank variable is unset"
        );

        assert_eq!(
            key_or(Some("from-code"), env("from-env")).as_deref(),
            Some("from-code")
        );
        assert_eq!(
            key_or(Some(""), env("from-env")).as_deref(),
            Some("from-env"),
            "an empty key in code is not given"
        );
        assert_eq!(key_or(None, env("")), None, "a blank key is no key");
    }
}
