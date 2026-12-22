//! What a task attempt used of a model: tokens, why the model stopped, and
//! what it cost. [`TaskContext::record_usage`](crate::task::TaskContext::record_usage)
//! records it, and the worker sends it to the engine with the attempt's
//! outcome.

use std::sync::Mutex;

use crate::error::{Error, Result, TaskError};

/// The longest finish reason the engine stores, in bytes.
const MAX_FINISH_REASON_BYTES: usize = 128;

/// Everything one attempt recorded, added up across its model calls.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct TaskUsage {
    pub(crate) input_tokens: u64,
    pub(crate) output_tokens: u64,
    pub(crate) finish_reason: String,
    pub(crate) cost_micros: u64,
    pub(crate) currency: String,
}

impl TaskUsage {
    /// What the host takes; `None` when nothing was recorded.
    pub(crate) fn to_proto(&self) -> Option<orcher_proto::host::v1::TaskUsage> {
        if *self == Self::default() {
            return None;
        }
        Some(orcher_proto::host::v1::TaskUsage {
            input_tokens: self.input_tokens,
            output_tokens: self.output_tokens,
            finish_reason: self.finish_reason.clone(),
            cost_micros: self.cost_micros,
            currency: self.currency.clone(),
            ..Default::default()
        })
    }
}

/// A usage mistake in the task's own code: retrying the attempt would make
/// it again.
fn refused(message: String) -> Error {
    Error::Task(TaskError::non_retryable("InvalidUsage", message))
}

/// One model call's usage, from
/// [`TaskContext::record_usage`](crate::task::TaskContext::record_usage). Its
/// methods add what the call also reported, and chain.
///
/// ```rust
/// # use orcher_sdk::prelude::*;
/// async fn ask(ctx: TaskContext, prompt: String) -> Result<String> {
///     let reply = call_model(&prompt).await?;
///     ctx.record_usage(reply.input_tokens, reply.output_tokens)
///         .finish_reason(&reply.finish_reason)?
///         .cost(0.0041, "USD")?;
///     Ok(reply.text)
/// }
/// # struct Reply { text: String, input_tokens: u64, output_tokens: u64, finish_reason: String }
/// # async fn call_model(_: &str) -> Result<Reply> {
/// #     Ok(Reply { text: String::new(), input_tokens: 0, output_tokens: 0, finish_reason: "stop".into() })
/// # }
/// ```
pub struct UsageRecord<'a> {
    usage: &'a Mutex<TaskUsage>,
}

impl<'a> UsageRecord<'a> {
    pub(crate) fn new(usage: &'a Mutex<TaskUsage>) -> Self {
        Self { usage }
    }

    fn usage(&self) -> std::sync::MutexGuard<'a, TaskUsage> {
        // Every holder only adds numbers: a poisoned lock holds a usage as
        // good as any.
        self.usage.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Says why the model stopped, as the provider names it, for example
    /// `"stop"`, `"length"` or `"tool_calls"`. The last call's reason is the
    /// attempt's. Refused over 128 bytes.
    pub fn finish_reason(self, reason: &str) -> Result<Self> {
        if reason.len() > MAX_FINISH_REASON_BYTES {
            return Err(refused(format!(
                "a finish reason is at most {MAX_FINISH_REASON_BYTES} bytes, got {reason:?}"
            )));
        }
        self.usage().finish_reason = reason.to_string();
        Ok(self)
    }

    /// Says what the call cost, in `currency`'s main unit: `0.0041, "USD"` is
    /// $0.0041. `currency` is an ISO 4217 code. An attempt's costs add up,
    /// so every call of one attempt gives the same currency.
    ///
    /// The amount is kept exact to a millionth of the unit, read from its
    /// shortest decimal form, so `0.0041` is 4,100 millionths.
    pub fn cost(self, amount: f64, currency: &str) -> Result<Self> {
        if currency.len() != 3 || !currency.bytes().all(|b| b.is_ascii_uppercase()) {
            return Err(refused(format!(
                "a currency is an ISO 4217 code of three upper-case letters, got {currency:?}"
            )));
        }
        let micros = micros(amount).ok_or_else(|| {
            refused(format!(
                "a cost is a finite amount of 0 or more, got {amount}"
            ))
        })?;
        {
            let mut usage = self.usage();
            if !usage.currency.is_empty() && usage.currency != currency {
                return Err(refused(format!(
                    "this attempt's cost is in {}; record every cost of one attempt \
                     in the same currency, not {currency}",
                    usage.currency
                )));
            }
            usage.currency = currency.to_string();
            usage.cost_micros = usage.cost_micros.saturating_add(micros);
        }
        Ok(self)
    }
}

/// `amount` in millionths, rounded half to even from its shortest decimal
/// form; `None` for a negative, infinite or unrepresentable amount.
fn micros(amount: f64) -> Option<u64> {
    if !amount.is_finite() || amount < 0.0 {
        return None;
    }
    // `Display` writes the shortest digits that read back as `amount`, never
    // in exponent form.
    let text = amount.to_string();
    let (whole, fraction) = text.split_once('.').unwrap_or((&text, ""));
    let mut digits = fraction.bytes().map(|b| u64::from(b - b'0'));
    let mut micros: u64 = whole.parse::<u64>().ok()?.checked_mul(1_000_000)?;
    let mut scale = 100_000;
    for _ in 0..6 {
        micros += digits.next().unwrap_or(0) * scale;
        scale /= 10;
    }
    let rest: Vec<u64> = digits.collect();
    let round_up = match rest.first() {
        Some(&d) if d > 5 => true,
        Some(&5) => rest[1..].iter().any(|&d| d > 0) || micros % 2 == 1,
        _ => false,
    };
    micros.checked_add(u64::from(round_up))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cost_is_kept_exact_to_a_millionth() {
        assert_eq!(micros(0.0041), Some(4_100));
        assert_eq!(micros(0.0059), Some(5_900));
        assert_eq!(micros(2.0), Some(2_000_000));
        assert_eq!(micros(0.0000005), Some(0));
        assert_eq!(micros(0.0000015), Some(2));
        assert_eq!(micros(1.2345675), Some(1_234_568));
        assert_eq!(micros(-1.0), None);
        assert_eq!(micros(f64::NAN), None);
        assert_eq!(micros(1e300), None);
    }

    #[test]
    fn calls_add_up_and_one_attempts_costs_share_a_currency() {
        let usage = Mutex::new(TaskUsage::default());
        UsageRecord::new(&usage)
            .finish_reason("tool_calls")
            .and_then(|r| r.cost(0.0041, "USD"))
            .unwrap();
        UsageRecord::new(&usage).cost(0.0059, "USD").unwrap();
        let got = usage.lock().unwrap().clone();
        assert_eq!((got.cost_micros, got.currency.as_str()), (10_000, "USD"));
        assert!(UsageRecord::new(&usage).cost(1.0, "EUR").is_err());
        assert!(UsageRecord::new(&usage).cost(1.0, "usd").is_err());
        assert!(UsageRecord::new(&usage)
            .finish_reason(&"x".repeat(129))
            .is_err());
    }

    #[test]
    fn nothing_recorded_sends_nothing() {
        assert_eq!(TaskUsage::default().to_proto(), None);
    }
}
