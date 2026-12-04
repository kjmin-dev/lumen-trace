//! What a recorded call cost: token usage priced from a table of provider list prices.
//!
//! The built-in table (`prices.json`, compiled in) holds standard-tier list prices as each provider
//! published them on the date it records. `--prices FILE` adds entries or replaces built-in ones, for
//! negotiated rates, new models, or a price change the table predates. A call whose model matches no
//! entry costs `0`; a provider that reports the cost itself (OpenRouter) is taken at its word.

use std::path::Path;

use lumen_trace_proxy::TokenUsage;
use serde::Deserialize;
use serde_json::Value;

/// Prices in US dollars per million tokens, which is also microdollars per token.
#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rates {
    pub input: f64,
    pub output: f64,
    /// Cached prompt tokens read; defaults to `input` (no discount).
    #[serde(default)]
    pub cache_read: Option<f64>,
    /// Prompt tokens written to a cache (Anthropic's five-minute cache); defaults to `input`.
    #[serde(default)]
    pub cache_write: Option<f64>,
    /// Prompt tokens written to Anthropic's one-hour cache; defaults to `cache_write`.
    #[serde(default)]
    pub cache_write_1h: Option<f64>,
}

/// Input and output prices of a faster serving mode; cache prices scale with input.
#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FastRates {
    pub input: f64,
    pub output: f64,
}

/// One row of the price table.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PriceEntry {
    /// The model name, matched exactly or followed by a dated snapshot suffix.
    #[serde(rename = "match")]
    pub model: String,
    #[serde(flatten)]
    pub rates: Rates,
    /// Prompts longer than this many tokens (cache reads and writes included) pay `long_context`.
    #[serde(default)]
    pub above_input_tokens: Option<u64>,
    #[serde(default)]
    pub long_context: Option<Rates>,
    /// Prices for requests that ask for `"speed": "fast"`.
    #[serde(default)]
    pub fast: Option<FastRates>,
    /// Applies to every price for requests that pin `"inference_geo": "us"`.
    #[serde(default)]
    pub us_only_multiplier: Option<f64>,
    /// First day (UTC, `YYYY-MM-DD`) the entry applies to calls started on.
    #[serde(default)]
    pub from: Option<String>,
    /// Day (UTC, `YYYY-MM-DD`) from which the entry no longer applies.
    #[serde(default)]
    pub until: Option<String>,
}

#[derive(Debug, Deserialize)]
struct PriceFile {
    models: Vec<PriceEntry>,
    // Provenance fields (`description`, `checked_on`, `sources`) are for people; anything else is ignored.
}

/// Request options that change what a call costs.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PricingOptions {
    pub fast: bool,
    pub us_only: bool,
}

impl PricingOptions {
    /// Reads the options from a request body: Anthropic's `speed` and `inference_geo`.
    pub fn of_request(request: &Value) -> Self {
        Self {
            fast: request.get("speed").and_then(Value::as_str) == Some("fast"),
            us_only: request.get("inference_geo").and_then(Value::as_str) == Some("us"),
        }
    }
}

/// A price table. Later entries for the same model and date range replace earlier ones, so a user's
/// file read after the built-in table overrides it.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PriceTable {
    entries: Vec<PriceEntry>,
}

impl PriceTable {
    /// The table compiled into this build; see `prices.json` for its sources and the date it was checked.
    pub fn builtin() -> Self {
        Self::from_json(include_str!("../prices.json")).expect("the built-in price table is valid")
    }

    pub fn from_json(text: &str) -> Result<Self, String> {
        let file: PriceFile =
            serde_json::from_str(text).map_err(|err| format!("price table: {err}"))?;
        for entry in &file.models {
            entry.validate()?;
        }
        Ok(Self {
            entries: file.models,
        })
    }

    pub fn from_file(path: &Path) -> Result<Self, String> {
        let text = std::fs::read_to_string(path)
            .map_err(|err| format!("could not read {}: {err}", path.display()))?;
        Self::from_json(&text).map_err(|err| format!("{}: {err}", path.display()))
    }

    /// Adds `other`'s entries, each replacing an entry for the same model and dates.
    pub fn extend(&mut self, other: Self) {
        for entry in other.entries {
            self.entries.retain(|e| {
                !(e.model == entry.model && e.from == entry.from && e.until == entry.until)
            });
            self.entries.push(entry);
        }
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// The entry that prices `model` for a call started at `started_at_ms`: the longest matching name,
    /// and among equals the last one added.
    pub fn entry_for(&self, model: &str, started_at_ms: i64) -> Option<&PriceEntry> {
        let day = civil_day(started_at_ms);
        let candidates = normalized_names(model);
        self.entries
            .iter()
            .enumerate()
            .filter(|(_, e)| e.applies_on(&day))
            .filter(|(_, e)| candidates.iter().any(|name| model_matches(name, &e.model)))
            .max_by_key(|(at, e)| (e.model.len(), *at))
            .map(|(_, e)| e)
    }

    /// What a call to `model` with `usage` cost, in microdollars: the provider's own figure when it
    /// reports one, else the table's price, else `None` (an unknown model).
    pub fn cost_microdollars(
        &self,
        model: &str,
        usage: &TokenUsage,
        options: PricingOptions,
        started_at_ms: i64,
    ) -> Option<u64> {
        if let Some(reported) = usage.reported_cost_microdollars {
            return Some(reported);
        }
        let entry = self.entry_for(model, started_at_ms)?;
        Some(entry.price(usage, options))
    }
}

impl PriceEntry {
    fn validate(&self) -> Result<(), String> {
        let mut prices = vec![self.rates.input, self.rates.output];
        prices.extend(
            [
                self.rates.cache_read,
                self.rates.cache_write,
                self.rates.cache_write_1h,
                self.us_only_multiplier,
            ]
            .into_iter()
            .flatten(),
        );
        if let Some(long) = self.long_context {
            prices.extend([long.input, long.output]);
        }
        if prices.iter().any(|p| !p.is_finite() || *p < 0.0) {
            return Err(format!(
                "`{}`: prices must be finite and not negative",
                self.model
            ));
        }
        if self.long_context.is_some() != self.above_input_tokens.is_some() {
            return Err(format!(
                "`{}`: long_context and above_input_tokens go together",
                self.model
            ));
        }
        for date in [&self.from, &self.until].into_iter().flatten() {
            if !is_civil_day(date) {
                return Err(format!(
                    "`{}`: `{date}` is not a YYYY-MM-DD date",
                    self.model
                ));
            }
        }
        Ok(())
    }

    fn applies_on(&self, day: &str) -> bool {
        self.from.as_deref().is_none_or(|from| day >= from)
            && self.until.as_deref().is_none_or(|until| day < until)
    }

    /// Prices `usage` under this entry, in microdollars, rounded to the nearest one.
    pub fn price(&self, usage: &TokenUsage, options: PricingOptions) -> u64 {
        let input = usage.input_tokens.unwrap_or(0);
        let mut rates = match (self.above_input_tokens, self.long_context) {
            (Some(limit), Some(long)) if input > limit => long,
            _ => self.rates,
        };
        if options.fast
            && let Some(fast) = self.fast
        {
            let scale = if rates.input > 0.0 {
                fast.input / rates.input
            } else {
                1.0
            };
            rates = Rates {
                input: fast.input,
                output: fast.output,
                cache_read: rates.cache_read.map(|p| p * scale),
                cache_write: rates.cache_write.map(|p| p * scale),
                cache_write_1h: rates.cache_write_1h.map(|p| p * scale),
            };
        }
        let cache_read = usage.cache_read_tokens.unwrap_or(0);
        let cache_write = usage.cache_write_tokens.unwrap_or(0);
        let cache_write_1h = usage.cache_write_1h_tokens.unwrap_or(0).min(cache_write);
        let uncached = input.saturating_sub(cache_read + cache_write);
        let write_price = rates.cache_write.unwrap_or(rates.input);
        let microdollars = uncached as f64 * rates.input
            + cache_read as f64 * rates.cache_read.unwrap_or(rates.input)
            + (cache_write - cache_write_1h) as f64 * write_price
            + cache_write_1h as f64 * rates.cache_write_1h.unwrap_or(write_price)
            + usage.output_tokens.unwrap_or(0) as f64 * rates.output;
        let multiplier = if options.us_only {
            self.us_only_multiplier.unwrap_or(1.0)
        } else {
            1.0
        };
        (microdollars * multiplier).round() as u64
    }
}

/// The names a model may be priced under: as given, without a `models/` or `vendor/` prefix
/// (OpenRouter's `anthropic/claude-sonnet-4.5`), and for Claude with dots as hyphens.
fn normalized_names(model: &str) -> Vec<String> {
    let lower = model.trim().to_ascii_lowercase();
    let bare = lower.rsplit('/').next().unwrap_or(&lower).to_owned();
    let mut names = vec![bare.clone()];
    if bare.starts_with("claude-") && bare.contains('.') {
        names.push(bare.replace('.', "-"));
    }
    names
}

/// `name` is `pattern` itself or a dated snapshot of it: `pattern` followed by `-YYYY…` (`-20251001`,
/// `-2026-03-05`), `@…` (Vertex AI's `claude-opus-4-5@20251101`) or `-latest`. Other suffixes name a
/// different model (`gpt-4o-mini` is not `gpt-4o`; `claude-fable-5-3` is not `claude-fable-5`).
fn model_matches(name: &str, pattern: &str) -> bool {
    let Some(rest) = name.strip_prefix(pattern) else {
        return false;
    };
    if rest.is_empty() || rest.starts_with('@') || rest == "-latest" {
        return true;
    }
    rest.strip_prefix('-')
        .is_some_and(|date| date.len() >= 4 && date.bytes().take(4).all(|b| b.is_ascii_digit()))
}

fn is_civil_day(text: &str) -> bool {
    let bytes = text.as_bytes();
    bytes.len() == 10
        && bytes[4] == b'-'
        && bytes[7] == b'-'
        && bytes
            .iter()
            .enumerate()
            .all(|(i, b)| i == 4 || i == 7 || b.is_ascii_digit())
}

/// The UTC calendar day of a Unix time in milliseconds, as `YYYY-MM-DD`.
fn civil_day(unix_ms: i64) -> String {
    // Howard Hinnant's days-to-civil algorithm.
    let days = unix_ms.div_euclid(86_400_000);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!("{year:04}-{month:02}-{day:02}")
}

#[cfg(test)]
mod tests {
    use super::*;

    const DEC_2026: i64 = 1_796_256_000_000; // 2026-12-03

    fn usage(input: u64, output: u64) -> TokenUsage {
        TokenUsage {
            input_tokens: Some(input),
            output_tokens: Some(output),
            ..TokenUsage::default()
        }
    }

    #[test]
    fn the_builtin_table_loads_and_names_are_unique_per_date_range() {
        let table = PriceTable::builtin();
        assert!(table.len() > 50);
        let mut keys: Vec<_> = table
            .entries
            .iter()
            .map(|e| (&e.model, &e.from, &e.until))
            .collect();
        keys.sort();
        let before = keys.len();
        keys.dedup();
        assert_eq!(keys.len(), before, "duplicate entries");
    }

    #[test]
    fn models_match_exactly_or_as_dated_snapshots() {
        let table = PriceTable::builtin();
        let matched = |model: &str| table.entry_for(model, DEC_2026).map(|e| e.model.as_str());
        assert_eq!(
            matched("claude-haiku-4-5-20251001"),
            Some("claude-haiku-4-5")
        );
        assert_eq!(matched("claude-opus-4-5@20251101"), Some("claude-opus-4-5"));
        assert_eq!(matched("claude-sonnet-4-20250514"), Some("claude-sonnet-4"));
        assert_eq!(matched("claude-fable-5-1"), Some("claude-fable-5-1"));
        assert_eq!(matched("claude-fable-5-9"), None, "an unknown version");
        assert_eq!(matched("gpt-4o-2024-08-06"), Some("gpt-4o"));
        assert_eq!(matched("gpt-4o-mini"), Some("gpt-4o-mini"));
        assert_eq!(matched("gpt-5.4-mini-2026-03-17"), Some("gpt-5.4-mini"));
        assert_eq!(matched("GPT-5"), Some("gpt-5"));
        assert_eq!(matched("openai/gpt-5.4"), Some("gpt-5.4"));
        assert_eq!(
            matched("anthropic/claude-sonnet-4.6"),
            Some("claude-sonnet-4-6")
        );
        assert_eq!(
            matched("models/gemini-3.1-pro-preview"),
            Some("gemini-3.1-pro-preview")
        );
        assert_eq!(matched("llama-3-70b"), None);
    }

    #[test]
    fn costs_follow_cache_tiers_and_modes() {
        let table = PriceTable::builtin();
        let cost = |model: &str, usage: &TokenUsage, options: PricingOptions| {
            table.cost_microdollars(model, usage, options, DEC_2026)
        };
        // The worked example on Anthropic's pricing page: Opus 5.5, 50k in (40k cache reads), 15k out.
        let opus = TokenUsage {
            cache_read_tokens: Some(40_000),
            ..usage(50_000, 15_000)
        };
        assert_eq!(
            cost("claude-opus-5-5", &opus, PricingOptions::default()),
            Some(348_000)
        );
        // Cache writes: 1,000 five-minute and 2,000 one-hour on Sonnet 4.6, nothing else.
        let writes = TokenUsage {
            cache_write_tokens: Some(3_000),
            cache_write_1h_tokens: Some(2_000),
            ..usage(3_000, 0)
        };
        assert_eq!(
            cost("claude-sonnet-4-6", &writes, PricingOptions::default()),
            Some(3_750 + 12_000)
        );
        // Fast mode doubles Opus 5.5; US-only inference adds 10%.
        let plain = usage(1_000_000, 0);
        assert_eq!(
            cost(
                "claude-opus-5-5",
                &plain,
                PricingOptions {
                    fast: true,
                    us_only: true
                }
            ),
            Some(8_800_000)
        );
        // Long prompts: Haiku 5.5 above 100k tokens, GPT-5.4 above 272k.
        assert_eq!(
            cost(
                "claude-haiku-5-5",
                &usage(100_000, 0),
                PricingOptions::default()
            ),
            Some(10_000)
        );
        assert_eq!(
            cost(
                "claude-haiku-5-5",
                &usage(100_001, 0),
                PricingOptions::default()
            ),
            Some(50_001)
        );
        assert_eq!(
            cost("gpt-5.4", &usage(300_000, 1_000), PricingOptions::default()),
            Some(1_500_000 + 22_500)
        );
        // OpenAI's cached prompt tokens are part of the prompt count.
        let cached = TokenUsage {
            cache_read_tokens: Some(1_000),
            ..usage(2_000, 0)
        };
        assert_eq!(
            cost("gpt-4o", &cached, PricingOptions::default()),
            Some(3_750)
        );
        // A provider-reported cost wins; an unknown model has none.
        let reported = TokenUsage {
            reported_cost_microdollars: Some(42),
            ..usage(1, 1)
        };
        assert_eq!(
            cost("openai/gpt-5.4:free", &reported, PricingOptions::default()),
            Some(42)
        );
        assert_eq!(
            cost("my-local-model", &plain, PricingOptions::default()),
            None
        );
    }

    #[test]
    fn scheduled_price_changes_apply_by_the_day_a_call_started() {
        let table = PriceTable::builtin();
        let flash = usage(1_000_000, 0);
        let last_day_of_2026 = 1_798_761_599_000; // 2026-12-31T23:59:59Z
        assert_eq!(civil_day(last_day_of_2026), "2026-12-31");
        assert_eq!(civil_day(last_day_of_2026 + 1_000), "2027-01-01");
        assert_eq!(
            table.cost_microdollars(
                "gemini-3.8-flash",
                &flash,
                PricingOptions::default(),
                last_day_of_2026
            ),
            Some(750_000)
        );
        assert_eq!(
            table.cost_microdollars(
                "gemini-3.8-flash",
                &flash,
                PricingOptions::default(),
                last_day_of_2026 + 1_000
            ),
            Some(1_500_000)
        );
    }

    #[test]
    fn user_tables_add_and_replace_entries_and_are_validated() {
        let mut table = PriceTable::builtin();
        table.extend(
            PriceTable::from_json(
                r#"{"models":[{"match":"gpt-4o","input":1,"output":1},{"match":"local-llama","input":0,"output":0}]}"#,
            )
            .expect("table"),
        );
        assert_eq!(
            table.cost_microdollars(
                "gpt-4o",
                &usage(10, 10),
                PricingOptions::default(),
                DEC_2026
            ),
            Some(20)
        );
        assert_eq!(
            table.cost_microdollars(
                "local-llama",
                &usage(10, 10),
                PricingOptions::default(),
                DEC_2026
            ),
            Some(0)
        );
        for bad in [
            r#"{"models":[{"match":"x","input":-1,"output":1}]}"#,
            r#"{"models":[{"match":"x","input":1,"output":1,"above_input_tokens":5}]}"#,
            r#"{"models":[{"match":"x","input":1,"output":1,"from":"2027-1-1"}]}"#,
            r#"{"models":[{"match":"x","input":1,"output":1,"typo":1}]}"#,
            r#"{"models":[{"match":"x","input":1}]}"#,
        ] {
            assert!(PriceTable::from_json(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn request_options_come_from_anthropic_fields() {
        assert_eq!(
            PricingOptions::of_request(
                &serde_json::json!({"speed": "fast", "inference_geo": "us"})
            ),
            PricingOptions {
                fast: true,
                us_only: true
            }
        );
        assert_eq!(
            PricingOptions::of_request(&serde_json::json!({"speed": "standard"})),
            PricingOptions::default()
        );
    }
}
