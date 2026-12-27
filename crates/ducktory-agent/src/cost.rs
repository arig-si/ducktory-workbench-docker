use strands::models::streaming::Usage as ModelUsage;

use crate::settings::Model;

#[derive(Debug, PartialEq)]
pub struct Usage {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cached_read_tokens: u64,
    pub cached_write_tokens: u64,
}

pub fn turn_usage(before: ModelUsage, now: ModelUsage) -> Option<Usage> {
    let total = now.total_tokens.saturating_sub(before.total_tokens);
    if total == 0 {
        return None;
    }
    let read = now
        .cache_read_input_tokens
        .unwrap_or(0)
        .saturating_sub(before.cache_read_input_tokens.unwrap_or(0));
    let written = now
        .cache_write_input_tokens
        .unwrap_or(0)
        .saturating_sub(before.cache_write_input_tokens.unwrap_or(0));
    let input = now
        .input_tokens
        .saturating_sub(before.input_tokens)
        .saturating_sub(read)
        .saturating_sub(written);
    Some(Usage {
        input_tokens: input,
        output_tokens: now.output_tokens.saturating_sub(before.output_tokens),
        cached_read_tokens: read,
        cached_write_tokens: written,
    })
}

pub fn price(model: &Model, usage: &Usage) -> Option<f64> {
    let (input, output) = (model.input?, model.output?);
    let read = model.cached_read.unwrap_or(input);
    let written = model.cached_write.unwrap_or(input);
    Some(
        (usage.input_tokens as f64 * input
            + usage.output_tokens as f64 * output
            + usage.cached_read_tokens as f64 * read
            + usage.cached_write_tokens as f64 * written)
            / 1_000_000.0,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cache_buckets_are_exclusive_and_turn_local() {
        let before = ModelUsage::new(20, 3, 23).with_cache_read_input_tokens(4);
        let now = ModelUsage::new(32, 7, 39)
            .with_cache_read_input_tokens(6)
            .with_cache_write_input_tokens(1);
        assert_eq!(turn_usage(before, before), None);
        assert_eq!(
            turn_usage(before, now),
            Some(Usage {
                input_tokens: 9,
                output_tokens: 4,
                cached_read_tokens: 2,
                cached_write_tokens: 1,
            })
        );
    }

    fn model(input: Option<f64>, output: Option<f64>, read: Option<f64>) -> Model {
        Model {
            id: "m".into(),
            input,
            output,
            cached_read: read,
            cached_write: None,
            context_window: None,
        }
    }

    #[test]
    fn a_price_is_dollars_per_million_tokens_and_cache_prices_default_to_input() {
        let usage = Usage {
            input_tokens: 1_000_000,
            output_tokens: 500_000,
            cached_read_tokens: 2_000_000,
            cached_write_tokens: 1_000_000,
        };
        let cost = price(&model(Some(2.0), Some(8.0), Some(0.5)), &usage).unwrap();
        assert!((cost - (2.0 + 4.0 + 1.0 + 2.0)).abs() < 1e-9);
        assert_eq!(price(&model(None, Some(1.0), None), &usage), None);
        assert_eq!(price(&model(Some(1.0), None, None), &usage), None);
    }
}
