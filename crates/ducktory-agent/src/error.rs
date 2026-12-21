use agent_client_protocol::Error;

pub fn rate_limit(message: &str) -> Error {
    let lower = message.to_ascii_lowercase();
    let hint = [
        "retry after ",
        "retry-after: ",
        "try again in ",
        "retry in ",
    ]
    .iter()
    .find_map(|marker| lower.split_once(marker).map(|(_, rest)| rest.trim_start()));
    let delay = hint.and_then(|rest| {
        let end = rest
            .find(|c: char| !c.is_ascii_digit() && c != '.')
            .unwrap_or(rest.len());
        let value = rest[..end].parse::<f64>().ok()?;
        let unit = rest[end..]
            .trim_start()
            .split(|c: char| !c.is_ascii_alphabetic())
            .next()?;
        let seconds = match unit {
            "ms" | "milliseconds" => value / 1000.0,
            "s" | "sec" | "secs" | "second" | "seconds" | "" => value,
            _ => return None,
        };
        (seconds <= 8.0 * 86400.0).then_some(seconds.ceil() as u32)
    });
    match delay {
        Some(seconds) => Error::new(-32000, format!("Model rate limit, retry after {seconds}s")),
        None => Error::new(-32000, "Model rate limit"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rate_limits_expose_only_a_bounded_delay() {
        assert_eq!(
            rate_limit("private context. Try again in 1.2s.").message,
            "Model rate limit, retry after 2s"
        );
        assert_eq!(
            rate_limit("private context, retry after 9999999 seconds").message,
            "Model rate limit"
        );
        assert_eq!(rate_limit("private context").message, "Model rate limit");
    }
}
