//! Shared utilities — time/window helpers and telemetry init.

use chrono::{DateTime, Duration, NaiveDateTime, NaiveTime, TimeZone, Utc};

pub fn utc_now_naive() -> NaiveDateTime {
    Utc::now().naive_utc()
}

pub fn unix_now_ms() -> i64 {
    Utc::now().timestamp_millis()
}

pub fn unix_now_secs() -> i64 {
    Utc::now().timestamp()
}

/// Parse a stringified unix-ms timestamp. Falls back to "now" if the string
/// is malformed (server occasionally sends empty strings).
pub fn parse_ms_or_now(s: &str) -> i64 {
    s.parse().unwrap_or_else(|_| unix_now_ms())
}

/// The `[today 00:00 UTC, tomorrow 23:59:59 UTC]` window used for weather-market discovery.
pub fn today_and_tomorrow_window() -> (DateTime<Utc>, DateTime<Utc>) {
    let now = Utc::now();
    let today_start = Utc.from_utc_datetime(&now.date_naive().and_time(NaiveTime::MIN));
    let tomorrow_end = today_start + Duration::days(2) - Duration::seconds(1);
    (today_start, tomorrow_end)
}

pub mod telemetry {
    //! Tracing subscriber setup shared across binaries.

    use tracing_subscriber::EnvFilter;

    /// Initialize the global tracing subscriber from `RUST_LOG`, falling back
    /// to `default_filter`. `format` is `"json"` or anything else (pretty).
    pub fn init(default_filter: &str, format: &str) {
        let filter = EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| EnvFilter::new(default_filter));
        let builder = tracing_subscriber::fmt().with_env_filter(filter);
        if format == "json" {
            builder.json().init();
        } else {
            builder.init();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn window_spans_two_days() {
        let (start, end) = today_and_tomorrow_window();
        let span = end - start;
        assert!(span.num_hours() >= 47);
        assert!(span.num_hours() <= 48);
        assert_eq!(start.format("%H:%M:%S").to_string(), "00:00:00");
    }

    #[test]
    fn parse_ms_or_now_handles_empty() {
        assert!(parse_ms_or_now("").abs() > 1_000);
    }
}
