//! Build script: injects build-time metadata (`BUILD_DATE`, `BUILD_ARCH`, `BUILD_FEATURES`,
//! `BUILD_VERSION_FULL`) used by `--about` and `--version`.
//!
//! The build date is the current UTC time, or the time given by `SOURCE_DATE_EPOCH` when it is set,
//! which keeps it stable across builds (the release pipeline sets it to the date of the commit). A
//! `SOURCE_DATE_EPOCH` that is not a valid timestamp fails the build.
//!
//! The enabled Cargo features are listed in `BUILD_FEATURES` and appended to the package version
//! in `BUILD_VERSION_FULL`, e.g. `0.2.0-beta [+kafka-tls]`.

use std::env;
use std::time::{SystemTime, UNIX_EPOCH};

const MONTHS: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];

fn formatted_date(secs: i64) -> String {
    let days = secs.div_euclid(86_400);
    let sod = secs.rem_euclid(86_400);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    let name = usize::try_from(month - 1)
        .ok()
        .and_then(|m| MONTHS.get(m))
        .copied()
        .unwrap_or("???");
    let (h, m, s) = (sod / 3_600, sod % 3_600 / 60, sod % 60);
    format!("{name} {day:02} {year:04} {h:02}:{m:02}:{s:02}")
}

fn main() -> Result<(), String> {
    let secs: i64 = match env::var("SOURCE_DATE_EPOCH") {
        Ok(val) => match val.parse::<i64>() {
            Ok(timestamp) if timestamp > 0 => timestamp,
            Ok(timestamp) => {
                return Err(format!(
                    "Failed to parse EPOCH as integer : {timestamp} <= 0."
                ));
            }
            Err(e) => return Err(format!("Failed to parse EPOCH as integer : {e}")),
        },
        Err(env::VarError::NotPresent) => SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()
            .and_then(|d| i64::try_from(d.as_secs()).ok())
            .ok_or("System clock is before 1970")?,
        Err(e) => return Err(format!("SOURCE_DATE_EPOCH cannot be read : {e}")),
    };

    let date = formatted_date(secs);

    println!("cargo:rustc-env=BUILD_DATE={}", date);

    let arch = env::var("CARGO_CFG_TARGET_ARCH").unwrap_or_default();

    println!("cargo:rustc-env=BUILD_ARCH={}", arch);

    let mut enabled_features: Vec<String> = env::vars()
        .filter_map(|(key, _)| {
            key.strip_prefix("CARGO_FEATURE_")
                .map(|f| f.to_lowercase().replace('_', "-"))
        })
        .collect();

    enabled_features.sort();
    enabled_features.retain(|f| *f != "default");

    let features_str = if enabled_features.is_empty() {
        " "
    } else {
        &(enabled_features
            .iter()
            .map(|f| format!(" [+{}", f))
            .collect::<Vec<_>>()
            .join("]")
            + "]")
    };

    let pkg_version = env::var("CARGO_PKG_VERSION").unwrap_or_default();

    let full_version = format!("{}{}", pkg_version, features_str);

    println!("cargo:rustc-env=BUILD_FEATURES={}", features_str);
    println!("cargo:rustc-env=BUILD_VERSION_FULL={}", full_version);

    Ok(())
}
