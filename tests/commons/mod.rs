use std::cmp;
use std::time::Duration;

use nbd::{Interface, RawInterface};

#[allow(dead_code)]
pub fn percentile(latencies: &mut [Duration], p: f64) -> Duration {
    if latencies.is_empty() {
        return Duration::from_secs(0);
    }
    let nb_latencies: f64 = (latencies.len() - 1) as f64;
    let target_index: u64 = ((nb_latencies * p) / 100.0) as u64;
    latencies[target_index as usize]
}

#[allow(dead_code)]
pub fn show_report(
    test_name: &str,
    mut latencies: Vec<Duration>,
    nb_sent: Option<u64>,
    nb_received: Option<u64>,
) {
    if latencies.is_empty() {
        println!("Empty latencies !");
    } else {
        latencies.sort();
        let p50 = percentile(&mut latencies, 50.0);
        let p95 = percentile(&mut latencies, 95.0);
        let p99 = percentile(&mut latencies, 99.0);
        let p999 = percentile(&mut latencies, 99.9);
        let max = latencies[latencies.len() - 1];

        let format_len = cmp::max(test_name.len(), 23);

        println!("╔═══════════{}╗", "═".repeat(format_len));
        println!("║ REPORT : {:<format_len$} ║", test_name);
        println!("╠═══════════{}╣", "═".repeat(format_len));
        if let Some(sent) = nb_sent
            && sent != 0
            && nb_received.is_some()
        {
            println!(
                "║ Accuracy            : {:>format_len$.2}% ║",
                ((nb_received.unwrap_or(0) as f64) / (sent as f64)) * 100.0,
                format_len = format_len - 14
            );
        };
        println!(
            "║ Samples             : {:>format_len$} ║",
            latencies.len(),
            format_len = format_len - 13
        );
        println!(
            "║ Median (p50)        : {:>format_len$.3?} ║",
            p50,
            format_len = format_len - 13
        );
        println!(
            "║ p95                 : {:>format_len$.3?} ║",
            p95,
            format_len = format_len - 13
        );
        println!(
            "║ p99 (target < 1ms)  : {:>format_len$.3?} ║",
            p99,
            format_len = format_len - 13
        );
        println!(
            "║ p99.9               : {:>format_len$.3?} ║",
            p999,
            format_len = format_len - 13
        );
        println!(
            "║ Maximum             : {:>format_len$.3?} ║",
            max,
            format_len = format_len - 13
        );
        println!("╚═══════════{}╝", "═".repeat(format_len));
    }
}

#[allow(dead_code)]
pub fn test_interface(is_ipv6: bool) -> Interface {
    let default = if cfg!(target_os = "linux") { "lo" } else { "1" };
    let name = std::env::var("NBD_TEST_INTERFACE").unwrap_or_else(|_| default.to_string());
    let raw_interface = RawInterface::try_from(name).expect("invalid test interface");

    Interface {
        name: String::from(raw_interface.as_str()),
        index: raw_interface
            .index(is_ipv6)
            .expect("invalid test interface"),
    }
}

//#[cfg(windows)]
//#[link(name = "ntdll")]
//unsafe extern "system" {
//    pub fn NtSetTimerResolution(
//        DesiredResolution: u32,
//        SetResolution: u8,
//        ActualResolution: *mut u32,
//    ) -> i32; // NTSTATUS (0 = STATUS_SUCCESS)
//}
