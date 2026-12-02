// Copyright 2023 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#[repr(C)]
#[derive(Default)]
pub struct ProcessMetricsInfo {
    pub cpu_total: u64,
    pub vsize: u64,
    pub rss: u64,
    pub rss_anon: u64,
    pub rss_file: u64,
    pub rss_shared: u64,
    pub start_time: i64,
    pub has_rss_file: bool,
}

#[cfg(target_os = "linux")]
#[inline]
pub fn ticks_per_second() -> i64 {
    *CLOCK_TICK
}

#[cfg(target_os = "macos")]
#[inline]
pub fn ticks_per_second() -> i64 {
    const MICRO_SEC_PER_SEC: i64 = 1_000_000;
    MICRO_SEC_PER_SEC
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
#[inline]
pub fn ticks_per_second() -> i64 {
    1
}

#[cfg(not(target_os = "linux"))]
#[no_mangle]
pub extern "C" fn get_process_metrics() -> ProcessMetricsInfo {
    return ProcessMetricsInfo::default();
}

#[cfg(target_os = "linux")]
fn build_process_metrics_info(
    cpu_total: u64,
    start_time: i64,
    status: &procfs::process::Status,
) -> ProcessMetricsInfo {
    ProcessMetricsInfo {
        cpu_total,
        vsize: status.vmsize.unwrap_or_default() * 1024,
        rss: status.vmrss.unwrap_or_default() * 1024,
        rss_anon: status.rssanon.unwrap_or_default() * 1024,
        rss_file: status.rssfile.unwrap_or_default() * 1024,
        rss_shared: status.rssshmem.unwrap_or_default() * 1024,
        start_time,
        has_rss_file: status.rssfile.is_some(),
    }
}

#[cfg(target_os = "linux")]
fn get_proces_metrics_linux() -> procfs::ProcResult<ProcessMetricsInfo> {
    let p = procfs::process::Process::myself()?;
    let stat = p.stat()?;
    let status = p.status()?;

    let mut start_time = 0i64;
    if let Ok(boot_time) = procfs::boot_time_secs() {
        start_time = stat.starttime as i64 / ticks_per_second() + boot_time as i64;
    }

    Ok(build_process_metrics_info(
        (stat.utime + stat.stime) / ticks_per_second() as u64,
        start_time,
        &status,
    ))
}

#[cfg(target_os = "linux")]
#[no_mangle]
pub extern "C" fn get_process_metrics() -> ProcessMetricsInfo {
    get_proces_metrics_linux().unwrap_or_default()
}

lazy_static::lazy_static! {
    // getconf CLK_TCK
    static ref CLOCK_TICK: i64 = {
        unsafe {
            libc::sysconf(libc::_SC_CLK_TCK)
        }
    };
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use procfs::FromRead;
    use std::io::Cursor;

    fn parse_status(content: &str) -> procfs::process::Status {
        procfs::process::Status::from_read(Cursor::new(content.as_bytes())).unwrap()
    }

    const STATUS_BASE: &str = "\
Name:\ttiflash
State:\tR (running)
Tgid:\t1
Pid:\t1
PPid:\t0
TracerPid:\t0
Uid:\t0\t0\t0\t0
Gid:\t0\t0\t0\t0
FDSize:\t64
Groups:\t0
Threads:\t1
SigQ:\t0/1000
SigPnd:\t0000000000000000
ShdPnd:\t0000000000000000
SigBlk:\t0000000000000000
SigIgn:\t0000000000000000
SigCgt:\t0000000000000000
CapInh:\t0000000000000000
CapPrm:\t0000000000000000
CapEff:\t0000000000000000
";

    #[test]
    fn test_missing_rss_file_vs_measured_zero() {
        let missing_rss_file = format!("{}VmRSS:\t   151 kB\n", STATUS_BASE);
        let missing = build_process_metrics_info(0, 0, &parse_status(&missing_rss_file));
        assert_eq!(missing.rss, 151 * 1024);
        assert_eq!(missing.rss_file, 0);
        assert!(!missing.has_rss_file);

        let zero_rss_file = format!("{}VmRSS:\t   151 kB\nRssFile:\t     0 kB\n", STATUS_BASE);
        let measured_zero = build_process_metrics_info(0, 0, &parse_status(&zero_rss_file));
        assert_eq!(measured_zero.rss, 151 * 1024);
        assert_eq!(measured_zero.rss_file, 0);
        assert!(measured_zero.has_rss_file);

        let nonzero_rss_file = format!("{}VmRSS:\t   151 kB\nRssFile:\t    40 kB\n", STATUS_BASE);
        let measured_nonzero = build_process_metrics_info(0, 0, &parse_status(&nonzero_rss_file));
        assert_eq!(measured_nonzero.rss, 151 * 1024);
        assert_eq!(measured_nonzero.rss_file, 40 * 1024);
        assert!(measured_nonzero.has_rss_file);
    }
}
