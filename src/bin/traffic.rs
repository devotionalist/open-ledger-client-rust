//! Continuous quorum append against openledgerd bookies.
//!
//! Metadata stays in-process (`MemoryMetaStore`); only the bookie data plane is remote.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use open_ledger_client::{
    dial_bookie, Bookie, ErrorKind, LedgerWriter, MemoryMetaStore, PipelineWriter, Quorum,
};

fn main() {
    let args = Args::parse();
    args.quorum().validate().expect("invalid quorum");
    if args.addrs.len() != args.ids.len() {
        panic!(
            "--addrs ({}) and --ids ({}) length mismatch",
            args.addrs.len(),
            args.ids.len()
        );
    }
    if args.e as usize != args.ids.len() {
        panic!(
            "--e={} must equal number of bookies ({})",
            args.e,
            args.ids.len()
        );
    }

    let mut owned: HashMap<String, Arc<dyn Bookie>> = HashMap::new();
    for (id, addr) in args.ids.iter().zip(args.addrs.iter()) {
        let b = dial_bookie(addr).unwrap_or_else(|e| panic!("dial {id} ({addr}): {e}"));
        owned.insert(id.clone(), Arc::new(b) as Arc<dyn Bookie>);
    }
    let bookies = Arc::new(owned);
    let metas = MemoryMetaStore::new();
    let payload = vec![0u8; args.payload];
    let ledger_id = if args.ledger == 0 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("time")
            .as_nanos() as u64
    } else {
        args.ledger
    };
    let quorum = args.quorum();

    let stop = Arc::new(AtomicBool::new(false));
    let writes_ok = Arc::new(AtomicU64::new(0));
    let writes_err = Arc::new(AtomicU64::new(0));
    let stop_report = Arc::clone(&stop);
    let w_ok = Arc::clone(&writes_ok);
    let w_err = Arc::clone(&writes_err);
    let report_every = args.report;
    thread::spawn(move || {
        while !stop_report.load(Ordering::Relaxed) {
            thread::sleep(report_every);
            eprintln!(
                "stats writes_ok={} writes_err={}",
                w_ok.load(Ordering::Relaxed),
                w_err.load(Ordering::Relaxed)
            );
        }
    });

    let started = Instant::now();
    let deadline = if args.duration.is_zero() {
        None
    } else {
        Some(Instant::now() + args.duration)
    };

    if args.pipeline {
        let mut w = PipelineWriter::create(
            &metas,
            Arc::clone(&bookies),
            ledger_id,
            quorum,
            args.ids.clone(),
            b"traffic-secret",
        )
        .unwrap_or_else(|e| panic!("create pipeline ledger: {e}"));
        let mut pending = Vec::new();
        while !timed_out(deadline) {
            while pending.len() < args.inflight && !timed_out(deadline) {
                match w.submit(&payload) {
                    Ok(id) => pending.push(id),
                    Err(err) => {
                        writes_err.fetch_add(1, Ordering::Relaxed);
                        if err.kind() == ErrorKind::Fenced {
                            eprintln!("fenced at submit: {err}");
                            stop.store(true, Ordering::Relaxed);
                            std::process::exit(4);
                        }
                        thread::sleep(args.retry);
                        break;
                    }
                }
            }
            if pending.is_empty() {
                thread::sleep(args.retry);
                continue;
            }
            let id = pending.remove(0);
            match w.confirm(id) {
                Ok(_) => {
                    writes_ok.fetch_add(1, Ordering::Relaxed);
                }
                Err(err) => {
                    writes_err.fetch_add(1, Ordering::Relaxed);
                    if err.kind() == ErrorKind::Fenced {
                        eprintln!("fenced at confirm: {err}");
                        for rest in pending.drain(..) {
                            let _ = w.abandon(rest);
                        }
                        stop.store(true, Ordering::Relaxed);
                        std::process::exit(4);
                    }
                    thread::sleep(args.retry);
                }
            }
        }
        for id in pending {
            if w.confirm(id).is_err() {
                let _ = w.abandon(id);
            }
        }
        let _ = w.close();
    } else {
        let refs: HashMap<_, _> = bookies
            .iter()
            .map(|(id, b)| (id.clone(), b.as_ref() as &dyn Bookie))
            .collect();
        let mut w = LedgerWriter::create(
            &metas,
            &refs,
            ledger_id,
            quorum,
            args.ids.clone(),
            b"traffic-secret",
        )
        .unwrap_or_else(|e| panic!("create ledger: {e}"));
        while !timed_out(deadline) {
            match w.append(&payload) {
                Ok(_) => {
                    writes_ok.fetch_add(1, Ordering::Relaxed);
                }
                Err(err) => {
                    writes_err.fetch_add(1, Ordering::Relaxed);
                    if err.kind() == ErrorKind::Fenced {
                        eprintln!("fenced: {err}");
                        break;
                    }
                    thread::sleep(args.retry);
                }
            }
        }
        let _ = w.close();
    }

    stop.store(true, Ordering::Relaxed);
    let elapsed = started.elapsed().as_secs_f64().max(1e-6);
    let ok = writes_ok.load(Ordering::Relaxed);
    eprintln!(
        "done writes_ok={ok} writes_err={} write_qps={:.1}",
        writes_err.load(Ordering::Relaxed),
        ok as f64 / elapsed
    );
    if ok == 0 {
        std::process::exit(2);
    }
}

fn timed_out(deadline: Option<Instant>) -> bool {
    deadline.is_some_and(|d| Instant::now() >= d)
}

struct Args {
    addrs: Vec<String>,
    ids: Vec<String>,
    duration: Duration,
    report: Duration,
    payload: usize,
    e: u32,
    qw: u32,
    qa: u32,
    retry: Duration,
    ledger: u64,
    pipeline: bool,
    inflight: usize,
}

impl Args {
    fn quorum(&self) -> Quorum {
        Quorum {
            e: self.e,
            qw: self.qw,
            qa: self.qa,
        }
    }

    fn parse() -> Self {
        let mut addrs = String::new();
        let mut ids = "bookie-0,bookie-1,bookie-2".to_string();
        let mut duration = Duration::from_secs(60);
        let mut report = Duration::from_secs(2);
        let mut payload = 64usize;
        let mut e = 3u32;
        let mut qw = 3u32;
        let mut qa = 2u32;
        let mut retry = Duration::from_millis(200);
        let mut ledger = 0u64;
        let mut pipeline = false;
        let mut inflight = 8usize;

        let mut argv = std::env::args().skip(1);
        while let Some(arg) = argv.next() {
            let take = |argv: &mut std::iter::Skip<std::env::Args>, flag: &str| {
                argv.next()
                    .unwrap_or_else(|| panic!("missing value for {flag}"))
            };
            match arg.as_str() {
                "--addrs" => addrs = take(&mut argv, "--addrs"),
                "--ids" => ids = take(&mut argv, "--ids"),
                "--duration" => duration = parse_duration(&take(&mut argv, "--duration")),
                "--report" => report = parse_duration(&take(&mut argv, "--report")),
                "--payload" => payload = take(&mut argv, "--payload").parse().expect("--payload"),
                "--e" => e = take(&mut argv, "--e").parse().expect("--e"),
                "--qw" => qw = take(&mut argv, "--qw").parse().expect("--qw"),
                "--qa" => qa = take(&mut argv, "--qa").parse().expect("--qa"),
                "--retry" => retry = parse_duration(&take(&mut argv, "--retry")),
                "--ledger" => ledger = take(&mut argv, "--ledger").parse().expect("--ledger"),
                "--pipeline" => pipeline = true,
                "--inflight" => {
                    inflight = take(&mut argv, "--inflight").parse().expect("--inflight")
                }
                other if other.starts_with("--addrs=") => {
                    addrs = other.trim_start_matches("--addrs=").to_string();
                }
                other if other.starts_with("--ids=") => {
                    ids = other.trim_start_matches("--ids=").to_string();
                }
                other if other.starts_with("--duration=") => {
                    duration = parse_duration(other.trim_start_matches("--duration="));
                }
                other if other.starts_with("--report=") => {
                    report = parse_duration(other.trim_start_matches("--report="));
                }
                other if other.starts_with("--payload=") => {
                    payload = other
                        .trim_start_matches("--payload=")
                        .parse()
                        .expect("--payload");
                }
                other if other.starts_with("--e=") => {
                    e = other.trim_start_matches("--e=").parse().expect("--e");
                }
                other if other.starts_with("--qw=") => {
                    qw = other.trim_start_matches("--qw=").parse().expect("--qw");
                }
                other if other.starts_with("--qa=") => {
                    qa = other.trim_start_matches("--qa=").parse().expect("--qa");
                }
                other if other.starts_with("--retry=") => {
                    retry = parse_duration(other.trim_start_matches("--retry="));
                }
                other if other.starts_with("--ledger=") => {
                    ledger = other
                        .trim_start_matches("--ledger=")
                        .parse()
                        .expect("--ledger");
                }
                other if other.starts_with("--inflight=") => {
                    inflight = other
                        .trim_start_matches("--inflight=")
                        .parse()
                        .expect("--inflight");
                }
                "-h" | "--help" => {
                    eprintln!(
                        "usage: traffic --addrs=h1:p1,h2:p2,h3:p3 [--ids=...] [--pipeline] [--duration=60s]"
                    );
                    std::process::exit(0);
                }
                other => panic!("unknown arg: {other}"),
            }
        }
        if addrs.is_empty() {
            panic!("--addrs is required");
        }
        if pipeline && inflight < 1 {
            panic!("--inflight must be >= 1");
        }
        Self {
            addrs: split_csv(&addrs),
            ids: split_csv(&ids),
            duration,
            report,
            payload,
            e,
            qw,
            qa,
            retry,
            ledger,
            pipeline,
            inflight,
        }
    }
}

fn split_csv(s: &str) -> Vec<String> {
    s.split(',')
        .map(str::trim)
        .filter(|x| !x.is_empty())
        .map(str::to_string)
        .collect()
}

fn parse_duration(s: &str) -> Duration {
    if let Some(ms) = s.strip_suffix("ms") {
        return Duration::from_millis(ms.parse().expect("duration ms"));
    }
    if let Some(sec) = s.strip_suffix('s') {
        return Duration::from_secs_f64(sec.parse().expect("duration s"));
    }
    if let Some(m) = s.strip_suffix('m') {
        return Duration::from_secs(m.parse::<u64>().expect("duration m") * 60);
    }
    Duration::from_secs(s.parse().expect("duration secs"))
}
