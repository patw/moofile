//! RSS/peak probe for a collection — the measurement harness behind the
//! 2026-12-06 memory sweep.
//!
//! Reads `VmRSS`, `VmHWM` and `VmData` from `/proc/self/status` around each
//! phase of a collection's life (open → save_cache → close) and reports the
//! peak over the steady state, which is the number a memory-constrained host
//! actually has to survive. `VmHWM` is read alongside `VmRSS` on purpose:
//! `VmRSS == VmHWM` means you are looking at a stale high-water mark rather
//! than live usage, and a phase whose transient has already been freed shows
//! no sign of it in `VmRSS` alone.
//!
//! Run (the repo builds in the `dev` guest on a PengyOS host):
//!
//! ```text
//! dx cargo build --release -p moofile-core --example memprobe --no-default-features
//! target/release/examples/memprobe data.bson --regular host,status --text body
//! target/release/examples/memprobe data.bson --vector embedding:512
//! ```
//!
//! `--no-default-features` drops the ONNX autoembedding runner, which is not
//! needed to measure index memory and makes the build far quicker.

use std::time::Instant;

use moofile::Collection;

#[derive(Default, Clone, Copy)]
struct Vm {
    rss: u64,
    hwm: u64,
    data: u64,
}

fn vm() -> Vm {
    let mut v = Vm::default();
    for line in std::fs::read_to_string("/proc/self/status")
        .expect("read /proc/self/status")
        .lines()
    {
        let Some((k, rest)) = line.split_once(':') else {
            continue;
        };
        let val = || rest.trim().trim_end_matches("kB").trim().parse::<u64>().unwrap_or(0);
        match k.trim() {
            "VmRSS" => v.rss = val(),
            "VmHWM" => v.hwm = val(),
            "VmData" => v.data = val(),
            _ => {}
        }
    }
    v
}


/// Resident-byte breakdown via /proc/self/smaps_rollup: how much of the process
/// is anonymous (heap — indexes, decoded documents, and the document payload as
/// held today in malloc'd `RawDocumentBuf`s) versus file-backed (what a mmap of
/// the data file would actually land on).
///
/// The value carries its unit ("2200 kB"), so the first whitespace token is the
/// number: parsing the whole value fails, and a silent 0 makes this look like
/// it works while measuring nothing.
fn smaps(label: &str) {
    let Ok(t) = std::fs::read_to_string("/proc/self/smaps_rollup") else {
        return;
    };
    let mut out = Vec::new();
    for k in ["Rss", "Pss", "Pss_Anon", "Pss_File"] {
        for l in t.lines() {
            if let Some((kk, v)) = l.split_once(':') {
                if kk == k {
                    if let Some(n) = v.split_whitespace().next() {
                        out.push(format!("{k}={n} kB"));
                    }
                }
            }
        }
    }
    println!("{label:<12} {}", out.join("  "));
}

fn report(label: &str, base_steady: u64, before: Vm, after: Vm, elapsed: Option<f64>) {
    let peak = after.hwm.max(before.hwm);
    let mut s = format!(
        "{label:<12} rss={:>9} kB  hwm={:>9} kB  peak-over-steady={:>9} kB",
        after.rss,
        after.hwm,
        peak.saturating_sub(base_steady)
    );
    if let Some(t) = elapsed {
        s.push_str(&format!("  ({t:.3} s)"));
    }
    println!("{s}");
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let Some(path) = args.first() else {
        eprintln!("usage: memprobe <path.bson> [--regular f1,f2] [--text f1] [--vector f:DIM]");
        std::process::exit(2);
    };

    let mut regular: Vec<String> = Vec::new();
    let mut text: Vec<String> = Vec::new();
    let mut vector: Vec<(String, usize)> = Vec::new();
    let mut readonly = false;
    // Accepts both `--flag=value` and `--flag value`.
    let mut i = 1;
    while i < args.len() {
        let (flag, inline) = match args[i].split_once('=') {
            Some((f, v)) => (f.to_string(), Some(v.to_string())),
            None => (args[i].clone(), None),
        };
        let val = match inline {
            Some(v) => v,
            None if i + 1 < args.len() && !args[i + 1].starts_with("--") => {
                i += 1;
                args[i].clone()
            }
            None => String::new(),
        };
        let take = || val.split(',').filter(|s| !s.is_empty()).map(str::to_string).collect::<Vec<String>>();
        match flag.as_str() {
            "--regular" => regular = take(),
            "--text" => text = take(),
            "--vector" => {
                let (f, d) = val.split_once(':').unwrap_or_else(|| {
                    eprintln!("--vector wants field:DIM, got {val:?}");
                    std::process::exit(2);
                });
                vector.push((f.to_string(), d.parse().expect("DIM must be a number")));
            }
            "--sweep" => {
                // Retention shape: delete everything older than the midpoint,
                // then compact — the workload a long-lived store actually runs.
                let db_probe = Collection::builder(path).open().unwrap();
                let n = db_probe.count(bson::doc! {}).unwrap();
                let cut = 1_700_000_000i64 + (n as i64) / 2;
                let t = std::time::Instant::now();
                let deleted = db_probe
                    .delete_many(bson::doc! { "ts": { "$lt": cut } })
                    .unwrap();
                let del = t.elapsed().as_secs_f64();
                let before = vm().rss;
                let t = std::time::Instant::now();
                db_probe.compact().unwrap();
                let comp = t.elapsed().as_secs_f64();
                let after = vm().rss;
                let st = db_probe.stats().unwrap();
                println!(
                    "SWEEP deleted={deleted} of {n} in {del:.3}s | compact {comp:.3}s | \
                     dead_ratio {:.4} | rss {} -> {} kB",
                    st.dead_ratio,
                    before,
                    after
                );
                db_probe.close().unwrap();
                std::process::exit(0);
            }
            "--readonly" => readonly = true,
            "--no-cache" => {
                // Measure the replay path, not the cache path.
                let p = std::path::Path::new(path);
                let mut c = p.as_os_str().to_owned();
                c.push(".cache");
                let _ = std::fs::remove_file(c);
            }
            other => {
                eprintln!("unknown flag {other:?}");
                std::process::exit(2);
            }
        }
        i += 1;
    }

    let base = vm();
    println!(
        "process baseline: rss={} kB  hwm={} kB",
        base.rss, base.hwm
    );
    println!("config: regular={regular:?} text={text:?} vector={vector:?} readonly={readonly}\n");
    let mut b = Collection::builder(path);
    if readonly {
        b = b.readonly();
    }
    if !regular.is_empty() {
        b = b.indexes(&regular.iter().map(String::as_str).collect::<Vec<_>>());
    }
    for f in &text {
        b = b.text_index(f.clone());
    }
    for (f, d) in &vector {
        b = b.vector_index(f.clone(), *d);
    }

    let t = Instant::now();
    let db = b.open().expect("open failed");
    let open = t.elapsed().as_secs_f64();
    let after_open = vm();
    let steady = after_open.rss;
    report("open", steady, base, after_open, Some(open));
    smaps("open breakdown");
    println!(
        "  documents={}",
        db.count(bson::doc! {}).expect("count")
    );

    // The two phases that allocate the most: writing the disposable index
    // snapshot, and whatever the caller does before closing.
    let t = Instant::now();
    db.save_cache().expect("save_cache failed");
    let save = t.elapsed().as_secs_f64();
    let after_save = vm();
    report("save_cache", steady, after_open, after_save, Some(save));

    let t = Instant::now();
    db.close().expect("close failed");
    let clos = t.elapsed().as_secs_f64();
    let after_close = vm();
    report("close", steady, after_save, after_close, Some(clos));

    let peak = after_close.hwm.max(after_save.hwm);
    println!(
        "\nVERDICT steady={} kB  peak={} kB  peak/steady={:.2}x  (a process that must \
         survive on a small box is sized by the peak, not the steady state)",
        steady,
        peak,
        peak as f64 / steady as f64
    );
}