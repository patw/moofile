//! Growth probe: does a long-lived moofile handle grow?
//!
//! The dimension a snapshot cannot see. Prints RSS at intervals through a
//! mixed workload so the derivative is visible.
//!
//!   soak <mode> [path]
//!     read   — open an existing collection, query it repeatedly (no writes)
//!     append — insert N documents into a fresh collection
//!     churn  — insert/update/delete cycles against an indexed field
//!     reopen — open, query, close, repeat (does a cycle leak?)

use bson::doc;
use moofile::Collection;

const KINDS: [&str; 4] = ["a", "b", "c", "d"];

fn rss() -> u64 {
    for line in std::fs::read_to_string("/proc/self/status").unwrap().lines() {
        if let Some(v) = line.strip_prefix("VmRSS:") {
            return v.trim().trim_end_matches("kB").trim().parse().unwrap();
        }
    }
    0
}
fn hwm() -> u64 {
    for line in std::fs::read_to_string("/proc/self/status").unwrap().lines() {
        if let Some(v) = line.strip_prefix("VmHWM:") {
            return v.trim().trim_end_matches("kB").trim().parse().unwrap();
        }
    }
    0
}

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let mode = a.get(1).cloned().unwrap_or_else(|| "read".into());
    let base = rss();
    println!("mode={mode} baseline rss={base} kB");

    match mode.as_str() {
        "read" => {
            let path = a.get(2).expect("read mode wants a path").clone();
            let db = Collection::builder(&path).readonly().open().unwrap();
            let n = db.count(doc! {}).unwrap();
            println!("opened {n} docs, rss={} kB", rss());
            let mut total = 0usize;
            for round in 0..40 {
                let mut acc = 0usize;
                for i in 0..250 {
                    acc += db
                        .find(doc! { "_id": { "$gte": format!("{:020x}", i) } })
                        .unwrap()
                        .limit(5)
                        .to_list()
                        .map(|v| v.len())
                        .unwrap_or(0);
                }
                total += acc;
                if round % 8 == 0 {
                    println!("  round {round:>3}  queries={}  rss={:>9} kB  hwm={:>9} kB  growth={:+} kB",
                        acc, rss(), hwm(), rss() as i64 - base as i64);
                }
            }
            println!("READ verdict: {} rows over 40 rounds, rss={} kB (start {}), growth={:+} kB",
                total, rss(), base, rss() as i64 - base as i64);
        }
        "append" => {
            let path = format!("/tmp/soak-append-{}.bson", std::process::id());
            let _ = std::fs::remove_file(&path);
            for ext in [".meta", ".lock", ".cache"] {
                let _ = std::fs::remove_file(format!("{path}{ext}"));
            }
            let db = Collection::builder(&path).index("kind").index("ts").open().unwrap();
            println!("opened fresh, rss={} kB", rss());
            let step = 10_000usize;
            for round in 0..20 {
                let docs: Vec<bson::Document> = (0..step)
                    .map(|i| {
                        let k = round * step + i;
                        doc! {
                            "_id": format!("{k:024x}"),
                            "kind": KINDS[k % 4],
                            "ts": k as i64,
                            "body": format!("record {k} with some text to index"),
                        }
                    })
                    .collect();
                db.insert_many(docs).unwrap();
                if round % 4 == 0 {
                    println!("  {:>7} docs  rss={:>9} kB  hwm={:>9} kB  growth={:+} kB  ({} kB/doc)",
                        (round + 1) * step, rss(), hwm(), rss() as i64 - base as i64,
                        (rss() as i64 - base as i64).max(0) / ((round + 1) * step) as i64);
                }
            }
            let final_rss = rss();
            db.close().unwrap();
            println!("APPEND verdict: 200k docs, rss={} kB -> {} kB after close (growth {} kB)",
                final_rss, rss(), final_rss as i64 - base as i64);
            let _ = std::fs::remove_file(&path);
        }
        "churn" => {
            let path = format!("/tmp/soak-churn-{}.bson", std::process::id());
            for ext in ["", ".meta", ".lock", ".cache"] {
                let _ = std::fs::remove_file(format!("{path}{ext}"));
            }
            let db = Collection::builder(&path).index("kind").index("ts").open().unwrap();
            // Start big, then trim: the shape that holds a peak forever.
            let n = 100_000usize;
            let docs: Vec<bson::Document> = (0..n)
                .map(|i| doc! { "_id": format!("{i:024x}"), "kind": KINDS[i % 4], "ts": i as i64 })
                .collect();
            db.insert_many(docs).unwrap();
            let peak = rss();
            println!("loaded {n} docs, rss={peak} kB (peak)", );
            for round in 0..6 {
                // Update half, delete a quarter.
                db.update_many(doc! { "ts": { "$gte": 0, "$lt": (n / 2) as i64 } },
                    Some(doc! { "kind": "z" }), None, None).unwrap();
                db.delete_many(doc! { "ts": { "$gte": (n / 2) as i64 } }).unwrap();
                println!("  churn {round}: rss={:>9} kB  hwm={:>9} kB  live={}  growth={:+} kB",
                    rss(), hwm(), db.count(doc! {}).unwrap(), rss() as i64 - base as i64);
            }
            db.compact().unwrap();
            println!("CHURN verdict: after compact rss={} kB (peak was {}), reclaimed={} kB",
                rss(), peak, peak as i64 - rss() as i64);
            let _ = std::fs::remove_file(&path);
        }
        "reopen" => {
            let path = a.get(2).cloned().unwrap_or_else(|| "/tmp/soak-reopen.bson".into());
            for cycle in 0..12 {
                let db = Collection::builder(&path).index("n").open().unwrap();
                if db.count(doc! {}).unwrap() == 0 {
                    db.insert_many((0..2000)
                        .map(|i| doc! { "_id": format!("{i:06}"), "n": i })
                        .collect()).unwrap();
                }
                let _ = db.find(doc! { "n": { "$gte": 1000 } }).unwrap().to_list();
                db.close().unwrap();
                println!("  cycle {cycle:>2}  rss={:>9} kB  hwm={:>9} kB  growth={:+} kB",
                    rss(), hwm(), rss() as i64 - base as i64);
            }
            println!("REOPEN verdict: 12 open/close cycles, growth={:+} kB", rss() as i64 - base as i64);
        }
        other => { eprintln!("unknown mode {other}"); std::process::exit(2); }
    }
    println!("peak VmHWM={} kB", hwm());
}
