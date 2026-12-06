//! Decompose the cost of a second handle on the SAME collection: how much is the
//! index (legitimate — a second Collection needs its own IndexManager), and how
//! much is a duplicated ONNX session (the waste the shared engine cache removes)?
//!
//! Run against a copy of a real autoembed collection:
//!   dx cargo build --release -p moofile-core --example decomp
//!   target/release/examples/decomp /path/to/collection.bson
use moofile::Collection;
fn rss() -> u64 {
    for l in std::fs::read_to_string("/proc/self/status").unwrap().lines() {
        if let Some(v) = l.strip_prefix("VmRSS:") {
            return v.trim().trim_end_matches("kB").trim().parse().unwrap();
        }
    }
    0
}
fn cfg(target: &str) -> moofile::AutoEmbedConfig {
    moofile::AutoEmbedConfig {
        model: "voyage-4-nano".into(), target_field: target.into(), dims: 512,
        precision: moofile::EmbeddingPrecision::Int8, normalize: true,
        query_prefix: "Represent the query for retrieving supporting documents: ".into(),
        doc_prefix: String::new(), max_length: 1024, ..Default::default()
    }
}
fn main() {
    let a: Vec<String> = std::env::args().collect();
    let p = &a[1];
    let base = rss();
    println!("baseline rss={base} kB");

    let m = Collection::builder(p).readonly()
        .auto_embed("summary", cfg("summary_embedding"))
        .auto_embed("search_text", cfg("search_embedding"))
        .open().unwrap();
    let after_main = rss();
    println!("  1st handle, autoembed     rss={after_main:>8} kB  (+{} over baseline)", after_main - base);

    // A second handle on the SAME file, no autoembed: pure index cost.
    let plain = Collection::builder(p).readonly().open().unwrap();
    let after_plain = rss();
    let index_cost = after_plain - after_main;
    println!("  + 2nd handle, PLAIN       rss={after_plain:>8} kB  (index only: +{index_cost} kB)");
    drop(plain);

    // A third handle, same autoembed config.
    let dup = Collection::builder(p).readonly()
        .auto_embed("summary", cfg("summary_embedding"))
        .open().unwrap();
    let after_dup = rss();
    let total = after_dup - after_main;
    println!("  + 3rd handle, autoembed   rss={after_dup:>8} kB  (total +{total} kB)");
    println!("  => index portion          +{index_cost} kB  (legitimate: a 2nd Collection needs its own)");
    println!("  => session duplication    +{} kB  <- what the cache removes", total.saturating_sub(index_cost));
    let _ = (m.close(), dup.close());
}
