fn main() {
    let a: Vec<String> = std::env::args().collect();
    let db = moofile::Collection::builder(&a[1]).readonly().open().unwrap();
    let s = db.stats().unwrap();
    println!(
        "{:<24} docs={:<7} file={:>7.1} MB  dead={:<8.2}%  B/doc={:>7.0}",
        a[1].rsplit('/').next().unwrap(),
        s.documents,
        s.file_size_bytes as f64 / 1e6,
        s.dead_ratio * 100.0,
        s.file_size_bytes as f64 / s.documents.max(1) as f64
    );
    if let Some(one) = db.find_one(bson::doc! {}).unwrap() {
        let total: usize = one
            .iter()
            .map(|(k, v)| k.len() + match v {
                bson::Bson::String(x) => x.len(),
                bson::Bson::Array(x) => x
                    .iter()
                    .map(|e| match e {
                        bson::Bson::String(y) => y.len(),
                        _ => 8,
                    })
                    .sum(),
                bson::Bson::Document(d) => d.iter().map(|(k, _x)| k.len() + 8).sum(),
                _ => 8,
            })
            .sum();
        println!("  sample: {} fields, ~{} B of content", one.len(), total);
        let mut fields: Vec<_> = one.iter().collect();
        fields.sort_by_key(|(_k, v)| {
            std::cmp::Reverse(match v {
                bson::Bson::String(x) => x.len(),
                bson::Bson::Array(x) => x.len() * 64,
                bson::Bson::Document(d) => d.iter().map(|(k, _)| k.len()).sum(),
                _ => 8,
            })
        });
        for (k, v) in fields.iter().take(6) {
            let (kind, sz) = match v {
                bson::Bson::String(x) => ("String", x.len()),
                bson::Bson::Array(x) => ("Array", x.len() * 64),
                bson::Bson::Document(d) => ("Document", d.iter().map(|(k, _)| k.len()).sum()),
                _ => ("other", 8),
            };
            println!("    {:<24} {:<10} ~{} B", k, kind, sz);
        }
    }
    db.close().unwrap();
}
