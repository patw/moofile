/// In-memory index management.
///
/// Documents are stored as `Arc<RawDocumentBuf>` — raw, undecoded BSON
/// bytes behind a cheap reference-counted pointer. A decoded `bson::Document`
/// is ~10x its on-wire size (`Bson` is a 112-byte enum sized to its largest
/// variant, `Document` wraps an `IndexMap` with its own per-entry overhead
/// on top) — that cost is only worth paying for a document a caller is
/// actually about to read. Indexing extracts just the handful of configured
/// fields via `RawDocument::get()` (no decode); a full `Document` is
/// materialized via `to_document()` only at the point a document is about
/// to leave the index for a caller.
///
/// Every document lives in a numbered slot — its [`Row`] — and the indexes
/// refer to documents by row, not by `_id`.  They used to hold `String` ids:
/// each regular-index entry carried its own heap copy of the id (~170 B per
/// entry all told) and every text posting another (~1.2 KB per document for
/// one text field), so the indexes outweighed the documents several times
/// over.  A row is 4 bytes.  `by_id` is the one place an id is stored.
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::ops::Bound;
use std::sync::Arc;

use bson::raw::{RawBsonRef, RawDocumentBuf};
use bson::Document;
use rayon::prelude::*;

use crate::text::TextIndex;
use crate::vector::StoredVector;

/// Threshold for switching from sequential to parallel scoring.
/// Below this, rayon's thread-pool overhead isn't worth it.
const PARALLEL_THRESHOLD: usize = 4096;

/// A document's slot number.  Slots freed by a delete are reused, so a row
/// identifies a document only while that document is live.
pub(crate) type Row = u32;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub(crate) enum Value {
    Null, Bool(bool), I32(i32), I64(i64), Double(OrderedFloat), String(String),
    /// Milliseconds since the epoch.  Datetimes must be indexable or an
    /// indexed timestamp field yields `IndexResult::Exact` over an empty set
    /// and the query returns nothing.
    DateTime(i64),
    ObjectId([u8; 12]),
}

/// Ordering rank of a [`Value`].
///
/// The three numeric variants **share one rank** so they compare by value
/// across widths; every other variant keeps the relative order the derived
/// `Ord` used to give it (`PartialEq`/`Eq`/`PartialOrd`/`Ord` are implemented
/// below rather than derived, for exactly that reason).
fn value_rank(v: &Value) -> u8 {
    match v {
        Value::Null => 0,
        Value::Bool(_) => 1,
        Value::I32(_) | Value::I64(_) | Value::Double(_) => 2,
        Value::String(_) => 3,
        Value::DateTime(_) => 4,
        Value::ObjectId(_) => 5,
    }
}

pub(crate) fn is_numeric_value(v: &Value) -> bool {
    matches!(v, Value::I32(_) | Value::I64(_) | Value::Double(_))
}

/// Is this `Value` at the highest type rank, i.e. is there nothing above it?
///
/// `ObjectId` is the top of the indexable set: `bson_to_value` has no variant
/// above it, so a range starting at one cannot walk into a higher type.
fn is_top_rank_value(v: &Value) -> bool {
    matches!(v, Value::ObjectId(_))
}

/// A numeric [`Value`] taken apart so that nothing is rounded.
///
/// An integer becomes `±integer × 2^0`. A `Double` becomes its exact value
/// `±mantissa × 2^exponent`, read straight out of the IEEE-754 bits. Comparing
/// those two forms needs no conversion through `f64`, so `2^53 + 1` and `2^53`
/// stay distinct.
///
/// Exactness is a precondition here, not a nicety. Compare an integer to a
/// double by rounding the integer and the relation stops being transitive:
/// `Int(2^53+1) == Double(2^53)` and `Double(2^53) == Int(2^53)` while
/// `Int(2^53+1) != Int(2^53)`. A `BTreeMap` handed a non-transitive order is
/// silently corrupt rather than loudly wrong, and the regular indexes are
/// exactly that — one `BTreeMap<Value, Postings>` per indexed field.
#[derive(Debug, Clone, Copy)]
enum Exact {
    /// `NaN`, which sorts below every other number (the rule `sort_cmp` uses).
    Nan,
    NegInfinity,
    PosInfinity,
    /// A finite quantity: `neg ? -1 : 1` × `mant × 2^exp`.
    Finite { neg: bool, mant: u128, exp: i32 },
}

impl Exact {
    /// Only ever called on the numeric variants — `Value::cmp` guarantees it
    /// by checking `value_rank` first.
    fn of(v: &Value) -> Exact {
        match v {
            Value::I32(i) => Exact::Finite { neg: *i < 0, mant: i.unsigned_abs() as u128, exp: 0 },
            Value::I64(i) => Exact::Finite { neg: *i < 0, mant: i.unsigned_abs() as u128, exp: 0 },
            Value::Double(OrderedFloat(f)) => {
                let f = *f;
                if f.is_nan() {
                    return Exact::Nan;
                }
                if f.is_infinite() {
                    return if f > 0.0 { Exact::PosInfinity } else { Exact::NegInfinity };
                }
                let bits = f.to_bits();
                let neg = bits >> 63 == 1;
                let biased = ((bits >> 52) & 0x7ff) as i32;
                let frac = (bits & ((1u64 << 52) - 1)) as u128;
                if biased == 0 {
                    // Zero or subnormal: `frac × 2^-1074`, no implicit bit.
                    Exact::Finite { neg, mant: frac, exp: -1074 }
                } else {
                    // Normal: `(2^52 + frac) × 2^(biased - 1075)`.
                    Exact::Finite { neg, mant: frac | (1u128 << 52), exp: biased - 1075 }
                }
            }
            _ => unreachable!("Exact::of is only called on the numeric variants"),
        }
    }
}

/// Compare two non-negative magnitudes `am × 2^ae` and `bm × 2^be` exactly.
///
/// Both are brought to a common exponent with a checked shift. A shift of 128
/// or more is decided without computing it: the scaled side's mantissa is at
/// least 1, so it is worth at least `2^128`, and the other side is under
/// `2^128` whatever its mantissa.
fn cmp_magnitudes(am: u128, ae: i32, bm: u128, be: i32) -> Ordering {
    if am == 0 && bm == 0 {
        return Ordering::Equal;
    }
    if am == 0 {
        return Ordering::Less;
    }
    if bm == 0 {
        return Ordering::Greater;
    }
    let (d, scale_left) = if ae <= be {
        // a is the smaller exponent: raise b to a's, then compare am vs bm×2^d
        (be - ae, false)
    } else {
        // b is the smaller exponent: raise a to b's, then compare am×2^d vs bm
        (ae - be, true)
    };
    if d >= 128 {
        return if scale_left { Ordering::Greater } else { Ordering::Less };
    }
    let d = d as u32;
    if scale_left {
        match am.checked_shl(d) {
            Some(s) => s.cmp(&bm),
            // Overflowed, so the true value is at least 2^128 and beats bm.
            None => Ordering::Greater,
        }
    } else {
        match bm.checked_shl(d) {
            Some(s) => am.cmp(&s),
            None => Ordering::Less,
        }
    }
}

/// Exact ordering of two numeric [`Value`]s. `NaN` sorts below every other
/// number; `+0.0` and `-0.0` are the same number.
fn cmp_numeric(a: &Value, b: &Value) -> Ordering {
    use Ordering::*;
    let (ea, eb) = (Exact::of(a), Exact::of(b));
    match (ea, eb) {
        (Exact::Nan, Exact::Nan) => Equal,
        (Exact::Nan, _) => Less,
        (_, Exact::Nan) => Greater,
        (Exact::NegInfinity, Exact::NegInfinity) => Equal,
        (Exact::NegInfinity, _) => Less,
        (_, Exact::NegInfinity) => Greater,
        (Exact::PosInfinity, Exact::PosInfinity) => Equal,
        (Exact::PosInfinity, _) => Greater,
        (_, Exact::PosInfinity) => Less,
        (
            Exact::Finite { neg: an, mant: am, exp: ae },
            Exact::Finite { neg: bn, mant: bm, exp: be },
        ) => {
            if am == 0 && bm == 0 {
                return Equal;
            }
            if an != bn {
                return if an { Less } else { Greater };
            }
            let ord = cmp_magnitudes(am, ae, bm, be);
            // Two negatives: the larger magnitude is the smaller number.
            if an { ord.reverse() } else { ord }
        }
    }
}

impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Value {}

impl PartialOrd for Value {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Value {
    fn cmp(&self, other: &Self) -> Ordering {
        use Ordering::*;
        let (ra, rb) = (value_rank(self), value_rank(other));
        if ra != rb {
            return ra.cmp(&rb);
        }
        // Within a rank: rank 2 is the numeric group, everything else is one
        // variant. The catch-arms are unreachable by construction — they are
        // here so a future variant that forgets `value_rank` degrades to
        // "same key" instead of panicking inside an ordering, which is the
        // worse failure by far.
        match (self, other) {
            (Value::I32(_), _) | (Value::I64(_), _) | (Value::Double(_), _) => cmp_numeric(self, other),
            (Value::Null, Value::Null) => Equal,
            (Value::Bool(a), Value::Bool(b)) => a.cmp(b),
            (Value::String(a), Value::String(b)) => a.cmp(b),
            (Value::DateTime(a), Value::DateTime(b)) => a.cmp(b),
            (Value::ObjectId(a), Value::ObjectId(b)) => a.cmp(b),
            _ => Equal,
        }
    }
}

#[derive(Debug, Clone, Copy, serde::Serialize, serde::Deserialize)]
pub(crate) struct OrderedFloat(f64);

impl PartialEq for OrderedFloat {
    fn eq(&self, other: &Self) -> bool { self.0.total_cmp(&other.0) == std::cmp::Ordering::Equal }
}
impl Eq for OrderedFloat {}
impl PartialOrd for OrderedFloat {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> { Some(self.cmp(other)) }
}
impl Ord for OrderedFloat {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering { self.0.total_cmp(&other.0) }
}

#[derive(Debug)]
pub(crate) enum IndexResult {
    Exact(Vec<Row>),
    Candidates(Vec<Row>),
}

impl IndexResult {
    pub(crate) fn rows(&self) -> &[Row] {
        match self { IndexResult::Exact(r) | IndexResult::Candidates(r) => r }
    }
}

/// The rows holding one value of one indexed field.
///
/// Most values of a selective field (an email, a timestamp) belong to a
/// single document, and a `BTreeSet` allocates a node even for one element;
/// `One` keeps those inline.  `Many` always holds at least two rows — it is
/// demoted back to `One` when a removal leaves a single row — so removal is
/// O(log k) however low the field's cardinality.
#[derive(Debug, Clone)]
pub(crate) enum Postings {
    One(Row),
    Many(BTreeSet<Row>),
}

impl Postings {
    pub(crate) fn from_rows(rows: Vec<Row>) -> Option<Self> {
        match rows.len() {
            0 => None,
            1 => Some(Postings::One(rows[0])),
            _ => Some(Postings::Many(rows.into_iter().collect())),
        }
    }

    fn insert(&mut self, row: Row) {
        match self {
            Postings::One(r) if *r == row => {}
            Postings::One(r) => *self = Postings::Many([*r, row].into_iter().collect()),
            Postings::Many(set) => { set.insert(row); }
        }
    }

    /// Remove `row`; true when nothing is left.
    fn remove(&mut self, row: Row) -> bool {
        match self {
            Postings::One(r) => *r == row,
            Postings::Many(set) => {
                set.remove(&row);
                if set.len() == 1 {
                    *self = Postings::One(*set.iter().next().unwrap());
                }
                false
            }
        }
    }

    pub(crate) fn len(&self) -> usize {
        match self { Postings::One(_) => 1, Postings::Many(s) => s.len() }
    }

    pub(crate) fn extend_into(&self, out: &mut Vec<Row>) {
        match self {
            Postings::One(r) => out.push(*r),
            Postings::Many(s) => out.extend(s.iter().copied()),
        }
    }
}

/// One vector index: a dense matrix with one row per vector.
#[derive(Debug, Clone, Default)]
pub(crate) struct VectorMatrix {
    /// Matrix position → document row.
    pub(crate) rows: Vec<Row>,
    pub(crate) data: MatrixData,
    pub(crate) dim: usize,
    /// Document row → matrix position (`ABSENT` if the row has none).
    /// Removing a document used to find its matrix row with a linear search
    /// over every id, which made each update or delete of a vector-bearing
    /// document O(n).
    pos: Vec<u32>,
}

/// A vector matrix's storage, row-major.
///
/// A field whose vectors are all INT8 or all PACKED_BIT keeps them that way.
/// The matrix used to widen everything to normalised `f32`, which for the
/// common int8 field made it 4× the size it needed to be (32× for binary),
/// in memory, in the `.cache`, and in the bytes every search has to stream.
/// The quantised forms score identically, because the widened values were
/// exactly the codes or ±1.
///
/// The kind follows the vectors: an empty matrix adopts the kind of the first
/// vector pushed into it, and a vector of another kind turns the matrix into
/// `F32`.  A rebuild sees every vector at once, so a field that has gone back
/// to a single kind returns to it on the next open.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub(crate) enum MatrixData {
    /// L2-normalised rows, so cosine is a plain dot product.
    F32(Vec<f32>),
    /// Raw codes and each row's 1/‖v‖ (0 for a zero vector).
    Int8 { codes: Vec<i8>, inv_norm: Vec<f32> },
    /// ±1 elements as bits, `dim.div_ceil(64)` words per row, packed as by
    /// [`crate::vector::pack_bits`].  Every row's norm is √dim.
    Bits(Vec<u64>),
}

impl Default for MatrixData {
    fn default() -> Self { Self::F32(Vec::new()) }
}

const ABSENT: u32 = u32::MAX;

impl VectorMatrix {
    fn new(dim: usize) -> Self { Self { dim, ..Default::default() } }

    /// `None` if `data` does not hold exactly one row per entry of `rows`.
    pub(crate) fn from_parts(rows: Vec<Row>, data: MatrixData, dim: usize) -> Option<Self> {
        let mut m = Self { rows, data, dim, pos: Vec::new() };
        if !m.is_consistent() { return None; }
        for (i, &row) in m.rows.iter().enumerate() {
            set_pos(&mut m.pos, row, i as u32);
        }
        Some(m)
    }

    pub(crate) fn len(&self) -> usize { self.rows.len() }

    /// Elements of `data` per row (words, for `Bits`).
    fn stride(&self) -> usize {
        match self.data {
            MatrixData::Bits(_) => self.dim.div_ceil(64),
            _ => self.dim,
        }
    }

    pub(crate) fn is_consistent(&self) -> bool {
        let n = self.rows.len() * self.stride();
        match &self.data {
            MatrixData::F32(d) => d.len() == n,
            MatrixData::Int8 { codes, inv_norm } => codes.len() == n && inv_norm.len() == self.rows.len(),
            MatrixData::Bits(w) => w.len() == n,
        }
    }

    /// `v.len()` must equal `dim`.
    fn push(&mut self, row: Row, v: StoredVector) {
        let same_kind = matches!(
            (&self.data, &v),
            (MatrixData::F32(_), StoredVector::F32(_))
                | (MatrixData::Int8 { .. }, StoredVector::Int8(_))
                | (MatrixData::Bits(_), StoredVector::Bits(..))
        );
        if !same_kind {
            if self.rows.is_empty() {
                self.data = match v {
                    StoredVector::F32(_) => MatrixData::F32(Vec::new()),
                    StoredVector::Int8(_) => MatrixData::Int8 { codes: Vec::new(), inv_norm: Vec::new() },
                    StoredVector::Bits(..) => MatrixData::Bits(Vec::new()),
                };
            } else {
                self.widen_to_f32();
            }
        }
        match (&mut self.data, v) {
            (MatrixData::Int8 { codes, inv_norm }, StoredVector::Int8(c)) => {
                let norm = (c.iter().map(|&x| x as i32 * x as i32).sum::<i32>() as f32).sqrt();
                inv_norm.push(if norm > 0.0 { 1.0 / norm } else { 0.0 });
                codes.extend_from_slice(&c);
            }
            (MatrixData::Bits(w), StoredVector::Bits(b, _)) => w.extend_from_slice(&b),
            (MatrixData::F32(d), v) => d.extend_from_slice(&normalized(widen(v, self.dim))),
            _ => unreachable!("matrix kind was matched to the vector above"),
        }
        set_pos(&mut self.pos, row, self.rows.len() as u32);
        self.rows.push(row);
    }

    /// Convert a quantised matrix to normalised `f32`, for a field that now
    /// holds vectors of more than one kind.
    fn widen_to_f32(&mut self) {
        let dim = self.dim;
        let data = match &self.data {
            MatrixData::F32(_) => return,
            MatrixData::Int8 { codes, inv_norm } => codes
                .chunks_exact(dim)
                .zip(inv_norm)
                .flat_map(|(c, &s)| c.iter().map(move |&x| x as f32 * s))
                .collect(),
            MatrixData::Bits(w) => {
                let e = 1.0 / (dim as f32).sqrt();
                w.chunks_exact(dim.div_ceil(64))
                    .flat_map(|r| (0..dim).map(move |i| if r[i / 64] >> (i % 64) & 1 == 1 { e } else { -e }))
                    .collect()
            }
        };
        self.data = MatrixData::F32(data);
    }

    /// swap_remove keeps rows, data and pos in lockstep: the trailing row
    /// moves into the hole, then the matrix is truncated.
    fn remove(&mut self, row: Row) {
        let Some(&p) = self.pos.get(row as usize) else { return };
        if p == ABSENT { return; }
        let (p, last, stride) = (p as usize, self.rows.len() - 1, self.stride());
        match &mut self.data {
            MatrixData::F32(d) => swap_remove_chunk(d, p, last, stride),
            MatrixData::Int8 { codes, inv_norm } => {
                swap_remove_chunk(codes, p, last, stride);
                inv_norm.swap_remove(p);
            }
            MatrixData::Bits(w) => swap_remove_chunk(w, p, last, stride),
        }
        if p != last {
            let moved = self.rows[last];
            self.rows[p] = moved;
            self.pos[moved as usize] = p as u32;
        }
        self.rows.pop();
        self.pos[row as usize] = ABSENT;
    }
}

/// Move row `last` into row `p`, then drop the last row.
fn swap_remove_chunk<T: Copy>(v: &mut Vec<T>, p: usize, last: usize, stride: usize) {
    if p != last {
        let (head, tail) = v.split_at_mut(last * stride);
        head[p * stride..(p + 1) * stride].copy_from_slice(&tail[..stride]);
    }
    v.truncate(last * stride);
}

fn set_pos(pos: &mut Vec<u32>, row: Row, p: u32) {
    let i = row as usize;
    if pos.len() <= i { pos.resize(i + 1, ABSENT); }
    pos[i] = p;
}

fn normalized(vec: Vec<f32>) -> Vec<f32> {
    let norm: f32 = vec.iter().map(|x| x * x).sum::<f32>().sqrt();
    if norm > 0.0 { vec.iter().map(|x| x / norm).collect() } else { vec } // zero vector — cosine is 0 regardless
}

/// A stored vector's elements as `f32` (packed bits as ±1).
fn widen(v: StoredVector, dim: usize) -> Vec<f32> {
    match v {
        StoredVector::F32(f) => f,
        StoredVector::Int8(c) => c.iter().map(|&x| x as f32).collect(),
        StoredVector::Bits(w, _) => (0..dim).map(|i| if w[i / 64] >> (i % 64) & 1 == 1 { 1.0 } else { -1.0 }).collect(),
    }
}

/// How a query is scored against one matrix, prepared once per search.
enum Probe {
    /// Normalised query against normalised rows.
    F32(Vec<f32>),
    /// An integer query against int8 codes: an exact integer dot product.
    /// Autoembedded queries on int8 fields arrive in this form.
    Int8Exact { q: Vec<i8>, inv_qn: f32 },
    /// A normalised `f32` query against int8 codes.
    Int8(Vec<f32>),
    /// A query whose elements are all ±c against packed bits: the score is
    /// `1 − 2·hamming/dim`.  Autoembedded queries on binary fields are ±1.
    BitsExact(Vec<u64>),
    /// Any other query against packed bits: per byte of a row, the sum of
    /// ±q over its eight elements, looked up by the byte's value.
    BitsTable(Vec<f32>),
}

impl Probe {
    /// `None` for a zero query.
    ///
    /// A query of the wrong length is not rejected (it never has been): it
    /// scores as if cut or zero-padded to `dim`, normalised by its full norm.
    fn new(data: &MatrixData, query: &[f32], dim: usize) -> Option<Self> {
        let qn: f32 = query.iter().map(|x| x * x).sum::<f32>().sqrt();
        if qn == 0.0 { return None; }
        let padded;
        let query = if query.len() == dim { query } else {
            padded = (0..dim).map(|i| query.get(i).copied().unwrap_or(0.0)).collect::<Vec<f32>>();
            &padded[..]
        };
        let unit = || query.iter().map(|x| x / qn).collect::<Vec<f32>>();
        Some(match data {
            MatrixData::F32(_) => Self::F32(unit()),
            MatrixData::Int8 { .. } => {
                if query.iter().all(|&x| x.fract() == 0.0 && (-128.0..=127.0).contains(&x)) {
                    Self::Int8Exact { q: query.iter().map(|&x| x as i8).collect(), inv_qn: 1.0 / qn }
                } else {
                    Self::Int8(unit())
                }
            }
            MatrixData::Bits(_) => {
                let mag = query[0].abs();
                if query.iter().all(|x| x.abs() == mag) {
                    Self::BitsExact(crate::vector::pack_bits(dim, |i| query[i] > 0.0))
                } else {
                    // Rows are ±1/√dim, so fold that into the table.
                    let q: Vec<f32> = unit().iter().map(|x| x / (dim as f32).sqrt()).collect();
                    let mut table = vec![0f32; dim.div_ceil(8) * 256];
                    for (j, chunk) in q.chunks(8).enumerate() {
                        for (b, slot) in table[j * 256..(j + 1) * 256].iter_mut().enumerate() {
                            *slot = chunk.iter().enumerate()
                                .map(|(k, &x)| if b >> k & 1 == 1 { x } else { -x })
                                .sum();
                        }
                    }
                    Self::BitsTable(table)
                }
            }
        })
    }

    /// Cosine similarity with matrix position `i`.
    fn score(&self, m: &VectorMatrix, i: usize) -> f32 {
        let dim = m.dim;
        match (self, &m.data) {
            (Self::F32(q), MatrixData::F32(d)) => {
                d[i * dim..(i + 1) * dim].iter().zip(q).map(|(a, b)| a * b).sum()
            }
            (Self::Int8Exact { q, inv_qn }, MatrixData::Int8 { codes, inv_norm }) => {
                dot_i8(q, &codes[i * dim..(i + 1) * dim]) as f32 * inv_norm[i] * inv_qn
            }
            (Self::Int8(q), MatrixData::Int8 { codes, inv_norm }) => {
                dot_f32_i8(q, &codes[i * dim..(i + 1) * dim]) * inv_norm[i]
            }
            (Self::BitsExact(q), MatrixData::Bits(w)) => {
                let s = q.len();
                let hamming: u32 = w[i * s..(i + 1) * s].iter().zip(q).map(|(a, b)| (a ^ b).count_ones()).sum();
                1.0 - 2.0 * hamming as f32 / dim as f32
            }
            (Self::BitsTable(t), MatrixData::Bits(w)) => {
                let s = dim.div_ceil(64);
                (0..dim.div_ceil(8))
                    .map(|j| t[j * 256 + (w[i * s + j / 8] >> (j % 8 * 8) & 0xff) as usize])
                    .sum()
            }
            _ => unreachable!("probe is built for its matrix's kind"),
        }
    }
}

/// `a · b`, exactly.  Sixteen lanes of `i16` products summed into `i32`,
/// the shape the compiler lowers to `pmaddwd`; a plain `zip().map().sum()`
/// widened every element to `i32` first and ran slower than the `f32` path.
/// `i8 × i8` fits `i16` (the extreme is −128 × −128 = 16384), and the `i32`
/// lanes cannot overflow below ~2 million dimensions.
fn dot_i8(a: &[i8], b: &[i8]) -> i32 {
    let mut acc = [0i32; 16];
    let (ac, bc) = (a.chunks_exact(16), b.chunks_exact(16));
    let tail: i32 = ac.remainder().iter().zip(bc.remainder()).map(|(&x, &y)| x as i32 * y as i32).sum();
    for (xs, ys) in ac.zip(bc) {
        for k in 0..16 { acc[k] += (xs[k] as i16 * ys[k] as i16) as i32; }
    }
    acc.iter().sum::<i32>() + tail
}

/// `q · c` with eight independent accumulators.  A single running `f32` sum
/// cannot be vectorised (float addition is not associative, so the compiler
/// must keep the order); eight lanes can.
fn dot_f32_i8(q: &[f32], c: &[i8]) -> f32 {
    let mut acc = [0f32; 8];
    let (qc, cc) = (q.chunks_exact(8), c.chunks_exact(8));
    let tail: f32 = qc.remainder().iter().zip(cc.remainder()).map(|(&a, &b)| a * b as f32).sum();
    for (qs, cs) in qc.zip(cc) {
        for k in 0..8 { acc[k] += qs[k] * cs[k] as f32; }
    }
    acc.iter().sum::<f32>() + tail
}

pub(crate) struct IndexManager {
    /// `_id` → row.  Ordered, so full scans and `_id` ranges run in `_id`
    /// order, as they always have.
    by_id: BTreeMap<String, Row>,
    /// Row → document; `None` is a free slot.
    docs: Vec<Option<Arc<RawDocumentBuf>>>,
    /// Free slots, reused last-freed-first.
    free: Vec<Row>,
    pub(crate) regular: BTreeMap<String, BTreeMap<Value, Postings>>,
    pub(crate) regular_fields: Vec<String>,
    /// Highest type rank ever seen in each regular index, as a high-water mark.
    ///
    /// A range with a lower bound cannot be reported `Exact` if the index also
    /// holds values of a HIGHER rank: `Value`'s order walks past the bound's rank
    /// into those, and they are not matches. Knowing the ceiling per field is
    /// what keeps that check off the hot path — a field that has only ever held
    /// numbers can never over-include, so its ranges stay `Exact` and are not
    /// re-verified row by row.
    ///
    /// Deliberately monotonic: a removal does not lower it, because lowering it
    /// would mean rescanning the field to find the new maximum, and being wrong
    /// in this direction is a missed optimisation, never a wrong answer. A field
    /// that once held a string stays verified against until `reindex`.
    max_rank: BTreeMap<String, u8>,
    pub(crate) vector_fields: Vec<(String, usize)>,
    pub(crate) vector_data: BTreeMap<String, VectorMatrix>,
    pub(crate) text_indexes: BTreeMap<String, TextIndex>,
    pub(crate) text_fields: Vec<String>,
    pub(crate) vectors_stale: bool,
}

impl std::fmt::Debug for IndexManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IndexManager")
            .field("ndocs", &self.by_id.len())
            .finish()
    }
}

impl IndexManager {
    pub fn new(regular_fields: &[String], vector_fields: &[(String, usize)], text_fields: &[String]) -> Self {
        let mut regular = BTreeMap::new();
        for f in regular_fields { regular.insert(f.clone(), BTreeMap::new()); }
        let max_rank = BTreeMap::new();
        let mut text_indexes = BTreeMap::new();
        for f in text_fields { text_indexes.insert(f.clone(), TextIndex::new()); }
        Self {
            by_id: BTreeMap::new(), docs: Vec::new(), free: Vec::new(),
            regular, regular_fields: regular_fields.to_vec(), max_rank,
            vector_fields: vector_fields.to_vec(), vector_data: BTreeMap::new(),
            text_indexes, text_fields: text_fields.to_vec(),
            vectors_stale: true,
        }
    }

    /// Reconstruct an IndexManager from a cache snapshot.
    ///
    /// All indexes are pre-built — no tokenisation, no vector normalisation
    /// needed.  `docs` must be the snapshot's row → document assignment
    /// exactly; `None` if it is inconsistent (a document without a string
    /// `_id`, or two rows with the same one), which the caller treats as a
    /// cache miss.
    ///
    /// The field lists (`regular_fields`, `vector_fields`, `text_fields`)
    /// are passed explicitly so that configured-but-empty indexes are
    /// preserved (e.g. a vector index on a field that no document has yet).
    pub(crate) fn from_cache(
        regular: BTreeMap<String, BTreeMap<Value, Postings>>,
        regular_fields: Vec<String>,
        vector_fields: Vec<(String, usize)>,
        vector_data: BTreeMap<String, VectorMatrix>,
        text_fields: Vec<String>,
        text_indexes: BTreeMap<String, TextIndex>,
        docs: Vec<Option<Arc<RawDocumentBuf>>>,
    ) -> Option<Self> {
        let mut by_id = BTreeMap::new();
        let mut free = Vec::new();
        for (row, slot) in docs.iter().enumerate() {
            match slot {
                Some(doc) => {
                    let id = doc.get_str("_id").ok()?.to_string();
                    if by_id.insert(id, row as Row).is_some() { return None; }
                }
                None => free.push(row as Row),
            }
        }
        free.reverse();
        Some(Self {
            by_id, docs, free,
            max_rank: {
                let mut m = BTreeMap::new();
                for (field, map) in &regular {
                    if let Some(top) = map.keys().map(value_rank).max() {
                        m.insert(field.clone(), top);
                    }
                }
                m
            },
            regular, regular_fields,
            vector_fields, vector_data,
            text_indexes, text_fields,
            vectors_stale: false,
        })
    }

    /// Row → `_id` for every slot, `None` for free ones — what the cache
    /// stores instead of the documents themselves.
    pub(crate) fn row_ids(&self) -> Vec<Option<String>> {
        self.docs.iter()
            .map(|slot| slot.as_ref().and_then(|d| d.get_str("_id").ok()).map(String::from))
            .collect()
    }

    pub(crate) fn id_of(&self, row: Row) -> Option<&str> {
        self.doc_at(row)?.get_str("_id").ok()
    }

    fn doc_at(&self, row: Row) -> Option<&Arc<RawDocumentBuf>> {
        self.docs.get(row as usize)?.as_ref()
    }

    /// Index a document, taking ownership of an already-decoded `Document`.
    /// Encodes once internally to build the raw storage representation.
    /// Prefer `add_raw` on hot paths that already have the encoded bytes in
    /// hand (insert, load/replay) — this exists for callers (tests, the
    /// batch-commit path, cache replay) that only have a `Document`.
    pub fn add(&mut self, doc: Document) {
        let raw = match RawDocumentBuf::try_from(&doc) {
            Ok(raw) => raw,
            Err(e) => {
                // Skipping keeps the load total — returning an error here
                // would make one unencodable record fail the whole open — but
                // it must not be silent: the document is on disk and reads
                // back as nothing, which is the same shape of bug as a
                // non-string `_id`.  In practice this is a binary value over
                // `MAX_BINARY_SIZE`, which both implementations now reject at
                // insert, so reaching this means a file written by something
                // that did not.
                log::warn!(
                    "moofile: document {} cannot be re-encoded and is absent \
                     from the index: {e}",
                    doc.get_str("_id").unwrap_or("<no _id>"),
                );
                return;
            }
        };
        self.add_raw(raw);
    }

    /// Index a document from its already-encoded BSON bytes — no decode, no
    /// re-encode. `insert()` builds these bytes once (to write to disk) and
    /// hands them straight here; only the handful of configured
    /// regular/text/vector fields are read out of them, via
    /// `RawDocument::get()`, which — unlike `bson::Document::get()`'s O(1)
    /// `IndexMap` lookup — is an O(fields-in-document) scan of the raw bytes.
    /// For the small, flat documents moofile is typically used for this is
    /// within noise of the decoded lookup (measured: 73.8ns vs 74.6ns/field
    /// on a 12-field doc); it degrades for documents with many more fields
    /// than are actually indexed.
    pub fn add_raw(&mut self, raw: RawDocumentBuf) {
        // get_str returns Result<&str, ValueAccessError> — a missing/wrong-
        // typed "_id" is an Err here, not an Ok(None); treat any error as
        // "skip", mirroring the decoded path's `.unwrap_or("")` behavior.
        let Ok(id_ref) = raw.get_str("_id") else { return };
        if id_ref.is_empty() { return; }
        let _id = id_ref.to_string();
        // A second add for a live id replaces it; its old index entries must
        // go first or they would point at the new document's row.
        if self.by_id.contains_key(&_id) { self.remove(&_id); }

        let row = match self.free.pop() {
            Some(r) => r,
            None => { self.docs.push(None); (self.docs.len() - 1) as Row }
        };
        for field in self.regular_fields.clone() {
            if let Ok(Some(val)) = raw.get(&field) {
                // MongoDB indexes array elements: an array value contributes
                // one index entry per element (unhashable/nested-array
                // elements are skipped — they are reachable through the scan
                // path, whose filter evaluation is array-aware). Indexing
                // elements is what keeps the index path honest now that
                // filters match array elements: `{tags: "x"}` on an indexed
                // `tags` must find `{tags: ["x", ...]}` through the same
                // Exact lookup it uses for scalar values.
                match val {
                    RawBsonRef::Array(arr) => {
                        for elem in arr {
                            if let Ok(ev) = elem {
                                if let Some(key) = raw_bson_to_value(ev) {
                                    self.index_value(&field, key, row);
                                }
                            }
                        }
                    }
                    _ => {
                        if let Some(key) = raw_bson_to_value(val) {
                            self.index_value(&field, key, row);
                        }
                    }
                }
            }
        }
        for field in &self.text_fields {
            if let Ok(Some(val)) = raw.get(field) {
                if let Some(text) = raw_text_index_value(val) {
                    if let Some(ti) = self.text_indexes.get_mut(field) {
                        ti.add_document(row, &text);
                    }
                }
            }
        }
        // Incremental vector update: if vectors are not stale, append the
        // new row to the existing matrix instead of triggering a full O(n·d)
        // rebuild on the next search.
        if !self.vectors_stale {
            for (field, dim) in &self.vector_fields {
                if let Some(vec) = raw.get(field).ok().flatten().and_then(crate::vector::raw_stored_vector) {
                    if vec.len() == *dim {
                        self.vector_data.entry(field.clone())
                            .or_insert_with(|| VectorMatrix::new(*dim))
                            .push(row, vec);
                    }
                }
            }
        }
        self.docs[row as usize] = Some(Arc::new(raw));
        self.by_id.insert(_id, row);
    }

    /// Insert one index entry for `field`/`key` pointing at `row`, keeping
    /// `max_rank` (the per-field highest type rank seen, which bounds the
    /// range over-include check) up to date. Array elements go through here
    /// too, so their ranks count.
    fn index_value(&mut self, field: &str, key: Value, row: Row) {
        let rank = value_rank(&key);
        let seen = self.max_rank.entry(field.to_string()).or_insert(rank);
        if rank > *seen {
            *seen = rank;
        }
        let map = self.regular.entry(field.to_string()).or_default();
        match map.get_mut(&key) {
            Some(p) => p.insert(row),
            None => { map.insert(key, Postings::One(row)); }
        }
    }

    /// Remove one index entry for `field`/`key` pointing at `row`.
    fn unindex_value(&mut self, field: &str, key: &Value, row: Row) {
        if let Some(map) = self.regular.get_mut(field) {
            if map.get_mut(key).is_some_and(|p| p.remove(row)) {
                map.remove(key);
            }
        }
    }

    /// Removes a document and returns its decoded content. Callers that
    /// only need the `_id` (most of them) never trigger this decode — see
    /// `contains`.
    pub fn remove(&mut self, _id: &str) -> Option<Document> {
        let row = self.by_id.remove(_id)?;
        let raw = Arc::unwrap_or_clone(self.docs[row as usize].take()?);
        self.free.push(row);
        for field in self.regular_fields.clone() {
            if let Ok(Some(val)) = raw.get(&field) {
                match val {
                    RawBsonRef::Array(arr) => {
                        for elem in arr {
                            if let Ok(ev) = elem {
                                if let Some(key) = raw_bson_to_value(ev) {
                                    self.unindex_value(&field, &key, row);
                                }
                            }
                        }
                    }
                    _ => {
                        if let Some(key) = raw_bson_to_value(val) {
                            self.unindex_value(&field, &key, row);
                        }
                    }
                }
            }
        }
        for field in &self.text_fields {
            if let Some(ti) = self.text_indexes.get_mut(field) {
                // The text that was indexed is still in the document, so its
                // terms can be visited directly; this used to walk every term
                // in the vocabulary on each update or delete.
                let text = raw.get(field).ok().flatten().and_then(raw_text_index_value);
                ti.remove_document(row, text.as_deref());
            }
        }
        // Drop this document's row from each vector matrix in place.  Marking
        // the whole matrix stale instead would force a full O(n·d) renormalise
        // on the next search.
        if !self.vectors_stale {
            for m in self.vector_data.values_mut() { m.remove(row); }
        }
        raw.to_document().ok()
    }

    /// Existence check with no decode and no Arc clone — prefer this over
    /// `get(...).is_some()` (duplicate-key checks on the insert hot path in
    /// particular).
    pub fn contains(&self, _id: &str) -> bool {
        self.by_id.contains_key(_id)
    }

    pub fn get(&self, _id: &str) -> Option<Document> {
        self.get_raw(_id)?.to_document().ok()
    }

    pub(crate) fn get_raw(&self, _id: &str) -> Option<&Arc<RawDocumentBuf>> {
        self.doc_at(*self.by_id.get(_id)?)
    }

    /// Every live document with its `_id`, in `_id` order.
    pub(crate) fn iter_docs(&self) -> impl Iterator<Item = (&str, &Arc<RawDocumentBuf>)> {
        self.by_id.iter().filter_map(|(id, &row)| Some((id.as_str(), self.doc_at(row)?)))
    }

    /// No internal caller left after `compact()`/`Query::to_list()` moved to
    /// `all_docs_arc()` (decode-on-demand); kept as a convenience API for a
    /// full-collection decode.
    #[allow(dead_code)]
    pub fn all_docs(&self) -> Vec<Document> {
        self.iter_docs().filter_map(|(_, d)| d.to_document().ok()).collect()
    }

    /// As `all_docs`, but without decoding each document — cheap `Arc`
    /// clones of the raw bytes only. Used by `compact()` (which never needs
    /// a `Document` at all — see `storage::compact_raw`).
    pub fn all_docs_arc(&self) -> Vec<Arc<RawDocumentBuf>> {
        self.iter_docs().map(|(_, d)| d.clone()).collect()
    }

    pub fn doc_count(&self) -> usize { self.by_id.len() }

    pub fn count_matching(&self, filter: &Document) -> usize {
        if filter.is_empty() { return self.by_id.len(); }
        match self.try_index(filter) {
            Some(IndexResult::Exact(rows)) => rows.len(),
            _ => self.matching_rows_first(filter, usize::MAX).len(),
        }
    }

    /// Returns matches as `Arc<RawDocumentBuf>` — un-decoded. The `Exact`
    /// path (index alone proves the match) never decodes at all; the
    /// `Candidates`/`None` paths decode each candidate transiently to
    /// evaluate `query::matches`, but return the original `Arc`, not the
    /// decoded copy — callers that only need `_id` (most of them: delete,
    /// vector/text prefilter) never pay for a second decode, and callers
    /// that need full content decode exactly once, at the point they
    /// actually consume it.
    pub fn get_matching(&self, filter: &Document) -> Vec<Arc<RawDocumentBuf>> {
        self.get_matching_first(filter, usize::MAX)
    }

    /// As `get_matching`, but stops after `n` matches — the first `n` in the
    /// order `get_matching` would return them.  An unsorted `limit` only ever
    /// needs a prefix, and without this a scan decoded (and an index lookup
    /// fetched) every match just to keep ten of them.
    pub fn get_matching_first(&self, filter: &Document, n: usize) -> Vec<Arc<RawDocumentBuf>> {
        self.matching_rows_first(filter, n).into_iter()
            .filter_map(|row| self.doc_at(row).cloned())
            .collect()
    }

    /// The rows matching `filter`, for callers that need membership rather
    /// than documents (search pre-filters).
    pub(crate) fn matching_rows(&self, filter: &Document) -> Vec<Row> {
        self.matching_rows_first(filter, usize::MAX)
    }

    fn matching_rows_first(&self, filter: &Document, n: usize) -> Vec<Row> {
        let is_match = |row: &Row| self.doc_at(*row)
            .is_some_and(|raw| raw.to_document().is_ok_and(|d| crate::query::matches(&d, filter)));
        if filter.is_empty() { return self.by_id.values().take(n).copied().collect(); }
        match self.try_index(filter) {
            Some(IndexResult::Exact(rows)) => rows.into_iter().take(n).collect(),
            Some(IndexResult::Candidates(rows)) => rows.into_iter().filter(is_match).take(n).collect(),
            None => self.by_id.values().copied().filter(is_match).take(n).collect(),
        }
    }

    pub fn clear(&mut self) {
        for map in self.regular.values_mut() { map.clear(); }
        self.max_rank.clear();
        for ti in self.text_indexes.values_mut() { ti.clear(); }
        self.vector_data.clear();
        self.by_id.clear();
        self.docs.clear();
        self.free.clear();
        self.vectors_stale = true;
    }

    // --- Index lookup ---

    pub fn try_index(&self, filter: &Document) -> Option<IndexResult> {
        for key in filter.keys() { if key.starts_with('$') { return None; } }
        // `_id` needs no declared index: `by_id` is keyed by it.  Without
        // this branch every find/update/delete by `_id` was a full scan —
        // ~1.1 s per call at 1M documents.
        let by_id = filter.get("_id").and_then(|c| self.lookup_id_rows(c));
        if filter.len() == 1 {
            if let Some((rows, exact)) = by_id {
                return Some(if exact { IndexResult::Exact(rows) } else { IndexResult::Candidates(rows) });
            }
            let (field, condition) = filter.iter().next().unwrap();
            if self.regular.contains_key(field) {
                return self.try_index_single_field(field, condition);
            }
        }
        // Multiple indexed fields can appear in the same filter — evaluate
        // every one of them and keep whichever yields the smallest
        // candidate set, rather than always taking the first indexed field
        // in filter-document insertion order. Insertion order has no
        // relationship to selectivity: e.g. `{metric, timestamp_ms: {$gte,
        // $lte}}` used to always resolve on `metric` (written first) even
        // when it's the low-cardinality field, turning a query that should
        // touch a handful of documents in a tight time window into a scan
        // of every document that ever had that metric.
        let mut best: Option<Vec<Row>> = by_id.map(|(rows, _)| rows);
        for (field, condition) in filter.iter() {
            if !self.regular.contains_key(field) { continue; }
            if let Some(rows) = self.lookup_rows(field, condition) {
                if best.as_ref().map_or(true, |b| rows.len() < b.len()) {
                    best = Some(rows);
                }
            }
        }
        best.map(IndexResult::Candidates)
    }

    fn try_index_single_field(&self, field: &str, condition: &bson::Bson) -> Option<IndexResult> {
        match condition {
            c if !is_operator_doc(c) => {
                Some(IndexResult::Exact(self.lookup_exact_rows(field, c)?))
            }
            bson::Bson::Document(ops) => {
                if ops.len() == 1 {
                    if let Some(eq_val) = ops.get("$eq") {
                        return Some(IndexResult::Exact(self.lookup_exact_rows(field, eq_val)?));
                    }
                }
                let is_pure_range = ops.keys().all(|k| matches!(k.as_str(), "$gt"|"$gte"|"$lt"|"$lte"));
                if is_pure_range {
                    let lower = ops.get("$gt").or(ops.get("$gte"));
                    let rows = self.lookup_range_rows(field,
                        lower, ops.contains_key("$gte"),
                        ops.get("$lt").or(ops.get("$lte")), ops.contains_key("$lte"))?;
                    // With both `$gt` and `$gte` (or `$lt` and `$lte`) the
                    // lookup takes one value with the other's inclusivity — a
                    // superset, so it is only safe as candidates.
                    let doubled = (ops.contains_key("$gt") && ops.contains_key("$gte"))
                        || (ops.contains_key("$lt") && ops.contains_key("$lte"));
                    // A lower bound below the top type rank also cannot be Exact:
                    // the BTreeMap range walks past its own rank into the types
                    // above it, and those rows are not matches (see
                    // `range_may_over_include`). Reporting it as Exact let an
                    // indexed `{"a": {"$gte": 1}}` return a string-valued row
                    // that a scan correctly excluded — adding an index changed
                    // the answer.
                    let over_includes = self.range_may_over_include(field, lower);
                    return Some(if doubled || over_includes {
                        IndexResult::Candidates(rows)
                    } else {
                        IndexResult::Exact(rows)
                    });
                }
                if let Some(eq_val) = ops.get("$eq") {
                    return Some(IndexResult::Candidates(self.lookup_exact_rows(field, eq_val)?));
                }
                None
            }
            _ => None,
        }
    }

    fn lookup_rows(&self, field: &str, condition: &bson::Bson) -> Option<Vec<Row>> {
        match condition {
            c if !is_operator_doc(c) => self.lookup_exact_rows(field, c),
            bson::Bson::Document(ops) => {
                if let Some(eq_val) = ops.get("$eq") { return self.lookup_exact_rows(field, eq_val); }
                let is_range = ops.keys().all(|k| matches!(k.as_str(), "$gt"|"$gte"|"$lt"|"$lte"));
                if is_range && !ops.is_empty() {
                    self.lookup_range_rows(field,
                        ops.get("$gt").or(ops.get("$gte")), ops.contains_key("$gte"),
                        ops.get("$lt").or(ops.get("$lte")), ops.contains_key("$lte"))
                } else { None }
            }
            _ => None,
        }
    }

    pub fn lookup_exact_rows(&self, field: &str, value: &bson::Bson) -> Option<Vec<Row>> {
        let key = bson_to_value(value)?;
        let mut rows = Vec::new();
        if let Some(p) = self.regular.get(field)?.get(&key) { p.extend_into(&mut rows); }
        Some(rows)
    }

    pub fn lookup_range_rows(&self, field: &str, min_val: Option<&bson::Bson>, min_inclusive: bool,
                             max_val: Option<&bson::Bson>, max_inclusive: bool) -> Option<Vec<Row>> {
        let idx = self.regular.get(field)?;
        // An operand this index cannot key must decline the index, not become
        // "unbounded". Conflating the two silently widened the range and handed
        // back rows the filter excludes — and a pure range is reported as
        // `IndexResult::Exact`, which the caller trusts without verifying.
        let min = match min_val {
            None => Bound::Unbounded,
            Some(v) => match bson_to_value(v) {
                Some(k) if min_inclusive => Bound::Included(k),
                Some(k) => Bound::Excluded(k),
                None => return None,
            },
        };
        let max = match max_val {
            None => Bound::Unbounded,
            Some(v) => match bson_to_value(v) {
                Some(k) if max_inclusive => Bound::Included(k),
                Some(k) => Bound::Excluded(k),
                None => return None,
            },
        };
        let mut rows = Vec::new();
        if range_is_empty(&min, &max) { return Some(rows); }
        for (_, p) in idx.range((min, max)) { p.extend_into(&mut rows); }
        Some(rows)
    }

    /// Can a range with this lower bound walk past its own type rank?
    ///
    /// `Value`'s order is a total order over type ranks — numbers < strings <
    /// documents < … — so the BTreeMap range `[I32(1), ∞)` does not stop at the
    /// numbers: it keeps going into the strings. Those rows are NOT matches, so
    /// a range like that cannot be reported as `IndexResult::Exact` (which the
    /// caller trusts without re-checking) and has to be candidates.
    ///
    /// Upper bounds are unaffected — `(-∞, x]` cannot walk into higher ranks —
    /// and a bound at the top rank has nothing above it to walk into.
    pub(crate) fn range_may_over_include(&self, field: &str, min_val: Option<&bson::Bson>) -> bool {
        let Some(v) = min_val.and_then(bson_to_value) else { return false };
        let bound_rank = value_rank(&v);
        if is_top_rank_value(&v) {
            return false;
        }
        // Only when the field has actually held something above the bound. A
        // uniformly-numeric field — the common case, and the shape a time-range
        // query hits — can never over-include, so its range stays Exact.
        self.max_rank.get(field).is_some_and(|&ceiling| ceiling > bound_rank)
    }

    /// Plan an `_id` condition against `by_id` directly.  Returns the
    /// matching rows in `_id` order (the order a full scan yields) and
    /// whether they are the exact answer for that condition.
    ///
    /// Only string operands are planned: `_id` is always a string
    /// (invariant 1), so anything else falls back to the scan, which is
    /// slow but cannot be wrong.
    fn lookup_id_rows(&self, condition: &bson::Bson) -> Option<(Vec<Row>, bool)> {
        let one = |id: &str| -> Vec<Row> { self.by_id.get(id).copied().into_iter().collect() };
        match condition {
            bson::Bson::String(id) => Some((one(id), true)),
            c if !is_operator_doc(c) => None,
            bson::Bson::Document(ops) => {
                let exact = ops.len() == 1;
                if let Some(eq_val) = ops.get("$eq") {
                    return Some((one(eq_val.as_str()?), exact));
                }
                if let Some(bson::Bson::Array(arr)) = ops.get("$in") {
                    let wanted: BTreeSet<&str> = arr.iter().map(|v| v.as_str()).collect::<Option<_>>()?;
                    let rows = wanted.into_iter().filter_map(|id| self.by_id.get(id).copied()).collect();
                    return Some((rows, exact));
                }
                let is_pure_range = ops.keys().all(|k| matches!(k.as_str(), "$gt"|"$gte"|"$lt"|"$lte"));
                if !is_pure_range { return None; }
                let bound = |inc: &str, exc: &str| -> Option<Bound<String>> {
                    Some(match (ops.get(inc), ops.get(exc)) {
                        (Some(v), None) => Bound::Included(v.as_str()?.to_string()),
                        (None, Some(v)) => Bound::Excluded(v.as_str()?.to_string()),
                        (None, None) => Bound::Unbounded,
                        // `$gt` and `$gte` together: rare, leave it to the scan.
                        (Some(_), Some(_)) => return None,
                    })
                };
                let (min, max) = (bound("$gte", "$gt")?, bound("$lte", "$lt")?);
                if range_is_empty(&min, &max) { return Some((Vec::new(), true)); }
                Some((self.by_id.range((min, max)).map(|(_, &row)| row).collect(), true))
            }
            _ => None,
        }
    }

    // --- Vector ---

    pub fn rebuild_vector_indexes(&mut self) {
        for (field, dim) in &self.vector_fields {
            let mut m = VectorMatrix::new(*dim);
            // `_id` order, so a rebuilt matrix is laid out deterministically.
            for &row in self.by_id.values() {
                let Some(doc) = self.doc_at(row) else { continue };
                if let Some(vec) = doc.get(field).ok().flatten().and_then(crate::vector::raw_stored_vector) {
                    if vec.len() == *dim { m.push(row, vec); }
                }
            }
            self.vector_data.insert(field.clone(), m);
        }
        self.vectors_stale = false;
    }

    pub fn ensure_vectors_fresh(&mut self) { if self.vectors_stale { self.rebuild_vector_indexes(); } }

    pub fn vector_search(&self, field: &str, query: &[f32], limit: usize) -> Vec<(Document, f32)> {
        self.vector_search_inner(field, query, limit, None)
    }

    pub fn vector_search_filtered(&self, field: &str, query: &[f32], limit: usize,
                                  allowed: &HashSet<Row>) -> Vec<(Document, f32)> {
        self.vector_search_inner(field, query, limit, Some(allowed))
    }

    fn vector_search_inner(&self, field: &str, query: &[f32], limit: usize,
                           allowed: Option<&HashSet<Row>>) -> Vec<(Document, f32)> {
        let Some(m) = self.vector_data.get(field) else { return Vec::new() };
        let (n, dim) = (m.len(), m.dim);
        if n == 0 || dim == 0 || limit == 0 { return Vec::new(); }
        let Some(probe) = Probe::new(&m.data, query, dim) else { return Vec::new() };

        // Score only allowed rows when pre-filtered — no dot products for
        // documents that would be dropped anyway.  Parallel for large n.
        let score = |i: usize| -> Option<(Row, f32)> {
            let row = m.rows[i];
            if allowed.is_some_and(|a| !a.contains(&row)) { return None; }
            Some((row, probe.score(m, i)))
        };
        let scored: Vec<(Row, f32)> = if n > PARALLEL_THRESHOLD {
            (0..n).into_par_iter().filter_map(score).collect()
        } else {
            (0..n).filter_map(score).collect()
        };
        self.decode_top(scored, limit)
    }

    pub fn text_search(&self, field: &str, query: &str, limit: usize) -> Vec<(Document, f32)> {
        let Some(ti) = self.text_indexes.get(field) else { return Vec::new() };
        self.decode_top(ti.scores(query), limit)
    }

    pub fn text_search_filtered(&self, field: &str, query: &str, limit: usize,
                                allowed: &HashSet<Row>) -> Vec<(Document, f32)> {
        let Some(ti) = self.text_indexes.get(field) else { return Vec::new() };
        let mut scored = ti.scores(query);
        scored.retain(|(row, _)| allowed.contains(row));
        self.decode_top(scored, limit)
    }

    /// The `limit` best-scoring rows, best first, decoded.
    ///
    /// Ties break on `_id` so the ranking is a total order: rows are reused
    /// and matrix positions shift as documents are swap-removed, and text
    /// scores come out of a HashMap, so without it equal-scoring documents
    /// came back in an order that changed over time and between processes.
    /// Only the cut-off's ties need their ids read: select the top `limit`
    /// by score alone, keep everything tied with the last of them, then
    /// order that small set fully.
    fn decode_top(&self, mut scored: Vec<(Row, f32)>, limit: usize) -> Vec<(Document, f32)> {
        if limit == 0 || scored.is_empty() { return Vec::new(); }
        if limit < scored.len() {
            scored.select_nth_unstable_by(limit - 1, |a, b| b.1.total_cmp(&a.1));
            let cutoff = scored[limit - 1].1;
            scored.retain(|e| e.1.total_cmp(&cutoff).is_ge());
        }
        let id = |row: Row| self.id_of(row).unwrap_or("");
        scored.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| id(a.0).cmp(id(b.0))));
        scored.truncate(limit);
        scored.into_iter()
            .filter_map(|(row, s)| Some((self.doc_at(row)?.to_document().ok()?, s)))
            .collect()
    }
}

/// `BTreeMap::range` panics on an inverted range, or on `(x, x)` with both
/// ends excluded.  A filter like `{age: {$gt: 5, $lt: 2}}` is legal and
/// simply matches nothing — but a panic there, under a write lock in
/// `update_many`/`delete_many`, would poison the collection (invariant 4).
fn range_is_empty<K: Ord>(min: &Bound<K>, max: &Bound<K>) -> bool {
    match (min, max) {
        (Bound::Included(a), Bound::Included(b)) => a > b,
        (Bound::Included(a) | Bound::Excluded(a), Bound::Included(b) | Bound::Excluded(b)) => a >= b,
        _ => false,
    }
}

fn is_operator_doc(val: &bson::Bson) -> bool {
    matches!(val, bson::Bson::Document(d) if d.keys().any(|k| k.starts_with('$')))
}

/// Flatten a raw BSON value into the text an inverted index should see.
/// Mirror of the old `&bson::Bson`-based `text_index_value`, operating on
/// `RawBsonRef` (borrowed, no allocation until a `String` is actually built)
/// so `add_raw`/`remove` never need to decode a document just to index its
/// text fields.
///
/// Strings index as themselves.  Arrays are squashed into one space-joined
/// string and indexed like any other field, which is what Lucene does for
/// multi-valued fields -- previously an array field matched
/// `Bson::String` and was skipped, so declaring a text index on `tags` built
/// an empty index in silence and every search against it returned nothing.
/// Nested arrays flatten recursively; non-textual scalars are stringified so
/// numeric tags stay searchable.
fn raw_text_index_value(val: RawBsonRef) -> Option<String> {
    match val {
        RawBsonRef::String(s) => Some(s.to_string()),
        RawBsonRef::Array(arr) => {
            let parts: Vec<String> = arr.into_iter()
                .filter_map(|v| raw_text_index_value(v.ok()?))
                .collect();
            if parts.is_empty() { None } else { Some(parts.join(" ")) }
        }
        RawBsonRef::Int32(i) => Some(i.to_string()),
        RawBsonRef::Int64(i) => Some(i.to_string()),
        RawBsonRef::Double(f) => Some(f.to_string()),
        RawBsonRef::Boolean(b) => Some(b.to_string()),
        _ => None,
    }
}

/// Mirror of `raw_bson_to_value` for already-decoded `&bson::Bson` values —
/// still used by filter-side lookups (`lookup_exact_ids`/`lookup_range_ids`
/// take a query filter's `&Bson`, not a stored document's raw bytes).
pub(crate) fn bson_to_value(v: &bson::Bson) -> Option<Value> {
    match v {
        bson::Bson::Null => Some(Value::Null), bson::Bson::Boolean(b) => Some(Value::Bool(*b)),
        bson::Bson::Int32(i) => Some(Value::I32(*i)), bson::Bson::Int64(i) => Some(Value::I64(*i)),
        bson::Bson::Double(f) => Some(Value::Double(OrderedFloat(*f))),
        bson::Bson::String(s) => Some(Value::String(s.clone())),
        bson::Bson::DateTime(d) => Some(Value::DateTime(d.timestamp_millis())),
        bson::Bson::ObjectId(o) => Some(Value::ObjectId(o.bytes())),
        _ => None,
    }
}

/// As `bson_to_value`, for a value borrowed straight out of a stored
/// document's raw BSON bytes — used by `add_raw`/`remove` so indexing never
/// needs a full `Document` decode.
fn raw_bson_to_value(v: RawBsonRef) -> Option<Value> {
    match v {
        RawBsonRef::Null => Some(Value::Null), RawBsonRef::Boolean(b) => Some(Value::Bool(b)),
        RawBsonRef::Int32(i) => Some(Value::I32(i)), RawBsonRef::Int64(i) => Some(Value::I64(i)),
        RawBsonRef::Double(f) => Some(Value::Double(OrderedFloat(f))),
        RawBsonRef::String(s) => Some(Value::String(s.to_string())),
        RawBsonRef::DateTime(d) => Some(Value::DateTime(d.timestamp_millis())),
        RawBsonRef::ObjectId(o) => Some(Value::ObjectId(o.bytes())),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*; use bson::doc;
    fn m() -> IndexManager {
        IndexManager::new(&["email".into(),"age".into()], &[("embedding".into(),3)], &["content".into()])
    }
    fn mt() -> IndexManager {
        IndexManager::new(&[], &[], &["tags".into(), "content".into()])
    }

    #[test]
    fn array_fields_are_text_indexed() {
        // Declaring a text index on an array field used to build an empty
        // index in silence: the add path matched Bson::String only.
        let mut im = mt();
        im.add(doc!{"_id":"a","tags":["gaming","grim-dawn","ritualist"]});
        im.add(doc!{"_id":"b","tags":["kubernetes","helm"]});

        assert_eq!(im.text_search("tags","gaming",5).len(), 1);
        assert_eq!(im.text_search("tags","gaming",5)[0].0.get_str("_id").unwrap(), "a");
        assert_eq!(im.text_search("tags","helm",5)[0].0.get_str("_id").unwrap(), "b");
        // Multi-valued fields squash to one string, so any element matches.
        assert_eq!(im.text_search("tags","ritualist",5)[0].0.get_str("_id").unwrap(), "a");
    }

    #[test]
    fn array_text_index_survives_removal() {
        let mut im = mt();
        im.add(doc!{"_id":"a","tags":["alpha","beta"]});
        im.add(doc!{"_id":"b","tags":["alpha"]});
        assert_eq!(im.text_search("tags","alpha",5).len(), 2);
        im.remove("a");
        assert_eq!(im.text_search("tags","alpha",5).len(), 1);
    }

    #[test]
    fn non_string_scalars_index_as_text() {
        let mut im = mt();
        im.add(doc!{"_id":"a","tags":["release", 2026i32]});
        // Numeric elements are stringified, so they stay searchable.
        assert_eq!(im.text_search("tags","2026",5).len(), 1);
    }

    /// The `_id`s of some rows, in the order given.
    fn names(im: &IndexManager, rows: &[Row]) -> Vec<String> { rows.iter().map(|&r| im.id_of(r).unwrap().to_string()).collect() }
    fn row_set(im: &IndexManager, ids: &[&str]) -> HashSet<Row> { ids.iter().map(|id| im.by_id[*id]).collect() }
    #[test] fn exact_lookup() {
        let mut im = m(); im.add(doc!{"_id":"a","email":"a@b.com","age":30}); im.add(doc!{"_id":"b","email":"c@d.com","age":25}); im.add(doc!{"_id":"c","email":"a@b.com","age":30});
        assert_eq!(names(&im, &im.lookup_exact_rows("email",&bson::Bson::String("a@b.com".into())).unwrap()), ["a","c"]);
        assert_eq!(im.lookup_exact_rows("email",&bson::Bson::String("nope".into())), Some(vec![]));
    }
    #[test] fn range_lookup() {
        let mut im = m(); im.add(doc!{"_id":"a","age":20}); im.add(doc!{"_id":"b","age":30}); im.add(doc!{"_id":"c","age":40});
        assert_eq!(names(&im, &im.lookup_range_rows("age",Some(&bson::Bson::Int32(25)),true,Some(&bson::Bson::Int32(35)),true).unwrap()), ["b"]);
    }

    /// A range must not reach into type ranks above its own bound.
    ///
    /// `Value`'s order is total over type ranks, so the BTreeMap range
    /// `[I32(1), ∞)` walks past the numbers into the strings. Those rows are not
    /// matches — the filter's `comparable()` guard refuses to order a string
    /// against a number — so the range must be reported as candidates and
    /// re-checked, not as `Exact`. Measured through the Python binding before
    /// the fix: an indexed `{"a": {"$gte": 1}}` returned the string row that a
    /// full scan correctly excluded. Adding an index changed the answer.
    #[test]
    fn a_range_does_not_reach_into_higher_type_ranks() {
        let mut im = m();
        im.add(doc! { "_id": "num", "age": 99 });
        im.add(doc! { "_id": "str", "age": "5" });

        // The mixed field: the ceiling is above the bound, so candidates.
        let r = im.try_index(&doc! { "age": { "$gte": 1 } }).unwrap();
        assert!(
            matches!(r, IndexResult::Candidates(_)),
            "a lower-bounded range on a mixed-type field must be re-checked, got {r:?}"
        );
        // …and the re-check excludes the string.
        let matched = im.get_matching(&doc! { "age": { "$gte": 1 } });
        let kept: Vec<&str> = matched
            .iter()
            .filter_map(|d| d.get_str("_id").ok())
            .collect();
        assert_eq!(kept, ["num"], "the string row leaked through the index");

        // An upper bound cannot walk anywhere, so it stays Exact even on a mixed
        // field — (-inf, x] has no ranks above it to fall into.
        let r = im.try_index(&doc! { "age": { "$lte": 1000 } }).unwrap();
        assert!(matches!(r, IndexResult::Exact(_)), "got {r:?}");
    }

    /// A uniformly-typed field must keep its ranges `Exact`.
    ///
    /// This is the other half of the ceiling: without it, every time-range query
    /// on a numeric field would be re-verified row by row, which is the cost the
    /// index exists to avoid.
    #[test]
    fn a_homogeneous_field_keeps_its_ranges_exact() {
        let mut im = m();
        for i in 0..10 {
            im.add(doc! { "_id": i.to_string(), "age": i * 10 });
        }
        let r = im.try_index(&doc! { "age": { "$gt": 25 } }).unwrap();
        assert!(
            matches!(r, IndexResult::Exact(_)),
            "a numeric-only field must not lose the Exact path, got {r:?}"
        );
    }

    /// The numeric group orders by value across widths, and exactly.
    #[test]
    fn numeric_values_compare_by_value_across_widths() {
        let n = |b: bson::Bson| bson_to_value(&b).unwrap();
        let (a, b, c) = (
            n(bson::Bson::Int32(5)),
            n(bson::Bson::Int64(5)),
            n(bson::Bson::Double(5.0)),
        );
        assert_eq!(a, b, "Int32(5) and Int64(5) are the same number");
        assert_eq!(a, c, "Int32(5) and Double(5.0) are the same number");
        assert_eq!(b, c);
        assert_eq!(a.cmp(&c), Ordering::Equal);

        // 2^53+1 and 2^53 are distinct. A comparison that rounded the integer
        // to f64 would call these equal — and that rounding is exactly what
        // makes an ordering non-transitive.
        let big = n(bson::Bson::Int64((1i64 << 53) + 1));
        let boundary = n(bson::Bson::Double((1i64 << 53) as f64));
        assert_ne!(big, boundary);
        assert_eq!(big.cmp(&boundary), Ordering::Greater);
        assert_eq!(boundary.cmp(&big), Ordering::Less);

        // Signed zero, negatives, NaN, the infinities, and subnormals.
        assert_eq!(n(bson::Bson::Double(-0.0)), n(bson::Bson::Int32(0)));
        assert_eq!(n(bson::Bson::Int64(-5)).cmp(&n(bson::Bson::Double(5.0))), Ordering::Less);
        assert_eq!(n(bson::Bson::Double(-5.0)).cmp(&n(bson::Bson::Int32(-5))), Ordering::Equal);
        let nan = n(bson::Bson::Double(f64::NAN));
        assert_eq!(nan, nan);
        assert_eq!(nan.cmp(&n(bson::Bson::Int64(i64::MIN))), Ordering::Less);
        assert_eq!(
            n(bson::Bson::Double(f64::INFINITY)).cmp(&n(bson::Bson::Int64(i64::MAX))),
            Ordering::Greater
        );
        assert_eq!(
            n(bson::Bson::Double(f64::NEG_INFINITY)).cmp(&n(bson::Bson::Int64(i64::MIN))),
            Ordering::Less
        );
        assert_eq!(
            n(bson::Bson::Double(5e-324)).cmp(&n(bson::Bson::Int32(0))),
            Ordering::Greater,
            "a subnormal must not collapse into zero"
        );
        assert_eq!(
            n(bson::Bson::Double(-5e-324)).cmp(&n(bson::Bson::Int32(0))),
            Ordering::Less
        );
    }

    /// The ordering has to be a **total** order. The regular indexes are
    /// `BTreeMap<Value, Postings>`, and a non-transitive order corrupts that
    /// silently — entries go missing or land under the wrong key with no error
    /// anywhere — so the algebra is checked directly, over a set that includes
    /// the values where a rounded comparison breaks.
    #[test]
    fn numeric_order_is_a_total_order() {
        let vals: Vec<Value> = [
            bson::Bson::Int32(0), bson::Bson::Int32(-1), bson::Bson::Int32(5),
            bson::Bson::Int64(5), bson::Bson::Int64(i64::MIN), bson::Bson::Int64(i64::MAX),
            bson::Bson::Int64((1i64 << 53) + 1), bson::Bson::Int64(-(1i64 << 53) - 1),
            bson::Bson::Double(5.0), bson::Bson::Double(-0.0), bson::Bson::Double(0.0),
            bson::Bson::Double(1.5), bson::Bson::Double(-1.5),
            bson::Bson::Double((1i64 << 53) as f64),
            bson::Bson::Double((1i64 << 53) as f64 * 2.0),
            bson::Bson::Double(5e-324), bson::Bson::Double(-5e-324),
            bson::Bson::Double(f64::NAN), bson::Bson::Double(f64::INFINITY),
            bson::Bson::Double(f64::NEG_INFINITY),
        ]
        .iter()
        .map(|b| bson_to_value(b).unwrap())
        .collect();

        for a in &vals {
            assert_eq!(a.cmp(a), Ordering::Equal, "reflexivity: {a:?}");
            for b in &vals {
                assert_eq!(a.cmp(b).reverse(), b.cmp(a), "antisymmetry: {a:?} vs {b:?}");
                assert_eq!(a.partial_cmp(b), Some(a.cmp(b)), "PartialOrd must agree with Ord");
                assert_eq!(a.eq(b), a.cmp(b) == Ordering::Equal, "Eq must agree with Ord");
                for c in &vals {
                    // Equality has to be an equivalence relation, or a BTreeMap
                    // can hold two keys that compare Equal to each other.
                    if a.cmp(b) == Ordering::Equal && b.cmp(c) == Ordering::Equal {
                        assert_eq!(a.cmp(c), Ordering::Equal, "equality not transitive: {a:?} {b:?} {c:?}");
                    }
                    if a.cmp(b) == Ordering::Less && b.cmp(c) == Ordering::Less {
                        assert_eq!(a.cmp(c), Ordering::Less, "order not transitive: {a:?} {b:?} {c:?}");
                    }
                }
            }
        }

        let mut sorted = vals.clone();
        sorted.sort();
        for w in sorted.windows(2) {
            assert!(w[0] <= w[1], "sorted output is not ordered: {w:?}");
        }
    }

    /// A range bound the index cannot key must decline the index rather than
    /// become "unbounded", which would silently widen the range and hand back
    /// rows the filter excludes — and a pure range is reported as
    /// `IndexResult::Exact`, which the caller trusts without verifying.
    #[test]
    fn an_unkeyable_range_bound_declines_the_index() {
        let mut im = m();
        for i in 0..10 {
            im.add(doc! { "_id": i.to_string(), "age": i * 10 });
        }
        // Decimal128 is not an indexable Value, so `bson_to_value` gives None.
        let d128 = bson::Bson::Decimal128("1".parse().unwrap());
        assert!(
            im.lookup_range_rows("age", Some(&d128), true, None, false).is_none(),
            "an unkeyable lower bound must decline the index, not widen the range"
        );
        assert!(im.lookup_range_rows("age", None, false, Some(&d128), true).is_none());
        // A genuinely absent bound is still unbounded, not a decline.
        assert!(im.lookup_range_rows("age", None, false, None, false).is_some());
    }

    #[test] fn try_exact_eq() { let mut im=m(); im.add(doc!{"_id":"x","email":"x@y.com"}); let r=im.try_index(&doc!{"email":"x@y.com"}).unwrap(); assert!(matches!(&r, IndexResult::Exact(_))); assert_eq!(names(&im, r.rows()), ["x"]); }
    #[test] fn try_exact_range() { let mut im=m(); for i in 0..10{im.add(doc!{"_id":i.to_string(),"age":i*10});} let r=im.try_index(&doc!{"age":{"$gt":25,"$lt":55}}).unwrap(); assert!(matches!(&r, IndexResult::Exact(_))); let mut v=names(&im, r.rows());v.sort();assert_eq!(v,vec!["3","4","5"]);}
    #[test] fn try_candidates_multi() { let mut im=m(); im.add(doc!{"_id":"a","email":"x@y.com","status":"active"}); let r=im.try_index(&doc!{"email":"x@y.com","status":"active"}).unwrap(); assert!(matches!(&r, IndexResult::Candidates(_))); }
    #[test] fn try_fallback() { let mut im=m(); im.add(doc!{"_id":"a","email":"x@y.com"}); assert!(im.try_index(&doc!{"$or":[{"email":"x@y.com"},{"age":99}]}).is_none()); }
    fn im_ids() -> IndexManager { let mut im=m(); for i in 0..10 { im.add(doc!{"_id":format!("k{i}"),"age":i}); } im }
    #[test] fn try_id_eq_is_exact_without_index() {
        let im=im_ids();
        for q in [doc!{"_id":"k3"}, doc!{"_id":{"$eq":"k3"}}] { let r=im.try_index(&q).unwrap(); assert!(matches!(r, IndexResult::Exact(_))); assert_eq!(names(&im, r.rows()), ["k3"]); }
        assert!(im.try_index(&doc!{"_id":"nope"}).unwrap().rows().is_empty());
    }
    #[test] fn try_id_in_sorted_deduped() {
        let im=im_ids(); let r=im.try_index(&doc!{"_id":{"$in":["k7","k2","nope","k2"]}}).unwrap();
        assert!(matches!(r, IndexResult::Exact(_))); assert_eq!(names(&im, r.rows()), ["k2","k7"]);
        assert!(im.try_index(&doc!{"_id":{"$in":["k1",5]}}).is_none());
    }
    #[test] fn try_id_range() {
        let im=im_ids();
        assert_eq!(names(&im, im.try_index(&doc!{"_id":{"$gte":"k3","$lt":"k6"}}).unwrap().rows()), ["k3","k4","k5"]);
        assert!(im.try_index(&doc!{"_id":{"$gt":"k6","$lt":"k2"}}).unwrap().rows().is_empty());
        assert!(im.try_index(&doc!{"_id":{"$gt":"k6","$gte":"k2"}}).is_none());
    }
    #[test] fn try_id_with_other_field_is_candidates() {
        let im=im_ids(); let r=im.try_index(&doc!{"_id":"k3","age":4}).unwrap();
        assert!(matches!(r, IndexResult::Candidates(_))); assert!(im.get_matching(&doc!{"_id":"k3","age":4}).is_empty());
    }
    #[test] fn inverted_or_empty_range_does_not_panic() {
        let im=im_ids();
        assert!(im.get_matching(&doc!{"age":{"$gt":5,"$lt":2}}).is_empty());
        assert!(im.get_matching(&doc!{"age":{"$gt":5,"$lt":5}}).is_empty());
        assert_eq!(im.get_matching(&doc!{"age":{"$gte":5,"$lte":5}}).len(), 1);
    }
    #[test] fn doubled_bound_is_not_exact() {
        let im=im_ids(); let q=doc!{"age":{"$gt":5,"$gte":3}};
        assert!(matches!(im.try_index(&q).unwrap(), IndexResult::Candidates(_)));
        assert_eq!(im.get_matching(&q).len(), 4);
    }
    /// A freed slot is reused by the next insert; nothing indexed under the
    /// old occupant may resolve to the new one.
    #[test] fn reused_rows_carry_no_stale_entries() {
        let mut im = m();
        im.add(doc!{"_id":"old","email":"old@x","age":1,"content":"zebra crossing","embedding":[1.0,0.0,0.0]});
        im.add(doc!{"_id":"keep","email":"keep@x","age":2,"content":"plain words","embedding":[0.0,1.0,0.0]});
        im.rebuild_vector_indexes();
        let old_row = im.by_id["old"];
        im.remove("old");
        im.add(doc!{"_id":"new","email":"new@x","age":3,"content":"giraffe","embedding":[0.0,0.0,1.0]});
        assert_eq!(im.by_id["new"], old_row, "the freed row is reused");

        assert!(im.get_matching(&doc!{"email":"old@x"}).is_empty());
        assert!(im.get_matching(&doc!{"age":1}).is_empty());
        assert!(im.text_search("content","zebra",5).is_empty());
        assert_eq!(im.text_search("content","giraffe",5)[0].0.get_str("_id").unwrap(), "new");
        let top = im.vector_search("embedding",&[0.0,0.0,1.0],1);
        assert_eq!(top[0].0.get_str("_id").unwrap(), "new");
        assert_eq!(im.vector_data["embedding"].len(), 2);
    }
    #[test] fn postings_demote_and_drop() {
        let mut im = m();
        for id in ["a","b","c"] { im.add(doc!{"_id":id,"age":7}); }
        assert!(matches!(im.regular["age"].values().next(), Some(Postings::Many(s)) if s.len() == 3));
        im.remove("a"); im.remove("b");
        assert!(matches!(im.regular["age"].values().next(), Some(Postings::One(_))));
        im.remove("c");
        assert!(im.regular["age"].is_empty());
    }
    #[test] fn ties_rank_by_id_whatever_the_row_order() {
        let mut im = m();
        // Rows are assigned z, y, x; identical text gives identical scores.
        for id in ["z","y","x","w"] { im.add(doc!{"_id":id,"content":"same words here"}); }
        im.remove("w");
        let got: Vec<String> = im.text_search("content","same",2).iter().map(|(d,_)| d.get_str("_id").unwrap().to_string()).collect();
        assert_eq!(got, ["x","y"]);
    }
    #[test] fn matching_exact() { let mut im=m(); for i in 0..10{im.add(doc!{"_id":i.to_string(),"age":i*10});} assert_eq!(im.get_matching(&doc!{"age":{"$gte":30,"$lte":50}}).len(),3); }
    #[test] fn vec_basic() { let mut im=m(); im.add(doc!{"_id":"near","embedding":[1.0,0.0,0.0]}); im.add(doc!{"_id":"far","embedding":[0.0,0.0,1.0]}); im.add(doc!{"_id":"mid","embedding":[0.7,0.0,0.7]}); im.rebuild_vector_indexes(); let r=im.vector_search("embedding",&[1.0,0.0,0.0],10); assert_eq!(r.len(),3); assert_eq!(r[0].0.get_str("_id").unwrap(),"near"); assert!(r[0].1>=r[1].1); }
    #[test] fn vec_limit() { let mut im=m(); for i in 0..5{im.add(doc!{"_id":i.to_string(),"embedding":[i as f64,0.0,0.0]});} im.rebuild_vector_indexes(); assert_eq!(im.vector_search("embedding",&[0.0,1.0,0.0],2).len(),2); }
    #[test] fn vec_wrong_dim() { let mut im=m(); im.add(doc!{"_id":"good","embedding":[1.0,0.0,0.0]}); im.add(doc!{"_id":"bad","embedding":[1.0,0.0]}); im.rebuild_vector_indexes(); assert_eq!(im.vector_search("embedding",&[1.0,0.0,0.0],10).len(),1); }

    // --- Tests for items #1–#4: incremental updates, normalised scores, filtered search, top-k ---

    #[test]
    fn vec_incremental_add_visible() {
        // After rebuild, new add() calls must be visible in search without
        // requiring another rebuild (item #3).
        let mut im = m();
        im.add(doc!{"_id":"a","embedding":[1.0,0.0,0.0]});
        im.add(doc!{"_id":"b","embedding":[0.0,1.0,0.0]});
        im.rebuild_vector_indexes();
        // Simulate a RAG-style interleaved insert/search workload
        im.add(doc!{"_id":"c","embedding":[0.9,0.1,0.0]});
        let r = im.vector_search("embedding",&[1.0,0.0,0.0],10);
        assert_eq!(r.len(),3);
        let ids: Vec<_> = r.iter().map(|(d,_)| d.get_str("_id").unwrap()).collect();
        assert!(ids.contains(&"c"), "incrementally added doc must be visible in search");
    }

    #[test]
    fn vec_incremental_after_delete_rebuild() {
        // Delete sets stale → next search rebuilds → subsequent adds are incremental again
        let mut im = m();
        im.add(doc!{"_id":"a","embedding":[1.0,0.0,0.0]});
        im.add(doc!{"_id":"b","embedding":[0.0,1.0,0.0]});
        im.rebuild_vector_indexes();
        im.remove("a"); // sets stale
        im.ensure_vectors_fresh(); // rebuilds → stale=false
        im.add(doc!{"_id":"c","embedding":[1.0,0.0,0.0]}); // incremental
        let r = im.vector_search("embedding",&[1.0,0.0,0.0],10);
        assert_eq!(r.len(),2); // b and c (a was deleted)
        let ids: Vec<_> = r.iter().map(|(d,_)| d.get_str("_id").unwrap()).collect();
        assert!(!ids.contains(&"a"));
        assert!(ids.contains(&"c"));
    }

    #[test]
    fn vec_normalised_scores_cosine() {
        // Vectors with different magnitudes but same direction should have
        // cosine similarity 1.0 (item #1: normalise at build time).
        let mut im = m();
        im.add(doc!{"_id":"big","embedding":[3.0,0.0,0.0]});
        im.add(doc!{"_id":"orth","embedding":[0.0,5.0,0.0]});
        im.rebuild_vector_indexes();
        let r = im.vector_search("embedding",&[1.0,0.0,0.0],10);
        assert_eq!(r.len(),2);
        assert!((r[0].1 - 1.0).abs() < 1e-5, "same-direction vector should have cosine=1.0");
        assert_eq!(r[0].0.get_str("_id").unwrap(),"big");
        assert!((r[1].1 - 0.0).abs() < 1e-5, "orthogonal vector should have cosine=0.0");
    }

    #[test]
    fn vec_filtered_scores_only_allowed() {
        // Filtered search must only return allowed docs with correct scores (item #4).
        let mut im = m();
        im.add(doc!{"_id":"a","embedding":[1.0,0.0,0.0]});
        im.add(doc!{"_id":"b","embedding":[0.9,0.1,0.0]});
        im.add(doc!{"_id":"c","embedding":[0.8,0.2,0.0]});
        im.rebuild_vector_indexes();
        let allowed = row_set(&im, &["a", "c"]);
        let r = im.vector_search_filtered("embedding",&[1.0,0.0,0.0],10,&allowed);
        assert_eq!(r.len(),2);
        let ids: Vec<_> = r.iter().map(|(d,_)| d.get_str("_id").unwrap()).collect();
        assert!(ids.contains(&"a"));
        assert!(ids.contains(&"c"));
        assert!(!ids.contains(&"b"), "filtered-out doc must not appear");
        // a is closer to [1,0,0] than c
        assert!(r[0].1 >= r[1].1);
    }

    #[test]
    fn vec_filtered_empty_allowed() {
        let mut im = m();
        im.add(doc!{"_id":"a","embedding":[1.0,0.0,0.0]});
        im.rebuild_vector_indexes();
        let allowed = HashSet::new();
        let r = im.vector_search_filtered("embedding",&[1.0,0.0,0.0],10,&allowed);
        assert!(r.is_empty());
    }

    #[test]
    fn vec_topk_correctness_large() {
        // Verify top-k returns the correct top-k elements in order (item #2).
        let mut im = m();
        for i in 0..200 {
            let f = i as f64 / 200.0;
            im.add(doc!{"_id":i.to_string(),"embedding":[f,1.0-f,0.0]});
        }
        im.rebuild_vector_indexes();
        let r = im.vector_search("embedding",&[1.0,0.0,0.0],5);
        assert_eq!(r.len(),5);
        // Descending order
        for i in 0..4 { assert!(r[i].1 >= r[i+1].1, "scores must be descending"); }
        // Doc 199 has the highest first component (0.995)
        assert_eq!(r[0].0.get_str("_id").unwrap(), "199");
    }

    #[test]
    fn vec_limit_zero() {
        let mut im = m();
        im.add(doc!{"_id":"a","embedding":[1.0,0.0,0.0]});
        im.rebuild_vector_indexes();
        assert!(im.vector_search("embedding",&[1.0,0.0,0.0],0).is_empty());
        let allowed = row_set(&im, &["a"]);
        assert!(im.vector_search_filtered("embedding",&[1.0,0.0,0.0],0,&allowed).is_empty());
    }
}

#[cfg(test)]
mod incremental_vector_tests {
    use super::*;
    use bson::doc;

    fn im() -> IndexManager {
        IndexManager::new(&[], &[("embedding".into(), 3)], &[])
    }

    /// Search results after in-place removal must equal a full rebuild.
    fn assert_matches_rebuild(im: &mut IndexManager, query: &[f32]) {
        let incremental = im.vector_search("embedding", query, 100);
        im.rebuild_vector_indexes();
        let rebuilt = im.vector_search("embedding", query, 100);

        let ids = |r: &Vec<(Document, f32)>| -> Vec<(String, String)> {
            let mut v: Vec<_> = r
                .iter()
                .map(|(d, s)| (d.get_str("_id").unwrap().to_string(), format!("{s:.5}")))
                .collect();
            v.sort();
            v
        };
        assert_eq!(ids(&incremental), ids(&rebuilt));
    }

    #[test]
    fn remove_keeps_ids_and_matrix_in_lockstep() {
        let mut m = im();
        for i in 0..6 {
            let f = i as f64;
            m.add(doc! {"_id": i.to_string(), "embedding": [f, 1.0, 0.0]});
        }
        m.rebuild_vector_indexes();

        // Remove from the middle, the front, and the end.
        m.remove("3");
        m.remove("0");
        m.remove("5");

        let vm = m.vector_data.get("embedding").unwrap();
        assert_eq!(vm.rows.len(), 3);
        assert!(vm.is_consistent());
        let mut got: Vec<_> = vm.rows.iter().map(|&r| m.id_of(r).unwrap()).collect();
        got.sort();
        assert_eq!(got, vec!["1", "2", "4"]);

        assert_matches_rebuild(&mut m, &[1.0, 1.0, 0.0]);
    }

    #[test]
    fn remove_last_remaining_row() {
        let mut m = im();
        m.add(doc! {"_id": "only", "embedding": [1.0, 0.0, 0.0]});
        m.rebuild_vector_indexes();
        m.remove("only");

        let vm = m.vector_data.get("embedding").unwrap();
        assert!(vm.rows.is_empty());
        assert!(vm.is_consistent());
        assert!(m.vector_search("embedding", &[1.0, 0.0, 0.0], 10).is_empty());
    }

    #[test]
    fn interleaved_add_remove_stays_consistent() {
        let mut m = im();
        for i in 0..10 {
            m.add(doc! {"_id": i.to_string(), "embedding": [i as f64, 1.0, 0.0]});
        }
        m.rebuild_vector_indexes();

        for i in 0..10 {
            if i % 2 == 0 {
                m.remove(&i.to_string());
            }
            m.add(doc! {"_id": format!("n{i}"), "embedding": [1.0, i as f64, 0.0]});
        }

        let vm = m.vector_data.get("embedding").unwrap();
        assert!(vm.is_consistent());
        assert_eq!(vm.rows.len(), m.doc_count());
        assert_matches_rebuild(&mut m, &[1.0, 1.0, 0.0]);
    }

    #[test]
    fn update_pattern_remove_then_add() {
        // update_one() is remove() + add(); the row must be replaced, not duplicated.
        let mut m = im();
        m.add(doc! {"_id": "a", "embedding": [1.0, 0.0, 0.0]});
        m.add(doc! {"_id": "b", "embedding": [0.0, 1.0, 0.0]});
        m.rebuild_vector_indexes();

        m.remove("a");
        m.add(doc! {"_id": "a", "embedding": [0.0, 0.0, 1.0]});

        assert_eq!(m.vector_data["embedding"].rows.len(), 2, "row should be replaced, not duplicated");

        let r = m.vector_search("embedding", &[0.0, 0.0, 1.0], 1);
        assert_eq!(r[0].0.get_str("_id").unwrap(), "a");
        assert!((r[0].1 - 1.0).abs() < 1e-5, "must use the updated vector");
    }

    #[test]
    fn removing_doc_with_no_vector_is_harmless() {
        let mut m = im();
        m.add(doc! {"_id": "vec", "embedding": [1.0, 0.0, 0.0]});
        m.add(doc! {"_id": "novec", "other": 1});
        m.add(doc! {"_id": "baddim", "embedding": [1.0, 0.0]});
        m.rebuild_vector_indexes();

        m.remove("novec");
        m.remove("baddim");

        let vm = m.vector_data.get("embedding").unwrap();
        assert_eq!(vm.rows.iter().map(|&r| m.id_of(r).unwrap()).collect::<Vec<_>>(), ["vec"]);
        assert!(vm.is_consistent() && vm.len() == 1);
    }
}


#[cfg(test)]
mod quantized_matrix_tests {
    use super::*;
    use bson::{doc, spec::BinarySubtype, Binary, Bson};

    fn int8(v: &[i8]) -> Bson {
        let mut bytes = vec![crate::vector::DTYPE_INT8, 0];
        bytes.extend(v.iter().map(|&x| x as u8));
        Bson::Binary(Binary { subtype: BinarySubtype::Vector, bytes })
    }

    fn bits(v: &[bool]) -> Bson {
        let mut bytes = vec![crate::vector::DTYPE_PACKED_BIT, ((8 - v.len() % 8) % 8) as u8];
        bytes.extend(v.chunks(8).map(|c| c.iter().enumerate().fold(0u8, |b, (k, &x)| b | ((x as u8) << (7 - k)))));
        Bson::Binary(Binary { subtype: BinarySubtype::Vector, bytes })
    }

    fn as_array(v: impl IntoIterator<Item = f64>) -> Bson { Bson::Array(v.into_iter().map(Bson::Double).collect()) }

    /// A deterministic pseudo-random stream, so failures reproduce.
    fn lcg(seed: &mut u64) -> u64 {
        *seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        *seed >> 33
    }

    fn im(dim: usize) -> IndexManager { IndexManager::new(&[], &[("v".into(), dim)], &[]) }

    fn ranked(im: &IndexManager, q: &[f32], k: usize) -> Vec<(String, f32)> {
        im.vector_search("v", q, k).into_iter().map(|(d, s)| (d.get_str("_id").unwrap().to_string(), s)).collect()
    }

    /// Same documents, same scores.  Compared after grouping equal scores:
    /// quantised scores tie exactly (binary ones are multiples of 2/dim) and
    /// break on `_id`, while the f32 reference carries rounding noise that
    /// can order the same tie differently.
    fn assert_same(a: &[(String, f32)], b: &[(String, f32)]) {
        assert_eq!(a.len(), b.len());
        let canon = |r: &[(String, f32)]| {
            let mut r = r.to_vec();
            // `+ 0.0` folds the -0.0 that rounding a tiny negative gives.
            let key = |s: f32| (s * 1e4).round() + 0.0;
            r.sort_by(|x, y| key(y.1).total_cmp(&key(x.1)).then_with(|| x.0.cmp(&y.0)));
            r
        };
        for ((ia, sa), (ib, sb)) in canon(a).iter().zip(&canon(b)) {
            assert_eq!(ia, ib);
            assert!((sa - sb).abs() < 1e-5, "{ia}: {sa} vs {sb}");
        }
    }

    /// The same int8 vectors stored as INT8 and as number arrays: one matrix
    /// is quantised, the other f32, and every query form must rank and score
    /// them alike.
    fn int8_pair(dim: usize, n: usize) -> (IndexManager, IndexManager) {
        let (mut packed, mut arrays, mut seed) = (im(dim), im(dim), 1u64);
        for i in 0..n {
            let c: Vec<i8> = (0..dim).map(|_| (lcg(&mut seed) % 256) as i32 as i8).collect();
            packed.add(doc! {"_id": format!("{i:03}"), "v": int8(&c)});
            arrays.add(doc! {"_id": format!("{i:03}"), "v": as_array(c.iter().map(|&x| x as f64))});
        }
        packed.rebuild_vector_indexes();
        arrays.rebuild_vector_indexes();
        assert!(matches!(packed.vector_data["v"].data, MatrixData::Int8 { .. }));
        assert!(matches!(arrays.vector_data["v"].data, MatrixData::F32(_)));
        (packed, arrays)
    }

    #[test]
    fn int8_matrix_scores_like_f32() {
        let (packed, arrays) = int8_pair(37, 60);
        let mut seed = 9u64;
        let integer: Vec<f32> = (0..37).map(|_| (lcg(&mut seed) % 256) as f32 - 128.0).collect();
        let float: Vec<f32> = (0..37).map(|_| (lcg(&mut seed) % 1000) as f32 / 500.0 - 1.0).collect();
        for q in [&integer, &float] {
            assert_same(&ranked(&packed, q, 60), &ranked(&arrays, q, 60));
        }
    }

    #[test]
    fn int8_exact_and_float_probes_agree() {
        // An integer query takes the exact path; the same direction scaled
        // to non-integers takes the f32 one.
        let (packed, _) = int8_pair(16, 30);
        let q: Vec<f32> = (0..16).map(|i| i as f32 - 8.0).collect();
        let scaled: Vec<f32> = q.iter().map(|x| x / 127.0).collect();
        assert!(matches!(Probe::new(&packed.vector_data["v"].data, &q, 16), Some(Probe::Int8Exact { .. })));
        assert!(matches!(Probe::new(&packed.vector_data["v"].data, &scaled, 16), Some(Probe::Int8(_))));
        assert_same(&ranked(&packed, &q, 30), &ranked(&packed, &scaled, 30));
    }

    #[test]
    fn zero_int8_vector_scores_zero() {
        let mut m = im(3);
        m.add(doc! {"_id": "z", "v": int8(&[0, 0, 0])});
        m.add(doc! {"_id": "a", "v": int8(&[5, 0, 0])});
        m.rebuild_vector_indexes();
        assert_same(&ranked(&m, &[1.0, 0.0, 0.0], 5), &[("a".into(), 1.0), ("z".into(), 0.0)]);
    }

    /// Widths either side of a 64-bit word boundary, so the padding bits of
    /// the last word are exercised.
    #[test]
    fn bits_matrix_scores_like_plus_minus_one() {
        for dim in [10, 64, 100, 512] {
            let (mut packed, mut arrays, mut seed) = (im(dim), im(dim), dim as u64);
            for i in 0..40 {
                let b: Vec<bool> = (0..dim).map(|_| lcg(&mut seed) & 1 == 1).collect();
                packed.add(doc! {"_id": format!("{i:03}"), "v": bits(&b)});
                arrays.add(doc! {"_id": format!("{i:03}"), "v": as_array(b.iter().map(|&x| if x { 1.0 } else { -1.0 }))});
            }
            packed.rebuild_vector_indexes();
            arrays.rebuild_vector_indexes();
            assert!(matches!(packed.vector_data["v"].data, MatrixData::Bits(_)));
            let signs: Vec<f32> = (0..dim).map(|_| if lcg(&mut seed) & 1 == 1 { 1.0 } else { -1.0 }).collect();
            let float: Vec<f32> = (0..dim).map(|_| (lcg(&mut seed) % 1000) as f32 / 500.0 - 1.0).collect();
            let data = &packed.vector_data["v"].data;
            assert!(matches!(Probe::new(data, &signs, dim), Some(Probe::BitsExact(_))));
            assert!(matches!(Probe::new(data, &float, dim), Some(Probe::BitsTable(_))));
            for q in [&signs, &float] {
                assert_same(&ranked(&packed, q, 40), &ranked(&arrays, q, 40));
            }
        }
    }

    #[test]
    fn wrong_length_query_scores_as_before() {
        // Cut or zero-padded to dim, normalised by the full query's norm --
        // what the f32 matrix's zip always did.
        let (packed, arrays) = int8_pair(8, 10);
        for q in [vec![3.0f32; 5], vec![0.5f32; 11]] {
            assert_same(&ranked(&packed, &q, 10), &ranked(&arrays, &q, 10));
        }
    }

    #[test]
    fn mixed_kinds_widen_to_f32_and_back_on_rebuild() {
        let mut m = im(3);
        m.add(doc! {"_id": "a", "v": int8(&[10, 0, 0])});
        m.add(doc! {"_id": "b", "v": int8(&[0, 10, 0])});
        m.rebuild_vector_indexes();
        assert!(matches!(m.vector_data["v"].data, MatrixData::Int8 { .. }));
        let before = ranked(&m, &[1.0, 0.5, 0.0], 5);

        // An f32 vector arriving incrementally widens the matrix in place.
        m.add(doc! {"_id": "c", "v": [0.0, 0.0, 2.0]});
        assert!(matches!(m.vector_data["v"].data, MatrixData::F32(_)));
        assert!(m.vector_data["v"].is_consistent());
        assert_eq!(ranked(&m, &[0.0, 0.0, 1.0], 1)[0].0, "c");

        // Once it is gone, a rebuild returns the field to int8 and to the
        // same scores.
        m.remove("c");
        assert_same(&ranked(&m, &[1.0, 0.5, 0.0], 5), &before);
        m.rebuild_vector_indexes();
        assert!(matches!(m.vector_data["v"].data, MatrixData::Int8 { .. }));
        assert_same(&ranked(&m, &[1.0, 0.5, 0.0], 5), &before);
    }

    #[test]
    fn emptied_matrix_adopts_the_next_kind() {
        let mut m = im(3);
        m.add(doc! {"_id": "a", "v": [1.0, 0.0, 0.0]});
        m.rebuild_vector_indexes();
        m.remove("a");
        m.add(doc! {"_id": "b", "v": int8(&[1, 2, 3])});
        assert!(matches!(m.vector_data["v"].data, MatrixData::Int8 { .. }));
    }

    #[test]
    fn quantised_swap_remove_matches_rebuild() {
        let mut seed = 3u64;
        let dim = 70;
        for kind in 0..2 {
            let mut m = im(dim);
            let vec_for = |seed: &mut u64| if kind == 0 {
                int8(&(0..dim).map(|_| (lcg(seed) % 256) as i32 as i8).collect::<Vec<_>>())
            } else {
                bits(&(0..dim).map(|_| lcg(seed) & 1 == 1).collect::<Vec<_>>())
            };
            for i in 0..20 { m.add(doc! {"_id": format!("{i:02}"), "v": vec_for(&mut seed)}); }
            m.rebuild_vector_indexes();
            for i in (0..20).step_by(3) {
                m.remove(&format!("{i:02}"));
                m.add(doc! {"_id": format!("n{i:02}"), "v": vec_for(&mut seed)});
            }
            assert!(m.vector_data["v"].is_consistent());
            assert_eq!(m.vector_data["v"].len(), m.doc_count());
            let q: Vec<f32> = (0..dim).map(|_| (lcg(&mut seed) % 1000) as f32 / 500.0 - 1.0).collect();
            let incremental = ranked(&m, &q, 100);
            m.rebuild_vector_indexes();
            let mut a = incremental.clone();
            let mut b = ranked(&m, &q, 100);
            a.sort_by(|x, y| x.0.cmp(&y.0));
            b.sort_by(|x, y| x.0.cmp(&y.0));
            assert_same(&a, &b);
        }
    }

    #[test]
    fn from_parts_rejects_mismatched_data() {
        assert!(VectorMatrix::from_parts(vec![0, 1], MatrixData::Bits(vec![0; 2]), 64).is_some());
        assert!(VectorMatrix::from_parts(vec![0, 1], MatrixData::Bits(vec![0; 3]), 64).is_none());
        let codes = MatrixData::Int8 { codes: vec![0; 6], inv_norm: vec![0.0] };
        assert!(VectorMatrix::from_parts(vec![0, 1], codes, 3).is_none());
    }
}
