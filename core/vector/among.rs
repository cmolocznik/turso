//! `rowid_among(rowid, rows)`: whether a rowid is one of the rows a blob names. The blob is a mode
//! byte, [`ALLOW`] or [`DENY`]; a shift byte; then a 64-bit Roaring bitmap in the portable format
//! (`RoaringTreemap::serialize_into`). A rowid is tested by its bits above the shift, so one bitmap
//! of entity ids names the rows of every table whose rowids are an entity's id above `shift` bits
//! of the row's own: under `ALLOW` the rows are the bitmap's, under `DENY` every row but the
//! bitmap's. An index method that takes the blob as the rows a query may answer with reads it once
//! a query, as [`Among`].

use crate::types::Value;
use crate::ValueRef;
use crate::vdbe::Register;
use crate::{LimboError, Result};
use roaring::RoaringTreemap;
use std::cell::RefCell;
use std::sync::Arc;

pub const ALLOW: u8 = 0;
pub const DENY: u8 = 1;

/// The most 64-bit words a rowid's test is flattened into, however few the rows: 32 KiB.
const FLAT_WORDS: u64 = 4096;

/// The rows a blob names. Where the bitmap's rows lie within a span of at most [`FLAT_WORDS`]
/// words, or four words a row, a test reads one bit of `flat`; else it searches the bitmap.
#[derive(Debug)]
pub struct Among {
    deny: bool,
    shift: u8,
    rows: RoaringTreemap,
    base: u64,
    flat: Vec<u64>,
}

impl Among {
    pub fn new(blob: &[u8]) -> Result<Self> {
        let malformed = |what: &str| LimboError::ConversionError(format!("rowid_among: {what}"));
        let [mode, shift, rest @ ..] = blob else {
            return Err(malformed("the rows blob is shorter than its mode and shift"));
        };
        if *shift >= 64 {
            return Err(malformed("the rows blob's shift is 64 bits or more"));
        }
        let deny = match *mode {
            ALLOW => false,
            DENY => true,
            _ => return Err(malformed("the rows blob's mode is neither allow nor deny")),
        };
        let rows = RoaringTreemap::deserialize_from(rest).map_err(|_| malformed("the rows blob is not a 64-bit Roaring bitmap"))?;
        let (base, mut flat) = (rows.min().unwrap_or(0), Vec::new());
        let words = rows.max().map_or(0, |last| (last - base) / 64 + 1);
        if words <= FLAT_WORDS.max(rows.len().saturating_mul(4)) {
            flat.resize(words as usize, 0u64);
            for row in &rows {
                let at = row - base;
                flat[(at / 64) as usize] |= 1 << (at % 64);
            }
        }
        Ok(Self { deny, shift: *shift, rows, base, flat })
    }

    /// The ids named, where the blob names them; none where it names the ones left out.
    pub fn named(&self) -> Option<&RoaringTreemap> {
        (!self.deny).then_some(&self.rows)
    }

    /// The first rowid of id `id`, and the first past its last.
    pub fn rowids(&self, id: u64) -> (i64, i64) {
        ((id << self.shift) as i64, ((id + 1) << self.shift) as i64)
    }

    /// How many rows are named, where each id named is one row.
    pub fn rows(&self) -> Option<u64> {
        self.named().filter(|_| self.shift == 0).map(RoaringTreemap::len)
    }

    #[inline]
    pub fn has(&self, rowid: i64) -> bool {
        let row = rowid as u64 >> self.shift;
        let listed = match self.flat.is_empty() {
            true => self.rows.contains(row),
            false => row.checked_sub(self.base).and_then(|at| self.flat.get((at / 64) as usize).map(|word| word >> (at % 64) & 1 == 1)).unwrap_or(false),
        };
        listed != self.deny
    }
}

/// The blob that names `ids`, or with `deny` every id but them, for rowids that are an id above
/// `shift` bits.
pub fn blob(deny: bool, shift: u8, ids: impl IntoIterator<Item = u64>) -> Vec<u8> {
    let ids: RoaringTreemap = ids.into_iter().collect();
    let mut blob = Vec::with_capacity(2 + ids.serialized_size());
    blob.extend_from_slice(&[if deny { DENY } else { ALLOW }, shift]);
    ids.serialize_into(&mut blob).expect("a vector takes every write");
    blob
}

thread_local! {
    /// The blob the scalar last read on this thread and what it named: a statement tests every row
    /// against one blob.
    static LAST: RefCell<Option<(Vec<u8>, Arc<Among>)>> = const { RefCell::new(None) };
}

/// The scalar: NULL for a NULL rowid or NULL rows, else 1 or 0.
pub fn rowid_among(args: &[Register]) -> Result<Value> {
    let [rowid, rows] = args else {
        return Err(LimboError::ConversionError("rowid_among requires exactly two arguments".to_string()));
    };
    let rowid = match rowid.get_value().as_ref() {
        ValueRef::Null => return Ok(Value::Null),
        value => value.as_int().ok_or_else(|| LimboError::ConversionError("rowid_among: the rowid must be an integer".to_string()))?,
    };
    let blob = match rows.get_value().as_ref() {
        ValueRef::Null => return Ok(Value::Null),
        ValueRef::Blob(blob) => blob,
        _ => return Err(LimboError::ConversionError("rowid_among: the rows must be a blob".to_string())),
    };
    let among = LAST.with_borrow_mut(|last| match last {
        Some((held, among)) if held.as_slice() == blob => Ok::<_, LimboError>(among.clone()),
        _ => {
            let among = Arc::new(Among::new(blob)?);
            *last = Some((blob.to_vec(), among.clone()));
            Ok(among)
        }
    })?;
    Ok(Value::from_i64(among.has(rowid) as i64))
}
