//! `rowid_among(rowid, rows)`: whether a rowid is one of the rows a blob names. The blob is a mode
//! byte, [`ALLOW`] or [`DENY`]; a shift byte; then a 64-bit Roaring bitmap in the portable format
//! (`RoaringTreemap::serialize_into`), an id being the 64 bits of a signed one. A rowid is tested
//! by its bits above the shift, its sign kept, so one bitmap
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

/// The 64-bit words a rowid's test is flattened into however few the rows, 32 KiB, and the most
/// it is flattened into however many, 512 KiB.
const FLAT_WORDS: u64 = 4096;
const FLAT_WORDS_MOST: u64 = 65_536;

/// The rows a blob names. Where the bitmap's rows lie within a span of at most [`FLAT_WORDS`]
/// words, or of four words a row and at most [`FLAT_WORDS_MOST`], a test reads one bit of `flat`;
/// else it searches the bitmap.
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
        let mut rest = rest;
        let rows = RoaringTreemap::deserialize_from(&mut rest).map_err(|_| malformed("the rows blob is not a 64-bit Roaring bitmap"))?;
        if !rest.is_empty() {
            return Err(malformed("the rows blob runs on past its bitmap"));
        }
        let (base, mut flat) = (rows.min().unwrap_or(0), Vec::new());
        let words = rows.max().map_or(0, |last| (last - base) / 64 + 1);
        if words <= FLAT_WORDS.max(rows.len().saturating_mul(4).min(FLAT_WORDS_MOST)) {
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

    /// The first rowid of id `id`, and the first past its last; none for an id whose rowids run
    /// to the largest rowid or past it, which no half-open range holds.
    pub fn rowids(&self, id: u64) -> Option<(i64, i64)> {
        let span = 1i64.checked_shl(u32::from(self.shift)).filter(|span| *span > 0)?;
        let start = (id as i64).checked_mul(span)?;
        Some((start, start.checked_add(span)?))
    }

    /// Whether every row is among the blob's: it leaves none out.
    pub fn every(&self) -> bool {
        self.deny && self.rows.is_empty()
    }

    /// How many rows are named, where each id named is one row.
    pub fn rows(&self) -> Option<u64> {
        self.named().filter(|_| self.shift == 0).map(RoaringTreemap::len)
    }

    #[inline]
    pub fn has(&self, rowid: i64) -> bool {
        let row = (rowid >> self.shift) as u64;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_blob_names_its_ids_or_every_id_but_them() {
        let allow = Among::new(&blob(false, 0, [3, 5, 1 << 40])).unwrap();
        assert!(allow.has(3) && allow.has(1 << 40) && !allow.has(4) && !allow.has(-3));
        let deny = Among::new(&blob(true, 0, [3])).unwrap();
        assert!(!deny.has(3) && deny.has(4) && deny.has(-3) && !deny.every());
        assert!(Among::new(&blob(true, 0, [])).unwrap().every());
        assert_eq!(allow.rows(), Some(3));
        assert_eq!(deny.rows(), None);
    }

    /// Ids too far apart to flatten are searched in the bitmap, with the same answers.
    #[test]
    fn ids_far_apart_are_named_as_ids_close_together_are() {
        let ids: Vec<u64> = (0..1000).map(|i| i * 1_000_003).collect();
        let among = Among::new(&blob(false, 0, ids.iter().copied())).unwrap();
        assert!(among.flat.is_empty());
        assert!(ids.iter().all(|id| among.has(*id as i64)) && !among.has(1) && !among.has(999 * 1_000_003 + 1));
    }

    /// A rowid is its id above the shift, its sign kept: a negative rowid is a negative id's row.
    #[test]
    fn a_rowid_is_tested_by_its_bits_above_the_shift() {
        let among = Among::new(&blob(false, 8, [2, (-2i64) as u64])).unwrap();
        assert!(among.has(2 << 8) && among.has(2 << 8 | 255) && !among.has(3 << 8) && !among.has(255));
        assert!(among.has(-2 << 8) && among.has((-2 << 8) + 255) && !among.has(-1));
        assert_eq!(among.rowids(2), Some((512, 768)));
        assert_eq!(among.rowids((-2i64) as u64), Some((-512, -256)));
        assert_eq!(among.rows(), None);
    }

    /// An id whose rows run to the largest rowid has no half-open range of them.
    #[test]
    fn an_id_at_the_end_of_the_rowids_has_no_range() {
        let whole = Among::new(&blob(false, 0, [i64::MAX as u64, u64::MAX])).unwrap();
        assert_eq!(whole.rowids(i64::MAX as u64), None);
        assert_eq!(whole.rowids(u64::MAX), Some((-1, 0)));
        assert!(whole.has(i64::MAX) && whole.has(-1));
        let shifted = Among::new(&blob(false, 8, [(1 << 55) - 1, 1 << 55])).unwrap();
        assert_eq!(shifted.rowids((1 << 55) - 1), None);
        assert_eq!(shifted.rowids(1 << 55), None);
        assert_eq!(shifted.rowids((1 << 55) - 2), Some((i64::MAX - 511, i64::MAX - 255)));
    }

    #[test]
    fn a_blob_that_is_no_bitmap_is_refused() {
        let good = blob(false, 0, [1, 2, 3]);
        assert!(Among::new(&[]).is_err());
        assert!(Among::new(&[0]).is_err());
        assert!(Among::new(&[7, 0, 0, 0, 0, 0, 0, 0, 0, 0]).is_err(), "a mode that is neither");
        assert!(Among::new(&[0, 64, 0, 0, 0, 0, 0, 0, 0, 0]).is_err(), "a shift of the whole rowid");
        assert!(Among::new(&good[..good.len() - 1]).is_err(), "a bitmap cut short");
        assert!(Among::new(&[good.as_slice(), &[0]].concat()).is_err(), "bytes past the bitmap");
        assert!(Among::new(&good).is_ok());
    }
}
