//! The best hits of a query that is a sum of terms.
//!
//! Such a query names terms, each of which scores a document that holds it by BM25; some may
//! be required, and a gate (a phrase) may admit documents without scoring them. A document's
//! score is the f32 sum of its terms' scores in the order the query wrote them, whichever
//! search finds it and however the index is laid out.
//!
//! tantivy's own pruning is not used. It skips a block of postings by the block's stored
//! maximum, one `(fieldnorm_id, term_freq)` pair chosen when the segment was written, under
//! the segment's own average length. A query that scores under another average (the index's
//! `length_scale`, a filter's admitted set) can score another document of the block higher,
//! so the stored pair's score is no bound and documents that belong in the answer are skipped.
//!
//! Here every bound holds under any statistics:
//!
//! - A term's bound is its weight: a term frequency's factor is below 1 at every length.
//! - A block's bound comes from its stored pair. Let `M` be the pair's factor under the
//!   segment's average, `K = 1/M - 1`, `a` the factor's constant part and `c` the query's
//!   average over the segment's. Every document of the block has, under the segment's
//!   average, a length part of at least `tf * K`; under the query's that part is divided by
//!   `c`, so its factor is at most `1 / (1 + K/c)` where `c >= 1`, and where `c < 1` at most
//!   `M` (`K <= a`) or `1 / (1 + K/c + a(1 - 1/c))`.
//!
//! The search is MaxScore: the terms whose bounds together cannot reach the lowest kept score
//! are only looked up for documents the other terms name, and a looked-up term's block bound
//! stands in for its weight while the document is inside the block it has open. A document
//! is passed over only where its bound is strictly below the lowest kept score, so one tied
//! with it is always scored, and the tie is cut by the hit's own order.

use super::{ScoredHit, TieKeys};
use crate::{LimboError, Result};
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use tantivy::fastfield::Column;
use tantivy::fieldnorm::FieldNormReader;
use tantivy::postings::BlockSegmentPostings;
use tantivy::query::{Bm25StatisticsProvider, Bm25Weight, EnableScoring, Query, Weight};
use tantivy::schema::{Field, IndexRecordOption};
use tantivy::{DocId, DocSet, Searcher, SegmentReader, Term, TERMINATED};

/// What a bound is raised by, to stand above the f32 rounding of a score it bounds: of the
/// pair's stored factor, of each term's score, and of their sum (a part in 2^24 a term, so
/// well over a thousand terms).
const MARGIN: f64 = 1.0 + 1e-4;

/// A term frequency no document has, at which a factor is 1 in f32 whatever the length part:
/// the score it gives is the weight itself.
const SATURATED: u32 = 1_000_000_000;

/// One term of the sum.
pub(super) struct Clause {
    pub(super) term: Term,
    /// Whether a document must hold it.
    pub(super) required: bool,
}

/// A query as a sum of terms, in the order their scores are added.
pub(super) struct Sum {
    pub(super) clauses: Vec<Clause>,
    /// A query a document must also match, which scores nothing.
    pub(super) gate: Option<Box<dyn Query>>,
}

impl Sum {
    /// The terms, each once.
    pub(super) fn terms(&self) -> Vec<Term> {
        let mut terms: Vec<Term> = Vec::with_capacity(self.clauses.len());
        for clause in &self.clauses {
            if !terms.contains(&clause.term) {
                terms.push(clause.term.clone());
            }
        }
        terms
    }
}

/// One segment as a search reads it.
pub(super) struct Segment<'a> {
    pub(super) ord: u32,
    pub(super) reader: &'a SegmentReader,
    pub(super) rowids: &'a Column<i64>,
    pub(super) keys: &'a TieKeys,
    /// The only documents to consider, ascending, where the caller knows them to be few.
    pub(super) named: Option<&'a [DocId]>,
}

/// A distinct term of the sum under the query's statistics.
struct Scored {
    term: Term,
    /// Where its score stands in the sum, once for each time the query wrote it.
    places: Vec<usize>,
    required: bool,
    weight: Bm25Weight,
    /// The most one writing of it scores: its weight.
    top: f64,
    /// The constant part of a factor's length term.
    constant: f64,
    /// The query's average length of its field; 0 where there is none.
    average: f64,
}

/// A term's postings in one segment, at one document.
struct List<'a> {
    of: &'a Scored,
    postings: BlockSegmentPostings,
    at: usize,
    norms: FieldNormReader,
    /// The segment's own weight, the scale it scores at, and the query's average over the
    /// segment's; none where an average is missing, and the term's bound stands for a block's.
    own: Option<(Bm25Weight, f64, f64)>,
    /// The open block's last document and its bound, once worked out.
    block: Option<(DocId, f64)>,
}

impl List<'_> {
    fn doc(&self) -> DocId {
        self.postings
            .docs()
            .get(self.at)
            .copied()
            .unwrap_or(TERMINATED)
    }

    fn advance(&mut self) {
        self.at += 1;
        if self.at >= self.postings.docs().len() && !self.postings.docs().is_empty() {
            self.postings.advance();
            self.at = 0;
            self.block = None;
        }
    }

    /// Move to the first document at or after `target`.
    fn seek(&mut self, target: DocId) {
        if self.doc() >= target {
            return;
        }
        let last = self.postings.docs().last().copied().unwrap_or(TERMINATED);
        if target <= last {
            let ahead = &self.postings.docs()[self.at..];
            self.at += ahead.partition_point(|&doc| doc < target);
            return;
        }
        self.at = self.postings.seek(target);
        self.block = None;
    }

    /// The score of one writing of the term for the document the list is at.
    fn score(&self) -> f32 {
        let doc = self.postings.doc(self.at);
        self.of
            .weight
            .score(self.norms.fieldnorm_id(doc), self.postings.freq(self.at))
    }

    /// The most every writing of the term can add for `doc`: nothing where the list is
    /// already past it, the open block's bound while `doc` is inside the block, the term's
    /// own otherwise.
    fn bound(&mut self, doc: DocId) -> f64 {
        let times = self.of.places.len() as f64;
        if self.doc() > doc {
            return 0.0;
        }
        let (last, bound) = match self.block {
            Some(block) => block,
            None => {
                let last = self.postings.docs().last().copied().unwrap_or(TERMINATED);
                let block = (last, self.block_bound());
                self.block = Some(block);
                block
            }
        };
        if doc <= last {
            bound * times
        } else {
            self.of.top * times
        }
    }

    /// A bound on one writing's score for every document of the open block, under the
    /// query's statistics, from the block's stored maximum under the segment's.
    fn block_bound(&mut self) -> f64 {
        let Some((own, scale, c)) = &self.own else {
            return self.of.top;
        };
        // Only ever asked with the segment's weight: the postings keep the first answer.
        let stored = f64::from(self.postings.block_max_score(&self.norms, own)) / scale;
        if !(stored.is_finite() && stored > 0.0) {
            return self.of.top;
        }
        let stored = (stored * MARGIN).min(1.0);
        let k = 1.0 / stored - 1.0;
        let a = self.of.constant;
        let factor = if *c >= 1.0 {
            1.0 / (1.0 + k / c)
        } else if k <= a {
            stored
        } else {
            1.0 / (1.0 + k / c + a * (1.0 - 1.0 / c))
        };
        (self.of.top * factor * MARGIN).min(self.of.top)
    }
}

/// The hits kept: the best `limit` in a min-heap, or every one where no limit cuts them.
struct Best {
    limit: usize,
    heap: BinaryHeap<Reverse<ScoredHit>>,
    all: Vec<ScoredHit>,
}

impl Best {
    /// The score a document must reach to be kept; none while fewer than the limit are.
    fn floor(&self) -> Option<f64> {
        if self.heap.len() < self.limit {
            return None;
        }
        self.heap.peek().map(|lowest| f64::from(lowest.0.score))
    }

    fn take(&mut self, hit: ScoredHit) {
        if self.limit == usize::MAX {
            self.all.push(hit);
        } else if self.heap.len() < self.limit {
            self.heap.push(Reverse(hit));
        } else if self.heap.peek().is_some_and(|lowest| hit > lowest.0) {
            self.heap.push(Reverse(hit));
            self.heap.pop();
        }
    }
}

/// A sum's search over an index's segments, one at a time.
pub(super) struct Search {
    scored: Vec<Scored>,
    /// How many scores a document's sum has places for.
    places: usize,
    gate: Option<Box<dyn Weight>>,
    best: Best,
}

fn failed(what: &str, error: impl std::fmt::Display) -> LimboError {
    LimboError::InternalError(format!("FTS {what}: {error}"))
}

/// The average length of `field` under `statistics`, as tantivy's weight takes it.
fn average(statistics: &dyn Bm25StatisticsProvider, field: Field) -> Result<f32> {
    let tokens = statistics
        .total_num_tokens(field)
        .map_err(|e| failed("statistics", e))?;
    let documents = statistics
        .total_num_docs()
        .map_err(|e| failed("statistics", e))?;
    Ok(tokens as f32 / documents as f32)
}

impl Search {
    /// A search for the best `limit` hits of `sum` under `statistics`; every hit where
    /// `limit` is `usize::MAX`.
    pub(super) fn new(
        sum: &Sum,
        statistics: &dyn Bm25StatisticsProvider,
        searcher: &Searcher,
        limit: usize,
    ) -> Result<Self> {
        let mut scored: Vec<Scored> = Vec::with_capacity(sum.clauses.len());
        for (place, clause) in sum.clauses.iter().enumerate() {
            if let Some(known) = scored.iter_mut().find(|known| known.term == clause.term) {
                known.places.push(place);
                known.required |= clause.required;
                continue;
            }
            let weight = Bm25Weight::for_terms(statistics, std::slice::from_ref(&clause.term))
                .map_err(|e| failed("term weight", e))?;
            let top = f64::from(weight.score(0, SATURATED));
            // A factor is tf / (tf + length part), and at no length the part is its constant.
            let one = f64::from(weight.score(0, 1));
            let constant = if one > 0.0 { top / one - 1.0 } else { 0.0 };
            let average = f64::from(average(statistics, clause.term.field())?);
            scored.push(Scored {
                term: clause.term.clone(),
                places: vec![place],
                required: clause.required,
                weight,
                top,
                constant,
                average: if average.is_finite() { average } else { 0.0 },
            });
        }
        let gate = match &sum.gate {
            Some(gate) => Some(
                gate.weight(EnableScoring::disabled_from_searcher(searcher))
                    .map_err(|e| failed("gate weight", e))?,
            ),
            None => None,
        };
        Ok(Self {
            scored,
            places: sum.clauses.len(),
            gate,
            best: Best {
                limit,
                heap: BinaryHeap::new(),
                all: Vec::new(),
            },
        })
    }

    /// The lists of the sum's terms in `reader`; none where a required term is in no
    /// document of it.
    fn lists<'a>(scored: &'a [Scored], reader: &SegmentReader) -> Result<Option<Vec<List<'a>>>> {
        let mut lists = Vec::with_capacity(scored.len());
        for of in scored {
            let field = of.term.field();
            let inverted = reader
                .inverted_index(field)
                .map_err(|e| failed("postings", e))?;
            let postings = inverted
                .read_block_postings(&of.term, IndexRecordOption::WithFreqs)
                .map_err(|e| failed("postings", e))?;
            let Some(postings) = postings else {
                if of.required {
                    return Ok(None);
                }
                continue;
            };
            let stored = reader
                .fieldnorms_readers()
                .get_field(field)
                .map_err(|e| failed("field norms", e))?;
            // The segment's average as its writer took it; a field without norms was written
            // with no block maxima, and its blocks are bounded by the term.
            let own = stored.as_ref().and_then(|norms| {
                let average = inverted.total_num_tokens() as f32 / norms.num_docs() as f32;
                let usable = average.is_finite() && average > 0.0 && of.average > 0.0;
                usable.then(|| {
                    let own = Bm25Weight::for_one_term_without_explain(0, 1, average);
                    let scale = f64::from(own.score(0, SATURATED));
                    (own, scale, of.average / f64::from(average))
                })
            });
            lists.push(List {
                of,
                postings,
                at: 0,
                norms: stored.unwrap_or_else(|| FieldNormReader::constant(reader.max_doc(), 1)),
                own,
                block: None,
            });
        }
        Ok(Some(lists))
    }

    /// Search one segment, keeping the documents `admits` lets through.
    pub(super) fn segment(
        &mut self,
        segment: &Segment<'_>,
        admits: &dyn Fn(DocId) -> bool,
    ) -> Result<()> {
        let Some(mut lists) = Self::lists(&self.scored, segment.reader)? else {
            return Ok(());
        };
        let mut gate = match &self.gate {
            Some(gate) => Some(
                gate.scorer(segment.reader, 1.0)
                    .map_err(|e| failed("gate", e))?,
            ),
            None => None,
        };
        // The lists by what they can add, least first: those looked up, last to first.
        lists.sort_by(|a, b| {
            let (a, b) = (
                a.of.top * a.of.places.len() as f64,
                b.of.top * b.of.places.len() as f64,
            );
            a.total_cmp(&b)
        });
        let required: Vec<usize> = (0..lists.len()).filter(|&i| lists[i].of.required).collect();
        let mut walk = Walk {
            lists,
            parts: vec![None; self.places],
            left: Vec::new(),
            essential: 0,
        };
        let best = &mut self.best;
        // Where the documents to score come from: the caller's names; else the required
        // lists, a document every one of them holds; else the gate's; else the walked lists.
        // From any but the last, every other list is only looked up.
        let driven = segment.named.is_some() || !required.is_empty() || gate.is_some();
        // A document that holds no term is a hit only where something else admits it.
        let any = required.is_empty() && gate.is_none();
        let mut from = 0;
        let mut named = segment.named.map(|named| named.iter().copied());
        loop {
            let next = match (&mut named, required.is_empty(), &mut gate) {
                (Some(named), _, _) => named.next(),
                (None, false, _) => walk.all_of(&required, from),
                (None, true, Some(gate)) => {
                    if gate.doc() < from {
                        gate.seek(from);
                    }
                    (gate.doc() != TERMINATED).then(|| gate.doc())
                }
                (None, true, None) => {
                    walk.settle(best.floor());
                    walk.first()
                }
            };
            let Some(doc) = next else {
                break;
            };
            from = doc.saturating_add(1);
            let gated = match &mut gate {
                Some(gate) => {
                    if gate.doc() < doc {
                        gate.seek(doc);
                    }
                    gate.doc() == doc
                }
                None => true,
            };
            let held = gated
                && admits(doc)
                && walk.scores(
                    doc,
                    best.floor(),
                    driven.then_some(required.as_slice()),
                    any,
                );
            if held {
                let score = walk
                    .parts
                    .iter()
                    .flatten()
                    .fold(0.0f32, |sum, part| sum + part);
                best.take(ScoredHit {
                    score,
                    key: segment.keys.key(doc),
                    rowid: segment.rowids.first(doc),
                    segment_ord: segment.ord,
                    doc,
                });
            }
            walk.pass(doc, driven);
        }
        Ok(())
    }

    /// The hits kept, the best first.
    pub(super) fn finish(self) -> Vec<ScoredHit> {
        let mut kept = self.best.all;
        kept.extend(self.best.heap.into_iter().map(|hit| hit.0));
        kept.sort_by(|a, b| b.cmp(a));
        kept
    }
}

/// One segment's lists as a search walks them, least bound first.
struct Walk<'a> {
    lists: Vec<List<'a>>,
    /// The scores of the document in hand, by their places in the sum.
    parts: Vec<Option<f32>>,
    /// For the document in hand, what the looked-up lists up to and with each one can still
    /// add together.
    left: Vec<f64>,
    /// The lists from here on are walked; those before are only looked up.
    essential: usize,
}

impl Walk<'_> {
    /// Leave to be looked up every list that, with those before it, cannot reach `floor`.
    fn settle(&mut self, floor: Option<f64>) {
        let Some(floor) = floor else {
            return;
        };
        let mut sum: f64 = self.lists[..self.essential]
            .iter()
            .map(|list| list.of.top * list.of.places.len() as f64)
            .sum();
        while self.essential < self.lists.len() {
            let list = &self.lists[self.essential];
            sum += list.of.top * list.of.places.len() as f64;
            // Only a sum known to be below the floor: one that is no number is not.
            if (sum * MARGIN).partial_cmp(&floor) != Some(std::cmp::Ordering::Less) {
                break;
            }
            self.essential += 1;
        }
    }

    /// The lowest document a walked list is at.
    fn first(&self) -> Option<DocId> {
        let doc = self.lists[self.essential..]
            .iter()
            .map(List::doc)
            .min()
            .unwrap_or(TERMINATED);
        (doc != TERMINATED).then_some(doc)
    }

    /// The first document at or after `from` that every one of the lists `required` holds.
    fn all_of(&mut self, required: &[usize], from: DocId) -> Option<DocId> {
        let mut doc = from;
        loop {
            let mut moved = false;
            for &list in required {
                let list = &mut self.lists[list];
                list.seek(doc);
                if list.doc() == TERMINATED {
                    return None;
                }
                if list.doc() > doc {
                    doc = list.doc();
                    moved = true;
                }
            }
            if !moved {
                return Some(doc);
            }
        }
    }

    /// Set a list's score for the document it is at, at each of its places.
    fn part(parts: &mut [Option<f32>], list: &List<'_>) -> f64 {
        let score = list.score();
        for &place in &list.of.places {
            parts[place] = Some(score);
        }
        f64::from(score) * list.of.places.len() as f64
    }

    /// Work out `doc`'s scores into `parts`. Whether it is a hit to offer: it holds every
    /// required term, a term at all where `any` asks for one, and its bound is not below
    /// `floor`. `driven` is the lists every document must hold where the documents do not
    /// come from the walked lists, and none where they do.
    fn scores(
        &mut self,
        doc: DocId,
        floor: Option<f64>,
        driven: Option<&[usize]>,
        any: bool,
    ) -> bool {
        self.parts.fill(None);
        let mut known = 0.0f64;
        let mut some = false;
        // The lists whose scores are known without a look: the walked ones the document is
        // in, or the required ones.
        let looked = match driven {
            Some(required) => {
                for &at in required {
                    let list = &mut self.lists[at];
                    list.seek(doc);
                    if list.doc() != doc {
                        return false;
                    }
                    known += Self::part(&mut self.parts, list);
                    some = true;
                }
                self.lists.len()
            }
            None => {
                for list in &self.lists[self.essential..] {
                    if list.doc() == doc {
                        known += Self::part(&mut self.parts, list);
                        some = true;
                    }
                }
                self.essential
            }
        };
        // The rest, the most promising first, while the document can still reach the floor.
        // With no floor every one is looked up, and no bound is worked out.
        self.left.clear();
        if floor.is_some() {
            let mut sum = 0.0f64;
            for list in &mut self.lists[..looked] {
                if !list.of.required {
                    sum += list.bound(doc);
                }
                self.left.push(sum);
            }
        }
        for at in (0..looked).rev() {
            if self.lists[at].of.required {
                continue;
            }
            if floor.is_some_and(|floor| (known + self.left[at]) * MARGIN < floor) {
                return false;
            }
            let list = &mut self.lists[at];
            list.seek(doc);
            if list.doc() == doc {
                known += Self::part(&mut self.parts, list);
                some = true;
            }
        }
        // A score that is no number is below nothing: its hit is offered, as a pruned search
        // of tantivy's would report it.
        (some || !any) && !floor.is_some_and(|floor| known * MARGIN < floor)
    }

    /// Move every walked list off `doc`.
    fn pass(&mut self, doc: DocId, driven: bool) {
        if driven {
            return;
        }
        for list in &mut self.lists[self.essential..] {
            if list.doc() == doc {
                list.advance();
            }
        }
    }
}
