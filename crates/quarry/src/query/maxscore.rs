//! Lexical retrieval with MaxScore and block-max pruning: the exact lexical list, read in
//! rounds that skip whatever provably cannot change it (docs/ranking.md#lexical-retrieval).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use futures::future::try_join_all;

use crate::errors::{QuarryError, Result};
use crate::formats::lexical::postings::{BlockedListHead, PostingArrays};
use crate::query::lexical::{score_documents, LexicalScore, PlannedTerm, PostingSlices};
use crate::query::posting_ranges::{get_block_range, get_lower_bound, get_unit_range, list_overlapping_blocks, UnitRange, BLOCK_GAP_BYTES};
use crate::query::segment_state::SegmentState;
use crate::schema::index_schema::{IndexSchema, Unit};

/// A segment with more planned terms than this scores exhaustively
/// (docs/ranking.md#arithmetic). The cap is per segment because a unit's score and bound
/// sum only its own segment's terms, and the rounding margin covers one such sum.
pub const MAX_SKIPPING_TERMS: usize = 4000;

/// A list that round 2 needs at least this share of the blocks of is read whole instead:
/// one read costs about the same, and caching the whole list lets later queries skip
/// pruning for it.
const WHOLE_LIST_SHARE: f64 = 0.5;

/// A bound b is "safely below" θ when b x (1 + 2^-40) < θ.
const SAFETY_FACTOR: f64 = 1.0 + 9.094947017729282e-13;

#[inline]
fn is_safely_below(bound: f64, theta: f64) -> bool {
   bound * SAFETY_FACTOR < theta
}

struct TermState<'a> {
   term: &'a PlannedTerm,
   ub: f64,

   /// The whole list, when it was read whole.
   complete: Option<Arc<PostingArrays>>,

   /// The skip table of a list read block by block.
   head: Option<Arc<BlockedListHead>>,
   blocks: BTreeMap<usize, Arc<PostingArrays>>,

   /// Flags, by unit ordinal, of the units a non-essential term applies to.
   only_units: Option<Arc<Vec<u8>>>,
}

/// A list depth that keeps every match: nothing can be pruned, so every list is read whole
/// and scored in one pass.
pub const EVERY_MATCH: usize = usize::MAX;

pub struct LexicalContext<'a> {
   pub terms: &'a [PlannedTerm],
   pub segments: &'a [Arc<SegmentState>],
   pub schema: &'a IndexSchema,
   pub depth: usize,

   /// Per segment, the only documents the list may hold, when a word list limits them.
   pub only: Option<&'a [HashSet<u32>]>,
}

impl LexicalContext<'_> {
   /// Whether the list may hold a document: eligible for a word list, and among the
   /// documents the list is limited to.
   fn is_eligible(&self, score: &LexicalScore) -> bool {
      self.only.is_none_or(|only| only[score.segment_index].contains(&score.ordinal))
         && self.segments[score.segment_index].is_word_eligible(score.ordinal)
   }
}

/// The postings applied so far for one term: a shared list when nothing needs copying.
enum AppliedPostings {
   Shared(Arc<PostingArrays>),
   Owned { ordinals: Vec<u32>, impacts: Vec<u8> },
}

impl AppliedPostings {
   fn as_slices(&self) -> PostingSlices<'_> {
      match self {
         AppliedPostings::Shared(postings) => PostingSlices::from(postings.as_ref()),
         AppliedPostings::Owned { ordinals, impacts } => PostingSlices { ordinals, impacts },
      }
   }
}

/// Gather the postings applied so far for one term: the whole list, or the fetched blocks
/// in order, filtered to `only_units` for a non-essential term.
fn get_applied_postings(state: &TermState<'_>) -> AppliedPostings {
   if state.only_units.is_none() {
      if let Some(complete) = &state.complete {
         return AppliedPostings::Shared(complete.clone());
      }

      if state.blocks.len() == 1 {
         if let Some(block) = state.blocks.values().next() {
            return AppliedPostings::Shared(block.clone());
         }
      }
   }

   let sources: Vec<&PostingArrays> = match &state.complete {
      Some(complete) => vec![complete.as_ref()],
      None => state.blocks.values().map(|block| block.as_ref()).collect(),
   };

   let total = sources.iter().map(|source| source.len()).sum();

   let mut ordinals: Vec<u32> = Vec::with_capacity(total);
   let mut impacts: Vec<u8> = Vec::with_capacity(total);

   for source in sources {
      let source_ordinals = source.ordinals();
      let source_impacts = source.impacts();

      match &state.only_units {
         Some(flags) => {
            for (&ordinal, &impact) in source_ordinals.iter().zip(source_impacts) {
               if flags.get(ordinal as usize) == Some(&1) {
                  ordinals.push(ordinal);
                  impacts.push(impact);
               }
            }
         }
         None => {
            ordinals.extend_from_slice(source_ordinals);
            impacts.extend_from_slice(source_impacts);
         }
      }
   }

   AppliedPostings::Owned { ordinals, impacts }
}

/// Flag the units of every candidate in one segment: the candidates themselves, or all
/// their children.
fn get_candidate_units(term: &PlannedTerm, segment: &SegmentState, candidates: &[&LexicalScore]) -> Vec<u8> {
   let doc_count = segment.reader.entry.doc_count;

   let size =
      if term.unit == Unit::Child && doc_count > 0 { segment.get_child_range(doc_count - 1).end as usize } else { doc_count as usize };

   let mut flags = vec![0u8; size];

   for candidate in candidates {
      let range = get_unit_range(term, candidate.ordinal);

      if range.last >= range.first {
         let end = ((range.last + 1) as usize).min(size);
         let start = (range.first as usize).min(end);

         flags[start..end].fill(1);
      }
   }

   flags
}

fn score_applied(states: &[TermState<'_>], context: &LexicalContext<'_>) -> Vec<LexicalScore> {
   let applied: Vec<AppliedPostings> = states.iter().map(get_applied_postings).collect();
   let postings: Vec<PostingSlices<'_>> = applied.iter().map(AppliedPostings::as_slices).collect();

   score_documents(context.terms, &postings, context.segments, context.schema)
}

/// Eligible documents in lexical-list order without sorting every score: a heap pops the
/// best remaining score, and only popped documents are checked for eligibility, so a
/// query that needs the top `depth` checks and orders little more than that.
struct EligibleQueue<'a> {
   heap: Vec<LexicalScore>,
   ord_bases: Vec<u64>,
   context: &'a LexicalContext<'a>,
   size: usize,
}

impl<'a> EligibleQueue<'a> {
   fn new(mut scores: Vec<LexicalScore>, context: &'a LexicalContext<'a>) -> EligibleQueue<'a> {
      // Documents a worker already knows are ineligible never enter the heap, so a warm
      // query pops only the documents it may still return.
      scores.retain(|score| !context.segments[score.segment_index].is_known_ineligible(score.ordinal));

      let size = scores.len();

      let mut queue = EligibleQueue {
         heap: scores,
         ord_bases: context.segments.iter().map(|segment| segment.reader.entry.ord_base as u64).collect(),
         context,
         size,
      };

      for i in (0..(size >> 1)).rev() {
         queue.sift_down(i);
      }

      queue
   }

   /// Pop the next eligible document, or `None` when none remain.
   fn next(&mut self) -> Option<LexicalScore> {
      while self.size > 0 {
         let top = self.heap[0];

         self.size -= 1;
         self.heap[0] = self.heap[self.size];
         self.sift_down(0);

         if self.context.is_eligible(&top) {
            return Some(top);
         }
      }

      None
   }

   /// Pop up to `count` eligible documents, in order.
   fn take(&mut self, count: usize) -> Vec<LexicalScore> {
      let mut taken = Vec::with_capacity(count.min(self.size));

      while taken.len() < count {
         let Some(next) = self.next() else {
            break;
         };

         taken.push(next);
      }

      taken
   }

   #[inline]
   fn is_better(&self, a: &LexicalScore, b: &LexicalScore) -> bool {
      if a.score != b.score {
         return a.score > b.score;
      }

      self.ord_bases[a.segment_index] + (a.ordinal as u64) < self.ord_bases[b.segment_index] + (b.ordinal as u64)
   }

   fn sift_down(&mut self, start: usize) {
      let mut parent = start;

      loop {
         let left = (2 * parent) + 1;
         let right = left + 1;

         let mut best = parent;

         if left < self.size && self.is_better(&self.heap[left], &self.heap[best]) {
            best = left;
         }
         if right < self.size && self.is_better(&self.heap[right], &self.heap[best]) {
            best = right;
         }
         if best == parent {
            return;
         }

         self.heap.swap(parent, best);
         parent = best;
      }
   }
}

fn get_theta(sorted: &[LexicalScore], depth: usize) -> f64 {
   if depth > 0 && sorted.len() >= depth {
      return sorted[depth - 1].score;
   }

   0.0
}

/// Get how much the breadth bonus can multiply a term's contribution: up to 1 + cap for a
/// child-unit term, whose best child the bonus multiplies, and 1 for a document-unit term.
fn get_bonus_factor(term: &PlannedTerm, schema: &IndexSchema) -> f64 {
   if term.unit == Unit::Child {
      return 1.0 + schema.collapse.breadth_bonus.cap;
   }

   1.0
}

/// Flag the segments whose plans have too many terms to skip safely.
fn list_exhaustive_segments(context: &LexicalContext<'_>) -> Vec<bool> {
   if context.depth == EVERY_MATCH {
      return vec![true; context.segments.len()];
   }

   let mut counts = vec![0usize; context.segments.len()];

   for term in context.terms {
      counts[term.segment_index] += 1;
   }

   counts.into_iter().map(|count| count > MAX_SKIPPING_TERMS).collect()
}

/// Round 1: read whole every list that is short enough, or in a segment scored
/// exhaustively, and the head of every other.
async fn read_round_one<'a>(context: &LexicalContext<'a>, exhaustive: &[bool]) -> Result<Vec<TermState<'a>>> {
   let schema = context.schema;

   try_join_all(context.terms.iter().map(|term| async move {
      let reader = &term.segment.reader;
      let ub = (get_bonus_factor(term, schema) * term.weight * term.entry.max_impact as f64) / reader.entry.impact_scale;
      let cached = reader.get_cached_posting_list(&term.entry);

      let mut state = TermState { term, ub, complete: None, head: None, blocks: BTreeMap::new(), only_units: None };

      // A list already in memory costs nothing to use whole, so warm queries skip the
      // pruning work entirely.
      if let Some(cached) = cached {
         state.complete = Some(cached);
      } else if exhaustive[term.segment_index] || reader.is_whole_read(&term.entry) {
         state.complete = Some(reader.read_posting_list(&term.entry).await?);
      } else {
         state.head = Some(reader.read_list_head(&term.entry).await?);
      }

      Ok::<_, QuarryError>(state)
   }))
   .await
}

/// Decide which blocks round 2 fetches (docs/ranking.md#rounds-1-and-2), by state index.
fn plan_round_two(
   states: &mut [TermState<'_>],
   theta: f64,
   candidates: &[LexicalScore],
   context: &LexicalContext<'_>,
) -> Vec<(usize, Vec<usize>)> {
   let segment_count = context.segments.len();

   // A unit matches only its own segment's terms, so every bound sums one segment's
   // terms: the prefixes P_g[i], the block bounds, and the essential-complete test.
   let mut by_bound: Vec<Vec<usize>> = vec![Vec::new(); segment_count];
   let mut segment_bounds = vec![0.0; segment_count];

   for (index, state) in states.iter().enumerate() {
      by_bound[state.term.segment_index].push(index);
      segment_bounds[state.term.segment_index] += state.ub;
   }

   let mut essential = vec![false; states.len()];
   let mut is_essential_complete = vec![true; segment_count];

   for (segment_index, indexes) in by_bound.iter_mut().enumerate() {
      let mut prefix = 0.0;

      indexes.sort_by(|a, b| states[*a].ub.partial_cmp(&states[*b].ub).unwrap_or(std::cmp::Ordering::Equal));

      for &index in indexes.iter() {
         prefix += states[index].ub;

         if !is_safely_below(prefix, theta) {
            essential[index] = true;
            is_essential_complete[segment_index] &= states[index].complete.is_some();
         }
      }
   }

   let mut by_segment: Vec<Vec<&LexicalScore>> = vec![Vec::new(); segment_count];
   let mut unit_flags: HashMap<(usize, Unit), Arc<Vec<u8>>> = HashMap::new();
   let mut fetches: Vec<(usize, Vec<usize>)> = Vec::new();

   for candidate in candidates {
      by_segment[candidate.segment_index].push(candidate);
   }

   for (index, state) in states.iter_mut().enumerate() {
      let Some(head) = state.head.clone() else {
         continue;
      };

      let segment_index = state.term.segment_index;
      let is_non_essential = is_essential_complete[segment_index] && !essential[index];

      if is_non_essential {
         let term = state.term;
         let segment = &context.segments[term.segment_index];
         let segment_candidates = &by_segment[term.segment_index];

         let mut blocks = BTreeSet::new();

         for candidate in segment_candidates {
            blocks.extend(list_overlapping_blocks(&head, get_unit_range(term, candidate.ordinal)));
         }

         let flags = unit_flags
            .entry((term.segment_index, term.unit))
            .or_insert_with(|| Arc::new(get_candidate_units(term, segment, segment_candidates)))
            .clone();

         state.only_units = Some(flags);
         fetches.push((index, blocks.into_iter().collect()));
         continue;
      }

      let others = segment_bounds[segment_index] - state.ub;
      let scale = state.term.segment.reader.entry.impact_scale;
      let factor = get_bonus_factor(state.term, context.schema);
      let weight = state.term.weight;

      let blocks = head
         .skips
         .iter()
         .enumerate()
         .filter(|(_, skip)| !is_safely_below(((factor * weight * skip.max_impact as f64) / scale) + others, theta))
         .map(|(block, _)| block)
         .collect();

      fetches.push((index, blocks));
   }

   fetches
}

/// Whether some block of a list that covers a unit range was not fetched: the walk of
/// `list_overlapping_blocks`, stopping at the first gap rather than listing them.
fn has_missing_block(head: &BlockedListHead, range: UnitRange, fetched: &BTreeMap<usize, Arc<PostingArrays>>) -> bool {
   if range.last < range.first {
      return false;
   }

   let mut block = get_lower_bound(head.skips.len(), |index| (head.skips[index].last_ordinal as i64) < range.first);

   while block < head.skips.len() && get_block_range(head, block).first <= range.last {
      if !fetched.contains_key(&block) {
         return true;
      }
      block += 1;
   }

   false
}

/// Whether a term has a block covering a candidate that was not fetched.
fn is_missing(state: &TermState<'_>, candidate: &LexicalScore) -> bool {
   if state.term.segment_index != candidate.segment_index || state.complete.is_some() {
      return false;
   }

   let Some(head) = &state.head else {
      return false;
   };

   has_missing_block(head, get_unit_range(state.term, candidate.ordinal), &state.blocks)
}

/// List, per term (by state index), the blocks covering a candidate that were not
/// fetched.
fn list_missing_blocks(candidate: &LexicalScore, states: &[TermState<'_>]) -> Vec<(usize, Vec<usize>)> {
   let mut missing = Vec::new();

   for (index, state) in states.iter().enumerate() {
      if !is_missing(state, candidate) {
         continue;
      }

      let Some(head) = &state.head else {
         continue;
      };

      let blocks: Vec<usize> = list_overlapping_blocks(head, get_unit_range(state.term, candidate.ordinal))
         .into_iter()
         .filter(|block| !state.blocks.contains_key(block))
         .collect();

      missing.push((index, blocks));
   }

   missing
}

/// Bound a candidate's full score from its partial one: add the upper bound of every term
/// with a block covering the candidate that was not fetched. When a child-unit term is
/// missing, more matching children could also raise the breadth bonus on the best child
/// already counted, so the partial score itself may grow by up to the cap.
fn get_score_bound(candidate: &LexicalScore, states: &[TermState<'_>], context: &LexicalContext<'_>) -> f64 {
   let mut is_child_missing = false;
   let mut missing = 0.0;

   for state in states {
      if is_missing(state, candidate) {
         is_child_missing = is_child_missing || state.term.unit == Unit::Child;
         missing += state.ub;
      }
   }

   let partial = if is_child_missing { candidate.score * (1.0 + context.schema.collapse.breadth_bonus.cap) } else { candidate.score };

   partial + missing
}

/// What one list's round-2 read returned.
enum ListRead {
   Whole(Arc<PostingArrays>),
   Blocks(HashMap<usize, Arc<PostingArrays>>),
}

/// Read, all at once, the blocks (or, with `whole`, the whole list) each fetch names.
async fn read_fetches(
   states: &[TermState<'_>],
   fetches: &[(usize, Vec<usize>)],
   is_whole: impl Fn(&TermState<'_>, &[usize]) -> bool,
) -> Result<Vec<(usize, ListRead)>> {
   try_join_all(fetches.iter().map(|(index, blocks)| {
      let state = &states[*index];
      let whole = is_whole(state, blocks);

      async move {
         let reader = &state.term.segment.reader;

         if whole {
            return Ok::<_, QuarryError>((*index, ListRead::Whole(reader.read_posting_list(&state.term.entry).await?)));
         }

         let head = state.head.as_ref().ok_or_else(|| QuarryError::other("a list read by blocks has no head"))?;
         let read = reader.read_blocks(&state.term.entry, head, blocks, BLOCK_GAP_BYTES).await?;

         Ok((*index, ListRead::Blocks(read)))
      }
   }))
   .await
}

fn apply_reads(states: &mut [TermState<'_>], reads: Vec<(usize, ListRead)>) {
   for (index, read) in reads {
      match read {
         ListRead::Whole(postings) => states[index].complete = Some(postings),
         ListRead::Blocks(blocks) => states[index].blocks.extend(blocks),
      }
   }
}

/// With a breadth bonus, a pruned block can hold a weak child of a strong document: the
/// document survives, but its matching-child count, and so its multiplier, is short. Read
/// the child-unit blocks that every candidate still able to reach θ is missing, so every
/// returned score is the exhaustive one.
async fn complete_child_counts(states: &mut [TermState<'_>], context: &LexicalContext<'_>) -> Result<()> {
   let mut scores = score_applied(states, context);

   scores.retain(|score| context.is_eligible(score));

   let theta = get_theta(&EligibleQueue::new(scores.clone(), context).take(context.depth), context.depth);

   let mut wanted: BTreeMap<usize, BTreeSet<usize>> = BTreeMap::new();

   // θ only rises as blocks arrive, so a candidate whose bound is safely below it now
   // can never be returned and needs no completion.
   for candidate in &scores {
      if is_safely_below(get_score_bound(candidate, states, context), theta) {
         continue;
      }

      for (index, blocks) in list_missing_blocks(candidate, states) {
         if states[index].term.unit == Unit::Child {
            wanted.entry(index).or_default().extend(blocks);
         }
      }
   }

   let fetches: Vec<(usize, Vec<usize>)> = wanted.into_iter().map(|(index, blocks)| (index, blocks.into_iter().collect())).collect();

   let reads = read_fetches(states, &fetches, |_, _| false).await?;

   apply_reads(states, reads);
   Ok(())
}

/// Retrieve the lexical list with MaxScore and block-max pruning: exactly the list an
/// exhaustive evaluation produces, reading only what can affect it
/// (docs/ranking.md#lexical-retrieval).
///
/// Returns the eligible documents' scores, best first, at most `depth` of them.
pub async fn retrieve_lexical(context: &LexicalContext<'_>) -> Result<Vec<LexicalScore>> {
   let exhaustive = list_exhaustive_segments(context);
   let mut states = read_round_one(context, &exhaustive).await?;

   let is_incomplete = states.iter().any(|state| state.complete.is_none());

   if !is_incomplete {
      return Ok(EligibleQueue::new(score_applied(&states, context), context).take(context.depth));
   }

   // Planning needs every eligible candidate but only the depth-th best score, so only
   // the head is ordered.
   let mut first_pass = score_applied(&states, context);

   first_pass.retain(|score| context.is_eligible(score));

   let theta = get_theta(&EligibleQueue::new(first_pass.clone(), context).take(context.depth), context.depth);

   let fetches = plan_round_two(&mut states, theta, &first_pass, context);

   let is_whole = |state: &TermState<'_>, blocks: &[usize]| {
      let block_count = state.head.as_ref().map(|head| head.skips.len()).unwrap_or(0);

      blocks.len() as f64 >= block_count as f64 * WHOLE_LIST_SHARE
   };

   let reads = read_fetches(&states, &fetches, is_whole).await?;

   apply_reads(&mut states, reads);

   if context.schema.collapse.breadth_bonus.cap > 0.0 {
      complete_child_counts(&mut states, context).await?;
   }

   Ok(list_survivors(&states, context))
}

fn list_survivors(states: &[TermState<'_>], context: &LexicalContext<'_>) -> Vec<LexicalScore> {
   let mut ordered = EligibleQueue::new(score_applied(states, context), context);
   let head = ordered.take(context.depth);
   let final_theta = get_theta(&head, context.depth);

   let is_kept = |candidate: &LexicalScore| !is_safely_below(get_score_bound(candidate, states, context), final_theta);

   // A candidate missing postings from a pruned block truly scores below θ, so it can
   // never reach the top depth; checking candidates lazily keeps the bound off the rest.
   let mut result: Vec<LexicalScore> = head.into_iter().filter(|candidate| is_kept(candidate)).collect();

   while result.len() < context.depth {
      let Some(next) = ordered.next() else {
         break;
      };

      if is_kept(&next) {
         result.push(next);
      }
   }

   result.truncate(context.depth);
   result
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn safety_factor_is_one_plus_two_to_the_minus_forty() {
      assert_eq!(SAFETY_FACTOR, 1.0 + 2f64.powi(-40));
   }

   #[test]
   fn theta_is_the_depth_th_score_or_zero() {
      let score = |value: f64| LexicalScore { segment_index: 0, ordinal: 0, score: value, best_child_index: None };

      assert_eq!(get_theta(&[score(3.0), score(2.0)], 2), 2.0);
      assert_eq!(get_theta(&[score(3.0)], 2), 0.0);
   }
}
