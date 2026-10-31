// Copyright ⓒ 2024-2026 Peter Morgan <peter.james.morgan@gmail.com>
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The batches that idempotent producers most recently stored, which tell a client's resend of a
//! stored batch from a new batch.
//!
//! The database keeps only the next sequence of each producer on a partition, so on its own it
//! can tell that a resend repeats a stored batch, but not where the batch is. A client that
//! sent a batch, timed out and sent it again needs the stored batch's base offset in the answer.
//! The broker remembers the batches in memory: after a restart it answers a resend of an older
//! batch `DUPLICATE_SEQUENCE_NUMBER`, as it did before it remembered them.

use std::{
    collections::{HashMap, VecDeque},
    sync::Mutex,
};

use nisshi_sans_io::record::deflated;
use nisshi_storage::Topition;

/// The most batches kept for one producer on one partition: Kafka's
/// `ProducerStateEntry.NUM_BATCHES_TO_RETAIN`. An idempotent client has at most this many batches
/// in flight to a partition.
const BATCHES_PER_PRODUCER: usize = 5;

/// The most producer and partition pairs remembered. The pair that was remembered first is
/// forgotten first.
const MAX_PRODUCERS: usize = 16_384;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) struct Producer {
    pub(crate) producer_id: i64,
    pub(crate) producer_epoch: i16,
    pub(crate) topic: String,
    pub(crate) partition: i32,
}

impl Producer {
    pub(crate) fn from_batch(topition: &Topition, batch: &deflated::Batch) -> Self {
        Self {
            producer_id: batch.producer_id,
            producer_epoch: batch.producer_epoch,
            topic: topition.topic().to_owned(),
            partition: topition.partition(),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Batch {
    pub(crate) base_sequence: i32,
    pub(crate) record_count: i32,
    pub(crate) base_offset: i64,
}

#[derive(Debug, Default)]
struct Remembered {
    batches: HashMap<Producer, VecDeque<Batch>>,
    oldest_first: VecDeque<Producer>,
}

#[derive(Debug, Default)]
pub(crate) struct RecentBatches(Mutex<Remembered>);

impl RecentBatches {
    /// Remembers a batch that is about to be stored, in place of one with the same first
    /// sequence.
    pub(crate) fn remember(&self, producer: &Producer, batch: Batch) {
        let Ok(mut remembered) = self.0.lock() else {
            return;
        };

        if !remembered.batches.contains_key(producer) {
            if remembered.batches.len() >= MAX_PRODUCERS
                && let Some(oldest) = remembered.oldest_first.pop_front()
            {
                _ = remembered.batches.remove(&oldest);
            }
            remembered.oldest_first.push_back(producer.clone());
        }

        let batches = remembered.batches.entry(producer.clone()).or_default();
        batches.retain(|remembered| remembered.base_sequence != batch.base_sequence);
        if batches.len() == BATCHES_PER_PRODUCER {
            _ = batches.pop_front();
        }
        batches.push_back(batch);
    }

    /// Forgets a batch that was not stored after all.
    pub(crate) fn forget(&self, producer: &Producer, batch: Batch) {
        if let Ok(mut remembered) = self.0.lock()
            && let Some(batches) = remembered.batches.get_mut(producer)
        {
            batches.retain(|remembered| *remembered != batch);
        }
    }

    /// Returns the base offset of the remembered batch that starts at `base_sequence` and has
    /// `record_count` records.
    pub(crate) fn base_offset(
        &self,
        producer: &Producer,
        base_sequence: i32,
        record_count: i32,
    ) -> Option<i64> {
        self.0.lock().ok().and_then(|remembered| {
            remembered.batches.get(producer).and_then(|batches| {
                batches
                    .iter()
                    .find(|batch| {
                        batch.base_sequence == base_sequence && batch.record_count == record_count
                    })
                    .map(|batch| batch.base_offset)
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn producer(partition: i32) -> Producer {
        Producer {
            producer_id: 7,
            producer_epoch: 0,
            topic: String::from("abc"),
            partition,
        }
    }

    fn batch(base_sequence: i32, base_offset: i64) -> Batch {
        Batch {
            base_sequence,
            record_count: 2,
            base_offset,
        }
    }

    #[test]
    fn a_batch_is_found_by_first_sequence_and_record_count() {
        let recent = RecentBatches::default();
        recent.remember(&producer(0), batch(10, 100));

        assert_eq!(Some(100), recent.base_offset(&producer(0), 10, 2));
        assert_eq!(None, recent.base_offset(&producer(0), 10, 3));
        assert_eq!(None, recent.base_offset(&producer(0), 11, 2));
        assert_eq!(None, recent.base_offset(&producer(1), 10, 2));
    }

    #[test]
    fn only_the_last_five_batches_are_kept() {
        let recent = RecentBatches::default();
        for index in 0..6 {
            recent.remember(&producer(0), batch(index * 2, i64::from(index) * 2));
        }

        assert_eq!(None, recent.base_offset(&producer(0), 0, 2));
        assert_eq!(Some(2), recent.base_offset(&producer(0), 2, 2));
        assert_eq!(Some(10), recent.base_offset(&producer(0), 10, 2));
    }

    #[test]
    fn a_batch_stored_again_replaces_the_failed_one() {
        let recent = RecentBatches::default();
        recent.remember(&producer(0), batch(10, 100));
        recent.remember(&producer(0), batch(10, 140));

        assert_eq!(Some(140), recent.base_offset(&producer(0), 10, 2));
    }

    #[test]
    fn a_forgotten_batch_is_not_found() {
        let recent = RecentBatches::default();
        recent.remember(&producer(0), batch(10, 100));
        recent.forget(&producer(0), batch(10, 100));

        assert_eq!(None, recent.base_offset(&producer(0), 10, 2));
    }
}
