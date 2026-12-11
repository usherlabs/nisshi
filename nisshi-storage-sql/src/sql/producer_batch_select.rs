// Copyright (c) Solace Corporation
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

//! The query that finds the base offset of a stored batch of an idempotent producer. It returns
//! no row when the producer has no stored batch with that first sequence and record count.
//!
//! The query takes seven parameters: the cluster, topic and partition, the producer's ID and
//! epoch, and the batch's first sequence and record count.

use super::Query;

pub(crate) const QUERY: Query<Row> = Query::new("producer_batch_select.sql");

sql_row! {
    /// The stored batch.
    #[derive(Clone, Debug, Eq, PartialEq)]
    pub(crate) struct Row {
        /// The base offset that the batch was stored at.
        base_offset: i64,
    }
}
