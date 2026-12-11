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

//! The query that finds the base offset of a batch that carried the same keys and values, stored
//! on the partition within the dedupe window. It returns no row when there is none.
//!
//! The query takes five parameters: the cluster, topic and partition, the batch's identity, and
//! the window as an SQLite datetime modifier.

use super::Query;

pub(crate) const QUERY: Query<Row> = Query::new("batch_identity_select.sql");

sql_row! {
    /// The stored batch.
    #[derive(Clone, Debug, Eq, PartialEq)]
    pub(crate) struct Row {
        /// The base offset that the batch was stored at.
        base_offset: i64,
    }
}
