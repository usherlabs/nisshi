-- -*- mode: sql; sql-product: sqlite; -*-
-- Copyright (c) Solace Corporation
--
-- Copyright ⓒ 2024-2026 Peter Morgan <peter.james.morgan@gmail.com>
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
-- http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

-- The last batches that an idempotent producer stored on a partition at one epoch, which tell a
-- client's resend of a stored batch from a new batch. Schema version 2.

create table if not exists producer_batch (
    id integer primary key autoincrement,
    producer_epoch integer references producer_epoch (id) on delete cascade,
    topition integer references topition (id) on delete cascade,
    base_sequence integer not null,
    record_count integer not null,
    base_offset integer not null,
    created_at datetime default current_timestamp not null,
    unique (producer_epoch, topition, base_sequence)
);
