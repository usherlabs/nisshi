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

-- The identity (topic, partition, keys and values) of each batch stored in the last window, so that a
-- batch sent again by another producer, or as a new request, is answered with the offset it was stored at.
-- Schema version 3.

create table if not exists batch_identity (
    id integer primary key autoincrement,
    topition integer references topition (id) on delete cascade,
    digest text not null,
    record_count integer not null,
    base_offset integer not null,
    created_at datetime default current_timestamp not null,
    unique (topition, digest)
);
