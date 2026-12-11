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

insert into producer_batch (producer_epoch, topition, base_sequence, record_count, base_offset)

select pe.id, tp.id, $6, $7, $8

from

cluster c
join producer p on p.cluster = c.id
join topic t on t.cluster = c.id
join topition tp on tp.topic = t.id
join producer_epoch pe on pe.producer = p.id

where

c.name = $1
and t.name = $2
and tp.partition = $3
and p.id = $4
and pe.epoch = $5

on conflict (producer_epoch, topition, base_sequence)

do update set

record_count = excluded.record_count,
base_offset = excluded.base_offset
