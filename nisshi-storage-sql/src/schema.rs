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

//! What a SQL engine does at startup with the schema version that its database records.

use nisshi_storage::{Error, Result};
#[cfg(any(feature = "postgres", test))]
use tracing::info;

/// The schema version that a database records in its `nisshi_schema_version` table.
///
/// An older broker reads this row to decide whether it can use the database, so every release
/// must keep the table. An older broker that finds no `nisshi_schema_version` table creates its
/// own schema there. A release that moves to another way of tracking the schema can stop
/// updating the row once it has raised `oldest_compatible_version` to its own version.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RecordedSchema {
    /// The version of the database's schema.
    pub(crate) version: i32,
    /// The oldest schema version whose broker can use the database's schema.
    pub(crate) oldest_compatible_version: i32,
}

/// Returns whether to create the schema of `schema_version` in a database of `recorded`. The
/// function returns `true` only when the database records no version.
///
/// Returns [`Error::IncompatibleSchema`] when a broker of `schema_version` can't use the recorded
/// schema. Returns [`Error::OutdatedSchema`] when the recorded schema is older than
/// `schema_version`, because a broker can't upgrade a schema.
#[cfg(any(feature = "postgres", test))]
pub(crate) fn should_create_schema(
    recorded: Option<RecordedSchema>,
    schema_version: i32,
) -> Result<bool> {
    let Some(recorded) = recorded else {
        return Ok(true);
    };

    // The broker refuses an older schema instead of using it. The broker can't tell whether the
    // older schema has every table and column that it uses. It also can't upgrade the schema.
    if recorded.version < schema_version {
        return Err(Error::OutdatedSchema {
            recorded_version: recorded.version,
            schema_version,
        });
    }

    if recorded.oldest_compatible_version > schema_version {
        return Err(Error::IncompatibleSchema {
            recorded_version: recorded.version,
            oldest_compatible_version: recorded.oldest_compatible_version,
            schema_version,
        });
    }

    if recorded.version > schema_version {
        info!(
            recorded_version = recorded.version,
            schema_version, "the database records a newer schema that this release can use"
        );
    }

    Ok(false)
}

/// What a SQL engine that upgrades its own schema does with the schema that its database
/// records.
#[cfg(any(feature = "libsql", test))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SchemaAction {
    /// The database records no version: create the schema.
    Create,
    /// The database records the engine's version: leave it as it is.
    Keep,
    /// The database records an older version, which the engine can upgrade: migrate it from
    /// `from` in one transaction.
    Migrate { from: i32 },
}

/// Decides what to do with a database that records `recorded`, for an engine of `schema_version`
/// that can upgrade every version from 1.
///
/// Returns [`Error::NewerSchema`] for a version above `schema_version`, and
/// [`Error::UnknownSchema`] for a version below 1. The engine does not open such a database,
/// whatever its `oldest_compatible_version` says: it can't know what the schema holds, and a
/// broker that writes to it might break what a newer broker relies on.
#[cfg(any(feature = "libsql", test))]
pub(crate) fn schema_action(
    recorded: Option<RecordedSchema>,
    schema_version: i32,
) -> Result<SchemaAction> {
    let Some(recorded) = recorded else {
        return Ok(SchemaAction::Create);
    };

    match recorded.version {
        version if version < 1 => Err(Error::UnknownSchema {
            recorded_version: version,
        }),

        version if version > schema_version => Err(Error::NewerSchema {
            recorded_version: version,
            schema_version,
        }),

        version if version < schema_version => Ok(SchemaAction::Migrate { from: version }),

        _ => Ok(SchemaAction::Keep),
    }
}

/// Returns the SHA-256 digest of `statements`, in hex.
#[cfg(test)]
pub(crate) fn schema_digest<'a>(statements: impl IntoIterator<Item = &'a str>) -> String {
    use sha2::{Digest as _, Sha256};

    let mut hasher = Sha256::new();
    for statement in statements {
        hasher.update(statement.as_bytes());
        hasher.update(b"\0");
    }
    hasher
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use super::*;

    const SCHEMA_VERSION: i32 = 2;

    fn recorded(version: i32, oldest_compatible_version: i32) -> Option<RecordedSchema> {
        Some(RecordedSchema {
            version,
            oldest_compatible_version,
        })
    }

    #[test]
    fn schema_is_created_in_a_database_that_records_no_version() {
        assert_matches!(should_create_schema(None, SCHEMA_VERSION), Ok(true));
    }

    #[test]
    fn schema_of_the_same_version_is_kept() {
        assert_matches!(
            should_create_schema(recorded(2, 1), SCHEMA_VERSION),
            Ok(false)
        );
    }

    #[test]
    fn newer_schema_that_this_version_can_use_is_kept() {
        assert_matches!(
            should_create_schema(recorded(3, 2), SCHEMA_VERSION),
            Ok(false)
        );
    }

    #[test]
    fn older_schema_is_refused() {
        assert_matches!(
            should_create_schema(recorded(1, 1), SCHEMA_VERSION),
            Err(Error::OutdatedSchema {
                recorded_version: 1,
                schema_version: SCHEMA_VERSION,
            })
        );
    }

    #[test]
    fn engine_that_upgrades_creates_the_schema_in_a_database_that_records_no_version() {
        assert_matches!(
            schema_action(None, SCHEMA_VERSION),
            Ok(SchemaAction::Create)
        );
    }

    #[test]
    fn engine_that_upgrades_keeps_the_schema_of_its_version() {
        assert_matches!(
            schema_action(recorded(2, 1), SCHEMA_VERSION),
            Ok(SchemaAction::Keep)
        );
    }

    #[test]
    fn engine_that_upgrades_migrates_an_older_schema() {
        assert_matches!(
            schema_action(recorded(1, 1), SCHEMA_VERSION),
            Ok(SchemaAction::Migrate { from: 1 })
        );
    }

    #[test]
    fn engine_that_upgrades_refuses_a_newer_schema_even_if_it_could_use_it() {
        assert_matches!(
            schema_action(recorded(3, 1), SCHEMA_VERSION),
            Err(Error::NewerSchema {
                recorded_version: 3,
                schema_version: SCHEMA_VERSION,
            })
        );
    }

    #[test]
    fn engine_that_upgrades_refuses_a_version_below_one() {
        for version in [0, -1] {
            assert_matches!(
                schema_action(recorded(version, 1), SCHEMA_VERSION),
                Err(Error::UnknownSchema { recorded_version }) if recorded_version == version
            );
        }
    }

    #[test]
    fn newer_schema_that_this_version_cannot_use_is_refused() {
        assert_matches!(
            should_create_schema(recorded(3, 3), SCHEMA_VERSION),
            Err(Error::IncompatibleSchema {
                recorded_version: 3,
                oldest_compatible_version: 3,
                schema_version: SCHEMA_VERSION,
            })
        );
    }
}
