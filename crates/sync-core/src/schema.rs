// the durable `_zsync_*` schema and application-table triggers that feed the
// packed ledger.
//
// invariants encoded here:
// - the ledger stores which primary keys were touched, never row values:
//   sqlite json_object formats real at 15 significant digits, so row images
//   would corrupt float columns. diffs re-read live rows instead (value.rs).
// - triggers capture every raw write path (mutators and upstream/admin sql alike)
//   and are installed after any seed so the initial dataset stays out of the
//   log (fresh clients snapshot anyway).
// - generated helpers suppress their triggers transactionally and append their
//   exact returned keys with the cookie in one envelope; lmid checkpoints live
//   in _zsync_clients, never in the ledger payload.

use std::collections::{BTreeMap, BTreeSet};

use crate::db::{DbError, SqlValue, SyncDb};
use crate::error::EngineError;
use crate::value::ZeroColumnType;

// bump whenever init_schema or additive wake/query index DDL changes so hosts
// re-run the idempotent schema pass once per namespace without breaking rollback.
pub const SCHEMA_VERSION: u32 = 6;

#[derive(Debug, Clone)]
pub struct TableSpec {
    // ordered so snapshot column emission is deterministic
    pub columns: Vec<(String, ZeroColumnType)>,
    pub primary_key: Vec<String>,
    pub encrypted_columns: BTreeSet<String>,
    pub encrypted_physical_columns: BTreeSet<String>,
}

impl TableSpec {
    pub fn column_type(&self, name: &str) -> Option<ZeroColumnType> {
        self.columns
            .iter()
            .find(|(c, _)| c == name)
            .map(|(_, t)| *t)
    }

    pub fn is_encrypted(&self, name: &str) -> bool {
        self.encrypted_columns.contains(name) || self.encrypted_physical_columns.contains(name)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnUse {
    Index,
    Predicate,
    Order,
    Cursor,
    Correlation,
}

impl ColumnUse {
    pub fn as_str(self) -> &'static str {
        match self {
            ColumnUse::Index => "index",
            ColumnUse::Predicate => "predicate",
            ColumnUse::Order => "order",
            ColumnUse::Cursor => "cursor",
            ColumnUse::Correlation => "correlation",
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct ResolvedColumn<'a> {
    pub logical_table: &'a str,
    pub physical_table: &'a str,
    pub logical_column: &'a str,
    pub physical_column: &'a str,
    pub column_type: ZeroColumnType,
    pub encrypted: bool,
}

#[derive(Debug, Clone)]
struct TableMapping {
    physical_name: String,
    physical_columns: Vec<(String, String)>,
    // logical columns the schema marks optional: nullable or defaulted, so a
    // row may legitimately arrive without them during a schema rollout
    optional_columns: BTreeSet<String>,
}

// an ordered map of logical sync table name -> spec + physical SQLite mapping.
// order is preserved so snapshot row emission matches the reference core's
// Object.entries() iteration.
#[derive(Debug, Clone)]
pub struct Tables(Vec<(String, TableSpec, TableMapping)>, String);

impl Default for Tables {
    fn default() -> Self {
        Self::new()
    }
}

impl Tables {
    pub fn new() -> Self {
        Tables(Vec::new(), "manual".to_string())
    }

    fn with_schema_id(schema_id: String) -> Self {
        Tables(Vec::new(), schema_id)
    }

    pub fn schema_id(&self) -> &str {
        &self.1
    }

    pub fn with(mut self, name: impl Into<String>, spec: TableSpec) -> Self {
        self.push(name, spec);
        self
    }

    pub fn push(&mut self, name: impl Into<String>, mut spec: TableSpec) {
        let name = name.into();
        spec.encrypted_physical_columns = spec.encrypted_columns.clone();
        let mapping = TableMapping {
            physical_name: name.clone(),
            physical_columns: spec
                .columns
                .iter()
                .map(|(column, _)| (column.clone(), column.clone()))
                .collect(),
            optional_columns: BTreeSet::new(),
        };
        self.0.push((name, spec, mapping));
    }

    fn push_mapped(
        &mut self,
        logical_name: String,
        physical_name: String,
        spec: TableSpec,
        physical_columns: Vec<(String, String)>,
        optional_columns: BTreeSet<String>,
    ) {
        self.0.push((
            logical_name,
            spec,
            TableMapping {
                physical_name,
                physical_columns,
                optional_columns,
            },
        ));
    }

    pub fn get(&self, name: &str) -> Option<&TableSpec> {
        self.0
            .iter()
            .find(|(logical, _, _)| logical == name)
            .map(|(_, spec, _)| spec)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &TableSpec)> {
        self.0
            .iter()
            .map(|(logical, spec, _)| (logical.as_str(), spec))
    }

    pub fn physical_name(&self, logical_name: &str) -> Option<&str> {
        self.0
            .iter()
            .find(|(logical, _, _)| logical == logical_name)
            .map(|(_, _, mapping)| mapping.physical_name.as_str())
    }

    pub fn logical_name(&self, table: &str) -> Option<&str> {
        self.0
            .iter()
            .find(|(logical, _, mapping)| {
                logical.eq_ignore_ascii_case(table)
                    || mapping.physical_name.eq_ignore_ascii_case(table)
            })
            .map(|(logical, _, _)| logical.as_str())
    }

    pub fn physical_column(&self, logical_table: &str, logical_column: &str) -> Option<&str> {
        self.0
            .iter()
            .find(|(logical, _, _)| logical == logical_table)
            .and_then(|(_, _, mapping)| {
                mapping
                    .physical_columns
                    .iter()
                    .find(|(logical, _)| logical == logical_column)
                    .map(|(_, physical)| physical.as_str())
            })
    }

    pub fn is_optional_column(&self, logical_table: &str, logical_column: &str) -> bool {
        self.0
            .iter()
            .find(|(logical, _, _)| logical == logical_table)
            .is_some_and(|(_, _, mapping)| mapping.optional_columns.contains(logical_column))
    }

    pub fn resolve_column(
        &self,
        table: &str,
        column: &str,
    ) -> Result<ResolvedColumn<'_>, EngineError> {
        let (logical_table, spec, mapping) = self
            .0
            .iter()
            .find(|(logical, _, mapping)| {
                logical.eq_ignore_ascii_case(table)
                    || mapping.physical_name.eq_ignore_ascii_case(table)
            })
            .ok_or_else(|| EngineError::bad_request(format!("unknown table '{table}'")))?;
        let (logical_column, physical_column) = mapping
            .physical_columns
            .iter()
            .find(|(logical, physical)| {
                logical.eq_ignore_ascii_case(column) || physical.eq_ignore_ascii_case(column)
            })
            .ok_or_else(|| {
                EngineError::bad_request(format!("unknown column '{table}.{column}'"))
            })?;
        let column_type = spec
            .column_type(logical_column)
            .expect("column mapping belongs to table spec");
        Ok(ResolvedColumn {
            logical_table,
            physical_table: &mapping.physical_name,
            logical_column,
            physical_column,
            column_type,
            encrypted: spec.encrypted_columns.contains(logical_column),
        })
    }

    pub fn validate_column_usage(
        &self,
        table: &str,
        column: &str,
        usage: ColumnUse,
    ) -> Result<ResolvedColumn<'_>, EngineError> {
        let resolved = self.resolve_column(table, column)?;
        if resolved.encrypted {
            return Err(EngineError::bad_request(format!(
                "schema '{}' encrypted column '{}.{}' has forbidden use '{}'",
                self.schema_id(),
                resolved.logical_table,
                resolved.logical_column,
                usage.as_str()
            )));
        }
        Ok(resolved)
    }

    pub fn has_encrypted_columns(&self) -> bool {
        self.0
            .iter()
            .any(|(_, spec, _)| !spec.encrypted_columns.is_empty())
    }

    /// Deterministic structural fingerprint of everything `validate_column_usage`
    /// reads (schema id, table names, column mappings, and encrypted-column sets).
    pub fn validation_fingerprint(&self) -> u128 {
        const OFFSET: u128 = 0x6c62_272e_07bb_0142_62b8_2175_6295_c58d;
        const PRIME: u128 = 0x0000_0000_0100_0000_0000_0000_0000_013b;
        let mut h = OFFSET;
        let mut mix = |bytes: &[u8]| {
            for &b in bytes {
                h ^= b as u128;
                h = h.wrapping_mul(PRIME);
            }
            h ^= 0xff;
            h = h.wrapping_mul(PRIME);
        };
        mix(self.1.as_bytes());
        for (logical, spec, mapping) in &self.0 {
            mix(logical.as_bytes());
            mix(mapping.physical_name.as_bytes());
            for (lcol, pcol) in &mapping.physical_columns {
                mix(lcol.as_bytes());
                mix(pcol.as_bytes());
            }
            mix(&[1]);
            for enc in &spec.encrypted_columns {
                mix(enc.as_bytes());
            }
            mix(&[2]);
        }
        h
    }

    pub(crate) fn projected_columns(
        &self,
        logical_table: &str,
        source_alias: Option<&str>,
    ) -> Option<String> {
        let spec = self.get(logical_table)?;
        spec.columns
            .iter()
            .map(|(logical_column, _)| {
                let physical_column = self.physical_column(logical_table, logical_column)?;
                let source = match source_alias {
                    Some(alias) => {
                        format!("{}.{}", quote_ident(alias), quote_ident(physical_column))
                    }
                    None => quote_ident(physical_column),
                };
                Some(format!("{source} AS {}", quote_ident(logical_column)))
            })
            .collect::<Option<Vec<_>>>()
            .map(|columns| columns.join(", "))
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    // build the table set from a zero createSchema() result serialized to JSON:
    //   { "tables": { "<name>": { "columns": { "<col>": { "type": "<t>" }, ... },
    //                             "primaryKey": ["<col>", ...] }, ... } }
    // mirrors the reference core's tablesFromZeroSchema. this is how a host (the
    // wasm CF host, the native host) constructs Tables without touching the
    // internal representation. column/table order follows the JSON map's
    // iteration order, which is non-semantic on the wire (patch values are
    // objects and clients converge regardless of key/row order); tests that
    // assert positional patch order use the ordered `with()` builder instead.
    pub fn from_zero_schema(schema: &serde_json::Value) -> Result<Tables, String> {
        let tables_obj = schema
            .get("tables")
            .and_then(|t| t.as_object())
            .ok_or_else(|| "schema.tables must be an object".to_string())?;
        let has_encrypted_metadata = tables_obj.values().any(|table| {
            table
                .get("columns")
                .and_then(serde_json::Value::as_object)
                .is_some_and(|columns| {
                    columns
                        .values()
                        .any(|column| column.get("encrypted").is_some())
                })
        });
        let schema_id = match schema.get("schemaID") {
            Some(serde_json::Value::String(value)) if !value.is_empty() => value.clone(),
            Some(serde_json::Value::String(_)) => {
                return Err("schema.schemaID must not be empty".to_string());
            }
            Some(_) => return Err("schema.schemaID must be a string".to_string()),
            None if has_encrypted_metadata => {
                return Err(
                    "schema.schemaID is required when encrypted column metadata is present"
                        .to_string(),
                );
            }
            None => "unidentified".to_string(),
        };
        let mut tables = Tables::with_schema_id(schema_id);
        let mut logical_tables = BTreeSet::new();
        let mut physical_tables = BTreeSet::new();
        for (name, table) in tables_obj {
            // the consumer schema is trusted, but a malformed or hostile name
            // reaches trigger DDL, so reject anything that is not a plain SQL
            // identifier at ingest (defense in depth alongside quote_ident).
            if !is_valid_identifier(name) {
                return Err(format!("table name '{name}' is not a valid identifier"));
            }
            let logical_table_key = name.to_ascii_lowercase();
            if physical_tables.contains(&logical_table_key) {
                return Err(format!("ambiguous logical/physical table mapping '{name}'"));
            }
            if !logical_tables.insert(logical_table_key.clone()) {
                return Err(format!("duplicate logical table name '{name}'"));
            }
            let physical_name = match table.get("serverName") {
                None => name.clone(),
                Some(serde_json::Value::String(value)) => value.clone(),
                Some(_) => return Err(format!("table '{name}'.serverName must be a string")),
            };
            if !is_valid_identifier(&physical_name) {
                return Err(format!(
                    "physical table name '{physical_name}' for '{name}' is not a valid identifier"
                ));
            }
            let physical_table_key = physical_name.to_ascii_lowercase();
            if physical_table_key != logical_table_key
                && logical_tables.contains(&physical_table_key)
            {
                return Err(format!(
                    "ambiguous logical/physical table mapping '{physical_name}'"
                ));
            }
            if !physical_tables.insert(physical_table_key) {
                return Err(format!(
                    "duplicate physical table mapping '{physical_name}'"
                ));
            }
            let columns_obj = table
                .get("columns")
                .and_then(|c| c.as_object())
                .ok_or_else(|| format!("table '{name}'.columns must be an object"))?;
            let mut columns = Vec::new();
            let mut physical_columns = Vec::new();
            let mut encrypted_columns = BTreeSet::new();
            let mut encrypted_physical_columns = BTreeSet::new();
            let mut optional_columns = BTreeSet::new();
            let mut seen_logical_columns = BTreeSet::new();
            let mut seen_physical_columns = BTreeSet::new();
            for (col, spec) in columns_obj {
                if !is_valid_identifier(col) {
                    return Err(format!("column '{name}.{col}' is not a valid identifier"));
                }
                let logical_column_key = col.to_ascii_lowercase();
                if seen_physical_columns.contains(&logical_column_key) {
                    return Err(format!(
                        "ambiguous logical/physical column mapping '{name}.{col}'"
                    ));
                }
                if !seen_logical_columns.insert(logical_column_key.clone()) {
                    return Err(format!("duplicate logical column name '{name}.{col}'"));
                }
                let ty = spec
                    .get("type")
                    .and_then(|t| t.as_str())
                    .ok_or_else(|| format!("column '{name}.{col}'.type must be a string"))?;
                let physical_column = match spec.get("serverName") {
                    None => col.clone(),
                    Some(serde_json::Value::String(value)) => value.clone(),
                    Some(_) => {
                        return Err(format!("column '{name}.{col}'.serverName must be a string"));
                    }
                };
                if !is_valid_identifier(&physical_column) {
                    return Err(format!(
                        "physical column name '{physical_column}' for '{name}.{col}' is not a valid identifier"
                    ));
                }
                let physical_column_key = physical_column.to_ascii_lowercase();
                if physical_column_key != logical_column_key
                    && seen_logical_columns.contains(&physical_column_key)
                {
                    return Err(format!(
                        "ambiguous logical/physical column mapping '{name}.{physical_column}'"
                    ));
                }
                if !seen_physical_columns.insert(physical_column_key) {
                    return Err(format!(
                        "duplicate physical column mapping '{name}.{physical_column}'"
                    ));
                }
                let encrypted = match spec.get("encrypted") {
                    None => false,
                    Some(serde_json::Value::Bool(true)) => true,
                    Some(_) => {
                        return Err(format!(
                            "column '{name}.{col}'.encrypted must be true when present"
                        ));
                    }
                };
                if encrypted && !matches!(ty, "string" | "json") {
                    return Err(format!(
                        "schema '{}' encrypted column '{name}.{col}' has unsupported logical type '{ty}'",
                        tables.schema_id()
                    ));
                }
                if encrypted {
                    encrypted_columns.insert(col.clone());
                    encrypted_physical_columns.insert(physical_column.clone());
                }
                match spec.get("optional") {
                    None | Some(serde_json::Value::Bool(false)) => {}
                    Some(serde_json::Value::Bool(true)) => {
                        optional_columns.insert(col.clone());
                    }
                    Some(_) => {
                        return Err(format!("column '{name}.{col}'.optional must be a boolean"));
                    }
                }
                columns.push((col.clone(), ZeroColumnType::from_type_str(ty)));
                physical_columns.push((col.clone(), physical_column));
            }
            let primary_key = table
                .get("primaryKey")
                .and_then(|p| p.as_array())
                .ok_or_else(|| format!("table '{name}'.primaryKey must be an array"))?
                .iter()
                .map(|v| {
                    let col = v.as_str().map(str::to_string).ok_or_else(|| {
                        format!("table '{name}'.primaryKey entries must be strings")
                    })?;
                    if !is_valid_identifier(&col) {
                        return Err(format!(
                            "table '{name}'.primaryKey entry '{col}' is not a valid identifier"
                        ));
                    }
                    Ok(col)
                })
                .collect::<Result<Vec<_>, _>>()?;
            if primary_key.is_empty() {
                return Err(format!("table '{name}'.primaryKey must not be empty"));
            }
            let mut seen_primary_key = BTreeSet::new();
            for column in &primary_key {
                if !seen_primary_key.insert(column.as_str()) {
                    return Err(format!(
                        "table '{name}'.primaryKey contains duplicate '{column}'"
                    ));
                }
                if !columns.iter().any(|(candidate, _)| candidate == column) {
                    return Err(format!(
                        "table '{name}'.primaryKey references unknown column '{column}'"
                    ));
                }
                if encrypted_columns.contains(column) {
                    return Err(format!(
                        "schema '{}' encrypted column '{name}.{column}' has forbidden use 'primary-key'",
                        tables.schema_id()
                    ));
                }
            }
            tables.push_mapped(
                name.clone(),
                physical_name,
                TableSpec {
                    columns,
                    primary_key,
                    encrypted_columns,
                    encrypted_physical_columns,
                },
                physical_columns,
                optional_columns,
            );
        }
        Ok(tables)
    }
}

fn text_column<'a>(row: &'a crate::db::Row, name: &str) -> Result<&'a str, DbError> {
    match row.get(name) {
        Some(SqlValue::Text(value)) => Ok(value),
        value => Err(DbError(format!(
            "SQLite metadata column '{name}' must be text, got {value:?}"
        ))),
    }
}

fn integer_column(row: &crate::db::Row, name: &str) -> Result<i64, DbError> {
    match row.get(name) {
        Some(SqlValue::Integer(value)) => Ok(*value),
        value => Err(DbError(format!(
            "SQLite metadata column '{name}' must be an integer, got {value:?}"
        ))),
    }
}

fn validate_encrypted_indexes(db: &mut dyn SyncDb, tables: &Tables) -> Result<(), DbError> {
    for (logical_table, spec) in tables.iter() {
        if spec.encrypted_columns.is_empty() {
            continue;
        }
        let physical_table = tables
            .physical_name(logical_table)
            .expect("iterated table has physical mapping");
        let indexes = db.query(
            "SELECT name, \"unique\" AS is_unique, origin, partial
             FROM pragma_index_list(?)",
            &[SqlValue::Text(physical_table.to_string())],
        )?;
        for index in indexes {
            let index_name = text_column(&index, "name")?;
            let unique = integer_column(&index, "is_unique")? != 0;
            let partial = integer_column(&index, "partial")? != 0;
            let origin = text_column(&index, "origin")?;
            if partial {
                let encrypted_columns = spec
                    .encrypted_columns
                    .iter()
                    .map(|column| format!("{logical_table}.{column}"))
                    .collect::<Vec<_>>()
                    .join(", ");
                return Err(DbError(format!(
                    "schema '{}' encrypted columns [{encrypted_columns}] have forbidden use 'index' in partial SQLite index '{index_name}' because its WHERE predicate cannot be proven clear",
                    tables.schema_id()
                )));
            }
            let columns = db.query(
                "SELECT cid, name FROM pragma_index_info(?)",
                &[SqlValue::Text(index_name.to_string())],
            )?;
            let expression = columns.iter().any(|column| {
                matches!(column.get("cid"), Some(SqlValue::Integer(-2)))
                    || matches!(column.get("name"), None | Some(SqlValue::Null))
            });
            let kind = if expression {
                "expression"
            } else if origin == "pk" {
                "primary"
            } else if unique {
                "unique"
            } else {
                "ordinary"
            };

            if expression {
                let encrypted_columns = spec
                    .encrypted_columns
                    .iter()
                    .map(|column| format!("{logical_table}.{column}"))
                    .collect::<Vec<_>>()
                    .join(", ");
                return Err(DbError(format!(
                    "schema '{}' encrypted columns [{encrypted_columns}] have forbidden use 'index' in {kind} SQLite index '{index_name}' because its referenced columns cannot be proven clear",
                    tables.schema_id()
                )));
            }

            for column in columns {
                let physical_column = text_column(&column, "name")?;
                let resolved = tables
                    .resolve_column(physical_table, physical_column)
                    .map_err(|error| DbError(error.message))?;
                if resolved.encrypted {
                    return Err(DbError(format!(
                        "schema '{}' encrypted column '{}.{}' has forbidden use '{}' in {kind} SQLite index '{index_name}'",
                        tables.schema_id(),
                        resolved.logical_table,
                        resolved.logical_column,
                        ColumnUse::Index.as_str()
                    )));
                }
            }
        }
    }
    Ok(())
}

// SQLite identifier quoting: double-quote and escape embedded quotes. table
// and column names come from the trusted consumer schema, but quoting keeps
// reserved words and mixed-case identifiers correct.
pub(crate) fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

// a plain SQL identifier: non-empty, starts with a letter or underscore, then
// letters/digits/underscores. every real Zero schema name (camelCase tables and
// columns) satisfies this; anything else (embedded quotes, whitespace, dots) is
// rejected at schema ingest so an injection-shaped name never reaches DDL.
pub(crate) fn is_valid_identifier(name: &str) -> bool {
    let mut chars = name.chars();
    match chars.next() {
        Some(c) if c.is_ascii_alphabetic() || c == '_' => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

// SQLite string literal quoting for the trigger bodies (single quotes).
fn quote_str(name: &str) -> String {
    format!("'{}'", name.replace('\'', "''"))
}

// json_object('<pk1>', <REF>."<pk1>", ...) expression capturing a row's pk
fn pk_object(tables: &Tables, table: &str, spec: &TableSpec, reference: &str) -> String {
    let parts: Vec<String> = spec
        .primary_key
        .iter()
        .map(|col| {
            let physical = tables
                .physical_column(table, col)
                .expect("primary key column in table mapping");
            format!(
                "{}, {}.{}",
                quote_str(col),
                reference,
                quote_ident(physical)
            )
        })
        .collect();
    format!("json_object({})", parts.join(", "))
}

// the durable metadata tables + one trigger set per application table. safe to
// call on every startup (all statements are IF NOT EXISTS / idempotent).
pub fn init_schema(db: &mut dyn SyncDb, tables: &Tables) -> Result<(), DbError> {
    validate_encrypted_indexes(db, tables)?;
    db.exec(
        "CREATE TABLE IF NOT EXISTS _zsync_clients (
            clientGroupID TEXT NOT NULL,
            clientID TEXT NOT NULL,
            lastMutationID INTEGER NOT NULL,
            userID TEXT,
            PRIMARY KEY (clientGroupID, clientID)
        )",
        &[],
    )?;
    db.exec(
        "CREATE TABLE IF NOT EXISTS _zsync_meta (
            lock INTEGER PRIMARY KEY CHECK (lock = 1),
            floor INTEGER NOT NULL,
            upstream_watermark INTEGER NOT NULL DEFAULT 0
        )",
        &[],
    )?;
    // Additive migration for stores created before upstream ingest existed.
    let has_upstream_watermark = !db
        .query(
            "SELECT name FROM pragma_table_info('_zsync_meta') WHERE name = 'upstream_watermark'",
            &[],
        )?
        .is_empty();
    if !has_upstream_watermark {
        db.exec(
            "ALTER TABLE _zsync_meta ADD COLUMN upstream_watermark INTEGER NOT NULL DEFAULT 0",
            &[],
        )?;
    }
    db.exec(
        "INSERT INTO _zsync_meta (lock, floor) VALUES (1, 0)
         ON CONFLICT (lock) DO NOTHING",
        &[],
    )?;
    // durable high-water mark: max watermark ever assigned. survives full
    // pruning and restart, so cookies never regress even if the log is emptied
    // (invariant 7: durable watermark = max(state, MAX(log))).
    // feed columns this replica dropped values for while it ran a schema
    // version behind its feed (upstream.rs reconcile_row)
    db.exec(
        "CREATE TABLE IF NOT EXISTS _zsync_dropped_feed_columns (
            tableName TEXT NOT NULL,
            columnName TEXT NOT NULL,
            PRIMARY KEY (tableName, columnName)
        )",
        &[],
    )?;
    db.exec(
        "CREATE TABLE IF NOT EXISTS _zsync_watermark (
            lock INTEGER PRIMARY KEY CHECK (lock = 1),
            high INTEGER NOT NULL
        )",
        &[],
    )?;
    db.exec(
        "INSERT INTO _zsync_watermark (lock, high) VALUES (1, 0)
         ON CONFLICT (lock) DO NOTHING",
        &[],
    )?;
    crate::ledger::init(db)?;
    // When a client group was last served, as a watermark rather than a clock.
    //
    // Nothing here could collect an abandoned client group before this table
    // existed, because nothing recorded when a group was last seen. The only
    // subscription cleanup runs when a live client tells the server which of
    // its clients it retired, so a client that
    // simply never comes back — a browser with its storage cleared, a device
    // that died, an app whose key-value store is in memory and forgets its
    // group on every launch — leaves its whole membership behind forever. One
    // real store reached 607 groups and 640k membership rows serving three
    // clients.
    //
    // A watermark, not a timestamp: the recorded value is directly comparable
    // to the retained-ledger floor, so "can this group still be collected" is
    // the same question as "can this group still be served a diff", which the
    // engine already answers. That makes collection exact instead of a
    // wall-clock guess, and it self-tunes with `retain_changes` rather than
    // adding a second retention knob.
    //
    // Nothing seeds this table for a store that predates it, deliberately. A
    // group with no row reads as collectable, so a group that has not pulled
    // since the upgrade loses its cached membership once and rebuilds it on its
    // next pull — the same one-time full snapshot `invalidate` already forces
    // for a permission change, and the only thing that reaches membership
    // orphaned by an engine that never recorded anything. A group that HAS
    // pulled is safe: the pull records it before that same pull's prune.
    // Seeding instead would cost one write per existing group on every schema
    // pass that found the table missing, and a durable object re-runs that pass
    // on every hibernation wake.
    db.exec(
        "CREATE TABLE IF NOT EXISTS _zsync_client_group_seen (
            clientGroupID TEXT PRIMARY KEY,
            watermark INTEGER NOT NULL
        )",
        &[],
    )?;
    // the prune probe asks for any group older than the bound; without this
    // it scans every group's row on each floor-advancing pull (nearly every
    // pull on a busy namespace), and Cloudflare bills every row scanned. seen
    // rows change at most once per retention window per group, so the write
    // side is negligible.
    db.exec(
        "CREATE INDEX IF NOT EXISTS _zsync_client_group_seen_watermark
         ON _zsync_client_group_seen (watermark)",
        &[],
    )?;
    db.exec(
        "CREATE TABLE IF NOT EXISTS _zsync_snapshot_generation (
            lock INTEGER PRIMARY KEY CHECK (lock = 1),
            nextGeneration INTEGER NOT NULL CHECK (nextGeneration > 0)
        )",
        &[],
    )?;
    db.exec(
        "INSERT INTO _zsync_snapshot_generation (lock, nextGeneration) VALUES (1, 1)
         ON CONFLICT (lock) DO NOTHING",
        &[],
    )?;
    db.exec(
        "CREATE TABLE IF NOT EXISTS _zsync_snapshot_progress (
            generation INTEGER PRIMARY KEY,
            startWatermark INTEGER NOT NULL CHECK (startWatermark >= 0),
            tableName TEXT,
            cursor TEXT,
            state TEXT NOT NULL CHECK (state IN ('paging', 'catching_up', 'complete', 'abandoned')),
            catchupWatermark INTEGER NOT NULL CHECK (catchupWatermark >= 0),
            schemaSignature TEXT,
            active INTEGER UNIQUE CHECK (active IS NULL OR active = 1)
        )",
        &[],
    )?;
    let has_snapshot_schema_signature = !db
        .query(
            "SELECT name FROM pragma_table_info('_zsync_snapshot_progress')
             WHERE name = 'schemaSignature'",
            &[],
        )?
        .is_empty();
    if !has_snapshot_schema_signature {
        db.exec(
            "ALTER TABLE _zsync_snapshot_progress ADD COLUMN schemaSignature TEXT",
            &[],
        )?;
    }
    db.exec(
        "CREATE TABLE IF NOT EXISTS _zsync_snapshot_cleanup (
            generation INTEGER NOT NULL,
            stageName TEXT NOT NULL,
            PRIMARY KEY (generation, stageName)
        )",
        &[],
    )?;

    crate::upstream::reconcile_snapshot_schema(db, tables)
        .map_err(|error| DbError(error.message))?;
    // drop every engine trigger from another version before installing the
    // current set. the versioned names make CREATE idempotent, but a version
    // bump would otherwise leave the previous generation installed and firing
    // alongside the new one, double-appending envelopes and (before format 2)
    // rotating stale payload shapes back in.
    let current_suffix = format!("_v{TRIGGER_VERSION}");
    let stale: Vec<String> = db
        .query("SELECT name FROM sqlite_schema WHERE type = 'trigger'", &[])?
        .into_iter()
        .filter_map(|row| match row.values.first() {
            Some(SqlValue::Text(name))
                if name.starts_with("_zsync_tr_") && !name.ends_with(&current_suffix) =>
            {
                Some(name.clone())
            }
            _ => None,
        })
        .collect();
    for name in stale {
        db.exec(
            &format!("DROP TRIGGER IF EXISTS {}", quote_ident(&name)),
            &[],
        )?;
    }
    for sql in trigger_ddl(tables) {
        db.exec(&sql, &[])?;
    }
    Ok(())
}

// the trigger statements that append touched pks to the active packed segment.
// raw sql records complete transactions while generated helpers set captureMode
// and commit exact keys in one transaction. exact-mode triggers still append
// keys so writes made by application database triggers are not lost; commit
// merges and deduplicates those keys with the generated helper's keys.
// bump when the trigger bodies change shape. versioned names make startup
// idempotent, and the version feeds schema_revision so hosts re-run the
// schema pass exactly once when new bodies ship.
pub const TRIGGER_VERSION: u32 = 6;
pub const NUMBER_GUARD_VERSION: u32 = 4;

// the same sqlite predicate is used by the authoritative data worker. keeping
// it in one file makes the accepted storage values independent of the host.
fn number_storage_predicate(value: &str) -> String {
    static PREDICATE: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    PREDICATE
        .get_or_init(|| {
            let lines: Vec<String> = serde_json::from_str(include_str!(
                "../../../packages/sync-executor/src/zero-number-predicate.json"
            ))
            .expect("number storage predicate must be a JSON string array");
            lines.join("\n")
        })
        .replace("__OREZ_NUMBER_VALUE__", value)
}

pub(crate) fn storage_predicate(value: &str, kind: ZeroColumnType) -> String {
    static PREDICATE: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    let wire = PREDICATE
        .get_or_init(|| {
            let lines: Vec<String> = serde_json::from_str(include_str!(
                "../../../packages/sync-executor/src/zero-wire-predicate.json"
            ))
            .expect("wire storage predicate must be a JSON string array");
            lines.join("\n")
        })
        .replace("__OREZ_NUMBER_VALUE__", value);
    match kind {
        ZeroColumnType::Number => format!("({wire}) AND ({})", number_storage_predicate(value)),
        ZeroColumnType::Json => {
            static JSON: std::sync::OnceLock<String> = std::sync::OnceLock::new();
            let predicate = JSON
                .get_or_init(|| {
                    let lines: Vec<String> = serde_json::from_str(include_str!(
                        "../../../packages/sync-executor/src/zero-json-predicate.json"
                    ))
                    .expect("JSON storage predicate must be a JSON string array");
                    lines.join("\n")
                })
                .replace("__OREZ_NUMBER_VALUE__", value);
            format!("({wire}) AND ({predicate})")
        }
        _ => wire,
    }
}

/// Identify invalid cells by their physical value and primary key. Used around
/// initialization, where a consumer may create and populate tables in one
/// statement before SQLite can install row triggers.
pub fn invalid_number_cells(
    db: &mut dyn SyncDb,
    tables: &Tables,
) -> Result<Vec<Vec<String>>, DbError> {
    let mut cells = Vec::new();
    for (table, spec) in tables.iter() {
        let physical_table = tables.physical_name(table).expect("table mapping");
        let present: BTreeSet<String> = db
            .query(
                &format!("PRAGMA table_xinfo({})", quote_ident(physical_table)),
                &[],
            )?
            .into_iter()
            .filter_map(|row| match row.get("name") {
                Some(SqlValue::Text(name)) => Some(name.clone()),
                _ => None,
            })
            .collect();
        if present.is_empty() {
            continue;
        }
        let keys: Vec<&str> = spec
            .primary_key
            .iter()
            .map(|key| tables.physical_column(table, key).expect("key mapping"))
            .filter(|key| present.contains(*key))
            .collect();
        for (column, kind) in &spec.columns {
            let physical_column = tables
                .physical_column(table, column)
                .expect("column mapping");
            if !present.contains(physical_column) {
                continue;
            }
            let fields: Vec<String> = keys
                .iter()
                .copied()
                .chain(std::iter::once(physical_column))
                .flat_map(|name| {
                    let field = quote_ident(name);
                    [
                        format!("typeof({field})"),
                        format!("hex(CAST({field} AS BLOB))"),
                    ]
                })
                .collect();
            let field = format!("_orez_guard_row.{}", quote_ident(physical_column));
            let query = format!(
                "SELECT {} FROM {} AS _orez_guard_row WHERE NOT ({})",
                fields.join(","),
                quote_ident(physical_table),
                storage_predicate(&field, *kind)
            );
            for row in db.query(&query, &[])? {
                let mut identity = vec![physical_table.to_string(), physical_column.to_string()];
                for value in row.values {
                    match value {
                        SqlValue::Text(value) => identity.push(value),
                        other => {
                            return Err(DbError(format!(
                                "unexpected number guard identity: {other:?}"
                            )));
                        }
                    }
                }
                cells.push(identity);
            }
        }
    }
    Ok(cells)
}

pub fn validate_number_storage_changes(
    db: &mut dyn SyncDb,
    tables: &Tables,
    before: &[Vec<String>],
) -> Result<(), DbError> {
    let mut remaining = BTreeMap::new();
    for cell in before {
        *remaining.entry(cell).or_insert(0usize) += 1;
    }
    for cell in invalid_number_cells(db, tables)? {
        match remaining.get_mut(&cell) {
            Some(count) if *count > 0 => *count -= 1,
            _ => {
                return Err(DbError(format!(
                    "invalid number storage in {}.{}",
                    cell[0], cell[1]
                )));
            }
        }
    }
    Ok(())
}

/// Install write guards only where this database is authoritative. A replica
/// must still ingest legacy rows so its queries can report the affected data.
pub fn init_number_storage_guards(db: &mut dyn SyncDb, tables: &Tables) -> Result<(), DbError> {
    let mut guards = Vec::new();
    let mut expected = BTreeSet::new();
    for (table, spec) in tables.iter() {
        let physical_table = tables.physical_name(table).expect("table mapping");
        let present: BTreeSet<String> = db
            .query(
                &format!("PRAGMA table_xinfo({})", quote_ident(physical_table)),
                &[],
            )?
            .into_iter()
            .filter_map(|row| match row.get("name") {
                Some(SqlValue::Text(name)) => Some(name.clone()),
                _ => None,
            })
            .collect();
        let columns: Vec<(&str, ZeroColumnType)> = spec
            .columns
            .iter()
            .map(|(column, kind)| {
                (
                    tables
                        .physical_column(table, column)
                        .expect("column mapping"),
                    *kind,
                )
            })
            .filter(|(column, _)| present.contains(*column))
            .collect();
        if columns.is_empty() {
            continue;
        }
        let encode = |name: &str| {
            name.bytes()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        };
        let signature = std::iter::once(encode(physical_table))
            .chain(
                columns
                    .iter()
                    .map(|(column, kind)| format!("{}_{kind:?}", encode(column))),
            )
            .chain(
                spec.primary_key
                    .iter()
                    .map(|key| encode(tables.physical_column(table, key).expect("key mapping"))),
            )
            .collect::<Vec<_>>()
            .join("_");
        // bump the version when the shared predicate or guard bodies change.
        let insert_name = format!("_zsync_number_{signature}_v{NUMBER_GUARD_VERSION}_insert");
        let update_name = format!("_zsync_number_{signature}_v{NUMBER_GUARD_VERSION}_update");
        expected.insert(insert_name.clone());
        expected.insert(update_name.clone());
        let mut insert = String::new();
        let mut update = String::new();
        let mut key_changed = spec
            .primary_key
            .iter()
            .filter(|column| {
                let physical = tables.physical_column(table, column).expect("key mapping");
                present.contains(physical)
            })
            .map(|column| {
                let physical = tables.physical_column(table, column).expect("key mapping");
                let quoted = quote_ident(physical);
                format!("OLD.{quoted} IS NOT NEW.{quoted}")
            })
            .collect::<Vec<_>>()
            .join(" OR ");
        if key_changed.is_empty() {
            key_changed.push('0');
        }
        for (column, kind) in columns {
            let quoted = quote_ident(column);
            let valid = storage_predicate(&format!("NEW.{quoted}"), kind);
            let message = quote_str(&format!(
                "invalid number storage in {physical_table}.{column}"
            ));
            insert.push_str(&format!(
                "SELECT CASE WHEN NOT ({valid}) THEN RAISE(ABORT, {message}) END;"
            ));
            update.push_str(&format!("SELECT CASE WHEN (OLD.{quoted} IS NOT NEW.{quoted} OR ({key_changed})) AND NOT ({valid}) THEN RAISE(ABORT, {message}) END;"));
        }
        guards.push(format!(
            "CREATE TRIGGER IF NOT EXISTS {} AFTER INSERT ON {} BEGIN {insert} END",
            quote_ident(&insert_name),
            quote_ident(physical_table)
        ));
        guards.push(format!(
            "CREATE TRIGGER IF NOT EXISTS {} AFTER UPDATE ON {} BEGIN {update} END",
            quote_ident(&update_name),
            quote_ident(physical_table)
        ));
    }
    let stale: Vec<String> = db
        .query(
            "SELECT name FROM sqlite_schema WHERE type = 'trigger' AND name GLOB '_zsync_number_*'",
            &[],
        )?
        .into_iter()
        .filter_map(|row| match row.values.first() {
            Some(SqlValue::Text(name)) if !expected.contains(name) => Some(name.clone()),
            _ => None,
        })
        .collect();
    for name in stale {
        db.exec(
            &format!("DROP TRIGGER IF EXISTS {}", quote_ident(&name)),
            &[],
        )?;
    }
    for guard in guards {
        db.exec(&guard, &[])?;
    }
    Ok(())
}

pub fn trigger_ddl(tables: &Tables) -> Vec<String> {
    let mut out = Vec::new();
    for (table, spec) in tables.iter() {
        let tq = quote_ident(
            tables
                .physical_name(table)
                .expect("iterated table has physical mapping"),
        );
        let tl = quote_str(table);
        // the trigger NAME embeds the table name, so it must be quoted/escaped
        // just like the target identifier — a raw interpolation lets a table
        // named `x" AFTER INSERT ON "victim" ...` break out of the quoted name
        // and install an injected trigger (from_zero_schema also rejects such
        // names, but the quoting is the actual barrier for any Tables source).
        let trigger_key = tables
            .physical_name(table)
            .expect("iterated table has physical mapping");
        // trigger bodies are immutable within a version. the versioned names
        // make startup idempotent while a future body migration can install a
        // new version once instead of dropping and rewriting every trigger on
        // every durable-object eviction.
        let tr_i = quote_ident(&format!("_zsync_tr_{trigger_key}_i_v{TRIGGER_VERSION}"));
        let tr_u = quote_ident(&format!("_zsync_tr_{trigger_key}_u_v{TRIGGER_VERSION}"));
        let tr_d = quote_ident(&format!("_zsync_tr_{trigger_key}_d_v{TRIGGER_VERSION}"));
        let new_pk = pk_object(tables, table, spec, "NEW");
        let old_pk = pk_object(tables, table, spec, "OLD");
        // an update that keeps its key names the row once. naming it under
        // both OLD and NEW doubled every ordinary update's ledger entry; the
        // pair is only needed when the key itself moved.
        let key_kept = spec
            .primary_key
            .iter()
            .map(|col| {
                let physical = quote_ident(
                    tables
                        .physical_column(table, col)
                        .expect("primary key column in table mapping"),
                );
                format!("OLD.{physical} IS NEW.{physical}")
            })
            .collect::<Vec<_>>()
            .join(" AND ");
        let rotate = format!(
            "INSERT INTO _zsync_log_segments
                (startVersion, endVersion, payload, pending, captureMode)
            SELECT endVersion + 1, endVersion,
                   json_object(
                       'format', {ledger_format},
                       'transactions', json('[]')
                   ),
                   '[]', 0
            FROM _zsync_log_segments
            WHERE startVersion = (SELECT MAX(startVersion) FROM _zsync_log_segments)
              AND captureMode = 0
              AND length(CAST(payload AS BLOB)) >= {rotate_at};",
            ledger_format = crate::ledger::LEDGER_FORMAT,
            rotate_at = crate::ledger::ROTATE_AT_BYTES,
        );
        let enforce_limit = "SELECT CASE
                WHEN (
                    SELECT length(CAST(payload AS BLOB))
                    FROM _zsync_log_segments
                    ORDER BY startVersion DESC LIMIT 1
                ) > 1048576
                THEN RAISE(ABORT, 'packed ledger transaction exceeds the 1 MiB limit')
            END;";
        out.push(format!(
            "CREATE TRIGGER IF NOT EXISTS {tr_i} AFTER INSERT ON {tq} BEGIN
                UPDATE _zsync_log_segments
                SET pending = json_insert(
                    pending,
                    '$[#]',
                    json_array({tl}, {new_pk})
                )
                WHERE startVersion = (SELECT MAX(startVersion) FROM _zsync_log_segments)
                  AND captureMode = 1;
                {rotate}
                UPDATE _zsync_log_segments
                SET endVersion = endVersion + 1,
                    payload = json_insert(
                        payload,
                        '$.transactions[#]',
                        json_object(
                            'version', CAST(endVersion + 1 AS TEXT),
                            'changes', json_array(json_array({tl}, {new_pk}))
                        )
                    )
                WHERE startVersion = (SELECT MAX(startVersion) FROM _zsync_log_segments)
                  AND captureMode = 0;
                {enforce_limit}
            END"
        ));
        out.push(format!(
            "CREATE TRIGGER IF NOT EXISTS {tr_u} AFTER UPDATE ON {tq} BEGIN
                UPDATE _zsync_log_segments
                SET pending = CASE WHEN {key_kept}
                    THEN json_insert(pending, '$[#]', json_array({tl}, {new_pk}))
                    ELSE json_insert(
                        json_insert(
                            pending,
                            '$[#]',
                            json_array({tl}, {old_pk})
                        ),
                        '$[#]',
                        json_array({tl}, {new_pk})
                    )
                END
                WHERE startVersion = (SELECT MAX(startVersion) FROM _zsync_log_segments)
                  AND captureMode = 1;
                {rotate}
                UPDATE _zsync_log_segments
                SET endVersion = endVersion + CASE WHEN {key_kept} THEN 1 ELSE 2 END,
                    payload = json_insert(
                        payload,
                        '$.transactions[#]',
                        json_object(
                            'version',
                            CAST(endVersion + CASE WHEN {key_kept} THEN 1 ELSE 2 END AS TEXT),
                            'changes', CASE WHEN {key_kept}
                                THEN json_array(json_array({tl}, {new_pk}))
                                ELSE json_array(
                                    json_array({tl}, {old_pk}),
                                    json_array({tl}, {new_pk})
                                )
                            END
                        )
                    )
                WHERE startVersion = (SELECT MAX(startVersion) FROM _zsync_log_segments)
                  AND captureMode = 0;
                {enforce_limit}
            END"
        ));
        out.push(format!(
            "CREATE TRIGGER IF NOT EXISTS {tr_d} AFTER DELETE ON {tq} BEGIN
                UPDATE _zsync_log_segments
                SET pending = json_insert(
                    pending,
                    '$[#]',
                    json_array({tl}, {old_pk})
                )
                WHERE startVersion = (SELECT MAX(startVersion) FROM _zsync_log_segments)
                  AND captureMode = 1;
                {rotate}
                UPDATE _zsync_log_segments
                SET endVersion = endVersion + 1,
                    payload = json_insert(
                        payload,
                        '$.transactions[#]',
                        json_object(
                            'version', CAST(endVersion + 1 AS TEXT),
                            'changes', json_array(json_array({tl}, {old_pk}))
                        )
                    )
                WHERE startVersion = (SELECT MAX(startVersion) FROM _zsync_log_segments)
                  AND captureMode = 0;
                {enforce_limit}
            END"
        ));
    }
    out
}
