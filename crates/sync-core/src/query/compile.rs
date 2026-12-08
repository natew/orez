// compile a validated Zero v51 AST into a SQLite SELECT over the root table's
// rows, with positional `?` bindings ONLY — never any string interpolation of a
// value. correlated EXISTS/NOT EXISTS become SQL EXISTS subqueries; orderBy gets
// a stable primary-key tie-breaker appended; limit and start cursor bound the
// result. columns and tables are validated against the schema (unknown ->
// rejection). related OUTPUT subqueries are handled by membership, not here;
// this compiles the ROOT row-set a query selects.

use std::collections::BTreeSet;

use crate::db::SqlValue;
use crate::error::EngineError;
use crate::schema::{Tables, quote_ident};

use super::ast::{
    Ast, Condition, CorrelatedSubquery, OrderPart, RightVal, Scalar, SimpleOp, ValueRef,
};
use super::transaction::compile_sqlite_like;

// the SQL operator for the binary comparison ops (not IN/LIKE, which compile
// to their own shapes)
fn binary_op_sql(op: &SimpleOp) -> &'static str {
    match op {
        SimpleOp::Eq => "=",
        SimpleOp::Ne => "!=",
        SimpleOp::Is => "IS",
        SimpleOp::IsNot => "IS NOT",
        SimpleOp::Lt => "<",
        SimpleOp::Gt => ">",
        SimpleOp::Le => "<=",
        SimpleOp::Ge => ">=",
        _ => unreachable!("binary_op_sql called on a non-binary op"),
    }
}

pub struct CompiledQuery {
    pub sql: String,
    pub params: Vec<SqlValue>,
    // every table the row-set depends on (root + EXISTS-subquery tables), sorted
    pub dependency_tables: Vec<String>,
    // the root table's primary key, for membership keying
    pub primary_key: Vec<String>,
}

fn reject(msg: impl Into<String>) -> EngineError {
    EngineError::bad_request(msg)
}

fn scalar_to_sql(s: &Scalar) -> SqlValue {
    match s {
        Scalar::Null => SqlValue::Null,
        // sqlite has no boolean type; booleans are stored 0/1 (matches the
        // engine's toZeroValue conversion on the way out)
        Scalar::Bool(b) => SqlValue::Integer(if *b { 1 } else { 0 }),
        Scalar::Int(i) => SqlValue::Integer(*i),
        Scalar::Float(f) => SqlValue::Real(*f),
        Scalar::Text(t) => SqlValue::Text(t.clone()),
    }
}

struct Compiler<'a> {
    tables: &'a Tables,
    params: Vec<SqlValue>,
    deps: BTreeSet<String>,
    next_alias: usize,
}

impl<'a> Compiler<'a> {
    fn new(tables: &'a Tables) -> Self {
        Compiler {
            tables,
            params: Vec::new(),
            deps: BTreeSet::new(),
            next_alias: 0,
        }
    }

    fn alias(&mut self) -> String {
        let a = format!("q{}", self.next_alias);
        self.next_alias += 1;
        a
    }

    fn check_table(&mut self, table: &str) -> Result<(), EngineError> {
        if self.tables.get(table).is_none() {
            return Err(reject(format!("unknown table '{table}'")));
        }
        self.deps.insert(table.to_string());
        Ok(())
    }

    fn check_column(&self, table: &str, column: &str) -> Result<(), EngineError> {
        let spec = self
            .tables
            .get(table)
            .ok_or_else(|| reject(format!("unknown table '{table}'")))?;
        if spec.column_type(column).is_none() {
            return Err(reject(format!("unknown column '{table}.{column}'")));
        }
        Ok(())
    }

    fn physical_table(&self, table: &str) -> Result<&str, EngineError> {
        self.tables
            .physical_name(table)
            .ok_or_else(|| reject(format!("unknown table '{table}'")))
    }

    fn physical_column(&self, table: &str, column: &str) -> Result<&str, EngineError> {
        self.check_column(table, column)?;
        self.tables
            .physical_column(table, column)
            .ok_or_else(|| reject(format!("unknown column '{table}.{column}'")))
    }

    fn qualified_column(
        &self,
        table: &str,
        alias: &str,
        column: &str,
    ) -> Result<String, EngineError> {
        Ok(format!(
            "{}.{}",
            quote_ident(alias),
            quote_ident(self.physical_column(table, column)?)
        ))
    }

    // the root query: SELECT physical columns AS logical keys FROM the physical
    // table WHERE ...
    // ORDER BY ... LIMIT ?
    // `pool` restricts the rows to a JSON array of primary keys (each an array
    // in primary-key order), bound as the first parameter. the pool drives the
    // join, so the table is reached by key seeks whatever its other indexes.
    fn compile_root(&mut self, ast: &Ast, pool: Option<String>) -> Result<String, EngineError> {
        self.check_table(&ast.table)?;
        let alias = self.alias();
        let projection = self
            .tables
            .projected_columns(&ast.table, Some(&alias))
            .expect("validated table has projected columns");
        let table = quote_ident(self.physical_table(&ast.table)?);
        let mut wheres: Vec<String> = Vec::new();
        let mut sql = match pool {
            None => format!(
                "SELECT {projection} FROM {table} AS {}",
                quote_ident(&alias)
            ),
            Some(pool) => {
                self.params.push(SqlValue::Text(pool));
                let spec = self.tables.get(&ast.table).expect("validated table");
                for (i, pk) in spec.primary_key.iter().enumerate() {
                    wheres.push(format!(
                        "{} = json_extract(_zsync_pool.value, '$[{i}]')",
                        self.qualified_column(&ast.table, &alias, pk)?
                    ));
                }
                format!(
                    "SELECT {projection} FROM json_each(?) AS _zsync_pool CROSS JOIN {table} AS {}",
                    quote_ident(&alias)
                )
            }
        };

        // validate ordering columns up front so start-cursor / order-by can rely
        // on them existing
        for part in &ast.order_by {
            self.check_column(&ast.table, &part.column)?;
        }

        if let Some(cond) = &ast.where_ {
            wheres.push(self.compile_condition(cond, &ast.table, &alias)?);
        }
        if let Some(cursor) = self.compile_start(ast, &alias)? {
            wheres.push(cursor);
        }
        if !wheres.is_empty() {
            sql.push_str(" WHERE ");
            sql.push_str(&wheres.join(" AND "));
        }

        sql.push_str(&self.compile_order_by(ast, &alias)?);

        if let Some(limit) = ast.limit {
            sql.push_str(" LIMIT ?");
            self.params.push(SqlValue::Integer(limit));
        }
        Ok(sql)
    }

    // the ORDER BY terms ("alias.col DIR") for an ast: its orderBy columns plus a
    // stable primary-key tie-breaker. shared by the root ORDER BY and the
    // per-parent window's ROW_NUMBER ordering so ranking is deterministic.
    fn order_by_terms(&self, ast: &Ast, alias: &str) -> Result<Vec<String>, EngineError> {
        let spec = self.tables.get(&ast.table).unwrap();
        let mut parts: Vec<String> = Vec::new();
        let mut seen: BTreeSet<&str> = BTreeSet::new();
        for OrderPart { column, desc } in &ast.order_by {
            self.check_column(&ast.table, column)?;
            seen.insert(column.as_str());
            parts.push(format!(
                "{}.{} {}",
                quote_ident(alias),
                quote_ident(self.physical_column(&ast.table, column)?),
                if *desc { "DESC" } else { "ASC" }
            ));
        }
        // stable tie-breaker: append pk columns not already ordered, ascending
        for pk in &spec.primary_key {
            if !seen.contains(pk.as_str()) {
                parts.push(format!(
                    "{}.{} ASC",
                    quote_ident(alias),
                    quote_ident(self.physical_column(&ast.table, pk)?)
                ));
            }
        }
        Ok(parts)
    }

    // orderBy with a stable primary-key tie-breaker appended
    fn compile_order_by(&self, ast: &Ast, alias: &str) -> Result<String, EngineError> {
        let parts = self.order_by_terms(ast, alias)?;
        if parts.is_empty() {
            Ok(String::new())
        } else {
            Ok(format!(" ORDER BY {}", parts.join(", ")))
        }
    }

    // keyset cursor: rows strictly (or inclusively) after the bound, in the
    // ordering (orderBy columns then pk). built as a lexicographic OR-of-ANDs so
    // it uses only positional binds.
    fn compile_start(&mut self, ast: &Ast, alias: &str) -> Result<Option<String>, EngineError> {
        let Some(bound) = &ast.start else {
            return Ok(None);
        };
        let spec = self.tables.get(&ast.table).unwrap();
        // the ordering keys = orderBy columns + pk tie-breaker (all ascending
        // unless the orderBy says otherwise)
        let mut keys: Vec<(String, bool)> = Vec::new(); // (column, desc)
        let mut seen: BTreeSet<&str> = BTreeSet::new();
        for OrderPart { column, desc } in &ast.order_by {
            keys.push((column.clone(), *desc));
            seen.insert(column.as_str());
        }
        for pk in &spec.primary_key {
            if !seen.contains(pk.as_str()) {
                keys.push((pk.clone(), false));
            }
        }
        // the bound row must carry a value for every ordering key
        let value_for = |col: &str| bound.row.iter().find(|(c, _)| c == col).map(|(_, v)| v);
        for (col, _) in &keys {
            if value_for(col).is_none() {
                return Err(reject(format!("start.row missing ordering key '{col}'")));
            }
        }

        // lexicographic "after": OR over prefixes — for key i, all earlier keys
        // equal and key i strictly past the bound (direction-aware). the last
        // clause is inclusive when the bound is inclusive. NULL is the smallest
        // value (stock ZQL compareValues: null === null, null < anything; SQLite
        // ASC-nulls-first), so a null cursor component uses IS NULL / IS NOT NULL
        // branches rather than `col {><} NULL`, which SQLite evaluates to NULL and
        // would drop every later row.
        let mut clauses: Vec<String> = Vec::new();
        for i in 0..keys.len() {
            let mut ands: Vec<String> = Vec::new();
            // earlier keys equal the cursor (null === null -> IS NULL)
            for (col, _) in keys.iter().take(i) {
                let colq = self.qualified_column(&ast.table, alias, col)?;
                match value_for(col).unwrap() {
                    Scalar::Null => ands.push(format!("{colq} IS NULL")),
                    v => {
                        ands.push(format!("{colq} = ?"));
                        self.params.push(scalar_to_sql(v));
                    }
                }
            }
            // key i strictly (or inclusively) past the cursor, null-aware
            let (col, desc) = &keys[i];
            let colq = self.qualified_column(&ast.table, alias, col)?;
            let inclusive = i == keys.len() - 1 && !bound.exclusive;
            let v = value_for(col).unwrap();
            let cmp = match (*desc, inclusive, matches!(v, Scalar::Null)) {
                // ascending (null smallest): col sorts after the cursor value
                (false, false, true) => format!("{colq} IS NOT NULL"),
                (false, true, true) => "1".to_string(),
                (false, false, false) => {
                    self.params.push(scalar_to_sql(v));
                    format!("{colq} > ?")
                }
                (false, true, false) => {
                    self.params.push(scalar_to_sql(v));
                    format!("{colq} >= ?")
                }
                // descending (null largest in traversal): col sorts before the value
                (true, false, true) => "0".to_string(),
                (true, true, true) => format!("{colq} IS NULL"),
                (true, false, false) => {
                    self.params.push(scalar_to_sql(v));
                    format!("({colq} < ? OR {colq} IS NULL)")
                }
                (true, true, false) => {
                    self.params.push(scalar_to_sql(v));
                    format!("({colq} <= ? OR {colq} IS NULL)")
                }
            };
            ands.push(cmp);
            clauses.push(format!("({})", ands.join(" AND ")));
        }
        Ok(Some(format!("({})", clauses.join(" OR "))))
    }

    fn compile_condition(
        &mut self,
        cond: &Condition,
        table: &str,
        alias: &str,
    ) -> Result<String, EngineError> {
        match cond {
            Condition::Simple { op, left, right } => {
                self.compile_simple(op, left, right, table, alias)
            }
            Condition::And(conds) => self.compile_junction(conds, "AND", "1", table, alias),
            Condition::Or(conds) => self.compile_junction(conds, "OR", "0", table, alias),
            Condition::Exists { negated, related } => {
                self.compile_exists(*negated, related, table, alias)
            }
        }
    }

    fn compile_junction(
        &mut self,
        conds: &[Condition],
        joiner: &str,
        empty: &str,
        table: &str,
        alias: &str,
    ) -> Result<String, EngineError> {
        if conds.is_empty() {
            return Ok(empty.to_string());
        }
        let parts = conds
            .iter()
            .map(|c| self.compile_condition(c, table, alias))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(format!("({})", parts.join(&format!(" {joiner} "))))
    }

    fn compile_simple(
        &mut self,
        op: &SimpleOp,
        left: &ValueRef,
        right: &RightVal,
        table: &str,
        alias: &str,
    ) -> Result<String, EngineError> {
        let left_sql = match left {
            ValueRef::Column(col) => self.qualified_column(table, alias, col)?,
            ValueRef::Literal(s) => {
                self.params.push(scalar_to_sql(s));
                "?".to_string()
            }
        };
        match op {
            SimpleOp::In | SimpleOp::NotIn => {
                let RightVal::List(list) = right else {
                    return Err(reject("IN/NOT IN requires an array operand"));
                };
                let negate = matches!(op, SimpleOp::NotIn);
                if list.is_empty() {
                    // `x IN ()` is a syntax error; empty IN is false, empty NOT IN is true
                    return Ok(if negate { "1" } else { "0" }.to_string());
                }
                let holes = vec!["?"; list.len()].join(", ");
                for s in list {
                    self.params.push(scalar_to_sql(s));
                }
                let kw = if negate { "NOT IN" } else { "IN" };
                Ok(format!("{left_sql} {kw} ({holes})"))
            }
            SimpleOp::Like | SimpleOp::NotLike | SimpleOp::ILike | SimpleOp::NotILike => {
                let comparison = match right {
                    RightVal::Scalar(Scalar::Text(pattern)) => {
                        let (comparison, params) = compile_sqlite_like(
                            &left_sql,
                            pattern,
                            matches!(op, SimpleOp::ILike | SimpleOp::NotILike),
                        )?;
                        self.params.extend(params);
                        comparison
                    }
                    RightVal::Scalar(other) => {
                        self.params.push(scalar_to_sql(other));
                        if matches!(op, SimpleOp::ILike | SimpleOp::NotILike) {
                            format!("LOWER({left_sql}) GLOB LOWER(?)")
                        } else {
                            format!("{left_sql} GLOB ?")
                        }
                    }
                    RightVal::List(_) => return Err(reject("LIKE requires a scalar operand")),
                };
                let negate = matches!(op, SimpleOp::NotLike | SimpleOp::NotILike);
                if negate {
                    Ok(format!("NOT ({comparison})"))
                } else {
                    Ok(comparison)
                }
            }
            _ => {
                let right_sql = match right {
                    RightVal::Scalar(s) => {
                        self.params.push(scalar_to_sql(s));
                        "?".to_string()
                    }
                    RightVal::List(_) => {
                        return Err(reject("operator requires a scalar operand"));
                    }
                };
                Ok(format!("{left_sql} {} {right_sql}", binary_op_sql(op)))
            }
        }
    }

    fn compile_exists(
        &mut self,
        negated: bool,
        related: &CorrelatedSubquery,
        parent_table: &str,
        parent_alias: &str,
    ) -> Result<String, EngineError> {
        let child = &related.subquery;
        self.check_table(&child.table)?;

        // a bounded correlated EXISTS: a limit of 0 makes the subquery empty, so
        // existence is a constant (false for EXISTS, true for NOT EXISTS); a limit
        // >= 1 does not change whether ANY row exists and is ignored; a start
        // cursor restricts existence to rows past the cursor; orderBy has no effect
        // on existence.
        if child.limit == Some(0) {
            return Ok(if negated { "1" } else { "0" }.to_string());
        }

        let child_alias = self.alias();

        // correlation predicate: child.childField[i] = parent.parentField[i]
        let mut corr: Vec<String> = Vec::new();
        for (pf, cf) in related.parent_field.iter().zip(related.child_field.iter()) {
            self.check_column(parent_table, pf)?;
            self.check_column(&child.table, cf)?;
            corr.push(format!(
                "{}.{} = {}.{}",
                quote_ident(&child_alias),
                quote_ident(self.physical_column(&child.table, cf)?),
                quote_ident(parent_alias),
                quote_ident(self.physical_column(parent_table, pf)?)
            ));
        }

        let mut wheres = corr;
        if let Some(cursor) = self.compile_start(child, &child_alias)? {
            wheres.push(cursor);
        }
        if let Some(cond) = &child.where_ {
            wheres.push(self.compile_condition(cond, &child.table, &child_alias)?);
        }
        let kw = if negated { "NOT EXISTS" } else { "EXISTS" };
        Ok(format!(
            "{kw} (SELECT 1 FROM {t} AS {a} WHERE {w})",
            t = quote_ident(self.physical_table(&child.table)?),
            a = quote_ident(&child_alias),
            w = wheres.join(" AND ")
        ))
    }
}

// a relevance probe: does any of a list of root-table primary-key rows match
// the query's predicate (EXISTS conditions included), ignoring order/limit?
// touched-pk narrowing (plan optimization: "narrow recomputation using touched
// primary keys") uses this to skip a query when no touched root row is a member
// or a match. one statement probes a whole list of keys, so a pull that saw
// many changed rows pays per list, not per row.
pub struct PredicateProbe {
    // `<table> AS <alias> WHERE <pk> = k.columnN AND <predicate> LIMIT 1`
    joined: String,
    pub params: Vec<SqlValue>,
    pub primary_key: Vec<String>,
}

impl PredicateProbe {
    // the probe for `keys` rows. bind each key's primary_key columns in order,
    // key after key, then `params`. the keys are a VALUES list CROSS JOINed as
    // the outer loop, which SQLite never reorders, so every key is a primary-key
    // lookup: with an IN list the planner, lacking statistics, may prefer an
    // index on a predicate column and scan every row it covers.
    pub fn sql(&self, keys: usize) -> String {
        let row = format!("({})", vec!["?"; self.primary_key.len()].join(", "));
        format!(
            "SELECT 1 FROM (VALUES {}) AS k CROSS JOIN {}",
            vec![row; keys].join(", "),
            self.joined
        )
    }
}

pub fn compile_predicate_probe(ast: &Ast, tables: &Tables) -> Result<PredicateProbe, EngineError> {
    super::opacity::validate_encrypted_column_usage(tables, ast)?;
    let mut c = Compiler::new(tables);
    c.check_table(&ast.table)?;
    let spec = tables
        .get(&ast.table)
        .ok_or_else(|| reject(format!("unknown table '{}'", ast.table)))?;
    let alias = c.alias();
    let mut wheres: Vec<String> = Vec::new();
    for (i, col) in spec.primary_key.iter().enumerate() {
        wheres.push(format!(
            "{}.{} = k.column{}",
            quote_ident(&alias),
            quote_ident(
                tables
                    .physical_column(&ast.table, col)
                    .expect("primary key column in table mapping")
            ),
            i + 1
        ));
    }
    if let Some(cond) = &ast.where_ {
        wheres.push(c.compile_condition(cond, &ast.table, &alias)?);
    }
    let joined = format!(
        "{} AS {} WHERE {} LIMIT 1",
        quote_ident(
            tables
                .physical_name(&ast.table)
                .expect("validated table has physical mapping")
        ),
        quote_ident(&alias),
        wheres.join(" AND ")
    );
    Ok(PredicateProbe {
        joined,
        params: c.params,
        primary_key: spec.primary_key.clone(),
    })
}

pub fn compile(ast: &Ast, tables: &Tables) -> Result<CompiledQuery, EngineError> {
    compile_over(ast, tables, None)
}

// the query evaluated over only the rows whose primary keys `pool` lists (see
// compile_root)
pub(crate) fn compile_over(
    ast: &Ast,
    tables: &Tables,
    pool: Option<String>,
) -> Result<CompiledQuery, EngineError> {
    super::opacity::validate_encrypted_column_usage(tables, ast)?;
    let mut c = Compiler::new(tables);
    let sql = c.compile_root(ast, pool)?;
    let primary_key = tables
        .get(&ast.table)
        .ok_or_else(|| reject(format!("unknown table '{}'", ast.table)))?
        .primary_key
        .clone();
    Ok(CompiledQuery {
        sql,
        params: c.params,
        dependency_tables: c.deps.into_iter().collect(),
        primary_key,
    })
}

// a related-output child row-set: the child rows belonging to the root query's
// matching rows (a `related` subquery emits these into the query result).
pub struct CompiledRelated {
    pub sql: String,
    pub params: Vec<SqlValue>,
    pub child_table: String,
    pub primary_key: Vec<String>,
}

// compile one related subquery into the child rows it contributes: child rows
// correlated (child.childField = parent.parentField) to a parent row-set given
// as its distinct correlation keys, one Vec per parent key (NULL-free: a NULL
// never correlates). keys are bound, not re-derived from the parent's SQL: an
// embedded parent query re-ran once per nesting level, and a bounded child
// probed it once per row of the whole child table, so every recompute read
// the child table end to end. bound keys let the child's correlation index
// seek just the parents' children. returns one statement per tile of keys
// within `bind_limit`; a tile holds whole correlation partitions, so a
// per-parent limit ranks the same rows tiled or not.
pub(crate) fn compile_related_of(
    parent_table: &str,
    rel: &CorrelatedSubquery,
    keys: &[Vec<SqlValue>],
    tables: &Tables,
    bind_limit: usize,
) -> Result<Vec<CompiledRelated>, EngineError> {
    let mut c = Compiler::new(tables);
    let child = &rel.subquery;
    c.check_table(&child.table)?;

    let rc = "rc";
    let mut corr_columns: Vec<String> = Vec::new();
    for (pf, cf) in rel.parent_field.iter().zip(rel.child_field.iter()) {
        c.check_column(parent_table, pf)?;
        corr_columns.push(c.qualified_column(&child.table, rc, cf)?);
    }
    let ct = quote_ident(
        tables
            .physical_name(&child.table)
            .expect("validated child table has physical mapping"),
    );
    let child_spec = tables
        .get(&child.table)
        .ok_or_else(|| reject(format!("unknown table '{}'", child.table)))?;
    let primary_key = child_spec.primary_key.clone();
    let child_projection = tables
        .projected_columns(&child.table, Some(rc))
        .expect("validated child table has projected columns");
    let logical_projection = child_spec
        .columns
        .iter()
        .map(|(logical, _)| {
            format!(
                "{}.{} AS {}",
                quote_ident(&format!("{rc}_w")),
                quote_ident(logical),
                quote_ident(logical)
            )
        })
        .collect::<Vec<_>>()
        .join(", ");

    // the child filter after the correlation: start cursor, then child where.
    // params in textual order: keys -> start cursor -> child where -> limit.
    let mut filters: Vec<String> = Vec::new();
    if let Some(cursor) = c.compile_start(child, rc)? {
        filters.push(cursor);
    }
    if let Some(cond) = &child.where_ {
        filters.push(c.compile_condition(cond, &child.table, rc)?);
    }
    let filter_params = std::mem::take(&mut c.params);

    // a bounded child (`.related('tasks', q => q.orderBy('rank').limit(3))` or a
    // `.one()`) ranks rows within each parent-correlation partition and keeps
    // the top N. the ROW_NUMBER rank alias must NOT collide with a real child
    // column, else `{rc}_w.<alias>` resolves to the application column and the
    // `<= limit` filter compares the wrong value (GAP-2c). derive one proven
    // absent from the child's schema. SQLite identifiers are ASCII
    // case-insensitive, so the absence check must be too (RESIDUAL-2c).
    let window = match child.limit {
        Some(limit) => {
            let order_terms = c.order_by_terms(child, rc)?;
            let mut rank_alias = String::from("_zsync_rn");
            while child_spec.columns.iter().any(|(col, _)| {
                col.eq_ignore_ascii_case(rank_alias.as_str())
                    || tables
                        .physical_column(&child.table, col)
                        .is_some_and(|physical| physical.eq_ignore_ascii_case(rank_alias.as_str()))
            }) {
                rank_alias.push('_');
            }
            Some((limit, order_terms, rank_alias))
        }
        None => None,
    };

    let width = corr_columns.len().max(1);
    let fixed = filter_params.len() + usize::from(window.is_some());
    let per_tile = (bind_limit.saturating_sub(fixed) / width).max(1);
    let lhs = if corr_columns.len() == 1 {
        corr_columns[0].clone()
    } else {
        format!("({})", corr_columns.join(", "))
    };
    let hole = if width == 1 {
        "?".to_string()
    } else {
        format!("({})", vec!["?"; width].join(", "))
    };
    let mut out = Vec::new();
    for tile in keys.chunks(per_tile) {
        let mut params: Vec<SqlValue> = tile.iter().flatten().cloned().collect();
        params.extend(filter_params.iter().cloned());
        let mut wheres = vec![format!(
            "{lhs} IN ({})",
            vec![hole.as_str(); tile.len()].join(", ")
        )];
        wheres.extend(filters.iter().cloned());
        let where_clause = wheres.join(" AND ");
        let sql = match &window {
            Some((limit, order_terms, rank_alias)) => {
                let order_sql = if order_terms.is_empty() {
                    String::new()
                } else {
                    format!(" ORDER BY {}", order_terms.join(", "))
                };
                params.push(SqlValue::Integer(*limit));
                format!(
                    "SELECT {logical_projection} FROM (SELECT {child_projection}, ROW_NUMBER() OVER (PARTITION BY {part}{order_sql}) AS {rank_alias} \
                     FROM {ct} AS {rc} WHERE {where_clause}) AS {rc}_w WHERE {rc}_w.{rank_alias} <= ?",
                    part = corr_columns.join(", "),
                )
            }
            // the start cursor (if any) already bounds an unlimited child, and
            // each child row matches exactly one key, so no dedupe is needed.
            None => format!("SELECT {child_projection} FROM {ct} AS {rc} WHERE {where_clause}"),
        };
        out.push(CompiledRelated {
            sql,
            params,
            child_table: child.table.clone(),
            primary_key: primary_key.clone(),
        });
    }
    Ok(out)
}
