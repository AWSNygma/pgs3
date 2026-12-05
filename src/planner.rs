//! Finds row-key restrictions for a statement so a table read can use a primary-key GET or
//! an index LIST instead of listing every row object.
//!
//! The restriction only narrows which rows are fetched; GlueSQL still evaluates the full
//! WHERE clause, so a restriction must never exclude a row that could match. That is why
//! only top-level AND equalities (and IN lists) are used, LEFT JOIN conditions only narrow
//! the nullable side, and tables that appear more than once are left alone.

use std::collections::{BTreeSet, HashMap};
use std::ops::ControlFlow;
use std::str::FromStr;

use gluesql_core::data::{Key, Value};
use sqlparser::ast::{
    BinaryOperator, Expr, JoinConstraint, JoinOperator, SetExpr, Statement, TableFactor, TableWithJoins,
    Value as SqlValue,
};

use crate::rowstore::{val_seg, TableDef};
use crate::sql::object_last;

#[derive(Debug, Clone)]
pub enum Probe {
    Keys(Vec<Key>),
    /// LIST these index prefixes (one per combination of bound values).
    Index { name: String, prefixes: Vec<Vec<String>> },
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct Col(String, String); // (table, column)

fn literal(e: &Expr) -> Option<Value> {
    match e {
        Expr::Value(SqlValue::Number(n, _)) => {
            let s = n.to_string();
            s.parse::<i64>().map(Value::I64).ok().or_else(|| rust_decimal::Decimal::from_str(&s).ok().map(Value::Decimal))
        }
        Expr::Value(SqlValue::SingleQuotedString(s)) => Some(Value::Str(s.clone())),
        Expr::Value(SqlValue::Boolean(b)) => Some(Value::Bool(*b)),
        Expr::UnaryOp { op: sqlparser::ast::UnaryOperator::Minus, expr } => match literal(expr)? {
            Value::I64(i) => Some(Value::I64(-i)),
            Value::Decimal(d) => Some(Value::Decimal(-d)),
            _ => None,
        },
        Expr::TypedString { value, .. } => Some(Value::Str(value.clone())),
        Expr::Nested(e) => literal(e),
        _ => None,
    }
}

struct Scope<'a> {
    aliases: HashMap<String, String>, // alias or name -> table
    defs: &'a HashMap<String, TableDef>,
}

impl Scope<'_> {
    fn col(&self, e: &Expr) -> Option<Col> {
        match e {
            Expr::CompoundIdentifier(p) if p.len() >= 2 => {
                let t = self.aliases.get(&p[p.len() - 2].value)?;
                Some(Col(t.clone(), p[p.len() - 1].value.clone()))
            }
            Expr::Identifier(i) => {
                let owners: Vec<&String> = self
                    .aliases
                    .values()
                    .filter(|t| self.defs.get(*t).map(|d| d.col_id(&i.value).is_some()).unwrap_or(false))
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect();
                if owners.len() == 1 {
                    Some(Col(owners[0].clone(), i.value.clone()))
                } else {
                    None
                }
            }
            Expr::Nested(e) => self.col(e),
            _ => None,
        }
    }
}

fn conjuncts<'e>(e: &'e Expr, out: &mut Vec<&'e Expr>) {
    match e {
        Expr::BinaryOp { left, op: BinaryOperator::And, right } => {
            conjuncts(left, out);
            conjuncts(right, out);
        }
        Expr::Nested(inner) => conjuncts(inner, out),
        other => out.push(other),
    }
}

#[derive(Default)]
struct Classes {
    parent: HashMap<Col, Col>,
    values: HashMap<Col, Vec<Value>>,
}

impl Classes {
    fn find(&mut self, c: &Col) -> Col {
        let p = self.parent.get(c).cloned().unwrap_or_else(|| c.clone());
        if &p == c {
            return p;
        }
        let r = self.find(&p);
        self.parent.insert(c.clone(), r.clone());
        r
    }
    fn union(&mut self, a: &Col, b: &Col) {
        let (ra, rb) = (self.find(a), self.find(b));
        if ra != rb {
            let vals = self.values.remove(&rb).unwrap_or_default();
            self.values.entry(ra.clone()).or_default().extend(vals);
            self.parent.insert(rb, ra);
        }
    }
    fn bind(&mut self, c: &Col, v: Vec<Value>) {
        let r = self.find(c);
        let e = self.values.entry(r).or_default();
        // Two different constraints on one class: either set is a valid superset.
        if e.is_empty() || v.len() < e.len() {
            *e = v;
        }
    }
    fn get(&mut self, c: &Col) -> Option<Vec<Value>> {
        let r = self.find(c);
        self.values.get(&r).cloned().filter(|v| !v.is_empty())
    }
}

fn learn(e: &Expr, scope: &Scope, cls: &mut Classes) {
    match e {
        Expr::BinaryOp { left, op: BinaryOperator::Eq, right } => match (scope.col(left), scope.col(right), literal(left), literal(right)) {
            (Some(a), Some(b), _, _) => cls.union(&a, &b),
            (Some(a), None, _, Some(v)) | (None, Some(a), Some(v), _) => cls.bind(&a, vec![v]),
            _ => {}
        },
        Expr::InList { expr, list, negated: false } => {
            if let Some(c) = scope.col(expr) {
                let vals: Option<Vec<Value>> = list.iter().map(literal).collect();
                if let Some(v) = vals {
                    if !v.is_empty() && v.len() <= 256 {
                        cls.bind(&c, v);
                    }
                }
            }
        }
        _ => {}
    }
}

fn table_of(f: &TableFactor) -> Option<(String, String)> {
    match f {
        TableFactor::Table { name, alias, .. } => {
            let t = object_last(name);
            let a = alias.as_ref().map(|a| a.name.value.clone()).unwrap_or_else(|| t.clone());
            Some((a, t))
        }
        _ => None,
    }
}

fn cast(v: &Value, def: &TableDef, col: &str) -> Option<Value> {
    let ty = &def.columns().iter().find(|c| c.name == col)?.data_type;
    v.cast(ty).ok()
}

/// Restrictions per table for this statement.
pub fn plan(stmt: &Statement, defs: &HashMap<String, TableDef>) -> HashMap<String, Probe> {
    let mut out = HashMap::new();
    // Tables mentioned more than once (self-joins, subqueries) are not restricted.
    let mut counts: HashMap<String, usize> = HashMap::new();
    let _ = sqlparser::ast::visit_relations(stmt, |r| {
        *counts.entry(object_last(r)).or_default() += 1;
        ControlFlow::<()>::Continue(())
    });
    let (from, selection): (Vec<&TableWithJoins>, Option<&Expr>) = match stmt {
        Statement::Query(q) => match &*q.body {
            SetExpr::Select(sel) => (sel.from.iter().collect(), sel.selection.as_ref()),
            _ => return out,
        },
        Statement::Update { table, selection, from: None, .. } => (vec![table], selection.as_ref()),
        Statement::Delete(d) => match &d.from {
            sqlparser::ast::FromTable::WithFromKeyword(t) | sqlparser::ast::FromTable::WithoutKeyword(t) => {
                (t.iter().collect(), d.selection.as_ref())
            }
        },
        _ => return out,
    };
    let mut scope = Scope { aliases: HashMap::new(), defs };
    let mut inner_on: Vec<&Expr> = Vec::new();
    let mut left_on: Vec<(String, &Expr)> = Vec::new();
    for twj in &from {
        if let Some((a, t)) = table_of(&twj.relation) {
            scope.aliases.insert(a, t);
        }
        for j in &twj.joins {
            let Some((a, t)) = table_of(&j.relation) else { continue };
            scope.aliases.insert(a, t.clone());
            match &j.join_operator {
                JoinOperator::Inner(JoinConstraint::On(e)) => conjuncts(e, &mut inner_on),
                JoinOperator::LeftOuter(JoinConstraint::On(e)) => {
                    let mut v = Vec::new();
                    conjuncts(e, &mut v);
                    left_on.extend(v.into_iter().map(|x| (t.clone(), x)));
                }
                _ => {}
            }
        }
    }
    let mut cls = Classes::default();
    let mut top = Vec::new();
    if let Some(w) = selection {
        conjuncts(w, &mut top);
    }
    for e in top.iter().chain(inner_on.iter()) {
        learn(e, &scope, &mut cls);
    }
    // LEFT JOIN ... ON nullable.col = <bound>: narrows only the nullable table.
    let mut extra: HashMap<Col, Vec<Value>> = HashMap::new();
    for (t, e) in &left_on {
        if let Expr::BinaryOp { left, op: BinaryOperator::Eq, right } = e {
            for (a, b) in [(left, right), (right, left)] {
                if let Some(ca) = scope.col(a).filter(|c| &c.0 == t) {
                    let vals = literal(b).map(|v| vec![v]).or_else(|| scope.col(b).filter(|c| &c.0 != t).and_then(|cb| cls.get(&cb)));
                    if let Some(v) = vals {
                        extra.insert(ca, v);
                    }
                }
            }
        }
    }
    let tables: BTreeSet<String> = scope.aliases.values().cloned().collect();
    for t in tables {
        if counts.get(&t).copied().unwrap_or(0) != 1 {
            continue;
        }
        let Some(def) = defs.get(&t) else { continue };
        let mut bound = |c: &str| -> Option<Vec<Value>> {
            let col = Col(t.clone(), c.to_owned());
            let v = extra.get(&col).cloned().or_else(|| cls.get(&col))?;
            v.iter().map(|x| cast(x, def, c)).collect()
        };
        // Single-column primary key.
        if let Some(i) = def.pk_index() {
            let name = def.columns()[i].name.clone();
            if let Some(vals) = bound(&name) {
                let keys: Option<Vec<Key>> = vals.into_iter().map(|v| Key::try_from(v).ok()).collect();
                if let Some(k) = keys {
                    out.insert(t.clone(), Probe::Keys(k));
                    continue;
                }
            }
        }
        // Composite primary key (all columns bound, single value each).
        if def.key_cols.len() > 1 {
            let parts: Option<Vec<Value>> =
                def.key_cols.iter().map(|c| bound(c).filter(|v| v.len() == 1).map(|mut v| v.remove(0))).collect();
            if let Some(parts) = parts {
                let refs: Vec<&Value> = parts.iter().collect();
                out.insert(t.clone(), Probe::Keys(vec![Key::Str(serde_json::to_string(&refs).unwrap_or_default())]));
                continue;
            }
        }
        // Longest bound prefix of any secondary index.
        let mut best: Option<(usize, bool, String, Vec<Vec<String>>)> = None;
        let key_cols = def.row_key_cols();
        for idx in def.meta.indexes.iter().filter(|i| !(i.primary && i.columns == key_cols)) {
            let mut prefixes: Vec<Vec<String>> = vec![vec![]];
            let mut n = 0;
            for c in &idx.columns {
                match bound(c) {
                    Some(vals) if prefixes.len() * vals.len() <= 256 => {
                        prefixes = prefixes
                            .iter()
                            .flat_map(|p| vals.iter().map(move |v| [p.clone(), vec![val_seg(v)]].concat()))
                            .collect();
                        n += 1;
                    }
                    _ => break,
                }
            }
            if n > 0 && best.as_ref().map(|b| (n, idx.unique) > (b.0, b.1)).unwrap_or(true) {
                best = Some((n, idx.unique, idx.name.clone(), prefixes));
            }
        }
        if let Some((_, _, name, prefixes)) = best {
            out.insert(t.clone(), Probe::Index { name, prefixes });
        }
    }
    out
}
