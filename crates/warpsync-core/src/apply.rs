use std::collections::BTreeMap;
use warpsync_protocol::{RowKey, RowMap, RowOp};

/// Applies a single row operation to a keyed table map.
pub fn apply_op(rows: &mut BTreeMap<RowKey, RowMap>, op: &RowOp) {
    match op {
        RowOp::Upsert { table, id, row } => {
            rows.insert(RowKey::new(table.clone(), id.clone()), row.clone());
        }
        RowOp::Patch { table, id, fields } => {
            let entry = rows
                .entry(RowKey::new(table.clone(), id.clone()))
                .or_default();
            for (k, v) in fields {
                entry.insert(k.clone(), v.clone());
            }
        }
        RowOp::Delete { table, id } => {
            rows.remove(&RowKey::new(table.clone(), id.clone()));
        }
    }
}

/// Applies a slice of row operations in order.
pub fn apply_ops(rows: &mut BTreeMap<RowKey, RowMap>, ops: &[RowOp]) {
    for op in ops {
        apply_op(rows, op);
    }
}
