//! Plan table version history (`Dated` and `PlanHistory`).

use crate::plan::{BindingRow, InstanceRow, Json, Rows, TemplateRow};
use crate::series::types::Epoch;
use std::collections::BTreeSet;

/// A row of a plan table, with the epochs it was active.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Dated<T> {
    /// The row.
    pub row: T,
    /// The epoch that added it.
    pub since: Epoch,
    /// The epoch that ended it, or `None` while it is active.
    pub until: Option<Epoch>,
}

/// Every row the three plan tables have held, with its epochs: what a
/// store's plan tables hold, since pruning removes none.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PlanHistory {
    /// Rows of `templates`.
    pub templates: Vec<Dated<TemplateRow>>,
    /// Rows of `instances`.
    pub instances: Vec<Dated<InstanceRow>>,
    /// Rows of `bindings`.
    pub bindings: Vec<Dated<BindingRow>>,
}

impl PlanHistory {
    /// Plan rows using the same JSON fields as a plan, with each row's
    /// `since` and `until` epochs added.
    pub fn json(&self) -> Json {
        use crate::series::log::{binding_row_json, instance_row_json, template_row_json};

        fn dated<T>(rows: &[Dated<T>], encode: fn(&T) -> Json) -> Json {
            rows.iter()
                .map(|dated| {
                    let mut row = encode(&dated.row);
                    row["since"] = Json::from(dated.since);
                    row["until"] = Json::from(dated.until);
                    row
                })
                .collect()
        }
        Json::Object(
            [
                (
                    "templates".into(),
                    dated(&self.templates, template_row_json),
                ),
                (
                    "instances".into(),
                    dated(&self.instances, instance_row_json),
                ),
                ("bindings".into(), dated(&self.bindings, binding_row_json)),
            ]
            .into_iter()
            .collect(),
        )
    }

    /// The same rows, each table sorted, for comparing histories.
    pub fn sorted(mut self) -> Self {
        self.templates.sort();
        self.instances.sort();
        self.bindings.sort();
        self
    }

    /// The rows active at `epoch`.
    pub fn at(&self, epoch: Epoch) -> Rows {
        fn current<T: Clone + Ord>(rows: &[Dated<T>], epoch: Epoch) -> BTreeSet<T> {
            rows.iter()
                .filter(|r| r.since <= epoch && r.until.is_none_or(|u| u > epoch))
                .map(|r| r.row.clone())
                .collect()
        }
        Rows {
            templates: current(&self.templates, epoch),
            instances: current(&self.instances, epoch),
            bindings: current(&self.bindings, epoch),
        }
    }

    /// The rows the snapshot at `through` can see, a row that ends after
    /// `through` with no `until`. With `after`, only the rows that began or
    /// ended in `(after, through]`: what [`crate::series::Store::plan_versions`] returns.
    pub fn seen(&self, through: Epoch, after: Option<Epoch>) -> Self {
        fn seen<T: Clone>(
            rows: &[Dated<T>],
            through: Epoch,
            after: Option<Epoch>,
        ) -> Vec<Dated<T>> {
            rows.iter()
                .filter(|r| r.since <= through)
                .filter(|r| {
                    after.is_none_or(|a| {
                        r.since > a || r.until.is_some_and(|u| u > a && u <= through)
                    })
                })
                .map(|r| Dated {
                    row: r.row.clone(),
                    since: r.since,
                    until: r.until.filter(|u| *u <= through),
                })
                .collect()
        }
        Self {
            templates: seen(&self.templates, through, after),
            instances: seen(&self.instances, through, after),
            bindings: seen(&self.bindings, through, after),
        }
        .sorted()
    }

    /// Ends the active rows in `ended` and adds those in `added`, at `epoch`.
    pub fn apply(&mut self, epoch: Epoch, ended: &Rows, added: &Rows) {
        fn end<T: Ord>(rows: &mut [Dated<T>], ended: &BTreeSet<T>, epoch: Epoch) {
            for r in rows
                .iter_mut()
                .filter(|r| r.until.is_none() && ended.contains(&r.row))
            {
                r.until = Some(epoch);
            }
        }
        fn add<T: Clone>(rows: &mut Vec<Dated<T>>, added: &BTreeSet<T>, epoch: Epoch) {
            rows.extend(added.iter().map(|row| Dated {
                row: row.clone(),
                since: epoch,
                until: None,
            }));
        }
        end(&mut self.templates, &ended.templates, epoch);
        end(&mut self.instances, &ended.instances, epoch);
        end(&mut self.bindings, &ended.bindings, epoch);
        add(&mut self.templates, &added.templates, epoch);
        add(&mut self.instances, &added.instances, epoch);
        add(&mut self.bindings, &added.bindings, epoch);
    }
}
