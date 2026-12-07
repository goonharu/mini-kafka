//! Consumer groups through etcd (D10, D13): membership on leases, partition
//! ownership (Algorithm 1 of the Kafka paper) and guarded offset commits.
//!
//! Built only with the `group` Cargo feature (D7), so producer-only tools do not
//! depend on `etcd-client`. Key layout: `docs/contracts/etcd-keys.md`.

mod assign;

pub use assign::assign_range;
