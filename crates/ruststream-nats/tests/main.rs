//! The integration suite, one test binary: each file under `tests/` is a module of it.

mod live;

mod asyncapi_nats;
mod both_modes;
mod conformance_nats;
mod fixtures;
mod handlers;
mod in_process_nats;
mod integration_nats;
mod integration_nats_batch;
mod integration_nats_batch_ends;
mod integration_nats_batch_panic;
mod integration_nats_batch_pulls;
mod integration_nats_batch_slow;
mod integration_nats_consumer;
mod integration_nats_max_deliver;
mod integration_nats_retry;
mod integration_nats_shutdown;
mod lent;
mod prelude_names;
mod publish_allocations;
mod raw;
mod refusals;
mod stated_headers;
