//! Anonymous usage reporting.

mod env;
mod event;
mod report;
mod send;
#[cfg(test)]
mod test_support;

pub(crate) use report::report_once;
