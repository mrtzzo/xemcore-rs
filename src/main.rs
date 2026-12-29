#![recursion_limit = "512"]
#![allow(
    dead_code,
    unused_imports,
    unused_variables,
    unused_mut,
    unused_assignments,
    clippy::all
)]
mod app;
mod app_cmds;
mod bn;
mod bt;
mod cli;
mod creds;
mod ctl;
mod eng;
mod logx;
mod mkt;
mod store;
mod sup;
#[cfg(test)]
mod sup_tests;
mod sysmon;
mod tg;
mod web;
#[cfg(test)]
mod web_tests;
mod xt;
fn main() {
    cli::run();
}
