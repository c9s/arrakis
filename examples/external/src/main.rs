//! An `arrakis` with parts of its own: the same commands, plus the `demo`
//! exchange, the `depth_ratio` feature kind and the `buy_once` strategy.

// Registered in their modules. If they were crates of their own, linking
// them would take a line each: `use my_exchange as _;`.
mod exchange;
mod feature;
mod strategy;

fn main() -> anyhow::Result<()> {
    arrakis::main()
}
