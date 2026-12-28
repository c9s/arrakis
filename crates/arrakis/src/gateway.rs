//! `arrakis gateway`: several market data servers served as one.

use std::net::SocketAddr;
use std::path::Path;

use anyhow::Context as _;
use arrakis_marketdata_service::gateway::{Gateway, GatewayConfig};

fn load(path: &Path) -> anyhow::Result<GatewayConfig> {
    let text =
        std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    toml::from_str(&text).with_context(|| format!("parsing {}", path.display()))
}

pub async fn serve(path: &Path, listen: Option<SocketAddr>) -> anyhow::Result<()> {
    let config = load(path)?;
    let addr = listen.unwrap_or(config.listen);
    Gateway::new(config)
        .with_context(|| format!("checking {}", path.display()))?
        .serve(addr, crate::shutdown_signal())
        .await
        .context("market data gateway")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_example_config_is_valid() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/gateway.toml");
        Gateway::new(load(&path).unwrap()).unwrap();
    }
}
