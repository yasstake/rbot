use pyo3::{prelude::*, types::PyDict};
use rbot_lib::common::{
    catalog_markets, catalog_metadata, catalog_version, get_market_config, MarketConfig,
};

/// Immutable market snapshot bundled with this build.
#[pyclass]
pub struct MarketCatalog;

#[pymethods]
impl MarketCatalog {
    #[staticmethod]
    fn version() -> &'static str {
        catalog_version()
    }

    #[staticmethod]
    fn status<'py>(py: Python<'py>, exchange: &str) -> PyResult<Bound<'py, PyDict>> {
        let (as_of, ccxt, total, active) = catalog_metadata(exchange)?;
        let status = PyDict::new(py);
        status.set_item("source", "embedded")?;
        status.set_item("version", catalog_version())?;
        status.set_item("as_of", as_of)?;
        status.set_item("ccxt", ccxt)?;
        status.set_item("total", total)?;
        status.set_item("active", active)?;
        Ok(status)
    }

    #[staticmethod]
    #[pyo3(signature=(exchange, kind=None, active_only=true))]
    fn symbols(
        exchange: &str,
        kind: Option<&str>,
        active_only: bool,
    ) -> PyResult<Vec<String>> {
        Ok(catalog_markets(exchange, kind, active_only)?
            .into_iter()
            .map(|m| m.unified_symbol)
            .collect())
    }

    #[staticmethod]
    fn market(exchange: &str, symbol: &str) -> PyResult<MarketConfig> {
        Ok(get_market_config(exchange, symbol)?)
    }
}
