mod book;
mod capture;
mod feed;
mod local_book;

use pyo3::{exceptions::PyValueError, prelude::*};

fn engine_error(error: pmkt_engine::Error) -> PyErr {
    PyValueError::new_err(error.to_string())
}

#[pymodule]
fn _native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<capture::PackedWriter>()?;
    module.add_class::<capture::PackedReader>()?;
    module.add_class::<feed::ShardFeed>()?;
    module.add_function(wrap_pyfunction!(book::book_integrity, module)?)?;
    module.add_function(wrap_pyfunction!(local_book::update_market_book, module)?)?;
    module.add_function(wrap_pyfunction!(local_book::update_kalshi_book, module)?)?;
    Ok(())
}
