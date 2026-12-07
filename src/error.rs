// Copyright 2025 Stoolap Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;

/// The exception every Stoolap error is raised as.
///
/// `kind` is the engine's stable snake_case name for the error
/// (`not_null_constraint`, `write_conflict`, `parse`, ...), or `driver`
/// for an error the binding itself raised. `retryable` is true when the
/// engine says the same statement may succeed if run again, as for a
/// write conflict with another transaction.
#[pyclass(extends = PyRuntimeError, name = "StoolapError", module = "stoolap")]
pub struct StoolapError {
    #[pyo3(get)]
    message: String,
    #[pyo3(get)]
    kind: String,
    #[pyo3(get)]
    retryable: bool,
}

#[pymethods]
impl StoolapError {
    #[new]
    #[pyo3(signature = (message, kind = "driver", retryable = false))]
    fn new(message: String, kind: &str, retryable: bool) -> Self {
        StoolapError {
            message,
            kind: kind.to_string(),
            retryable,
        }
    }

    fn __str__(&self) -> &str {
        &self.message
    }

    fn __repr__(&self) -> String {
        format!("StoolapError({:?}, kind={:?})", self.message, self.kind)
    }
}

/// Convert a stoolap::Error into a PyErr carrying its kind and retryability.
pub fn to_py(err: stoolap::Error) -> PyErr {
    PyErr::new::<StoolapError, _>((err.to_string(), err.kind(), err.is_retryable()))
}

/// An error raised by the binding itself, not by the engine.
pub fn driver_err(message: &str) -> PyErr {
    PyErr::new::<StoolapError, _>((message.to_string(), "driver", false))
}
