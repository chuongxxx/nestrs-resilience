#[path = "services/circuit-breaker.rs"]
mod circuit_breaker;
#[path = "resilience.module.rs"]
mod resilience_module;
#[path = "resilience.service.rs"]
mod resilience_service;

pub use circuit_breaker::CircuitBreakerOptions;
pub use resilience_module::ResilienceModule;
pub use resilience_service::{
    PolicyOptions, ResilienceError, ResiliencePolicy, ResilienceService, RetryOptions,
};
pub use tokio_util::sync::CancellationToken;

#[path = "services/opossum-circuit.rs"]
mod opossum_circuit;
pub use opossum_circuit::{
    OpossumCircuit, OpossumCircuitError, OpossumCircuitOptions, OpossumCircuitPhase,
    OpossumCircuitRegistry, OpossumCircuitSnapshot, OpossumConfigError,
};
