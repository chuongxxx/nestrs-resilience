use crate::{CancellationToken, CircuitBreakerOptions, circuit_breaker::CircuitBreaker};
use std::{
    collections::HashMap,
    future::Future,
    num::{NonZeroU32, NonZeroUsize},
    sync::Arc,
    time::Duration,
};
use tokio::sync::Semaphore;

#[derive(Clone, Copy, Debug)]
pub struct RetryOptions {
    pub attempts: NonZeroU32,
    pub delay: Duration,
    pub max_delay: Duration,
}

impl Default for RetryOptions {
    fn default() -> Self {
        Self {
            attempts: NonZeroU32::MIN,
            delay: Duration::ZERO,
            max_delay: Duration::from_secs(30),
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct PolicyOptions {
    pub timeout: Option<Duration>,
    pub retry: RetryOptions,
    pub bulkhead: Option<NonZeroUsize>,
    pub circuit_breaker: Option<CircuitBreakerOptions>,
}

#[derive(Clone)]
pub struct ResiliencePolicy {
    options: PolicyOptions,
    semaphore: Option<Arc<Semaphore>>,
    breaker: Option<Arc<CircuitBreaker>>,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ResilienceError<E> {
    #[error("operation failed")]
    Operation(E),
    #[error("resilience timeout")]
    Timeout,
    #[error("resilience circuit is open")]
    CircuitOpen,
    #[error("resilience bulkhead is full")]
    BulkheadFull,
    #[error("resilience operation was cancelled")]
    Cancelled,
}

impl ResiliencePolicy {
    pub fn new(options: PolicyOptions) -> Self {
        Self {
            options,
            semaphore: options
                .bulkhead
                .map(|limit| Arc::new(Semaphore::new(limit.get().min(Semaphore::MAX_PERMITS)))),
            breaker: options
                .circuit_breaker
                .map(|options| Arc::new(CircuitBreaker::new(options))),
        }
    }

    /// Apply this policy to a single-value handler whose work can be retried safely.
    pub fn for_handler(&self) -> nest_core::interceptors::interceptors_consumer::NestInterceptor {
        let policy = self.clone();
        Arc::new(move |_, next| {
            let policy = policy.clone();
            Box::pin(async move {
                policy
                    .execute(|_| next())
                    .await
                    .map_err(|error| match error {
                        ResilienceError::Operation(error) => error,
                        other => other.to_string(),
                    })
            })
        })
    }

    pub async fn execute<T, E, F, Fut>(&self, work: F) -> Result<T, ResilienceError<E>>
    where
        F: FnMut(u32) -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        self.execute_with_signal(&CancellationToken::new(), work, |_| true)
            .await
    }

    pub async fn execute_with_signal<T, E, F, Fut>(
        &self,
        signal: &CancellationToken,
        mut work: F,
        retry_if: impl Fn(&ResilienceError<E>) -> bool,
    ) -> Result<T, ResilienceError<E>>
    where
        F: FnMut(u32) -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        let _permit = self
            .semaphore
            .as_ref()
            .map(|limit| {
                limit
                    .try_acquire()
                    .map_err(|_| ResilienceError::BulkheadFull)
            })
            .transpose()?;
        let trial = self
            .breaker
            .as_ref()
            .map(|breaker| breaker.try_enter().ok_or(ResilienceError::CircuitOpen))
            .transpose()?;

        let mut delay = self.options.retry.delay.min(self.options.retry.max_delay);
        let mut attempt = 1;
        let outcome = loop {
            let once = async {
                if let Some(timeout) = self.options.timeout {
                    tokio::time::timeout(timeout, work(attempt))
                        .await
                        .map_err(|_| ResilienceError::Timeout)?
                        .map_err(ResilienceError::Operation)
                } else {
                    work(attempt).await.map_err(ResilienceError::Operation)
                }
            };
            let result = tokio::select! {
                biased;
                () = signal.cancelled() => return Err(ResilienceError::Cancelled),
                result = once => result,
            };
            match &result {
                Err(error) if attempt < self.options.retry.attempts.get() && retry_if(error) => {}
                _ => break result,
            }
            tokio::select! {
                biased;
                () = signal.cancelled() => return Err(ResilienceError::Cancelled),
                () = tokio::time::sleep(delay) => {}
            }
            delay = delay.saturating_mul(2).min(self.options.retry.max_delay);
            attempt += 1;
        };
        if let Some(trial) = trial {
            trial.finish(outcome.is_ok());
        }
        outcome
    }

    pub async fn execute_or_else<T, E, F, Fut, G, Fall>(
        &self,
        work: F,
        fallback: G,
    ) -> Result<T, ResilienceError<E>>
    where
        F: FnMut(u32) -> Fut,
        Fut: Future<Output = Result<T, E>>,
        G: FnOnce(ResilienceError<E>) -> Fall,
        Fall: Future<Output = Result<T, ResilienceError<E>>>,
    {
        match self.execute(work).await {
            Ok(value) => Ok(value),
            Err(error) => fallback(error).await,
        }
    }
}

#[derive(Default)]
pub struct ResilienceService {
    policies: HashMap<String, ResiliencePolicy>,
}

impl ResilienceService {
    pub fn new(policies: impl IntoIterator<Item = (String, PolicyOptions)>) -> Self {
        Self {
            policies: policies
                .into_iter()
                .map(|(name, options)| (name, ResiliencePolicy::new(options)))
                .collect(),
        }
    }

    pub fn policy(&self, name: &str) -> Option<&ResiliencePolicy> {
        self.policies.get(name)
    }
}
