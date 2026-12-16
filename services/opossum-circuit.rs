use std::{
    collections::{HashMap, VecDeque},
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::Instant;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OpossumCircuitOptions {
    pub timeout: Duration,
    pub error_threshold_percentage: u8,
    pub reset_timeout: Duration,
    pub rolling_count_timeout: Duration,
    pub rolling_count_buckets: u16,
}

impl Default for OpossumCircuitOptions {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(5),
            error_threshold_percentage: 50,
            reset_timeout: Duration::from_secs(30),
            rolling_count_timeout: Duration::from_secs(10),
            rolling_count_buckets: 10,
        }
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum OpossumConfigError {
    #[error("invalid Opossum circuit options")]
    InvalidOptions,
    #[error("a circuit needs a nonempty name")]
    EmptyName,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum OpossumCircuitError<E> {
    #[error("circuit is open or the half-open probe is in flight")]
    Open,
    #[error("circuit action exceeded its timeout")]
    Timeout,
    #[error("circuit action failed")]
    Action(E),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OpossumCircuitPhase {
    Closed,
    Open,
    HalfOpen,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OpossumCircuitSnapshot {
    pub phase: OpossumCircuitPhase,
    pub fires: u64,
    pub failures: u64,
    pub probe_in_flight: bool,
}

#[derive(Clone, Copy)]
enum Phase {
    Closed,
    Open(Instant),
    HalfOpen { in_flight: bool },
}

#[derive(Default)]
struct Bucket {
    epoch: u128,
    fires: u64,
    failures: u64,
}

struct State {
    phase: Phase,
    generation: u64,
    buckets: VecDeque<Bucket>,
}

impl State {
    fn sync(&mut self, now: Instant, epoch: u128, bucket_count: u16) {
        while self
            .buckets
            .front()
            .is_some_and(|entry| epoch.saturating_sub(entry.epoch) >= u128::from(bucket_count))
        {
            self.buckets.pop_front();
        }
        if matches!(self.phase, Phase::Open(until) if now >= until) {
            self.phase = Phase::HalfOpen { in_flight: false };
        }
    }

    fn current_bucket(&mut self, epoch: u128) -> &mut Bucket {
        if self.buckets.back().is_none_or(|entry| entry.epoch != epoch) {
            self.buckets.push_back(Bucket {
                epoch,
                ..Default::default()
            });
        }
        self.buckets.back_mut().expect("bucket was initialized")
    }

    fn counters(&self) -> (u64, u64) {
        self.buckets
            .iter()
            .fold((0u64, 0u64), |(fires, failures), entry| {
                (
                    fires.saturating_add(entry.fires),
                    failures.saturating_add(entry.failures),
                )
            })
    }

    fn set_phase(&mut self, phase: Phase) {
        self.generation = self.generation.wrapping_add(1);
        self.phase = phase;
    }
}

pub struct OpossumCircuit {
    options: OpossumCircuitOptions,
    origin: Instant,
    nanos_per_bucket: u128,
    state: Mutex<State>,
}

impl OpossumCircuit {
    pub fn new(options: OpossumCircuitOptions) -> Result<Self, OpossumConfigError> {
        let count = u128::from(options.rolling_count_buckets);
        let window = options.rolling_count_timeout.as_nanos();
        if options.timeout.is_zero()
            || options.reset_timeout.is_zero()
            || options.error_threshold_percentage > 100
            || !(1..=1000).contains(&count)
            || window == 0
            || window % count != 0
            || Instant::now().checked_add(options.timeout).is_none()
            || Instant::now().checked_add(options.reset_timeout).is_none()
        {
            return Err(OpossumConfigError::InvalidOptions);
        }
        Ok(Self {
            options,
            origin: Instant::now(),
            nanos_per_bucket: window / count,
            state: Mutex::new(State {
                phase: Phase::Closed,
                generation: 0,
                buckets: VecDeque::new(),
            }),
        })
    }

    pub fn options(&self) -> OpossumCircuitOptions {
        self.options
    }

    fn epoch(&self, now: Instant) -> u128 {
        now.saturating_duration_since(self.origin).as_nanos() / self.nanos_per_bucket
    }

    pub fn snapshot(&self) -> OpossumCircuitSnapshot {
        let mut state = self.state.lock().expect("circuit state lock poisoned");
        let now = Instant::now();
        state.sync(now, self.epoch(now), self.options.rolling_count_buckets);
        let (fires, failures) = state.counters();
        let (phase, probe_in_flight) = match state.phase {
            Phase::Closed => (OpossumCircuitPhase::Closed, false),
            Phase::Open(_) => (OpossumCircuitPhase::Open, false),
            Phase::HalfOpen { in_flight } => (OpossumCircuitPhase::HalfOpen, in_flight),
        };
        OpossumCircuitSnapshot {
            phase,
            fires,
            failures,
            probe_in_flight,
        }
    }

    fn admit<E>(&self) -> Result<Trial<'_>, OpossumCircuitError<E>> {
        let mut state = self.state.lock().expect("circuit state lock poisoned");
        let now = Instant::now();
        let epoch = self.epoch(now);
        state.sync(now, epoch, self.options.rolling_count_buckets);
        let bucket = state.current_bucket(epoch);
        bucket.fires = bucket.fires.saturating_add(1);
        let probe = match state.phase {
            Phase::Closed => false,
            Phase::HalfOpen { in_flight: false } => {
                state.phase = Phase::HalfOpen { in_flight: true };
                true
            }
            Phase::Open(_) | Phase::HalfOpen { in_flight: true } => {
                return Err(OpossumCircuitError::Open);
            }
        };
        Ok(Trial {
            circuit: self,
            generation: state.generation,
            probe,
            completed: false,
        })
    }

    fn open(&self, state: &mut State, now: Instant) {
        state.set_phase(Phase::Open(now + self.options.reset_timeout));
    }

    /// Execute the action once. The callback is never invoked on an open circuit.
    pub async fn execute<T, E, F, Fut>(&self, action: F) -> Result<T, OpossumCircuitError<E>>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        let mut trial = self.admit()?;
        let result =
            match tokio::time::timeout(self.options.timeout, async { action().await }).await {
                Ok(result) => result.map_err(OpossumCircuitError::Action),
                Err(_) => Err(OpossumCircuitError::Timeout),
            };
        trial.finish(result.is_ok());
        result
    }

    /// Call an explicit fallback once on a typed error; it is not a retry and
    /// its outcome does not change the circuit statistics.
    pub async fn execute_or_else<T, E, F, Fut, G, FallbackFuture>(
        &self,
        action: F,
        fallback: G,
    ) -> Result<T, OpossumCircuitError<E>>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T, E>>,
        G: FnOnce(OpossumCircuitError<E>) -> FallbackFuture,
        FallbackFuture: Future<Output = Result<T, OpossumCircuitError<E>>>,
    {
        match self.execute(action).await {
            Ok(value) => Ok(value),
            Err(error) => fallback(error).await,
        }
    }
}

struct Trial<'a> {
    circuit: &'a OpossumCircuit,
    generation: u64,
    probe: bool,
    completed: bool,
}

impl Trial<'_> {
    fn finish(&mut self, ok: bool) {
        let mut state = self
            .circuit
            .state
            .lock()
            .expect("circuit state lock poisoned");
        let now = Instant::now();
        let epoch = self.circuit.epoch(now);
        let options = self.circuit.options;
        self.completed = true;
        state.sync(now, epoch, options.rolling_count_buckets);
        if !ok {
            let bucket = state.current_bucket(epoch);
            bucket.failures = bucket.failures.saturating_add(1);
        }
        if state.generation != self.generation {
            return;
        }
        if self.probe {
            if ok {
                state.set_phase(Phase::Closed);
            } else {
                self.circuit.open(&mut state, now);
            }
        } else if !ok && matches!(state.phase, Phase::Closed) {
            let (fires, failures) = state.counters();
            if u128::from(failures) * 100
                > u128::from(fires) * u128::from(options.error_threshold_percentage)
            {
                self.circuit.open(&mut state, now);
            }
        }
    }
}

impl Drop for Trial<'_> {
    fn drop(&mut self) {
        if self.probe && !self.completed {
            let mut state = self
                .circuit
                .state
                .lock()
                .expect("circuit state lock poisoned");
            if state.generation == self.generation {
                self.circuit.open(&mut state, Instant::now());
            }
        }
    }
}

/// Named circuits are shared per registry. First successful registration wins.
#[derive(Default)]
pub struct OpossumCircuitRegistry {
    circuits: Mutex<HashMap<String, Arc<OpossumCircuit>>>,
}

impl OpossumCircuitRegistry {
    pub fn register(
        &self,
        name: impl Into<String>,
        options: OpossumCircuitOptions,
    ) -> Result<Arc<OpossumCircuit>, OpossumConfigError> {
        let name = name.into();
        if name.trim().is_empty() {
            return Err(OpossumConfigError::EmptyName);
        }
        let mut circuits = self
            .circuits
            .lock()
            .expect("circuit registry lock poisoned");
        if let Some(existing) = circuits.get(&name) {
            return Ok(existing.clone());
        }
        let circuit = Arc::new(OpossumCircuit::new(options)?);
        circuits.insert(name, circuit.clone());
        Ok(circuit)
    }

    pub fn get(&self, name: &str) -> Option<Arc<OpossumCircuit>> {
        self.circuits
            .lock()
            .expect("circuit registry lock poisoned")
            .get(name)
            .cloned()
    }
}
