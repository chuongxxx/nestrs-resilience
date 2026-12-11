use std::{num::NonZeroU32, sync::Mutex, time::Duration};
use tokio::time::Instant;

#[derive(Clone, Copy, Debug)]
pub struct CircuitBreakerOptions {
    pub failure_threshold: NonZeroU32,
    pub open_for: Duration,
}

pub(crate) struct CircuitBreaker {
    options: CircuitBreakerOptions,
    state: Mutex<State>,
}

struct State {
    generation: u64,
    phase: Phase,
}

enum Phase {
    Closed(u32),
    Open(Instant),
    HalfOpen,
}

impl CircuitBreaker {
    pub(crate) fn new(options: CircuitBreakerOptions) -> Self {
        Self {
            options,
            state: Mutex::new(State {
                generation: 0,
                phase: Phase::Closed(0),
            }),
        }
    }

    pub(crate) fn try_enter(&self) -> Option<Trial<'_>> {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        let probe = match state.phase {
            Phase::Closed(_) => false,
            Phase::Open(until) if until <= Instant::now() => {
                state.generation = state.generation.wrapping_add(1);
                state.phase = Phase::HalfOpen;
                true
            }
            _ => return None,
        };
        Some(Trial {
            breaker: self,
            generation: state.generation,
            probe,
            settled: false,
        })
    }
}

pub(crate) struct Trial<'a> {
    breaker: &'a CircuitBreaker,
    generation: u64,
    probe: bool,
    settled: bool,
}

impl Trial<'_> {
    pub(crate) fn finish(mut self, ok: bool) {
        self.settled = true;
        let mut state = self
            .breaker
            .state
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        if state.generation != self.generation {
            return;
        }
        match state.phase {
            Phase::Closed(_) | Phase::HalfOpen if ok => state.phase = Phase::Closed(0),
            Phase::Closed(failures)
                if failures + 1 < self.breaker.options.failure_threshold.get() =>
            {
                state.phase = Phase::Closed(failures + 1);
            }
            Phase::Closed(_) | Phase::HalfOpen => {
                state.generation = state.generation.wrapping_add(1);
                state.phase = Phase::Open(Instant::now() + self.breaker.options.open_for);
            }
            Phase::Open(_) => {}
        }
    }
}

impl Drop for Trial<'_> {
    fn drop(&mut self) {
        if self.probe && !self.settled {
            let mut state = self
                .breaker
                .state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if state.generation == self.generation {
                // A cancelled probe permits the next execution to probe.
                state.phase = Phase::Open(Instant::now());
            }
        }
    }
}
