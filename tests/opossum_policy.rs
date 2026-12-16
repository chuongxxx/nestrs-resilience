use nest_resilience::{
    OpossumCircuit, OpossumCircuitError as Error, OpossumCircuitOptions as Options,
    OpossumCircuitPhase as Phase, OpossumCircuitRegistry,
};
use std::{future::pending, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::oneshot,
    time::advance,
};

#[tokio::test(start_paused = true)]
async fn rolling_policy_is_strict_and_expires_old_bucket_epochs() {
    let breaker = OpossumCircuit::new(Options::default()).unwrap();
    assert_eq!(
        breaker.execute(|| async { Ok::<_, &str>("first") }).await,
        Ok("first")
    );
    assert_eq!(
        breaker.execute(|| async { Err::<(), _>("failure") }).await,
        Err(Error::Action("failure"))
    );
    assert_eq!(
        breaker.snapshot().phase,
        Phase::Closed,
        "exactly 50% must not open"
    );
    assert_eq!(
        (breaker.snapshot().fires, breaker.snapshot().failures),
        (2, 1)
    );
    assert_eq!(
        breaker.execute(|| async { Err::<(), _>("failure") }).await,
        Err(Error::Action("failure"))
    );
    assert_eq!(breaker.snapshot().phase, Phase::Open, "2 / 3 must open");

    let expiry = OpossumCircuit::new(Options::default()).unwrap();
    expiry.execute(|| async { Ok::<_, ()>(()) }).await.unwrap();
    advance(Duration::from_secs(1)).await;
    assert_eq!(
        expiry.execute(|| async { Err::<(), _>(()) }).await,
        Err(Error::Action(()))
    );
    advance(Duration::from_secs(9)).await;
    assert_eq!(
        (expiry.snapshot().fires, expiry.snapshot().failures),
        (1, 1)
    );
    advance(Duration::from_secs(1)).await;
    assert_eq!(
        (expiry.snapshot().fires, expiry.snapshot().failures),
        (0, 0)
    );
}

#[tokio::test(start_paused = true)]
async fn deadline_opens_fast_and_named_registry_keeps_first_policy() {
    let registry = OpossumCircuitRegistry::default();
    let fast = registry
        .register("webhook-fixture", Options::default())
        .unwrap();
    let different = Options {
        timeout: Duration::from_secs(8),
        ..Options::default()
    };
    assert!(Arc::ptr_eq(
        &fast,
        &registry.register("webhook-fixture", different).unwrap()
    ));
    assert_eq!(fast.options().timeout, Duration::from_secs(5));
    let slower = registry.register("provider-fixture", different).unwrap();
    assert_eq!(slower.options().timeout, Duration::from_secs(8));
    let start = tokio::time::Instant::now();
    let timed = fast.execute(pending::<Result<(), ()>>).await;
    assert_eq!(timed, Err(Error::Timeout));
    assert_eq!(start.elapsed(), Duration::from_secs(5));
    assert_eq!(fast.snapshot().phase, Phase::Open);
    let outcome = fast
        .execute_or_else(
            || async { panic!("open circuit must not invoke action") },
            |error| async move {
                assert_eq!(error, Error::<()>::Open);
                Ok("explicit fallback")
            },
        )
        .await;
    assert_eq!(outcome, Ok("explicit fallback"));
    assert_eq!(slower.snapshot().phase, Phase::Closed);
    let start = tokio::time::Instant::now();
    assert_eq!(
        slower.execute(pending::<Result<(), ()>>).await,
        Err(Error::Timeout)
    );
    assert_eq!(start.elapsed(), Duration::from_secs(8));
}

#[tokio::test(start_paused = true)]
async fn a_single_concurrent_half_open_probe_recovers_and_canceled_probe_reopens() {
    let circuit = Arc::new(OpossumCircuit::new(Options::default()).unwrap());
    assert_eq!(
        circuit.execute(|| async { Err::<(), _>(()) }).await,
        Err(Error::Action(()))
    );
    advance(Duration::from_secs(29)).await;
    assert_eq!(circuit.snapshot().phase, Phase::Open);
    advance(Duration::from_secs(1)).await;
    assert_eq!(circuit.snapshot().phase, Phase::HalfOpen);
    let (entered, waiting) = oneshot::channel();
    let (release, released) = oneshot::channel();
    let probe = {
        let circuit = circuit.clone();
        tokio::spawn(async move {
            circuit
                .execute(|| async {
                    entered.send(()).unwrap();
                    released.await.unwrap();
                    Ok::<_, ()>("recovered")
                })
                .await
        })
    };
    waiting.await.unwrap();
    assert!(circuit.snapshot().probe_in_flight);
    let rejects = (0..8)
        .map(|_| {
            let circuit = circuit.clone();
            tokio::spawn(async move {
                circuit
                    .execute(|| async {
                        panic!("second half-open action must never start");
                        #[allow(unreachable_code)]
                        Ok::<_, ()>(())
                    })
                    .await
            })
        })
        .collect::<Vec<_>>();
    for reject in rejects {
        assert_eq!(reject.await.unwrap(), Err(Error::Open));
    }
    release.send(()).unwrap();
    assert_eq!(probe.await.unwrap(), Ok("recovered"));
    assert_eq!(circuit.snapshot().phase, Phase::Closed);
    assert_eq!(circuit.execute(|| async { Ok::<_, ()>(7) }).await, Ok(7));

    let canceled = Arc::new(OpossumCircuit::new(Options::default()).unwrap());
    assert_eq!(
        canceled.execute(|| async { Err::<(), _>(()) }).await,
        Err(Error::Action(()))
    );
    advance(Duration::from_secs(30)).await;
    let (entered, waiting) = oneshot::channel();
    let probe = {
        let canceled = canceled.clone();
        tokio::spawn(async move {
            canceled
                .execute(|| async {
                    entered.send(()).unwrap();
                    pending::<Result<(), ()>>().await
                })
                .await
        })
    };
    waiting.await.unwrap();
    probe.abort();
    assert!(probe.await.unwrap_err().is_cancelled());
    assert_eq!(canceled.snapshot().phase, Phase::Open);
    advance(Duration::from_secs(30)).await;
    assert_eq!(canceled.execute(|| async { Ok::<_, ()>(()) }).await, Ok(()));
}

#[tokio::test]
async fn loopback_outbound_actions_run_once_and_open_circuit_skips_a_connection() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let responder = tokio::spawn(async move {
        for status in [b'S', b'E', b'E'] {
            let (mut connection, _) = listener.accept().await.unwrap();
            let mut request = [0u8];
            connection.read_exact(&mut request).await.unwrap();
            assert_eq!(request, [b'?']);
            connection.write_all(&[status]).await.unwrap();
        }
    });
    let circuit = OpossumCircuit::new(Options::default()).unwrap();
    for expected in [
        Ok(()),
        Err(Error::Action("response")),
        Err(Error::Action("response")),
    ] {
        assert_eq!(
            circuit
                .execute(|| async {
                    let mut peer = TcpStream::connect(addr).await.map_err(|_| "connect")?;
                    peer.write_all(b"?").await.map_err(|_| "write")?;
                    let result = peer.read_u8().await.map_err(|_| "read")?;
                    (result == b'S').then_some(()).ok_or("response")
                })
                .await,
            expected
        );
    }
    let denied = circuit
        .execute(|| async {
            let _unneeded = TcpStream::connect(addr).await.map_err(|_| "connect")?;
            Ok::<(), &str>(())
        })
        .await;
    assert_eq!(denied, Err(Error::Open));
    responder.await.unwrap();
    assert_eq!(
        (circuit.snapshot().fires, circuit.snapshot().failures),
        (4, 2)
    );
}

#[test]
fn invalid_bucket_and_threshold_configuration_is_rejected() {
    for options in [
        Options {
            rolling_count_buckets: 0,
            ..Options::default()
        },
        Options {
            error_threshold_percentage: 101,
            ..Options::default()
        },
        Options {
            rolling_count_timeout: Duration::from_nanos(3),
            ..Options::default()
        },
    ] {
        assert!(OpossumCircuit::new(options).is_err());
    }
}

#[tokio::test(start_paused = true)]
async fn alternating_outcomes_can_open_after_the_oldest_success_ages_out() {
    let circuit = OpossumCircuit::new(Options::default()).unwrap();
    for (seconds, ok) in [
        (0, true),
        (2, false),
        (1, true),
        (1, false),
        (1, true),
        (5, false),
    ] {
        advance(Duration::from_secs(seconds)).await;
        assert_eq!(
            circuit
                .execute(|| async { ok.then_some(()).ok_or(()) })
                .await,
            if ok { Ok(()) } else { Err(Error::Action(())) }
        );
    }
    assert_eq!(
        (circuit.snapshot().fires, circuit.snapshot().failures),
        (5, 3)
    );
    assert_eq!(circuit.snapshot().phase, Phase::Open);
    advance(Duration::from_secs(30)).await;
    assert_eq!(circuit.snapshot().phase, Phase::HalfOpen);
    assert_eq!(
        circuit.execute(|| async { Err::<(), _>(()) }).await,
        Err(Error::Action(()))
    );
    assert_eq!(circuit.snapshot().phase, Phase::Open);
}
