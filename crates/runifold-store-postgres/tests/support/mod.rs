//! Shared disposable `PostgreSQL`/pgvector integration-test infrastructure.
#![allow(dead_code)]

use std::{env, net::TcpListener, time::Duration};

use bollard::{
    Docker,
    errors::Error as DockerError,
    models::{ContainerCreateBody, HostConfig, PortBinding},
    query_parameters::{
        CreateContainerOptionsBuilder, CreateImageOptionsBuilder, RemoveContainerOptionsBuilder,
    },
};
use futures_util::TryStreamExt;
use tokio::time::{Instant, sleep, timeout};
use tokio_postgres::NoTls;

const POSTGRES_IMAGE: &str = "pgvector/pgvector:pg16";
const POSTGRES_PORT: &str = "5432/tcp";
const POSTGRES_PASSWORD: &str = "runifold";
const POSTGRES_DATABASE: &str = "runifold";
const READY_TIMEOUT: Duration = Duration::from_secs(30);
/// Maximum provisioning attempts, only after explicit pre-start bind rejection.
pub const MAX_START_ATTEMPTS: usize = 4;

/// Live database endpoint backed by an explicit URL or a disposable container.
pub struct PostgresTestContext {
    connection_url: String,
    container: Option<OwnedContainer>,
}

impl PostgresTestContext {
    /// Uses `environment_variable` when configured, otherwise starts pgvector.
    ///
    /// # Panics
    ///
    /// Panics when the configured URL is invalid text or Docker cannot start a
    /// disposable database.
    pub async fn start(environment_variable: &str) -> Self {
        match env::var(environment_variable) {
            Ok(connection_url) => {
                assert!(
                    !connection_url.trim().is_empty(),
                    "{environment_variable} must not be empty"
                );
                Self {
                    connection_url,
                    container: None,
                }
            }
            Err(env::VarError::NotPresent) => Self::isolated().await,
            Err(env::VarError::NotUnicode(_)) => {
                panic!("{environment_variable} must contain valid Unicode")
            }
        }
    }

    /// Always starts a disposable pgvector container for fault injection.
    ///
    /// # Panics
    ///
    /// Panics when Docker cannot start or expose the disposable database.
    pub async fn isolated() -> Self {
        Self::isolated_with_port_picker(uuid::Uuid::now_v7(), select_host_port).await
    }

    /// Allows fault-injection tests to occupy a chosen port before provisioning.
    ///
    /// # Panics
    ///
    /// Panics on unknown startup failures, failed owned-container cleanup,
    /// exhausted explicit bind conflicts, or an unavailable database.
    pub async fn isolated_with_port_picker(
        instance: uuid::Uuid,
        mut select_port: impl FnMut() -> u16,
    ) -> Self {
        let docker = Docker::connect_with_defaults()
            .expect("the configured test Docker client must be available");
        ensure_image(&docker).await;
        for attempt in 0..MAX_START_ATTEMPTS {
            let host_port = select_port();
            let name = provisioning_name(instance, attempt);
            let container = OwnedContainer::create(&docker, &name, host_port).await;
            match docker.start_container(&container.id, None).await {
                Ok(()) => {
                    let connection_url = container_connection_url(host_port);
                    wait_until_ready(&connection_url).await;
                    return Self {
                        connection_url,
                        container: Some(container),
                    };
                }
                Err(error) => {
                    container.remove().await;
                    // Only a concrete bind rejection in Docker's start response
                    // permits retry. Creation and SQL readiness failures fail once.
                    assert!(
                        is_start_port_conflict(&error) && attempt + 1 < MAX_START_ATTEMPTS,
                        "Docker database provisioning failed on attempt {}: {error}",
                        attempt + 1
                    );
                }
            }
        }
        unreachable!("the final rejected provisioning attempt panics above")
    }

    /// Returns the live connection URL.
    pub fn connection_url(&self) -> &str {
        &self.connection_url
    }

    /// Stops the owned database while retaining its writable layer.
    ///
    /// # Panics
    ///
    /// Panics for an externally supplied database or when Docker cannot stop
    /// the owned container.
    pub async fn stop(&self) {
        let container = self.owned_container();
        container
            .docker
            .stop_container(&container.id, None)
            .await
            .expect("fault injection must stop the test database");
    }

    /// Restarts the owned database and waits until it accepts queries.
    ///
    /// # Panics
    ///
    /// Panics for an externally supplied database, when Docker cannot restart
    /// the container, or when `PostgreSQL` does not become ready.
    pub async fn restart(&self) -> String {
        let container = self.owned_container();
        container
            .docker
            .start_container(&container.id, None)
            .await
            .expect("fault recovery must restart the test database");
        // An explicit host binding survives restart; establish readiness by a
        // real SQL query instead of relying on transient Docker inspect fields.
        let connection_url = self.connection_url.clone();
        wait_until_ready(&connection_url).await;
        connection_url
    }

    fn owned_container(&self) -> &OwnedContainer {
        self.container
            .as_ref()
            .expect("fault injection requires a disposable test container")
    }
}

/// Names one container owned by this unique fixture invocation.
pub fn provisioning_name(instance: uuid::Uuid, attempt: usize) -> String {
    format!("runifold-postgres-{instance}-{attempt}")
}

/// Recognizes only explicit bind rejections in a Docker start response.
pub fn is_start_port_conflict(error: &DockerError) -> bool {
    matches!(error,
        DockerError::DockerResponseServerError { status_code: 500, message }
        if (message.contains("ports are not available") && message.contains("bind: address already in use"))
            || message.contains("port is already allocated"))
}

async fn ensure_image(docker: &Docker) {
    if matches!(
        docker.inspect_image(POSTGRES_IMAGE).await,
        Err(DockerError::DockerResponseServerError {
            status_code: 404,
            ..
        })
    ) {
        let options = CreateImageOptionsBuilder::new()
            .from_image(POSTGRES_IMAGE)
            .build();
        docker
            .create_image(Some(options), None, None)
            .try_for_each(|_| async { Ok(()) })
            .await
            .expect("pgvector image must be available");
    }
}

struct OwnedContainer {
    docker: Docker,
    id: String,
}

impl OwnedContainer {
    async fn create(docker: &Docker, name: &str, port: u16) -> Self {
        let options = CreateContainerOptionsBuilder::new().name(name).build();
        let binding = PortBinding {
            host_ip: Some("0.0.0.0".to_owned()),
            host_port: Some(port.to_string()),
        };
        let config = ContainerCreateBody {
            image: Some(POSTGRES_IMAGE.to_owned()),
            env: Some(vec![
                format!("POSTGRES_PASSWORD={POSTGRES_PASSWORD}"),
                format!("POSTGRES_DB={POSTGRES_DATABASE}"),
            ]),
            exposed_ports: Some(vec![POSTGRES_PORT.to_owned()]),
            host_config: Some(HostConfig {
                port_bindings: Some([(POSTGRES_PORT.to_owned(), Some(vec![binding]))].into()),
                ..HostConfig::default()
            }),
            ..ContainerCreateBody::default()
        };
        let response = docker
            .create_container(Some(options), config)
            .await
            .expect("Docker must create the disposable PostgreSQL container");
        Self {
            docker: docker.clone(),
            id: response.id,
        }
    }

    async fn remove(mut self) {
        let id = std::mem::take(&mut self.id);
        remove_container(&self.docker, &id).await;
    }
}

impl Drop for OwnedContainer {
    fn drop(&mut self) {
        if self.id.is_empty() {
            return;
        }
        let id = std::mem::take(&mut self.id);
        let docker = self.docker.clone();
        // A test's Tokio runtime can shut down immediately after its fixture.
        // Complete owned-container cleanup independently of that runtime.
        let cleaned = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("container cleanup runtime")
                .block_on(remove_container(&docker, &id));
        })
        .join();
        if !std::thread::panicking() {
            cleaned.expect("disposable database cleanup");
        }
    }
}

async fn remove_container(docker: &Docker, id: &str) {
    let options = RemoveContainerOptionsBuilder::new()
        .force(true)
        .v(true)
        .build();
    let removed = timeout(
        Duration::from_secs(5),
        docker.remove_container(id, Some(options)),
    )
    .await
    .expect("owned-container cleanup must finish within five seconds");
    assert!(
        removed.is_ok()
            || matches!(
                removed,
                Err(DockerError::DockerResponseServerError {
                    status_code: 404,
                    ..
                })
            ),
        "owned-container cleanup failed: {removed:?}"
    );
}

/// Selects an available port outside default outbound ephemeral ranges.
///
/// # Panics
///
/// Panics if the bounded candidate range has no available port after 128 probes.
pub fn select_host_port() -> u16 {
    // Avoid the default Linux/macOS outbound ephemeral ranges: releasing a
    // kernel-selected port lets an unrelated connection claim it before Docker.
    for _ in 0..128 {
        let offset = u16::try_from(uuid::Uuid::now_v7().as_u128() % 20_000)
            .expect("the port offset is bounded below u16::MAX");
        let port = 10_000 + offset;
        if let Ok(reservation) = TcpListener::bind(("0.0.0.0", port)) {
            drop(reservation);
            return port;
        }
    }
    panic!("no disposable database port was available in the bounded fixture range")
}

async fn wait_until_ready(connection_url: &str) {
    let deadline = Instant::now() + READY_TIMEOUT;
    loop {
        let last_error = match timeout(
            Duration::from_secs(2),
            tokio_postgres::connect(connection_url, NoTls),
        )
        .await
        {
            Ok(Ok((client, connection))) => {
                let connection_task = tokio::spawn(connection);
                let query = timeout(Duration::from_secs(2), client.simple_query("SELECT 1")).await;
                connection_task.abort();
                match query {
                    Ok(Ok(_)) => return,
                    Ok(Err(error)) => error.to_string(),
                    Err(_) => "readiness query timed out".to_owned(),
                }
            }
            Ok(Err(error)) => format!("{error:?}"),
            Err(_) => "connection attempt timed out".to_owned(),
        };
        assert!(
            Instant::now() < deadline,
            "disposable PostgreSQL did not become ready within {READY_TIMEOUT:?}: {last_error}"
        );
        sleep(Duration::from_millis(100)).await;
    }
}

fn container_connection_url(port: u16) -> String {
    let host_override = env::var("TESTCONTAINERS_HOST_OVERRIDE").ok();
    let docker_host = env::var("DOCKER_HOST").ok();
    let host_from_url = docker_host
        .as_deref()
        .and_then(|value| url::Url::parse(value).ok())
        .and_then(|url| url.host_str().map(str::to_owned));
    let host = host_override
        .as_deref()
        .or(host_from_url.as_deref())
        .filter(|host| *host != "localhost")
        .unwrap_or("127.0.0.1");
    format!("postgres://postgres:{POSTGRES_PASSWORD}@{host}:{port}/{POSTGRES_DATABASE}")
}
