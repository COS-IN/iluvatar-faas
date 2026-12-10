use self::dockerstructs::DockerContainer;
use super::{structs::Container, ContainerIsolationService};
use crate::services::resources::gpu::GPU;
use crate::{
    services::{containers::structs::ContainerState, registration::RegisteredFunction},
    worker_api::worker_config::{ContainerResourceConfig, FunctionLimits, MinioConfig},
};
use anyhow::Result;
use bollard::Docker;
use bollard::{
    auth::DockerCredentials,
    models::{DeviceRequest, HostConfig, PortBinding},
};
use bollard::{
    container::{
        Config, CreateContainerOptions, ListContainersOptions, LogsOptions, RemoveContainerOptions, StatsOptions,
    },
    image::{CreateImageOptions, ListImagesOptions},
};
use dashmap::{DashMap, DashSet};
use futures::StreamExt;
use guid_create::GUID;
use iluvatar_library::clock::now;
use iluvatar_library::types::{err_val, ResultErrorVal};
use iluvatar_library::utils::file::{container_path, make_paths};
use iluvatar_library::{
    bail_error, bail_error_value, error_value,
    transaction::TransactionId,
    types::{Compute, Isolation, MemSizeMb},
    utils::port::{free_local_port, Port},
};
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{debug, error, info, warn};

pub mod dockerstructs;

const OWNER_TAG: &str = "owner=iluvatar_worker";

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, Default)]
/// Authentication for a specific Docker repository
pub struct DockerAuth {
    pub username: String,
    pub password: String,
    pub repository: String,
}
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, Default)]
/// Optional configuration to modify or pass through to Docker
pub struct DockerConfig {
    pub auth: Option<DockerAuth>,
    #[serde(default)]
    /// Avoid pulling images if a matching <image:tag> is found.
    /// Pulls it if missing.
    /// Can skip pulling updated version of a tag, but saves time & avoids rate limiting.
    pub avoid_pull: bool,
}

#[allow(unused)]
#[derive(iluvatar_library::ToAny)]
pub struct DockerIsolation {
    config: Arc<ContainerResourceConfig>,
    limits_config: Arc<FunctionLimits>,
    creation_sem: Option<tokio::sync::Semaphore>,
    pulled_images: DashSet<String>,
    reserved_ports: DashSet<Port>,
    container_ports: DashMap<String, (Port, Port)>,
    docker_api: Docker,
    docker_config: Option<DockerConfig>,
    minio_config: Option<MinioConfig>,
}
pub type BollardPortBindings = Option<HashMap<String, Option<Vec<PortBinding>>>>;
impl DockerIsolation {
    pub async fn supported(tid: &TransactionId) -> bool {
        let docker = match Docker::connect_with_socket_defaults() {
            Ok(d) => d,
            Err(e) => {
                warn!(tid=tid, error=%e, "Failed to connect to docker");
                return false;
            },
        };
        match docker.ping().await {
            Ok(_) => true,
            Err(e) => {
                warn!(tid=tid, error=?e, "Failed to query docker version");
                false
            },
        }
    }

    pub fn new(
        config: Arc<ContainerResourceConfig>,
        limits_config: Arc<FunctionLimits>,
        docker_config: Option<DockerConfig>,
        minio_config: Option<MinioConfig>,
        tid: &TransactionId,
    ) -> Result<Self> {
        let docker = match Docker::connect_with_socket_defaults() {
            Ok(d) => d,
            Err(e) => bail_error!(tid=tid, error=%e, "Failed to connect to docker"),
        };
        let sem = match config.concurrent_creation {
            0 => None,
            i => Some(tokio::sync::Semaphore::new(i as usize)),
        };
        Ok(DockerIsolation {
            config,
            limits_config,
            docker_config,
            creation_sem: sem,
            pulled_images: DashSet::new(),
            reserved_ports: DashSet::new(),
            container_ports: DashMap::new(),
            docker_api: docker,
            minio_config,
        })
    }

    fn allocate_unique_port(&self) -> Result<Port> {
        for _ in 0..64 {
            let p = free_local_port()?;
            if self.reserved_ports.insert(p) {
                return Ok(p);
            }
        }
        anyhow::bail!("Failed to allocate unique free local port after 64 attempts")
    }

    fn release_container_ports(&self, cid: &str) {
        if let Some((_, (tcp_port, udp_port))) = self.container_ports.remove(cid) {
            self.reserved_ports.remove(&tcp_port);
            self.reserved_ports.remove(&udp_port);
        }
    }

    pub async fn docker_run(
        &self,
        tid: &TransactionId,
        image_name: &str,
        container_id: &str,
        mut env: Vec<String>,
        mem_limit_mb: MemSizeMb,
        cpus: u32,
        device_resource: &Option<GPU>,
        ports: BollardPortBindings,
        host_config: Option<HostConfig>,
        entrypoint: Option<Vec<String>>,
    ) -> Result<()> {
        let mut host_config = host_config.unwrap_or_default();
        host_config.cpu_shares = Some((cpus * 1024) as i64);

        host_config.memory = Some(mem_limit_mb * 1024 * 1024);
        let exposed_ports: Option<HashMap<String, HashMap<(), ()>>> = match ports.as_ref() {
            Some(p) => {
                let mut exposed = HashMap::new();
                for (port, _) in p.iter() {
                    exposed.insert(port.clone(), HashMap::new());
                }
                Some(exposed)
            },
            None => None,
        };
        let ctr_dir = container_path(container_id);
        make_paths(&ctr_dir, tid)?;
        let mut volumes = vec![format!("{}:/iluvatar/sockets", ctr_dir.to_string_lossy())];
        let mut device_requests = vec![];

        if let Some(device) = device_resource.as_ref() {
            info!(tid=tid, container_id=%container_id, "Container will get a GPU");
            device_requests.push(DeviceRequest {
                driver: Some("".into()),
                count: None,
                device_ids: Some(vec![device.gpu_uuid.clone()]),
                capabilities: Some(vec![vec!["gpu".into()]]),
                options: Some(HashMap::new()),
            });

            if let Some(gpu_config) = self.config.gpu_resource.as_ref() {
                if gpu_config.is_tegra.unwrap_or(false) {
                    host_config.runtime = Some("nvidia".to_owned());
                }
            }

            if self.config.gpu_resource.as_ref().is_some_and(|c| c.mps_enabled()) {
                info!(tid=tid, container_id=%container_id, threads=device.thread_pct, memory=device.allotted_mb, "Container running inside MPS context");
                host_config.ipc_mode = Some("host".to_owned());
                let mps_thread = format!("CUDA_MPS_ACTIVE_THREAD_PERCENTAGE={}", device.thread_pct);
                let mps_mem = format!("CUDA_MPS_PINNED_DEVICE_MEM_LIMIT={}MB", device.allotted_mb);
                env.push(mps_thread);
                env.push(mps_mem);
                volumes.push("/tmp/nvidia-mps:/tmp/nvidia-mps".to_owned());
            }
            if self
                .config
                .gpu_resource
                .as_ref()
                .is_some_and(|c| c.driver_hook_enabled())
            {
                env.push("LD_PRELOAD=/app/libgpushare.so".to_owned());
            }
        }
        match host_config.binds.as_mut() {
            Some(binds) => binds.extend(volumes),
            None => host_config.binds = Some(volumes),
        };
        match host_config.device_requests.as_mut() {
            Some(cfg_device_requests) => cfg_device_requests.extend(device_requests),
            None => host_config.device_requests = Some(device_requests),
        };
        match host_config.port_bindings.as_mut() {
            Some(port_bindings) => {
                if let Some(ports) = ports {
                    port_bindings.extend(ports)
                }
            },
            None => host_config.port_bindings = ports,
        };
        let options = CreateContainerOptions {
            name: container_id,
            platform: None,
        };

        if self.minio_config.is_some() {
            let minio_config = self.minio_config.as_ref().unwrap();
            env.push(format!("MINIO_ADDRESS={}", minio_config.minio_address));
            env.push(format!("MINIO_ACCESS_KEY={}", minio_config.minio_access_key));
            env.push(format!("MINIO_SECRET_KEY={}", minio_config.minio_secret_key));
        }

        let config: Config<String> = Config {
            labels: Some(HashMap::from([("owner".to_owned(), "iluvatar_worker".to_owned())])),
            image: Some(image_name.to_owned()),
            host_config: Some(host_config),
            env: Some(env),
            exposed_ports,
            entrypoint,
            ..Default::default()
        };
        debug!(tid=tid, container_id=%container_id, config=?config, "Creating container");
        match self.docker_api.create_container(Some(options), config).await {
            Ok(_) => (),
            Err(e) => bail_error!(tid=tid, error=%e, "Error creating container"),
        };
        debug!(tid=tid, container_id=%container_id, "Container created");

        match self.docker_api.start_container::<String>(container_id, None).await {
            Ok(_) => (),
            Err(e) => bail_error!(tid=tid, error=%e, "Error starting container"),
        };
        debug!(tid=tid, container_id=%container_id, "Container started");
        Ok(())
    }

    /// Get the stdout and stderr of a container
    pub async fn get_logs(&self, container_id: &str, tid: &TransactionId) -> Result<(String, String)> {
        let options = LogsOptions::<String> {
            stdout: true,
            stderr: true,
            ..Default::default()
        };
        let mut stream = self.docker_api.logs(container_id, Some(options));
        let mut stdout = "".to_string();
        let mut stderr = "".to_string();
        while let Some(res) = stream.next().await {
            match res {
                Ok(r) => match r {
                    bollard::container::LogOutput::StdErr { message } => {
                        stderr = String::from_utf8_lossy(&message).to_string();
                        println!("{}", stderr);
                    },
                    bollard::container::LogOutput::StdOut { message } => {
                        stdout = String::from_utf8_lossy(&message).to_string()
                    },
                    _ => (),
                },
                Err(e) => bail_error!(tid=tid, error=%e, "Failed to get Docker logs"),
            }
        }
        Ok((stdout, stderr))
    }

    async fn get_stderr(&self, container: &Container, tid: &TransactionId) -> Result<String> {
        let (_out, err) = self.get_logs(container.container_id(), tid).await?;
        Ok(err)
    }

    async fn get_stdout(&self, container: &Container, tid: &TransactionId) -> Result<String> {
        let (out, _err) = self.get_logs(container.container_id(), tid).await?;
        Ok(out)
    }
}

#[tonic::async_trait]
impl ContainerIsolationService for DockerIsolation {
    fn backend(&self) -> Vec<Isolation> {
        vec![Isolation::DOCKER]
    }

    /// creates and starts the entrypoint for a container based on the given image
    /// Run inside the specified namespace
    /// returns a new, unique ID representing it
    #[cfg_attr(feature = "full_spans", tracing::instrument(skip(self, reg, fqdn, image_name, parallel_invokes, _namespace, mem_limit_mb, cpus), fields(tid=tid)))]
    async fn run_container(
        &self,
        fqdn: &str,
        image_name: &str,
        parallel_invokes: u32,
        _namespace: &str,
        mem_limit_mb: MemSizeMb,
        cpus: u32,
        reg: &Arc<RegisteredFunction>,
        iso: Isolation,
        compute: Compute,
        device_resource: Option<GPU>,
        tid: &TransactionId,
    ) -> ResultErrorVal<Container, Option<GPU>> {
        if !iso.eq(&Isolation::DOCKER) {
            error_value!("Only supports docker Isolation, now {:?}", iso, device_resource);
        }

        // Acquire creation semaphore BEFORE allocating ephemeral host ports so queued
        // creations do not hold unreserved port numbers across long semaphore waits.
        let permit = match &self.creation_sem {
            Some(sem) => match sem.acquire().await {
                Ok(p) => {
                    debug!(tid = tid, "Acquired docker creation semaphore");
                    Some(p)
                },
                Err(e) => {
                    bail_error_value!(error=%e, tid=tid, "Error trying to acquire docker creation semaphore", device_resource);
                },
            },
            None => None,
        };

        const MAX_PORT_RETRIES: usize = 3;
        let mut launched: Option<(String, Port, Port)> = None;
        for attempt in 1..=MAX_PORT_RETRIES {
            let cid = format!("{}-{}", fqdn, GUID::rand());
            let port = match self.allocate_unique_port() {
                Ok(p) => p,
                Err(e) => return err_val(e, device_resource),
            };
            let udp_port = match self.allocate_unique_port() {
                Ok(p) => p,
                Err(e) => {
                    self.reserved_ports.remove(&port);
                    return err_val(e, device_resource);
                },
            };

            let mut env = vec![];
            let gunicorn_args = format!(
                "GUNICORN_CMD_ARGS=--workers=1 --timeout={} --bind=0.0.0.0:{}",
                &self.limits_config.timeout_sec, port
            );
            env.push(gunicorn_args);
            let mut ports = HashMap::new();
            ports.insert(
                format!("{}/tcp", port),
                Some(vec![PortBinding {
                    host_ip: Some("".to_string()),
                    host_port: Some(port.to_string()),
                }]),
            );
            env.push(format!("__IL_PORT={}", port));
            env.push(format!("__IL_SOCKET={}", "/iluvatar/sockets/sock"));
            ports.insert(
                format!("{}/udp", udp_port),
                Some(vec![PortBinding {
                    host_ip: Some("".to_string()),
                    host_port: Some(udp_port.to_string()),
                }]),
            );
            env.push(format!("__IL_UDP_PORT={}", udp_port));

            info!(tid = tid, cid = cid, "launching container");
            match self
                .docker_run(
                    tid,
                    image_name,
                    cid.as_str(),
                    env,
                    mem_limit_mb,
                    cpus,
                    &device_resource,
                    Some(ports),
                    None,
                    None,
                )
                .await
            {
                Ok(_) => {
                    self.container_ports.insert(cid.clone(), (port, udp_port));
                    launched = Some((cid, port, udp_port));
                    break;
                },
                Err(e) => {
                    self.reserved_ports.remove(&port);
                    self.reserved_ports.remove(&udp_port);
                    let err_str = format!("{:#}", e);
                    let port_collision = err_str.contains("port is already allocated")
                        || err_str.contains("address already in use");
                    if port_collision && attempt < MAX_PORT_RETRIES {
                        warn!(
                            tid = tid,
                            cid = cid,
                            port = port,
                            udp_port = udp_port,
                            attempt = attempt,
                            "Docker host port collision during container start; cleaning up and retrying with fresh ports"
                        );
                        let _ = self
                            .docker_api
                            .remove_container(
                                cid.as_str(),
                                Some(RemoveContainerOptions {
                                    force: true,
                                    v: true,
                                    link: false,
                                }),
                            )
                            .await;
                        continue;
                    }
                    bail_error_value!(error=%e, tid=tid, "Error running docker container", device_resource);
                },
            }
        }

        let (cid, port, udp_port) = match launched {
            Some(v) => v,
            None => {
                error_value!("Failed to launch docker container after port retries", device_resource);
            },
        };

        drop(permit);
        unsafe {
            let c = match DockerContainer::new(
                cid.clone(),
                port,
                "0.0.0.0".to_string(),
                std::num::NonZeroU32::new_unchecked(parallel_invokes),
                fqdn,
                reg,
                self.limits_config.timeout_sec,
                ContainerState::Cold,
                compute,
                device_resource,
                tid,
            )
            .await
            {
                Ok(c) => c,
                Err((e, d)) => {
                    self.release_container_ports(&cid);
                    self.reserved_ports.remove(&port);
                    self.reserved_ports.remove(&udp_port);
                    return err_val(e, d);
                },
            };
            Ok(Arc::new(c))
        }
    }

    /// Removed the specified container in the containerd namespace
    async fn remove_container(&self, container: Container, _ctd_namespace: &str, tid: &TransactionId) -> Result<()> {
        let options = RemoveContainerOptions {
            force: true,
            v: true,
            link: false,
        };
        let cid = container.container_id().clone();
        let res = match self
            .docker_api
            .remove_container(cid.as_str(), Some(options))
            .await
        {
            Ok(_) => Ok(()),
            Err(e) => bail_error!(tid=tid, error=%e, "Failed to remove Docker container"),
        };
        self.release_container_ports(&cid);
        res
    }

    async fn prepare_function_registration(
        &self,
        rf: &mut RegisteredFunction,
        _namespace: &str,
        tid: &TransactionId,
    ) -> Result<()> {
        debug!(tid = tid, "prepare_function_registration");
        if self.pulled_images.contains(&rf.image_name) {
            debug!(tid = tid, "image exists, skipping");
            return Ok(());
        }

        let auth = match &self.docker_config {
            Some(cfg) => {
                if cfg.avoid_pull {
                    let image_name_no_hub = rf.image_name.split('/').skip(1).collect::<Vec<&str>>().join("/");
                    let list = Some(ListImagesOptions {
                        all: false,
                        filters: HashMap::from_iter([("reference", vec![image_name_no_hub.as_ref()])]),
                        digests: false,
                    });

                    debug!(tid = tid, query = image_name_no_hub, "querying images");
                    match self.docker_api.list_images(list).await {
                        Ok(ls) => {
                            for image in ls {
                                for tag in &image.repo_tags {
                                    if tag == &image_name_no_hub {
                                        info!(tid=tid, image=?image, "image found, skipping pull");
                                        return Ok(());
                                    }
                                }
                            }
                        },
                        Err(e) => warn!(tid=tid, error=%e, "Failed to list docker images"),
                    };
                }
                match &cfg.auth {
                    Some(a) if rf.image_name.starts_with(a.repository.as_str()) => Some(DockerCredentials {
                        username: Some(a.username.clone()),
                        password: Some(a.password.clone()),
                        ..Default::default()
                    }),
                    _ => None,
                }
            },
            None => None,
        };

        let options = Some(CreateImageOptions {
            from_image: rf.image_name.as_str(),
            ..Default::default()
        });

        let mut stream = self.docker_api.create_image(options, None, auth);
        while let Some(res) = stream.next().await {
            match res {
                Ok(inf) => debug!(tid=tid, info=?inf, "pull info update"),
                Err(e) => bail_error!(tid=tid, error=%e, "Failed to pull image"),
            }
        }
        info!(tid=tid, name=%rf.image_name, "Docker image pulled successfully");
        self.pulled_images.insert(rf.image_name.clone());
        Ok(())
    }

    async fn clean_containers(
        &self,
        _ctd_namespace: &str,
        _self_src: Arc<dyn ContainerIsolationService>,
        tid: &TransactionId,
    ) -> Result<()> {
        let options = ListContainersOptions {
            all: true,
            limit: None,
            size: false,
            filters: HashMap::from_iter(vec![("label", vec![OWNER_TAG])]),
        };
        let list = match self.docker_api.list_containers(Some(options)).await {
            Ok(l) => l,
            Err(e) => bail_error!(tid=tid, error=%e, "Failed to list Docker containers"),
        };
        for container in list {
            if let Some(id) = container.id {
                let options = RemoveContainerOptions {
                    force: true,
                    v: true,
                    link: false,
                };
                match self.docker_api.remove_container(&id, Some(options)).await {
                    Ok(_) => (),
                    Err(e) => error!(tid=tid, error=%e, "Failed to remove Docker container"),
                }
            };
        }
        Ok(())
    }

    #[cfg_attr(feature = "full_spans", tracing::instrument(level="debug", skip(self, container, timeout_ms), fields(tid=tid)))]
    async fn wait_startup(&self, container: &Container, timeout_ms: u64, tid: &TransactionId) -> Result<()> {
        let start = now();
        loop {
            match self.get_logs(container.container_id(), tid).await {
                Ok((_out, err)) => {
                    // stderr will have container startup magic string
                    if err.contains("MGK_GUN_READY_KMG") || err.contains("Booting worker with pid") {
                        break;
                    }
                },
                Err(e) => {
                    bail_error!(tid=tid, container_id=%container.container_id(), error=%e, "Timeout while reading inotify events for docker container")
                },
            };
            if start.elapsed().as_millis() as u64 >= timeout_ms {
                let (stdout, stderr) = self.get_logs(container.container_id(), tid).await?;
                if !stderr.is_empty() {
                    warn!(tid=tid, container_id=%&container.container_id(), "Timeout waiting for docker container start, but stderr was written to?");
                    return Ok(());
                }
                bail_error!(tid=tid, container_id=%container.container_id(), stdout=%stdout, stderr=%stderr, "Timeout while monitoring logs for docker container");
            }
            tokio::time::sleep(std::time::Duration::from_micros(100)).await;
        }
        Ok(())
    }

    #[cfg_attr(feature = "full_spans", tracing::instrument(level="debug", skip(self, container), fields(tid=tid)))]
    async fn update_memory_usage_mb(&self, container: &Container, tid: &TransactionId) -> MemSizeMb {
        debug!(tid=tid, container_id=%container.container_id(), "Updating memory usage for container");
        let cast_container = match crate::services::containers::structs::cast::<DockerContainer>(container) {
            Ok(c) => c,
            Err(e) => {
                warn!(tid=tid, error=%e, "Error casting container to DockerContainer");
                return container.get_curr_mem_usage();
            },
        };
        let options = StatsOptions {
            stream: false,
            one_shot: true,
        };
        let mut stream = self
            .docker_api
            .stats(cast_container.container_id.as_str(), Some(options));
        while let Some(res) = stream.next().await {
            match res {
                Ok(stats) => {
                    if let Some(usage_bytes) = stats.memory_stats.usage {
                        let usage_mb: MemSizeMb = (usage_bytes / (1024 * 1024)) as MemSizeMb;
                        container.set_curr_mem_usage(usage_mb);
                        return usage_mb;
                    }
                },
                Err(e) => {
                    error!(tid=tid, error=%e, "Failed to query stats");
                    container.mark_unhealthy();
                    return container.get_curr_mem_usage();
                },
            }
        }
        warn!(tid=tid, container_id=%container.container_id(), "Fell out of bottom of stats stream loop");
        container.get_curr_mem_usage()
    }

    async fn read_stdout(&self, container: &Container, tid: &TransactionId) -> String {
        self.get_stdout(container, tid).await.unwrap_or_else(|_| "".to_string())
    }
    async fn read_stderr(&self, container: &Container, tid: &TransactionId) -> String {
        self.get_stderr(container, tid).await.unwrap_or_else(|_| "".to_string())
    }
}
