// iluvatar_worker_library/src/services/containers/docker/docker.rs:L320-L412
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
