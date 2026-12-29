use super::*;
use ae_node::{admin, runtime};
use tokio::task::JoinHandle;

#[path = "migrate.rs"]
mod migrate;
#[path = "rollback.rs"]
mod rollback;

pub(super) struct Active {
    pub running: Option<application::Running>,
    pub admin: Option<admin::Server>,
    // A release application lifetime survives temporary worker replacement.
    // Neither a prepared candidate nor a detached/unjoined owner can end it.
    development: bool,
    runtime_joined: bool,
}
impl Active {
    pub fn new(running: application::Running) -> Self {
        Self {
            running: Some(running),
            admin: None,
            development: false,
            runtime_joined: false,
        }
    }
    pub async fn next_transition(&mut self) -> Option<admin::TransitionRequest> {
        match self.admin.as_mut() {
            Some(server) => server.next_transition().await,
            None => std::future::pending().await,
        }
    }
    #[cfg(all(test, unix, feature = "test-support"))]
    pub async fn next_mode_change(&mut self) -> Option<admin::ModeChange> {
        match self.admin.as_mut() {
            Some(server) => server.next_mode_change().await,
            None => std::future::pending().await,
        }
    }
    pub fn accepted(&mut self, launch: &Launch) {
        let development = self.running.as_ref().unwrap().handle().mode()
            == ae_node::configuration::resolution::ApplicationMode::Development;
        if !development {
            self.stop_development(launch);
        }
        self.development = development;
    }
    fn stop_development(&mut self, launch: &Launch) {
        if std::mem::take(&mut self.development) {
            // Native aedevmode_app:stop, not aedevmode_emitter:terminate.
            logging::event(
                launch,
                ae_node::operational_log::Level::Info,
                "Stopping aedevmode_app",
            );
        }
    }
}
enum Input<'a> {
    Files(&'a ae_node::configuration::application_input::Snapshot),
    Mode(ae_node::configuration::resolution::ApplicationMode),
}
pub(super) struct Transition<'a, F> {
    pub launch: &'a Launch,
    pub owner: &'a mut control::Owner,
    pub control: Option<&'a control::Server>,
    pub progress: &'a Progress,
    pub shutdown: Pin<&'a mut F>,
}
impl<F: Future<Output = ()>> Transition<'_, F> {
    // These jobs start no runtime services. Staging leaves storage untouched;
    // activation retains the actual database after outgoing services join.
    // Cancellation fences the active runtime and retains the job through join.
    // Input guards bound regular-file bytes, but cannot preempt OS I/O stalls.
    async fn work<T: Send + 'static>(
        &mut self,
        mut task: JoinHandle<T>,
        active: Option<runtime::Handle>,
    ) -> Result<Option<T>> {
        let mut failure = None;
        loop {
            if let Some(handle) = &active {
                logging::drain(self.launch, handle);
                let status = handle.status();
                if !self.owner.is_stopping() && (!status.running || status.failure.is_some()) {
                    failure.get_or_insert("active runtime failed during reload");
                }
                if self.owner.is_stopping() || failure.is_some() {
                    handle.request_shutdown();
                }
            }
            if self.control.is_some_and(|c| c.is_finished()) {
                failure.get_or_insert("release control stopped during reload");
            }
            tokio::select! {
                biased;
                _=self.shutdown.as_mut(), if !self.owner.is_stopping()=>self.owner.quiesce(false),
                _=self.owner.receive_stop()=>(),
                result=&mut task=>{
                    let value=result.map_err(|_|"reload preparation task failed")?;
                    if let Some(error)=failure {return Err(error.into());}
                    return Ok((!self.owner.is_stopping()).then_some(value));
                },
                _=tokio::time::sleep(Duration::from_millis(20))=>(),
            }
        }
    }
    pub async fn stop(&mut self, active: &mut Active, failed: bool) -> Result<bool> {
        let result = self.stop_services(active, failed, false).await;
        if active.runtime_joined {
            active.stop_development(self.launch);
        }
        result
    }
    // A replacement joins services without ending the accepted application.
    // A later commit or final stop owns that logical lifetime disposition.
    async fn stop_services(
        &mut self,
        active: &mut Active,
        failed: bool,
        keep_admin: bool,
    ) -> Result<bool> {
        let Some(running) = active.running.take() else {
            // A replacement can fail after teardown, before launching workers.
            if !keep_admin && let Some(admin) = active.admin.take() {
                admin.join().await?;
            }
            return Ok(false);
        };
        if let Some(admin) = &mut active.admin {
            if keep_admin {
                admin.suspend();
            } else {
                admin.stop_accepting();
            }
        }
        let joined = running.shutdown();
        tokio::pin!(joined);
        let exit = loop {
            tokio::select! { biased;
                _=self.shutdown.as_mut(), if !self.owner.is_stopping()=>self.owner.quiesce(false),
                _=self.owner.receive_stop()=>(),
                result=joined.as_mut()=>break result,
            }
        };
        let mut admin_result = Ok(());
        if active.admin.is_some() {
            let joined = async {
                if keep_admin {
                    active.admin.as_mut().unwrap().drain().await;
                    Ok(())
                } else {
                    active.admin.take().unwrap().join().await
                }
            };
            tokio::pin!(joined);
            loop {
                tokio::select! { biased;
                    _=self.shutdown.as_mut(), if !self.owner.is_stopping()=>self.owner.quiesce(false),
                    _=self.owner.receive_stop()=>(),
                    result=joined.as_mut()=>{admin_result=result;break;},
                }
            }
        }
        let exit = exit?;
        let status = exit.status();
        // Preserve a real runtime join even if later reporting/admin I/O fails.
        // A failed or cancelled join never sets this fact optimistically.
        active.runtime_joined = status.joined;
        admin_result?;
        logging::event(
            self.launch,
            if failed || status.failure.is_some() {
                ae_node::operational_log::Level::Error
            } else {
                ae_node::operational_log::Level::Info
            },
            "node generation joined",
        );
        emit(
            serde_json::json!({"event":"stopped","joined":status.joined,"failed":failed || status.failure.is_some()}),
        )?;
        if !status.joined {
            return Err("runtime teardown did not join".into());
        }
        Ok(status.failure.is_some())
    }
    async fn activate(
        &mut self,
        candidate: application::Rebind,
        active: &mut Active,
    ) -> Result<Option<serde_json::Value>> {
        let Some(prepared) = self
            .work(
                tokio::task::spawn_blocking(move || candidate.activate()),
                None,
            )
            .await?
        else {
            return Ok(None);
        };
        let mut prepared = prepared?;
        logging::bind(self.launch, &mut prepared)?;
        if self.owner.is_stopping() {
            return Ok(None);
        }
        let listener = self
            .launch
            .arguments
            .admin_socket
            .as_deref()
            .filter(|_| active.admin.is_none())
            .map(admin::Listener::bind)
            .transpose()?;
        // Launch may partially prepare owned workers before returning an error.
        // Do not retain an earlier generation's join fact across that attempt.
        active.runtime_joined = false;
        active.running = Some(prepared.launch()?);
        let running = active.running.as_mut().unwrap();
        let listeners = tokio::select! { biased;
            _=self.shutdown.as_mut()=>{self.owner.quiesce(false);return Ok(None);},
            _=self.owner.receive_stop()=>return Ok(None),
            result=running.start_http()=>result?,
        };
        let handle = running.handle();
        if let Some(listener) = listener {
            active.admin = Some(logging::start_admin(self.launch, listener, running));
        }
        if self.owner.is_stopping() {
            return Ok(None);
        }
        let identity = running.storage().identity();
        let sync = handle
            .connections()
            .and_then(|c| c.current())
            .and_then(|g| g.network.status().listening)
            .map(|a| a.to_string());
        let readiness = serde_json::json!({"event":"ready","network_id":String::from_utf8_lossy(&identity.network),"genesis":ae_codec::api::encode(ae_codec::api::ApiType::KeyBlockHash,identity.genesis.as_ref()),"family":format!("{:?}",handle.status().family),"active_consensus":handle.status().active_consensus.map(|a|format!("{a:?}")),"sync":sync,"stratum":handle.pow().and_then(|h|h.stratum()).map(|s|s.transport.address().to_string()),"http":listeners.iter().map(|h|h.status().address.to_string()).collect::<Vec<_>>(),"admin":self.launch.arguments.admin_socket.as_ref().map(|p|p.to_string_lossy().into_owned())});
        Ok(Some(readiness))
    }
    async fn announce(&mut self, readiness: serde_json::Value) -> Result<bool> {
        self.owner.ready()?;
        emit(readiness)?;
        tokio::select! { biased;
            _=self.shutdown.as_mut()=>{self.owner.quiesce(false);return Ok(false);},
            _=self.owner.receive_stop()=>return Ok(false),
            result=self.progress.ready()=>result?,
        }
        Ok(!self.owner.is_stopping())
    }
    pub async fn reload(
        &mut self,
        active: &mut Active,
        previous: &mut application::Plan,
        operator: &ae_node::configuration::application_input::Snapshot,
    ) -> Result<bool> {
        self.replace(active, previous, Input::Files(operator)).await
    }
    pub async fn switch(
        &mut self,
        active: &mut Active,
        previous: &mut application::Plan,
        request: admin::ModeChange,
    ) -> Result<bool> {
        let mut change = Some(request);
        while let Some(request) = change {
            let target = request.target;
            if !self.owner.begin_mode_change() {
                drop(request);
                return Ok(!self.owner.is_stopping());
            }
            if active.running.as_ref().unwrap().handle().mode() == target {
                self.owner.finish_reload(control::ReloadResult::Applied);
            } else if !self.replace(active, previous, Input::Mode(target)).await? {
                return Ok(false);
            }
            if self.owner.is_stopping() {
                return Ok(false);
            }
            change = request.finish(active.running.as_ref().unwrap().handle().mode());
        }
        Ok(true)
    }
    async fn replace(
        &mut self,
        active: &mut Active,
        previous: &mut application::Plan,
        input: Input<'_>,
    ) -> Result<bool> {
        let mode_change = matches!(&input, Input::Mode(_));
        let running = active.running.as_ref().unwrap();
        let storage = running.storage().clone();
        let mut configuration = match storage.configuration().begin_transition() {
            Ok(configuration) => configuration,
            Err(ae_node::configuration::updates::CacheError::Busy) => {
                self.owner.finish_reload(control::ReloadResult::Rejected);
                return Ok(!self.owner.is_stopping());
            }
            Err(error) => return Err(error.into()),
        };
        let staged = match input {
            Input::Mode(target) => previous.clone().with_application_mode(target),
            Input::Files(operator) => {
                let operator = operator.clone();
                let arguments = self.launch.arguments.clone();
                let cwd = self.launch.cwd.clone();
                let environment = self.launch.environment.clone();
                let executable = self.launch.executable.clone();
                let staged = self
                    .work(
                        tokio::task::spawn_blocking(move || {
                            arguments.stage_with_operator(
                                &cwd,
                                &environment,
                                &executable,
                                &operator,
                            )
                        }),
                        Some(running.handle()),
                    )
                    .await?;
                let Some(staged) = staged else {
                    return Ok(false);
                };
                staged
            }
        };
        let candidate = match staged {
            Ok(candidate) => candidate,
            Err(error) => {
                eprintln!("reload rejected: {error}");
                logging::event(
                    self.launch,
                    ae_node::operational_log::Level::Warning,
                    "reload rejected",
                );
                configuration.commit()?;
                self.owner.finish_reload(control::ReloadResult::Rejected);
                return Ok(!self.owner.is_stopping());
            }
        };
        let log_settings = candidate.logging()?;
        if let Err(error) = logging::check(self.launch, &log_settings) {
            eprintln!("reload rejected: {error}");
            logging::event(
                self.launch,
                ae_node::operational_log::Level::Warning,
                "reload rejected: log settings require process restart",
            );
            configuration.commit()?;
            self.owner.finish_reload(control::ReloadResult::Rejected);
            return Ok(!self.owner.is_stopping());
        }
        let bound = match candidate.clone().bind_reload(&storage, &configuration) {
            Ok(bound) => bound,
            Err(error) => {
                eprintln!("reload rejected: {error}");
                logging::event(
                    self.launch,
                    ae_node::operational_log::Level::Warning,
                    "reload rejected",
                );
                configuration.commit()?;
                self.owner.finish_reload(control::ReloadResult::Rejected);
                return Ok(!self.owner.is_stopping());
            }
        };
        self.owner.reloading(false);
        if self.stop_services(active, false, mode_change).await? {
            return Err("active runtime failed during reload teardown".into());
        }
        if self.owner.is_stopping() {
            return Ok(false);
        }
        let applied = async {
            let Some(readiness) = self.activate(bound, active).await? else {
                return Ok(false);
            };
            let running = active.running.as_ref().unwrap();
            tokio::select! { biased;
                _=self.shutdown.as_mut()=>{self.owner.quiesce(false);return Ok(false);},
                _=self.owner.receive_stop()=>return Ok(false),
                result=async {
                    if mode_change { running.settle_mode(&configuration).await }
                    else { running.apply_reload(previous, &candidate, &mut configuration).await }
                }=>result?,
            }
            if mode_change && let Some(admin) = &mut active.admin {
                admin.resume(running);
            }
            self.announce(readiness).await
        }
        .await;
        match applied {
            Ok(true) => {
                *previous = candidate;
                configuration.commit()?;
                // Candidate readiness alone cannot stop/start the application.
                // The outgoing logger policy owns the stop event at commit.
                active.accepted(self.launch);
                if !mode_change && let Some(log) = self.launch.logging.get() {
                    log.configure(log_settings)?;
                    logging::database_access(self.launch, previous);
                }
                logging::activated(
                    self.launch,
                    &active.running.as_ref().unwrap().handle(),
                    "reload applied",
                );
                self.owner.finish_reload(control::ReloadResult::Applied);
                Ok(true)
            }
            Ok(false) => Ok(false),
            Err(error) => {
                if self.owner.is_stopping() {
                    return Ok(false);
                }
                eprintln!("reload activation failed: {error}");
                logging::event(
                    self.launch,
                    ae_node::operational_log::Level::Error,
                    "reload activation failed",
                );
                self.stop_services(active, true, mode_change).await?;
                if self.owner.is_stopping() {
                    return Ok(false);
                }
                self.owner.reloading(true);
                // A failed mode activation never installed new inputs.
                // Rebinding retires its publication permit without issuing
                // a spurious cache revision or policy notification.
                if !mode_change {
                    configuration.prepare_rollback()?;
                }
                let original = previous.clone().bind_reload(&storage, &configuration)?;
                let Some(readiness) = self.activate(original, active).await? else {
                    return Ok(false);
                };
                tokio::select! { biased;
                    _=self.shutdown.as_mut()=>{self.owner.quiesce(false);return Ok(false);},
                    _=self.owner.receive_stop()=>return Ok(false),
                    result=async {
                        let running = active.running.as_ref().unwrap();
                        if mode_change { running.settle_mode(&configuration).await }
                        else { running.recover_reload(&mut configuration).await }
                    }=>result?,
                }
                if mode_change && let Some(admin) = &mut active.admin {
                    admin.resume(active.running.as_ref().unwrap());
                }
                if !self.announce(readiness).await? {
                    return Ok(false);
                }
                configuration.commit()?;
                logging::event(
                    self.launch,
                    ae_node::operational_log::Level::Warning,
                    "reload recovered previous configuration",
                );
                self.owner.finish_reload(control::ReloadResult::Recovered);
                Ok(true)
            }
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::{
        os::unix::fs::DirBuilderExt,
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicU64, Ordering},
        },
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::UnixStream,
    };
    pub(super) async fn request(path: &std::path::Path, action: &str) -> serde_json::Value {
        let mut socket = UnixStream::connect(path).await.unwrap();
        let bytes = serde_json::to_vec(&serde_json::json!([1, action])).unwrap();
        socket.write_u32(bytes.len() as u32).await.unwrap();
        socket.write_all(&bytes).await.unwrap();
        let length = socket.read_u32().await.unwrap();
        assert!(length <= 512);
        let mut bytes = vec![0; length as usize];
        socket.read_exact(&mut bytes).await.unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }
    #[tokio::test]
    async fn stop_and_signal_acknowledge_while_blocking_preparation_remains_owned_until_join() {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        for (signal, admitted) in [(false, false), (true, false), (false, true), (true, true)] {
            let dir = PathBuf::from("/tmp").join(format!(
                "ae-reload-job-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
            let path = dir.join("control");
            let application::command::Command::Run(arguments) =
                application::command::Command::parse(
                    ["--execution-profile", "unused.json"].map(Into::into),
                )
                .unwrap()
            else {
                panic!()
            };
            let launch = Launch {
                arguments: *arguments,
                cwd: dir.clone(),
                environment: Default::default(),
                executable: dir.join("node"),
                logging: Default::default(),
            };
            let mut owner = control::Owner::new();
            owner.ready().unwrap();
            let server = control::Server::bind(&path, owner.handle()).unwrap();
            let progress = Progress::default();
            let (interrupt, interrupted) = tokio::sync::oneshot::channel::<()>();
            let shutdown = async {
                let _ = interrupted.await;
            };
            tokio::pin!(shutdown);
            if admitted {
                assert!(owner.begin_rollback().unwrap().admit());
            }
            let (entered, started) = tokio::sync::oneshot::channel();
            let (release, wait) = std::sync::mpsc::channel();
            let completed = Arc::new(AtomicBool::new(false));
            let done = completed.clone();
            let task = tokio::task::spawn_blocking(move || {
                let _ = entered.send(());
                wait.recv().unwrap();
                done.store(true, Ordering::Release);
                41
            });
            started.await.unwrap();
            let returned = Arc::new(AtomicBool::new(false));
            let returned_job = returned.clone();
            let mut transition = Transition {
                launch: &launch,
                owner: &mut owner,
                control: Some(&server),
                progress: &progress,
                shutdown: shutdown.as_mut(),
            };
            let job = async {
                let result = if admitted {
                    Some(transition.join_rollback(task).await.unwrap())
                } else {
                    transition.work(task, None).await.unwrap()
                };
                returned_job.store(true, Ordering::Release);
                result
            };
            let action = async {
                if signal {
                    interrupt.send(()).unwrap();
                } else {
                    assert_eq!(request(&path, "stop").await["ok"], true);
                }
                tokio::time::timeout(Duration::from_secs(5), async {
                    while request(&path, "ping").await["phase"] != "stopping" {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
                assert!(!completed.load(Ordering::Acquire));
                assert!(!returned.load(Ordering::Acquire));
                release.send(()).unwrap();
            };
            let (result, ()) = tokio::join!(job, action);
            assert_eq!(result, admitted.then_some(41));
            assert!(completed.load(Ordering::Acquire));
            owner.close();
            server.join().await.unwrap();
            std::fs::remove_dir_all(dir).unwrap();
        }
    }
}

#[cfg(all(test, unix))]
#[path = "reload_publication_tests.rs"]
mod publication_tests;
