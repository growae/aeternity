use super::*;
use crate::release::{
    control::{self, Action, Endpoint},
    daemon::Notification,
};
use std::{
    io::Write,
    path::Path,
    sync::{Arc, Mutex},
};
use tokio::sync::{mpsc, oneshot, watch};

// The proxy closes in-flight calls on a new target. The same child can
// report readiness again while returning an admin mode-change reply.
// Explicit restarts and child exits still withdraw the target first.
fn publish_admin(
    target: &watch::Sender<Option<std::path::PathBuf>>,
    next: Option<std::path::PathBuf>,
) {
    target.send_if_modified(|current| {
        if *current == next {
            return false;
        }
        *current = next;
        true
    });
}

struct State {
    pid: u32,
    phase: &'static str,
    generation: u64,
    busy: bool,
    stopping: bool,
}
impl State {
    fn reply(&self, ok: bool) -> serde_json::Value {
        serde_json::json!({"version":1,"ok":ok,"pid":self.pid,"supervisor_pid":std::process::id(),"generation":self.generation,"phase":self.phase})
    }
}
struct Request {
    action: Action,
    reply: oneshot::Sender<serde_json::Value>,
}
#[derive(Clone)]
struct Handle {
    state: Arc<Mutex<State>>,
    send: mpsc::Sender<Request>,
    stop: mpsc::Sender<Request>,
}
impl Endpoint for Handle {
    async fn request(&self, action: Action) -> serde_json::Value {
        let receive = {
            let mut state = self.state.lock().unwrap();
            if state.phase == "closed" {
                return state.reply(false);
            }
            if matches!(action, Action::Ping | Action::Pid) {
                return state.reply(state.phase == "ready" && !state.stopping);
            }
            if state.stopping || (action != Action::Stop && (state.busy || state.phase != "ready"))
            {
                return state.reply(false);
            }
            let (reply, receive) = oneshot::channel();
            let sender = if action == Action::Stop {
                &self.stop
            } else {
                &self.send
            };
            if sender.try_send(Request { action, reply }).is_err() {
                return state.reply(false);
            }
            if action == Action::Stop {
                state.stopping = true;
            } else {
                state.busy = true;
            }
            receive
        };
        receive
            .await
            .unwrap_or_else(|_| self.state.lock().unwrap().reply(false))
    }
}
struct Owner {
    handle: Handle,
    requests: mpsc::Receiver<Request>,
    stops: mpsc::Receiver<Request>,
}
impl Owner {
    fn new() -> Self {
        let (send, requests) = mpsc::channel(1);
        let (stop, stops) = mpsc::channel(1);
        Self {
            handle: Handle {
                state: Arc::new(Mutex::new(State {
                    pid: std::process::id(),
                    phase: "starting",
                    generation: 0,
                    busy: false,
                    stopping: false,
                })),
                send,
                stop,
            },
            requests,
            stops,
        }
    }
    fn phase(&self, phase: &'static str, pid: Option<u32>) {
        let mut state = self.handle.state.lock().unwrap();
        state.phase = if state.stopping && phase != "closed" {
            "stopping"
        } else {
            phase
        };
        if let Some(pid) = pid {
            state.pid = pid;
        }
    }
    fn ready(&self) -> io::Result<bool> {
        let mut state = self.handle.state.lock().unwrap();
        if state.stopping {
            return Ok(false);
        }
        state.phase = "ready";
        state.generation = state
            .generation
            .checked_add(1)
            .ok_or_else(|| io::Error::other("supervised generation exhausted"))?;
        state.busy = !self.requests.is_empty();
        Ok(true)
    }
    fn forward_reply(&self, request: Request, response: serde_json::Value) {
        let state = self.handle.state.lock().unwrap();
        let mut value = state.reply(!state.stopping && response["ok"] == true);
        if state.stopping {
            value["result"] = "stopped".into();
        } else if let Some(result) = response.get("result") {
            value["result"] = result.clone();
        }
        let _ = request.reply.send(value);
    }
    fn reply(&self, request: Request, ok: bool, uncertain: bool) {
        let mut value = self.handle.state.lock().unwrap().reply(ok);
        if uncertain {
            value["uncertain"] = true.into();
        }
        let _ = request.reply.send(value);
    }
    fn stop(&mut self, request: Option<Request>) {
        {
            let mut state = self.handle.state.lock().unwrap();
            state.phase = "stopping";
            state.stopping = true;
            state.busy = true;
        }
        // Commit the terminal intent before the acknowledgement and before
        // signalling the child. A crash during teardown cannot re-enable it.
        if let Some(request) = request {
            self.reply(request, true, false);
        }
        self.discard();
    }
    fn discard(&mut self) {
        while let Ok(request) = self.requests.try_recv() {
            self.reply(request, false, false);
        }
    }
    fn close(&mut self) {
        self.stop(None);
        self.phase("closed", None);
        while let Ok(request) = self.stops.try_recv() {
            self.reply(request, false, false);
        }
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        self.close();
    }
}
fn event(name: &str, pid: u32, detail: &str) -> io::Result<()> {
    let mut out = io::stdout().lock();
    serde_json::to_writer(
        &mut out,
        &serde_json::json!({"event":name,"pid":pid,"supervisor_pid":std::process::id(),"detail":detail}),
    )?;
    writeln!(out)?;
    out.flush()
}
// A child can be busy with a rollback even if the supervisor is ready.
// Stop new admissions while asking it, keeping active callers connected
// until the child actually accepts a replacement. Never replay a request.
async fn replace(
    action: Action,
    path: &Path,
    proxy: Option<&proxy::Proxy>,
    target: &watch::Sender<Option<std::path::PathBuf>>,
) -> io::Result<serde_json::Value> {
    if let Some(proxy) = proxy {
        proxy.pause(true);
    }
    let result = control::exchange(path, action).await;
    if result.as_ref().is_ok_and(|reply| reply["ok"] == true) {
        target.send_replace(None);
    }
    if let Some(proxy) = proxy {
        proxy.pause(false);
    }
    result
}

type ForwardTask =
    std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<serde_json::Value>> + Send>>;
struct Forward {
    request: Option<Request>,
    ready: u64,
    response: Option<serde_json::Value>,
    task: Option<ForwardTask>,
}
enum End {
    Stop,
    Fault(&'static str),
    Reboot,
}

pub async fn run(arguments: Arguments, mut notification: Option<Notification>) -> io::Result<()> {
    if arguments.policy.startup.is_zero() {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "supervisor startup timeout before spawning",
        ));
    }
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    let mut owner = Owner::new();
    let public = arguments.runtime.control_socket.as_ref().unwrap();
    let control = control::Server::bind_endpoint(public, owner.handle.clone())?;
    let parent = std::fs::canonicalize(
        public
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new(".")),
    )?;
    let (target, targets) = watch::channel(None);
    let proxy = arguments
        .runtime
        .admin_socket
        .as_ref()
        .map(|p| proxy::Proxy::bind(p, targets))
        .transpose()?;
    let mut child = None;
    let result=async {
        let mut budget=Budget::new(&arguments.policy);
        let mut launched=false;
        loop {
            tokio::select! {
                biased;
                _=terminate.recv()=>{owner.stop(None);return Ok(());},
                _=interrupt.recv()=>{owner.stop(None);return Ok(());},
                request=owner.stops.recv()=>{owner.stop(request);return Ok(());},
                _=tokio::task::yield_now()=>(),
            }
            owner.phase("starting",None);
            child=Some(process::Process::spawn(&arguments,&parent)?);
            let current=child.as_mut().unwrap();let pid=current.id();owner.phase("starting",Some(pid));
            event("supervised_starting",pid,"")?;
            let mut ready=0;
            let mut transition_deadline=Some(Instant::now()+arguments.policy.startup);
            let mut forward: Option<Forward> = None;
            let mut end=loop {
                // Accept stop before inspecting exit or consuming any recovery budget.
                if let Ok(request)=owner.stops.try_recv(){owner.stop(Some(request));break End::Stop;}
                if let Some(status)=current.status()? {
                    let observed=current.finish_monitor().await;
                    if status && observed.is_ok() && current.state.borrow().orderly {break End::Stop;}
                    break End::Fault("child exited");
                }
                let observed=current.state.borrow().clone();
                if observed.orderly {break End::Stop;}
                if observed.ready>ready {
                    if !owner.ready()? {continue;}
                    ready=observed.ready;transition_deadline=None;
                    if forward.is_some() {owner.handle.state.lock().unwrap().busy=true;}
                    publish_admin(&target,arguments.runtime.admin_socket.as_ref().map(|_|current.admin()));
                    event("supervised_ready",pid,"")?;
                    if let Some(handoff)=notification.take(){
                        tokio::select! {
                            biased;
                            _=terminate.recv()=>{owner.stop(None);break End::Stop;},
                            _=interrupt.recv()=>{owner.stop(None);break End::Stop;},
                            request=owner.stops.recv()=>{owner.stop(request);break End::Stop;},
                            result=handoff.ready()=>result?,
                        }
                    }
                    launched=true;
                }
                if forward.as_ref().is_some_and(|f| f.response.as_ref().is_some_and(|r|
                    f.request.as_ref().unwrap().action != Action::Reload ||
                    (r["ok"] == false && r["result"] != "recovered") || ready > f.ready)) {
                    let mut f=forward.take().unwrap();
                    let response=f.response.take().unwrap();
                    if response["ok"] == false || ready > f.ready {
                        owner.phase("ready",None);owner.handle.state.lock().unwrap().busy=false;
                        transition_deadline=None;
                        publish_admin(&target,arguments.runtime.admin_socket.as_ref().map(|_|current.admin()));
                    }
                    owner.forward_reply(f.request.take().unwrap(),response);
                }
                if control.is_finished() || proxy.as_ref().is_some_and(|p|p.is_finished()){return Err(io::Error::other("supervisor service stopped unexpectedly"));}
                if transition_deadline.is_some_and(|end|Instant::now()>=end){break End::Fault("child startup or restart timed out");}
                if Instant::now().duration_since(observed.beat)>=arguments.policy.watchdog {break End::Fault("child heartbeat timed out");}
                if current.state.has_changed().is_err() && !observed.orderly {break End::Fault("child monitor closed");}
                // An orderly marker is followed by bounded process exit, not an
                // unbounded exception to the watchdog.
                tokio::select! {
                    biased;
                    _=terminate.recv()=>{owner.stop(None);break End::Stop;},
                    _=interrupt.recv()=>{owner.stop(None);break End::Stop;},
                    request=owner.stops.recv()=>{owner.stop(request);break End::Stop;},
                    response=async {forward.as_mut().unwrap().task.as_mut().unwrap().await}, if forward.as_ref().is_some_and(|f|f.task.is_some())=>{
                        let f=forward.as_mut().unwrap();f.task.take();
                        match response {
                            Ok(value)=>f.response=Some(value),
                            _=>{let mut f=forward.take().unwrap();owner.reply(f.request.take().unwrap(),true,true);},
                        }
                    },
                    Some(request)=owner.requests.recv(), if forward.is_none()=>{
                        let action=request.action;
                        let path=current.control();
                        if action == Action::Reload {
                            owner.phase("reloading",None);
                            transition_deadline=Some(Instant::now()+arguments.policy.startup);
                            forward=Some(Forward {request:Some(request),ready,response:None,task:Some(Box::pin(async move {control::exchange(&path,action).await}))});
                            continue;
                        }
                        owner.phase(if action == Action::Reboot {"rebooting"} else {"restarting"},None);
                        let response=tokio::select! {
                            biased;
                            _=terminate.recv()=>{owner.stop(None);break End::Stop;},
                            _=interrupt.recv()=>{owner.stop(None);break End::Stop;},
                            stop=owner.stops.recv()=>{owner.stop(stop);break End::Stop;},
                            result=replace(action,&path,proxy.as_ref(),&target)=>result,
                        };
                        if response.as_ref().is_ok_and(|r|r["ok"] == true) {
                            owner.reply(request,true,false);
                            if action == Action::Reboot {break End::Reboot;}
                            transition_deadline=Some(Instant::now()+arguments.policy.startup);
                        } else {
                            // Missing acknowledgement is not authority to kill a
                            // child that could still own a database operation.
                            owner.phase("ready",None);
                            owner.handle.state.lock().unwrap().busy=false;
                            owner.reply(request,response.is_err(),response.is_err());
                        }
                    },
                    _=tokio::time::sleep(Duration::from_millis(10))=>(),
                }
            };
            if let Some(mut f)=forward.take() {
                drop(f.task.take());
                let request=f.request.take().unwrap();
                match end {
                    End::Stop=>owner.forward_reply(request,serde_json::json!({"ok":false,"result":"stopped"})),
                    _=>owner.reply(request,true,true),
                }
            }
            target.send_replace(None);
            owner.phase(match &end {End::Stop=>"stopping",End::Fault(_)=>"recovering",End::Reboot=>"rebooting"},None);
            // Unaccepted commands addressed to the departed generation must
            // not be delivered to a replacement after recovery.
            owner.discard();
            {
                let cleanup=current.stop(arguments.policy.grace);
                tokio::pin!(cleanup);
                loop {
                    tokio::select! {
                        biased;
                        _=terminate.recv()=>{owner.stop(None);end=End::Stop;},
                        _=interrupt.recv()=>{owner.stop(None);end=End::Stop;},
                        request=owner.stops.recv()=>{owner.stop(request);end=End::Stop;},
                        result=cleanup.as_mut()=>{result?;break;},
                    }
                }
            }
            drop(child.take());
            match end {
                End::Stop=>{owner.stop(None);return Ok(());},
                End::Reboot=>{event("supervised_reboot",pid,"")?;},
                End::Fault(reason)=>{
                    event("supervised_failure",pid,reason)?;
                    if !launched || !budget.admit(Instant::now()){return Err(io::Error::other(format!("{reason}; supervision recovery limit reached")));}
                    owner.phase("backoff",None);
                    tokio::select! {
                        biased;
                        _=terminate.recv()=>{owner.stop(None);return Ok(());},
                        _=interrupt.recv()=>{owner.stop(None);return Ok(());},
                        request=owner.stops.recv()=>{owner.stop(request);return Ok(());},
                        _=tokio::time::sleep(arguments.policy.backoff)=>(),
                    }
                }
            }
        }
    }.await;
    owner.close();
    target.send_replace(None);
    if let Some(mut child) = child.take() {
        let _ = child.stop(arguments.policy.grace).await;
    }
    let control_result = control.join().await;
    let proxy_result = match proxy {
        Some(proxy) => proxy.join().await,
        None => Ok(()),
    };
    result?;
    control_result?;
    proxy_result
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn stop_overtakes_queued_restart_and_survives_requester_disconnect() {
        for disconnect in [false, true] {
            let mut owner = Owner::new();
            owner.ready().unwrap();
            let handle = owner.handle.clone();
            let restart = tokio::spawn(async move { handle.request(Action::Restart).await });
            while owner.requests.is_empty() {
                tokio::task::yield_now().await;
            }
            let handle = owner.handle.clone();
            let stop = tokio::spawn(async move { handle.request(Action::Stop).await });
            while owner.stops.is_empty() {
                tokio::task::yield_now().await;
            }
            if disconnect {
                stop.abort();
            }
            let request = owner.stops.try_recv().unwrap();
            owner.stop(Some(request));
            assert_eq!(restart.await.unwrap()["ok"], false);
            if !disconnect {
                assert_eq!(stop.await.unwrap()["ok"], true);
            } else {
                let _ = stop.await;
            }
            assert!(owner.handle.state.lock().unwrap().stopping);
            assert_eq!(owner.handle.request(Action::Reboot).await["ok"], false);
            assert_eq!(owner.handle.request(Action::Stop).await["ok"], false);
        }
        let mut owner = Owner::new();
        owner.ready().unwrap();
        let handle = owner.handle.clone();
        let restart = tokio::spawn(async move { handle.request(Action::Restart).await });
        while owner.requests.is_empty() {
            tokio::task::yield_now().await;
        }
        owner.phase("recovering", None);
        owner.discard();
        assert_eq!(restart.await.unwrap()["ok"], false);
        owner.ready().unwrap();
        assert!(owner.requests.is_empty());
    }
}

#[test]
fn repeated_readiness_preserves_pending_admin_replies_until_withdrawal() {
    let (target, mut client) = watch::channel(None);
    let active = Some(std::path::PathBuf::from("child/admin"));
    publish_admin(&target, active.clone());
    assert_eq!(*client.borrow_and_update(), active);
    publish_admin(&target, active.clone());
    assert!(!client.has_changed().unwrap());

    // Even a restart that reuses the socket path retires the earlier calls.
    target.send_replace(None);
    publish_admin(&target, active.clone());
    assert!(client.has_changed().unwrap());
    assert_eq!(*client.borrow_and_update(), active);
    publish_admin(&target, Some("replacement/admin".into()));
    assert!(client.has_changed().unwrap());
}

#[cfg(test)]
#[path = "../../../tests/common/admin_socket.rs"]
mod admin_socket;

#[tokio::test]
async fn refused_replacement_preserves_a_claimed_rollback_reply() {
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{UnixListener, UnixStream},
    };
    let directory = admin_socket::Directory::new();
    let path = directory.path();
    let private = path.with_file_name("child");
    let public = path.with_file_name("admin");
    let listener = UnixListener::bind(&private).unwrap();
    let (target, rx) = watch::channel(Some(private.clone()));
    let proxy = proxy::Proxy::bind(&public, rx).unwrap();
    let mut child = control::Owner::new();
    child.ready().unwrap();
    let server = control::Server::bind(&path, child.handle()).unwrap();
    let mut caller = UnixStream::connect(&public).await.unwrap();
    let data = br#"["db_rollback","-h","0"]"#;
    caller.write_u32(data.len() as u32).await.unwrap();
    caller.write_all(data).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        let (mut pending, _) = listener.accept().await.unwrap();
        assert_eq!(pending.read_u32().await.unwrap(), data.len() as u32);
        let mut bytes = vec![0; data.len()];
        pending.read_exact(&mut bytes).await.unwrap();
        assert_eq!(bytes, data);
        let permit = child.begin_rollback().unwrap();
        for action in [Action::Restart, Action::Reboot] {
            assert_eq!(
                replace(action, &path, Some(&proxy), &target).await.unwrap()["ok"],
                false
            );
        }
        assert!(permit.admit());
        child.ready().unwrap();
        publish_admin(&target, Some(private.clone()));
        child.finish_reload(control::ReloadResult::Applied);
        pending.write_all(b"done").await.unwrap();
        let mut result = [0; 4];
        caller.read_exact(&mut result).await.unwrap();
        assert_eq!(&result, b"done");
        let (response, received) = tokio::join!(
            replace(Action::Restart, &path, Some(&proxy), &target),
            child.next()
        );
        assert_eq!(received, Some(Action::Restart));
        assert_eq!(response.unwrap()["ok"], true);
        assert!(target.borrow().is_none());
        assert_eq!(caller.read(&mut result).await.unwrap(), 0);
    })
    .await
    .unwrap();
    child.close();
    server.join().await.unwrap();
    proxy.join().await.unwrap();
}
