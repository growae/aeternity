use super::*;
use crate::private_socket::{Bound, peer_uid};
use std::path::{Path, PathBuf};
use tokio::{
    net::UnixStream,
    sync::watch,
    task::{JoinHandle, JoinSet},
};

pub(super) struct Proxy {
    stop: watch::Sender<bool>,
    task: Option<JoinHandle<io::Result<()>>>,
}
impl Proxy {
    pub fn bind(path: &Path, target: watch::Receiver<Option<PathBuf>>) -> io::Result<Self> {
        let bound = Bound::bind(path)?;
        let (stop, mut stopped) = watch::channel(false);
        let task = tokio::spawn(async move {
            let mut clients = JoinSet::new();
            let result = loop {
                tokio::select! {
                    biased;
                    _=stopped.changed()=>break Ok(()),
                    result=clients.join_next(),if !clients.is_empty()=>{if result.is_some_and(|r|r.is_err()){break Err(io::Error::other("admin proxy task failed"));}},
                    accepted=bound.listener.accept(),if clients.len()<16=>{
                        let (mut client,_)=match accepted {Ok(v)=>v,Err(e)=>break Err(e)};
                        if !peer_uid(&client).is_ok_and(|uid|uid==rustix::process::geteuid().as_raw()) {continue;}
                        let mut target=target.clone();
                        let Some(path)=target.borrow_and_update().clone() else {continue;};
                        let mut stopped=stopped.clone();
                        clients.spawn(async move {
                            // The target is captured once. No bytes are replayed to a replacement.
                            tokio::select! {
                                biased;
                                _=stopped.changed()=>(),
                                _=target.changed()=>(),
                                _=tokio::time::timeout(Duration::from_secs(60),async {
                                    let mut upstream=UnixStream::connect(path).await?;
                                    if peer_uid(&upstream)?!=rustix::process::geteuid().as_raw() {return Err(invalid("admin upstream uid mismatch"));}
                                    tokio::io::copy_bidirectional(&mut client,&mut upstream).await?;Ok::<_,io::Error>(())
                                })=>(),
                            }
                        });
                    }
                }
            };
            drop(bound);
            while let Some(result) = clients.join_next().await {
                result.map_err(io::Error::other)?;
            }
            result
        });
        Ok(Self {
            stop,
            task: Some(task),
        })
    }
    pub fn is_finished(&self) -> bool {
        self.task.as_ref().is_none_or(|t| t.is_finished())
    }
    pub async fn join(mut self) -> io::Result<()> {
        self.stop.send_replace(true);
        self.task.take().unwrap().await.map_err(io::Error::other)?
    }
}
impl Drop for Proxy {
    fn drop(&mut self) {
        self.stop.send_replace(true);
    }
}
