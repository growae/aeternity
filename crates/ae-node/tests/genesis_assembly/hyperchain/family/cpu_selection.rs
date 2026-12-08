use super::*;
use ae_node::{application::Plan, configuration::application_input::Snapshot};
use ae_sync::{jobs::sampler::cpu, tx_pool_feedback::CpuConfig};
use std::{collections::BTreeMap, sync::atomic::AtomicUsize};

#[tokio::test]
async fn operator_cpu_profiles_reach_hyperchain_with_available_or_unavailable_service() {
    for provided in [true, false] {
        for (mixed, cpu_first) in [(false, false), (true, false), (true, true)] {
            let parent = Parent::start();
            let lab = Hc::new(8, json!({"dev_mode":false,"offline_mode":true}), &parent);
            let (config, mut options) = application_inputs(&lab, false);
            let calls = Arc::new(AtomicUsize::new(0));
            let reads = Arc::new(AtomicUsize::new(0));
            options.cpu_sampler = provided.then(|| {
                CpuConfig::native_fallback({
                    let calls = calls.clone();
                    let reads = reads.clone();
                    Arc::new(move || {
                        calls.fetch_add(1, Ordering::SeqCst);
                        let reads = reads.clone();
                        Ok(Box::new(move || {
                            reads.fetch_add(1, Ordering::SeqCst);
                            Ok(cpu::Reading::PerCpu(vec![cpu::Number::Integer(80.into())]))
                        }) as Box<dyn cpu::Source>)
                    })
                })
            });
            let prefix = if mixed && !cpu_first {
                "{<<\"mempool.size\">>,aec_sampler_tx_pool,[]},"
            } else {
                ""
            };
            let suffix = if cpu_first {
                ",{<<\"mempool.size\">>,aec_sampler_tx_pool,[]}"
            } else {
                ""
            };
            let enabled = !provided;
            let path = lab.temp.write("cpu.config", format!("[{{jobs,[{{samplers,[{prefix}{{cpu,jobs_sampler_cpu,[{{levels,[{{80,1}},{{60,7}}]}}]}}{suffix}]}},{{sample_interval,30000}},{{sample_update_delay,0}}]}},{{os_mon,[{{start_cpu_sup,{enabled}}}]}}]."));
            let snapshot =
                Snapshot::capture(&[path], &lab.temp.0, &lab.temp.0, &BTreeMap::new()).unwrap();
            let mut context = lab.temp.context();
            snapshot.apply(&mut context).unwrap();
            let plan = Plan::load(&config, Arc::new(context), &lab.profile, options).unwrap();
            let prepared = plan.open().unwrap();
            assert_eq!(
                (calls.load(Ordering::SeqCst), reads.load(Ordering::SeqCst)),
                (0, 0)
            );
            let mut running = prepared.launch().unwrap();
            tokio::time::timeout(Duration::from_secs(10), running.start_http())
                .await
                .unwrap()
                .unwrap();
            let mut handle = running.handle();
            ready(&mut handle).await;
            assert_eq!(handle.status().family, node::Family::Hyperchain);
            let workers = handle.hyperchain().unwrap().workers().unwrap();
            let initial = workers.status().tx_pool_push.unwrap();
            assert!(initial.sampler.is_none());
            assert_eq!(initial.group.is_some(), mixed);
            assert_eq!(initial.cpu.is_some(), !mixed);
            assert_eq!(
                (calls.load(Ordering::SeqCst), reads.load(Ordering::SeqCst)),
                (usize::from(provided), usize::from(provided))
            );
            let report = || {
                let status = workers.status().tx_pool_push.unwrap();
                if mixed {
                    status.group.unwrap().reports
                } else {
                    status.cpu.unwrap().reports
                }
            };
            tokio::time::pause();
            tokio::time::advance(Duration::from_millis(30_002)).await;
            for _ in 0..256 {
                if report() == 1 {
                    break;
                }
                tokio::time::advance(Duration::from_millis(2)).await;
                tokio::task::yield_now().await;
            }
            assert_eq!(report(), 1);
            let status = workers.status().tx_pool_push.unwrap();
            if mixed {
                let group = status.group.unwrap();
                assert_eq!((group.samples, group.mempool.history_len), (1, 1));
                let component = group.cpu.unwrap();
                assert_eq!(component.level, 7.into());
                assert_eq!(
                    component.latest,
                    Some(if provided {
                        cpu::Value::Number(cpu::Number::Integer(80.into()))
                    } else {
                        cpu::Value::Undefined
                    })
                );
                assert_eq!(group.report.len(), 2);
            } else {
                let cpu = status.cpu.unwrap();
                assert_eq!((cpu.samples, cpu.history_len, cpu.level), (1, 1, 7.into()));
                assert_eq!(
                    cpu.latest,
                    Some(if provided {
                        cpu::Value::Number(cpu::Number::Integer(80.into()))
                    } else {
                        cpu::Value::Undefined
                    })
                );
            }
            tokio::time::resume();
            let exit = tokio::time::timeout(Duration::from_secs(20), running.shutdown())
                .await
                .unwrap()
                .unwrap();
            assert!(exit.status().joined && !exit.status().running);
            let final_status = workers.status().tx_pool_push.unwrap();
            assert!(final_status.queue.closed);
            assert!(if mixed {
                final_status.group.unwrap().joined
            } else {
                final_status.cpu.unwrap().joined
            });
            assert_eq!(
                (calls.load(Ordering::SeqCst), reads.load(Ordering::SeqCst)),
                (usize::from(provided), 2 * usize::from(provided))
            );
        }
    }
}
