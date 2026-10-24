// Job Manager: 접수된 Job을 골라 실행하고, 실행 중인 task를 추적한다 (계획서 §7, §9, 4주차).
//
//   POST /jobs ─ commit ─► 202          (요청은 여기서 끝난다)
//        └─ try_send(JobQueued) ─► Manager::run 루프
//                                    ├─ 자리가 있으면 claim_next_queued (queued → running)
//                                    ├─ JoinSet에 Job task spawn
//                                    └─ task 완료/panic 수집
//
// - Manager는 서버 시작 때 tokio::spawn으로 하나만 띄우는 Tokio task다. 별도 thread가 아니다.
// - 상태의 기준은 DB다. 채널 통지는 "빨리 확인해 봐"라는 힌트일 뿐이라, 통지가 누락돼도
//   poll_interval마다 DB를 다시 보므로 Queued는 결국 시작된다 (계획서 §3).
// - Manager는 분석이 끝나기를 기다리느라 루프를 멈추지 않는다. 분석은 Job task가 한다.

use std::{collections::HashMap, path::PathBuf, time::Duration};

use sqlx::MySqlPool;
use tokio::{
    sync::mpsc,
    task::{self, JoinSet},
};

use crate::analyzer::{self, AnalyzeOptions};
use crate::clock;
use crate::model::JobId;
use crate::repository::{self, ClaimedJob};

/// 명령 채널 용량. 가득 차도 괜찮다: 통지는 힌트이고 DB가 기준이다.
const COMMAND_CHANNEL_CAPACITY: usize = 64;

#[derive(Debug, Clone)]
pub struct ManagerConfig {
    /// 동시에 실행하는 Job 수 N. runtime worker thread 수(W)와 별개다.
    pub max_running: usize,
    /// 통지가 없어도 DB를 다시 확인하는 간격
    pub poll_interval: Duration,
    /// 이 backend 인스턴스의 이름. jobs.owner_id에 기록한다 (9주차 복구에서 쓴다).
    pub owner_id: String,
    pub input_dir: PathBuf,
    pub analyze_options: AnalyzeOptions,
    /// 실험용: contains가 이 값이면 Job task가 panic한다.
    pub debug_panic_pattern: Option<String>,
}

#[derive(Debug)]
pub enum ManagerCommand {
    /// Queued 레코드가 commit됐다. (6주차에 취소 명령이 추가된다)
    JobQueued(JobId),
}

/// handler가 Manager에게 명령을 보내는 손잡이. clone해서 여러 handler가 나눠 쓴다.
#[derive(Clone)]
pub struct ManagerHandle {
    tx: mpsc::Sender<ManagerCommand>,
}

impl ManagerHandle {
    /// 기다리지 않고 통지만 시도한다. 실패해도(채널이 가득 참, Manager 종료) 접수는 이미 commit됐으므로
    /// 202는 그대로 유효하다. Manager가 다음 poll에서 DB로 찾는다.
    pub fn notify_queued(&self, id: JobId) {
        if let Err(e) = self.tx.try_send(ManagerCommand::JobQueued(id)) {
            println!("manager: notify skipped for {}: {e}", id.to_external());
        }
    }
}

/// Job task가 실행에 필요한 것. task마다 clone해서 넘긴다 (spawn은 'static을 요구한다).
#[derive(Clone)]
struct JobContext {
    pool: MySqlPool,
    input_dir: PathBuf,
    analyze_options: AnalyzeOptions,
    debug_panic_pattern: Option<String>,
}

pub struct Manager {
    config: ManagerConfig,
    pool: MySqlPool,
    rx: mpsc::Receiver<ManagerCommand>,
    /// 실행 중인 Job task들. 완료와 panic을 여기서 수집한다.
    running: JoinSet<()>,
    /// task id → (Job id, Running일 때의 version). panic한 task가 어떤 Job이었는지 알아내는 데 쓴다.
    tasks: HashMap<task::Id, (JobId, u32)>,
}

/// Manager와 handler용 손잡이를 함께 만든다. Manager는 main에서 tokio::spawn(manager.run())한다.
pub fn new(config: ManagerConfig, pool: MySqlPool) -> (Manager, ManagerHandle) {
    let (tx, rx) = mpsc::channel(COMMAND_CHANNEL_CAPACITY);
    let manager = Manager {
        config,
        pool,
        rx,
        running: JoinSet::new(),
        tasks: HashMap::new(),
    };
    (manager, ManagerHandle { tx })
}

impl Manager {
    /// Manager 루프. 서버가 살아 있는 동안 끝나지 않는다.
    // - 매 반복: 먼저 자리를 채우고(start_ready_jobs), 그다음 세 사건 중 먼저 오는 것을 기다린다.
    //   통지(rx.recv)·tick·task 완료(join_next_with_id) 모두 "DB를 다시 볼 이유"일 뿐이고,
    //   실제로 시작할 Job은 다음 반복의 start_ready_jobs가 DB에서 고른다.
    //   관찰(4주차): 통지 없음 909ms(tick) / 통지 9ms / 자리 대기 후 앞 Job 종료 7ms 뒤 시작.
    // - select!에서 진 분기의 Future는 drop된다. 셋 다 "취소해도 안전한"(cancel-safe) Future라서
    //   잃는 것이 없다: 메시지는 채널에, task 결과는 JoinSet에, 다음 tick은 Interval에 남아 다음 반복에서 받는다.
    // - `if !self.running.is_empty()`: 빈 JoinSet의 join_next_with_id는 기다리지 않고 바로 None을 낸다.
    //   조건이 없으면 Some 패턴이 안 맞아 그 분기만 꺼지지만, 매 반복 즉시 준비되는 분기를 두지 않으려고
    //   실행 중인 task가 있을 때만 기다린다.
    // - 이 루프는 분석을 직접 .await하지 않는다. 그랬다면 그동안 통지·tick·완료를 받지 못한다.
    // - rx.recv()가 None: 모든 ManagerHandle(=AppState)이 사라졌다. 서버가 끝날 때이므로 루프를 끝낸다.
    pub async fn run(mut self) {
        println!(
            "manager: started owner={} max_running={} poll_interval={:?}",
            self.config.owner_id, self.config.max_running, self.config.poll_interval
        );
        let mut tick = tokio::time::interval(self.config.poll_interval);
        // 루프가 늦어져 tick을 놓쳐도 몰아서 실행하지 않는다.
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            self.start_ready_jobs().await;
            
            tokio::select! {
                cmd = self.rx.recv() => {
                    match cmd {
                        Some(ManagerCommand::JobQueued(id)) => {
                            println!("manager: received queued notification for {}", id.to_external());
                        },
                        None => {
                            break;
                        }
                    }
                },
                _ = tick.tick() => { },
                Some(result) = self.running.join_next_with_id(), if !self.running.is_empty() => {
                    self.on_task_done(result).await;
                },
            }
        }
    }

    /// 실행 자리(max_running)가 남는 동안 Queued를 하나씩 Running으로 바꾸고 Job task를 띄운다.
    // - 자리(N = max_running)가 남는 동안만 claim한다. 이것이 동시 실행 수 한도다 (실험 B: 2개 running + 1개 queued).
    //   N은 runtime worker 수(W)와 별개다. Job은 대부분 Pending이라 W=2로도 N개를 함께 진행할 수 있다.
    // - DB 오류면 이번에는 멈추고 다음 tick(1초)에 다시 시도한다. 원인은 로그로 남긴다.
    async fn start_ready_jobs(&mut self) {
        while self.running.len() < self.config.max_running {
            match repository::claim_next_queued(&self.pool, &self.config.owner_id, clock::now_kst()).await {
                Ok(Some(job)) => self.spawn_job(job),
                Ok(None) => break,  //-- queue empty
                Err(e) => {
                    println!("manager: claim failed, retry on next tick: {e}");
                    break;
                }
            }
        }
    }

    /// Job task 하나를 JoinSet에 등록한다.
    fn spawn_job(&mut self, job: ClaimedJob) {
        let ctx = JobContext {
            pool: self.pool.clone(),
            input_dir: self.config.input_dir.clone(),
            analyze_options: self.config.analyze_options,
            debug_panic_pattern: self.config.debug_panic_pattern.clone(),
        };
        let (job_id, version) = (job.id, job.version);
        // job과 ctx는 move로 task가 소유한다. Manager의 필드를 빌리지 않으므로 'static이다.
        let handle = self.running.spawn(run_job(job, ctx));
        self.tasks.insert(handle.id(), (job_id, version));
        println!(
            "manager: started {} (running {}/{})",
            job_id.to_external(),
            self.running.len(),
            self.config.max_running
        );
    }

    /// JoinSet에서 끝난 task 하나를 처리한다.
    // - 정상 종료: Job task가 최종 상태를 이미 저장했다. tasks에서 지우기만 한다.
    // - panic: Job task가 저장하기 전에 죽었으므로 Manager가 대신 failed(task_panicked)로 정리한다.
    //   어떤 Job이었는지는 tasks(task id → job id, version)로 찾는다. JoinSet으로 추적했기 때문에 가능하다.
    //   관찰(실험 D): __panic__ Job은 3ms 만에 failed, 같이 넣은 Job은 영향 없이 succeeded.
    // - panic은 그 task만 끝낸다. 같은 worker thread에서 돌던 다른 task, Manager, HTTP 처리는 그대로다.
    //   대조: Manager 자체가 panic했을 때(구현 전 todo!)는 JoinHandle을 버려서 아무도 몰랐고 Job이 queued로 남았다.
    // - 못 찾은 task는 가짜 값(JobId(0))으로 진행하지 않고 바로 끝낸다.
    // - finish_failed가 Ok(false): 그사이 다른 경로가 상태를 바꿨다 (6주차 취소부터 생길 수 있다).
    async fn on_task_done(&mut self, result: Result<(task::Id, ()), task::JoinError>) {
        match result {
            Ok((task_id, ())) => {
                // 정상 종료
                self.tasks.remove(&task_id);
            }
            Err(join_error) => {
                let Some((job_id, version)) = self.tasks.remove(&join_error.id()) else {
                    println!("manager: finished task {:?} is not tracked", join_error.id());
                    return;    
                };
                if join_error.is_panic() {
                    // Job task가 정리하기 전에 죽었다. Manager가 대신 정리한다.
                    match repository::finish_failed(&self.pool, job_id, version, 
                                "task_panicked", clock::now_kst()).await {
                        Ok(saved) => {
                            println!("manager: {} panicked, marked failed (saved={saved})", job_id.to_external());
                        }
                        Err(e) => {
                            println!("manager: {} panicked, could not save: {e}", job_id.to_external());
                        }
                    }
                } else {
                    // panic이 아닌 JoinError는 abort()로 취소된 경우이다. 지금은 abort()를 쓰지 않는다 (7주차)
                    println!("manager: {} cancelled", job_id.to_external());
                }
            }
        }
    }
}


/// Job 하나를 실행하고 최종 상태를 저장한다. JoinSet 안에서 별도 task로 돈다.
// - 인자를 빌리지 않고 소유한다(ClaimedJob, JobContext). spawn된 task는 Manager보다 오래 살 수 있으므로
//   Future가 'static이어야 한다. &ClaimedJob을 받으면 그 참조가 Manager의 지역 변수를 가리켜 spawn이 거절한다.
// - 이 Future는 Send여야 한다. file.read 뒤 blocking pool이 깨우면 다른 worker에서 다시 poll되기 때문이다 (2주차).
//   .await를 넘는 값(job, ctx, path, analyzer 상태)이 모두 Send라서 가능하다 (Rc를 쓰면 거절된다 — 1주차).
// - 분석하는 동안 DB 연결을 잡지 않는다. 연결은 claim과 최종 저장에서만 각각 수 ms 빌린다.
//   관찰(실험 A): 분석 도중 /ready 200 (pool 크기 1).
// - 경로는 실행할 때 확정한다. 접수 때 있던 파일이 지금은 없을 수 있다 → failed(input_missing) (실험 C).
// - 저장 결과를 버리지 않는다(let _ = 금지). 저장이 실패하면 Job은 running으로 남으므로 로그가 유일한 흔적이다
//   (9주차 재시작 복구가 정리한다). what에 무엇을 저장하려 했는지 함께 담아 실패 Job이 성공처럼 찍히지 않게 한다.
async fn run_job(job: ClaimedJob, ctx: JobContext) {
    if ctx.debug_panic_pattern.as_deref() == Some(job.contains.as_str()) {
        panic!("debug panic for {}", job.id.to_external());
    }

    let outcome = 
    match analyzer::resolve_input_path(&ctx.input_dir, &job.input_key) {
        Ok(path) => analyzer::analyze_file(&path, &job.contains, ctx.analyze_options).await,
        Err(e) => Err(e),
    };

    let (saved, what) = match outcome {
        Ok(stats) => (
            repository::finish_succeeded(&ctx.pool, &job, stats, clock::now_kst()).await,
            format!("succeeded: {stats:?}"),
        ),
        Err(e) => (
            repository::finish_failed(
                &ctx.pool, job.id, job.version, e.code(), clock::now_kst()
            )
            .await,
            format!("failed: {}", e.code()),
        )
    };

    match saved {
        Ok(true) => println!("job {}: SAVED - {what}", job.id.to_external()),
        Ok(false) => println!("job {}: NOT saved ({what}), state changed by someone else", job.id.to_external()),
        Err(e) => println!("job {}: saved FAILED ({what}), left running: {e}", job.id.to_external()),
    }
}
