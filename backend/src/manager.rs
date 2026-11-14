// Job Manager: 접수된 Job을 골라 실행하고, 실행 중인 task를 추적한다 (계획서 §7, §9, 4주차).
//
//   POST /jobs ─ admit ─► Manager::run 루프 (5주차부터 접수도 Manager가 한다)
//     try_reserve           ├─ Admit: queued 수 < Q면 insert + commit, 아니면 QueueFull → oneshot으로 회신
//     (C 초과 → 503)         ├─ 자리가 있으면 claim_next_queued (queued → running)
//     reply.await ◄──────── ├─ JoinSet에 Job task spawn
//     202 / 503             └─ task 완료/panic 수집
//
// 한도 (5주차): N = 동시 실행(max_running), Q = 대기(max_queued), C = 접수 대기(명령 채널 용량),
//   P = DB pool(main.rs). 넷은 서로 다른 한도이고, 어느 것도 runtime worker 수(W)로 정해지지 않는다.
//
// - Manager는 서버 시작 때 tokio::spawn으로 하나만 띄우는 Tokio task다. 별도 thread가 아니다.
// - 상태의 기준은 DB다. 채널 통지는 "빨리 확인해 봐"라는 힌트일 뿐이라, 통지가 누락돼도
//   poll_interval마다 DB를 다시 보므로 Queued는 결국 시작된다 (계획서 §3).
// - Manager는 분석이 끝나기를 기다리느라 루프를 멈추지 않는다. 분석은 Job task가 한다.
// - 7주차: 실행 중 취소. Manager가 Job마다 CancellationToken을 들고 있다가 취소를 전달한다.
//     POST /jobs/{id}/cancel ─ request_cancel(DB: running → cancelling) ─ notify_cancel(try_send, 힌트)
//       └─► Manager: Cancel 명령 → tokens[id].cancel()        (빠른 경로)
//     Manager tick ─ list_cancelling(DB) → tokens[id].cancel() (통지가 누락돼도 결국 전달)
//     Job task: select!의 token.cancelled() 분기 → 분석 Future drop → finish_stopped(cancelled)
// - 8주차: DB 장애. timeout은 "기다리기를 그만둔다"일 뿐, 보낸 쿼리나 commit을 되돌리지 않는다 (계획서 §3).
//   그래서 작업마다 "timeout 뒤에 무엇이 안전한가"가 다르다.
//     작업              종류                 처리
//     list_cancelling   읽기                 timeout만 (다음 tick에 다시 읽는다)
//     save_progress     덮어쓰기             timeout + MissedTickBehavior::Skip (놓쳐도 다음 값이 있다)
//     finish_*          version+1 fencing    제한된 재시도. commit이 됐는데 응답만 잃었다면 재시도는 Ok(false)
//     claim             queued → running     timeout + warn ("주인 없는 running"일 수 있다 → 9주차 복구)
//     insert_queued     새 행                COMMIT 결과 모름 → 500 commit_unknown + job_id
// - 9주차: 시작 복구. run()의 첫 일은 recover_on_startup이다 (성공할 때까지 claim하지 않는다).
//     이전 running·cancelling → failed(process_interrupted), queued + 취소 의도 → cancelled,
//     나머지 queued는 평소처럼 claim → 다시 실행 (오프셋부터 이어 하지 않고 처음부터).

use std::{collections::HashMap, path::{Path, PathBuf}, time::Duration};
use sqlx::MySqlPool;
use tokio::{
    sync::{mpsc::self, oneshot, watch}, task::{self, JoinSet},
};
use tokio::sync::mpsc::error::TrySendError;
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, error, info, info_span, warn};

use crate::analyzer::{self, AnalyzeFileError, AnalyzeOptions, Stats};
use crate::clock;
use crate::model::{JobId, JobStatus};
use crate::repository::{self, ClaimedJob};

#[derive(Debug, Clone)]
pub struct ManagerConfig {
    /// 동시에 실행하는 Job 수 N. runtime worker thread 수(W)와 별개다.
    pub max_running: usize,
    /// 대기(queued) Job 수 한도 Q. 접수할 때 DB의 queued 수가 이만큼이면 거절한다.
    pub max_queued: u64,
    /// 명령 채널 용량 C. Manager가 아직 꺼내지 않은 접수 요청이 이만큼이면 handler가 즉시 거절한다.
    pub admit_channel_capacity: usize,
    /// 통지가 없어도 DB를 다시 확인하는 간격
    pub poll_interval: Duration,
    /// 6주차: 실행 중인 Job이 진행량을 DB에 저장하는 간격 (JOB_CHECKPOINT_INTERVAL_MS)
    pub checkpoint_interval: Duration,
    /// 이 backend 인스턴스의 이름. jobs.owner_id에 기록한다 (9주차 복구에서 쓴다).
    pub owner_id: String,
    pub input_dir: PathBuf,
    pub analyze_options: AnalyzeOptions,
    /// 실험용: contains가 이 값이면 Job task가 panic한다.
    pub debug_panic_pattern: Option<String>,
    /// 8주차: 최종 저장(finish_*) 재시도 전체 예산 (JOB_FINISH_RETRY_MS)
    pub finish_retry: Duration,
    /// 8주차: checkpoint 저장 한 번을 기다리는 최대 시간 (JOB_CHECKPOINT_TIMEOUT_MS)
    pub checkpoint_timeout: Duration,
    /// 8주차: Manager 루프의 DB 한 번(claim, list_cancelling, 접수 commit) 최대 대기 (DB_OP_TIMEOUT_MS)
    pub db_op_timeout: Duration,
    /// 8주차 실험용: 접수 INSERT와 COMMIT 사이에 쉬는 시간 (JOB_DEBUG_COMMIT_DELAY_MS)
    pub debug_commit_delay: Duration,
    /// 10주차: 종료 시작 뒤 실행 중인 Job이 스스로 끝나기를 기다리는 시간 G (SHUTDOWN_GRACE_MS)
    pub shutdown_grace: Duration,
}

/// 접수할 Job의 입력. handler가 만들어 Manager task에게 넘긴다.
/// 다른 task로 넘어가므로 요청 본문을 빌리지(&str) 않고 소유한다(String).
#[derive(Debug)]
pub struct AdmitRequest {
    pub input_key: String,
    pub contains: String,
    pub timeout_ms: u32,
}

/// 접수 실패. error.rs의 From<AdmitError> for ApiError가 503 응답으로 바꾼다.
#[derive(Debug)]
pub enum AdmitError {
    /// 명령 채널이 가득 참 (C개가 이미 Manager를 기다리는 중). 저장하지 않았다.
    Busy,
    /// queued Job이 이미 Q개. 저장하지 않았다.
    QueueFull,
    /// Manager가 없다: 채널이 닫혔거나, 회신(oneshot)을 보내지 않고 사라졌다.
    ManagerGone,
    /// count, begin, INSERT 실패. COMMIT을 보내지 않았으므로 저장되지 않았다 → 503 (다시 보내도 됨)
    Database(sqlx::Error),
    /// 8주차: COMMIT을 보냈지만 결과를 모른다. 저장됐을 수도 있다 → 500 commit_unknown + job_id
    CommitUnknown(JobId),
}

#[derive(Debug)]
pub enum ManagerCommand {
    /// Job 접수 요청. 결과(저장한 JobId 또는 거절 이유)를 reply로 돌려보낸다.
    Admit {
        req: AdmitRequest,
        reply: oneshot::Sender<Result<JobId, AdmitError>>,
    },
    /// 7주차: 실행 중인 Job을 멈추라는 힌트. DB(cancelling)에 이미 기록된 뒤에 보낸다. 회신은 없다.
    Cancel { job_id: JobId },
}

/// handler가 Manager에게 명령을 보내는 손잡이. clone해서 여러 handler가 나눠 쓴다.
#[derive(Clone)]
pub struct ManagerHandle {
    tx: mpsc::Sender<ManagerCommand>,
}

impl ManagerHandle {
    /// Manager에게 접수를 맡기고 결과를 기다린다.
    // TODO(5주차-1): 구현하세요.
    // 1. self.tx.try_reserve()로 채널 자리를 먼저 확보한다. 기다리지 않는다(계획서: 초기에는 즉시 거절).
    //    - Err(TrySendError::Full(_))   → AdmitError::Busy
    //    - Err(TrySendError::Closed(_)) → AdmitError::ManagerGone
    //    질문: try_send(cmd) 대신 try_reserve()를 먼저 하는 이유는? (자리가 확보되기 전에는 무엇을 만들지 않아도 되나)
    // 2. oneshot::channel()로 회신 통로를 만들고, permit.send(ManagerCommand::Admit { req, reply })
    //    질문: permit.send는 왜 async도 아니고 Result도 아닌가?
    // 3. 회신을 .await한다. 받는 쪽이 Err(RecvError)면 Manager가 reply를 drop한 것 → AdmitError::ManagerGone
    //    질문: 이 .await는 얼마나 오래 걸릴 수 있나? 무엇이 그 상한을 정하나? (C, Manager가 하는 DB 작업, acquire_timeout)
    pub async fn admit(&self, req: AdmitRequest) -> Result<JobId, AdmitError> {
        // -- todo!("5주차-1: try_reserve → oneshot → permit.send → reply.await")
        let permit = match self.tx.try_reserve() {
            Ok(permit) => permit,
            Err(TrySendError::Full(_)) => return Err(AdmitError::Busy),
            Err(TrySendError::Closed(_)) => return Err(AdmitError::ManagerGone),
        };

        //-- reply_tx: 수신쪽에서 reply 할떄 사용할 tx를 전달해준다. 
        let (reply_tx, reply_rx) = oneshot::channel();
        permit.send(ManagerCommand::Admit { req, reply: reply_tx });

        // -- RETURN TYPE of 'reply_rx.await': 
        // -- Result<Result<JobId, AdmitError>, tokio::sync::oneshot::error::RecvError>
        // -- reply_rx로 수신을 기다린다. 에러를 수신하면 (AdmitError 또는 RecvError), AdmitError::ManagerGone으로
        //    취급한다.
        let job_id = reply_rx.await.map_err(|_| AdmitError::ManagerGone)??;
        Ok(job_id)
        // -- OR use the following:
        // let job_id = reply_rx.await.unwrap_or(Err(AdmitError::ManagerGone));
        // job_id
    }

    /// 7주차: 실행 중인 Job의 취소를 Manager에게 알린다. 기다리지 않고, 실패해도 요청은 실패가 아니다.
    // - 취소의 기준은 DB(status = 'cancelling')다. 이 통지는 "빨리 멈춰"라는 힌트일 뿐이라,
    //   채널이 가득 차서(접수 요청과 같은 채널, 용량 C) 버려져도 Manager tick이 list_cancelling으로 다시 찾는다.
    //   4주차 notify_queued(try_send)와 같은 구조다.
    // - 실패를 덮지 않고 로그로 남긴다. 다만 클라이언트에게는 이미 DB에 기록된 취소이므로 202 그대로다.
    pub fn notify_cancel(&self, job_id: JobId) {
        match self.tx.try_send(ManagerCommand::Cancel { job_id }) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => {
                warn!(job_id = %job_id.to_external(), "cancel hint dropped (channel full), tick will pick it up");
            }
            Err(TrySendError::Closed(_)) => {
                error!(job_id = %job_id.to_external(), "cancel hint not sent, manager is gone");
            }
        }
    }
}

/// Job task가 실행에 필요한 것. task마다 clone해서 넘긴다 (spawn은 'static을 요구한다).
#[derive(Clone)]
struct JobContext {
    pool: MySqlPool,
    input_dir: PathBuf,
    analyze_options: AnalyzeOptions,
    checkpoint_interval: Duration,
    debug_panic_pattern: Option<String>,
    /// 8주차: 최종 저장 재시도 예산
    finish_retry: Duration,
    /// 8주차: checkpoint 한 번의 최대 대기
    checkpoint_timeout: Duration,
    /// 10주차: 유예 끝 스위치(Manager.grace_over)의 clone. 켜지면 Job은 멈추고 failed(shutdown)으로 저장한다.
    ///   사용자 취소용 token(Job마다 따로)과 나눠 둔 이유: 어느 팔이 깨어났나로 "왜 멈췄나"를 구분한다.
    grace_over: CancellationToken,
}

pub struct Manager {
    config: ManagerConfig,
    pool: MySqlPool,
    rx: mpsc::Receiver<ManagerCommand>,
    /// 실행 중인 Job task들. 완료와 panic을 여기서 수집한다.[]
    running: JoinSet<()>,
    /// task id → (Job id, Running일 때의 version). panic한 task가 어떤 Job이었는지 알아내는 데 쓴다.
    tasks: HashMap<task::Id, (JobId, u32)>,
    /// 7주차: 실행 중인 Job id → 그 Job task에 준 토큰. 취소 명령이나 tick에서 cancel()한다.
    tokens: HashMap<JobId, CancellationToken>,
    /// 9주차: 시작 복구(recover_on_startup)가 끝났나. 끝나기 전에는 claim하지 않는다.
    recovered: bool,
    /// 10주차: 종료 시작 스위치 (main의 shutdown token clone). main이 SIGTERM을 받으면 cancel한다.
    shutdown: CancellationToken,
    /// 10주차: 유예 끝 스위치. Manager가 만들고, 유예 시간이 끝나면 Manager가 cancel한다.
    ///   모든 Job task가 clone(JobContext.grace_over)을 들고 있으므로 한 번의 cancel로 전부에게 알린다.
    grace_over: CancellationToken,
    /// 10주차: 종료 중인가 (shutdown을 본 뒤 true). true면 claim하지 않는다.
    shutting_down: bool,
}

/// Manager와 handler용 손잡이를 함께 만든다. Manager는 main에서 tokio::spawn(manager.run())한다.
// 10주차: shutdown은 main이 만든 "종료 시작" token의 clone이다. Manager는 그것을 듣기만 한다.
pub fn new(
    config: ManagerConfig,
    pool: MySqlPool,
    shutdown: CancellationToken,
) -> (Manager, ManagerHandle) {
    let (tx, rx) = mpsc::channel(config.admit_channel_capacity);
    let manager = Manager {
        config,
        pool,
        rx,
        running: JoinSet::new(),
        tasks: HashMap::new(),
        tokens: HashMap::new(),
        recovered: false,
        shutdown,
        grace_over: CancellationToken::new(),
        shutting_down: false,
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
        info!(
            owner = %self.config.owner_id,
            max_running = self.config.max_running,
            max_queued = self.config.max_queued,
            poll_interval = ?self.config.poll_interval,
            "manager started"
        );
        let mut tick = tokio::time::interval(self.config.poll_interval);
        // 루프가 늦어져 tick을 놓쳐도 몰아서 실행하지 않는다.
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        // TODO(10주차-2): 정상 종료. 지금은 shutdown을 듣지 않는다 (9주차와 같음).
        // signal-lab과 다른 점: JoinSet(self.running)과 Job token은 Manager가 소유한다 (run(mut self)로 move됨).
        // 그래서 "기다리기 · 유예 끝에 취소 · 끝났나 확인"은 main이 아니라 여기서 한다.
        //
        // 1. 유예 타이머를 loop 전에 미리 만들어 둔다 (아직 울리면 안 되니 아주 먼 미래로):
        //      let grace = tokio::time::sleep(Duration::from_secs(60 * 60 * 24 * 365));
        //      tokio::pin!(grace);
        //    종료가 시작되면 그때 다시 맞춘다: grace.as_mut().reset(tokio::time::Instant::now() + self.config.shutdown_grace);
        //    (signal-lab의 deadline과 같은 pinned Sleep. 다른 점은 "나중에 reset"한다는 것)
        //
        // 2. loop 맨 위: 종료 중이고 실행 중인 Job이 없으면 끝낸다.
        //      if self.shutting_down && self.running.is_empty() { info!("shutdown: no running jobs, manager exits"); break; }
        //
        // 3. claim 중단: 아래 `if self.recovered`에 `&& !self.shutting_down`을 더한다 (9주차 recovered와 같은 문).
        //
        // 4. select!에 팔 두 개를 더한다:
        //      _ = self.shutdown.cancelled(), if !self.shutting_down => {
        //          self.shutting_down = true;
        //          grace를 reset (지금 + shutdown_grace)
        //          info!(running = self.running.len(), grace = ?self.config.shutdown_grace, "shutdown: stop claiming, waiting for running jobs");
        //      }
        //      _ = &mut grace, if self.shutting_down && !self.grace_over.is_cancelled() => {
        //          self.grace_over.cancel();   // 모든 Job task가 들고 있는 clone이 함께 깨어난다
        //          warn!(running = self.running.len(), "shutdown: grace period over, stopping running jobs");
        //      }
        //    기다리기는 따로 쓰지 않는다: 평소 루프가 그대로 돌며 join_next_with_id 팔(on_task_done)이 끝난 Job을 수집한다.
        //    (signal-lab TODO 2: 한 팔 안에서 기다리면 다른 팔이 멈춘다 → 여기서는 루프 자체가 기다리기다)
        //
        // 질문 (구현 뒤 실험에서 확인):
        // - `if !self.shutting_down` 조건이 없으면 shutdown 팔은 어떻게 되나? (이미 취소된 token의 cancelled()는 매번 바로 Ready)
        // 10/2-1. grace_over.cancel()를 Job task가 들고 있으므로, grace 끝나면 모든 task가 깨어난다. 그때 Job task는 무엇을 하고, Manager는 무엇을 하는가?
        let grace = tokio::time::sleep(Duration::from_secs(60 * 60 * 24 * 365));
        tokio::pin!(grace);
        
        loop {
            // 10/2-2. 종료 중이고 실행 중인 Job이 없으면 루프를 끝낸다. (signal-lab TODO 2: grace 끝나면 task가 깨어나지만, task가 끝나지 않았을 수도 있다)
            if self.shutting_down && self.running.is_empty() {
                info!("shutdown: no running jobs, manager exits");
                break;
            }

            // 9주차: 복구가 먼저다. 이전 프로세스의 running을 정리하기 전에 claim하면,
            //   방금 이 프로세스가 claim한 running까지 "이전 것"으로 보고 failed로 만든다.
            //   복구가 실패하면(DB 장애) claim도 하지 않고, 다음 반복(tick·명령·완료)에서 다시 시도한다.
            //   그동안 접수(Admit)는 받는다: queued로 저장될 뿐이고, 복구가 끝나면 claim된다.
            if !self.recovered {
                self.recover().await;
            }

            // 10/2-3. 복구가 끝났고 종료 중이 아니면, queued를 claim해서 실행한다.
            if self.recovered && !self.shutting_down {
                self.start_ready_jobs().await;
            }

            tokio::select! {
                cmd = self.rx.recv() => {
                    match cmd {
                        Some(ManagerCommand::Admit { req, reply }) => {
                            // TODO(5주차-3): 구현하세요.
                            // - self.admit(req).await로 접수하고, 결과를 reply.send(...)로 돌려준다.
                            // - reply.send가 Err: handler가 이미 사라졌다(클라이언트가 끊음, 요청 취소).
                            //   질문: 이때 Job은 commit됐을 수 있다. 무엇을 해야 하나? 버리면(let _ =) 안 되는 이유는?
                            //   (4주차의 "실패를 기본값·무시로 덮지 않는다")
                            // - 접수 직후 다음 반복의 start_ready_jobs가 바로 claim한다. 4주차의 JobQueued 통지가 하던 일이다.
                            // TODO!("5주차-3: self.admit(req).await → reply.send")
                            let result: Result<JobId, AdmitError> = self.admit(req).await;
                            if let Err(unsent) = reply.send(result) {
                                warn!(result = ?unsent, "admit: requester gone before reply");
                            }
                        },
                        Some(ManagerCommand::Cancel { job_id }) => {
                            self.cancel_running(job_id, "command");
                        },
                        None => {
                            break;
                        }
                    }
                },
                _ = tick.tick() => {
                    // 7주차: 통지가 누락됐을 때를 대비해 DB의 취소 요청을 다시 읽는다.
                    self.recheck_cancelling().await;
                },
                Some(result) = self.running.join_next_with_id(), if !self.running.is_empty() => {
                    self.on_task_done(result).await;
                },
                // 10/2-4/1. 종료 시작을 들으면, 더 이상 claim하지 않고 grace를 맞춘다. grace 끝나면 grace_over를 cancel한다.
                _ = self.shutdown.cancelled(), if !self.shutting_down => {
                    self.shutting_down = true;
                    grace.as_mut().reset(tokio::time::Instant::now() + self.config.shutdown_grace);
                    info!(
                        running = self.running.len(), 
                        grace = ?self.config.shutdown_grace, 
                        "shutdown: stop claiming, waiting for running jobs"
                    );
                },
                // 10/2-4/2. grace가 끝나면 grace_over를 cancel한다. 모든 Job task가 들고 있는 clone이 깨어난다.
                _ = &mut grace, if self.shutting_down && !self.grace_over.is_cancelled() => {
                    self.grace_over.cancel();   // 모든 Job task가 들고 있는 clone이 함께 깨어난다
                    warn!(
                        running = self.running.len(), 
                        "shutdown: grace period over, stopping running jobs"
                    );
                }
            }
        }
    }

    /// Job 하나를 접수한다: 대기 수가 Q 미만이면 Queued로 insert + commit한다.
    // TODO(5주차-2): 구현하세요.
    // 1. repository::count_queued(&self.pool).await로 지금 queued 수를 센다 (5주차-0).
    // 2. count >= self.config.max_queued 이면 AdmitError::QueueFull (저장하지 않는다)
    // 3. repository::NewJob을 만들어 repository::insert_queued로 저장한다. now = clock::now_kst()
    //    (NewJob은 &str을 빌린다. req가 이 함수 안에 살아 있으니 &req.input_key로 빌리면 된다)
    // 4. sqlx 오류는 AdmitError::Database로. 접수 결과를 로그로 남긴다 (id, 접수 후 queued 수).
    // 질문:
    // - count와 insert 사이에 다른 요청이 끼어들어 Q를 넘길 수 있나? handler에서 세던 B안과 무엇이 다른가?
    //   (힌트: 이 함수를 동시에 실행하는 task는 몇 개인가)
    // - Manager가 이 함수를 .await하는 동안 다른 분기(tick, Job 완료, 다음 접수)는 어떻게 되나? 그래도 괜찮은 이유는?
    async fn admit(&mut self, req: AdmitRequest) -> Result<JobId, AdmitError> {
        // todo!("5주차-2: count_queued → Q 확인 → insert_queued")
        let count = repository::count_queued(&self.pool)
            .await
            .map_err(|e| AdmitError::Database(e))?;

        if count >= self.config.max_queued {
            return Err(AdmitError::QueueFull);
        }
        
        let new_job = repository::NewJob {
            input_key: &req.input_key,
            contains: &req.contains,
            timeout_ms: req.timeout_ms,
            now: clock::now_kst(),
        };
        // 8주차: "확실히 저장 안 됨"(NotStored)과 "모름"(CommitUnknown)을 구분해 올린다.
        let job_id = match repository::insert_queued(
                &self.pool,
                &new_job,
                self.config.db_op_timeout,
                self.config.debug_commit_delay,
            )
            .await {
                Ok(job_id) => job_id,
                Err(repository::InsertError::NotStored(e)) => return Err(AdmitError::Database(e)),
                Err(repository::InsertError::CommitUnknown { job_id, reason }) => {
                    warn!(job_id = %job_id.to_external(), %reason, "admit: commit result unknown, job may or may not be stored");
                    return Err(AdmitError::CommitUnknown(job_id));
                }
            };

        info!(job_id = %job_id.to_external(), queued = count + 1, max_queued = self.config.max_queued, "job admitted");

        Ok(job_id)
    }

    /// 실행 자리(max_running)가 남는 동안 Queued를 하나씩 Running으로 바꾸고 Job task를 띄운다.
    // - 자리(N = max_running)가 남는 동안만 claim한다. 이것이 동시 실행 수 한도다 (실험 B: 2개 running + 1개 queued).
    //   N은 runtime worker 수(W)와 별개다. Job은 대부분 Pending이라 W=2로도 N개를 함께 진행할 수 있다.
    // - DB 오류면 이번에는 멈추고 다음 tick(1초)에 다시 시도한다. 원인은 로그로 남긴다.
    // TODO(8주차-3): claim을 tokio::time::timeout(self.config.db_op_timeout, ...)으로 감싼다.
    // - 실험 C(pause): claim 한 번이 acquire_timeout(3초)만큼 Manager 루프를 붙잡았다 (접수·취소·완료 수집도 멈춤).
    // - Ok(Ok(Some)) / Ok(Ok(None)) / Ok(Err(e)) → 지금과 같다
    // - Err(Elapsed) → warn!("claim timed out, result unknown, job may be left running without owner task") 후 break
    // 질문:
    // - claim의 UPDATE가 DB에 도착해 commit됐는데 응답만 늦었다면, 그 Job은 어떤 상태로 남나? 누가 실행하나?
    //   (status=running, owner=우리, 그런데 task는 없다 → 9주차 재시작 복구가 정리)
    // - 그래서 claim은 finish_*처럼 재시도하면 안 되나? 다시 claim하면 무엇을 집나?
    async fn start_ready_jobs(&mut self) {
        while self.running.len() < self.config.max_running {
            match tokio::time::timeout(
                self.config.db_op_timeout, 
                repository::claim_next_queued(&self.pool, &self.config.owner_id, clock::now_kst())
            ).await {
                Ok(Ok(Some(job))) => self.spawn_job(job),
                Ok(Ok(None)) => break,  //-- queue empty
                Ok(Err(e)) => {
                    warn!(error = %e, "claim failed, retry on next tick");
                    break;
                }
                Err(_elapsed) => {
                    warn!(timeout = ?self.config.db_op_timeout, "claim timed out, result unknown, job may be left running without owner task");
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
            checkpoint_interval: self.config.checkpoint_interval,
            debug_panic_pattern: self.config.debug_panic_pattern.clone(),
            finish_retry: self.config.finish_retry,
            checkpoint_timeout: self.config.checkpoint_timeout,
            grace_over: self.grace_over.clone(),
        };
        let (job_id, version) = (job.id, job.version);
        // TODO(7주차-2): 토큰을 self.tokens에 등록한다 (job_id → token). task에는 clone을 준다.
        //   질문: CancellationToken을 clone하면 별개의 토큰이 생기나, 같은 토큰을 가리키나?
        //   (Arc처럼 공유 상태를 가리킨다. 한쪽에서 cancel()하면 모든 clone의 cancelled()가 깨어난다)
        let token = CancellationToken::new();
        self.tokens.insert(job_id, token.clone());
        
        // job과 ctx는 move로 task가 소유한다. Manager의 필드를 빌리지 않으므로 'static이다.
        // 8주차: task 전체를 job{job_id} span으로 감싼다. run_job 안의 모든 로그에 job_id가 붙는다.
        //   span.enter()의 guard를 .await 너머로 들고 가면 안 된다(다른 task의 로그에 섞인다).
        //   .instrument(span)은 poll될 때마다 들어갔다 나온다.
        let span = info_span!("job", job_id = %job_id.to_external());
        let handle = self.running.spawn(run_job(job, ctx, token).instrument(span));
        self.tasks.insert(handle.id(), (job_id, version));
        info!(
            job_id = %job_id.to_external(),
            running = self.running.len(),
            max_running = self.config.max_running,
            "job started"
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
    // TODO(7주차-2): 정상 종료든 panic이든 self.tokens에서도 그 Job을 지운다.
    //   지우지 않으면? (끝난 Job의 토큰이 쌓인다. 같은 id가 다시 실행될 일은 없지만 메모리가 샌다)
    //   정상 종료 분기는 지금 tasks.remove의 결과를 버린다. job_id를 얻으려면?
    async fn on_task_done(&mut self, result: Result<(task::Id, ()), task::JoinError>) {
        match result {
            Ok((task_id, ())) => {
                // 정상 종료
                if let Some((job_id, _)) = self.tasks.remove(&task_id) {
                    self.tokens.remove(&job_id);
                }
            }
            Err(join_error) => {
                let Some((job_id, version)) = self.tasks.remove(&join_error.id()) else {
                    error!(task_id = ?join_error.id(), "finished task is not tracked");
                    return;
                };
                self.tokens.remove(&job_id);

                if join_error.is_panic() {
                    // Job task가 정리하기 전에 죽었다. Manager가 대신 정리한다.
                    match repository::finish_failed(
                        &self.pool, job_id, version, 
                                "task_panicked", clock::now_kst()
                    ).await {
                        Ok(saved) => {
                            error!(job_id = %job_id.to_external(), saved, "job panicked, marked failed");
                        }
                        Err(e) => {
                            error!(job_id = %job_id.to_external(), error = %e, "job panicked, could not save");
                        }
                    }
                } else {
                    // panic이 아닌 JoinError는 abort()로 취소된 경우이다. 지금은 abort()를 쓰지 않는다 (7주차)
                    warn!(job_id = %job_id.to_external(), "job task aborted");
                }
            }
        }
    }
}

impl Manager {
    /// 9주차: 시작 복구를 한 번 시도한다. 성공하면 self.recovered = true.
    // TODO(9주차-2): 구현하세요. 지금은 DB를 보지 않고 바로 끝난 것으로 한다 (8주차와 같음).
    // - tokio::time::timeout(self.config.db_op_timeout, repository::recover_on_startup(&self.pool, clock::now_kst())).await
    //   Ok(Ok(report)) → self.recovered = true, 로그:
    //       report.interrupted가 비어 있지 않으면 warn!(interrupted = ?ids, "recovery: interrupted jobs marked failed (process_interrupted)")
    //       cancelled도 같은 식으로 (info 또는 warn)
    //       마지막에 info!(queued = report.queued, "recovery done")   ← 정리할 것이 없어도 남긴다 (했다는 기록)
    //       ids는 to_external()로 "job-964"처럼 찍으면 grep하기 쉽다:
    //       let ids: Vec<String> = report.interrupted.iter().map(|id| id.to_external()).collect();
    //   Ok(Err(e)) → warn!(error = %e, "recovery failed, retry before claiming")
    //   Err(_)     → warn!(timeout = ?…, "recovery timed out, retry before claiming")
    // 질문:
    // - 복구가 실패한 채로 claim을 시작하면 무엇이 잘못되나? (위 run()의 주석)
    // - timeout으로 COMMIT 결과를 모르는 채 다시 시도해도 되는 이유는? (recover_on_startup의 질문과 같다)
    // - 복구가 끝나기 전에 POST /jobs/{id}/cancel이 이전 running Job에 오면? (request_cancel → cancelling, 202)
    //   그 뒤 복구가 그 Job을 failed로 만든다. 사용자에게 틀린 응답이었나?
    // - /ready는 복구 전에도 200이다. 복구가 끝날 때까지 503으로 둬야 할까? (생각만. 이번 범위 밖)
    async fn recover(&mut self) {
        match tokio::time::timeout(
            self.config.db_op_timeout, 
            repository::recover_on_startup(&self.pool, clock::now_kst())).await {
            Ok(Ok(report)) => {
                // Handle the recovery report
                self.recovered = true;
                if !report.interrupted.is_empty() {
                    let ids: Vec<String> = report.interrupted.iter().map(|id| id.to_external()).collect();
                    warn!(interrupted = ?ids, "recovery: interrupted jobs marked failed (process_interrupted)");
                }
                if !report.cancelled.is_empty() {
                    let ids: Vec<String> = report.cancelled.iter().map(|id| id.to_external()).collect();
                    info!(cancelled = ?ids, "recovery: cancelled jobs marked cancelled");
                }
                // if report.queued > 0 {
                //     info!(queued = report.queued, "recovery: queued jobs remaining");
                // }
                info!(interrupted = report.interrupted.len(), 
                    cancelled = report.cancelled.len(), 
                    queued = report.queued, 
                    "recovery done"
                );
            }
            Ok(Err(e)) => {
                warn!(error = %e, "recovery failed, retry before claiming");
            }
            Err(_) => {
                warn!(timeout = ?self.config.db_op_timeout, "recovery timed out, retry before claiming");
            }
        }
    }

    /// 7주차: 실행 중인 Job의 토큰을 취소한다. source는 로그용 ("command" | "tick").
    // TODO(7주차-2): 구현하세요.
    // - self.tokens에서 job_id를 찾아 cancel()한다. 이미 취소된 토큰이면(is_cancelled) 로그 없이 넘어간다.
    //   처음 취소할 때만 "manager: cancel job-N (source)" 로그.
    // - 없으면? (이미 끝났거나, 이 인스턴스가 실행하지 않는 Job, 또는 아직 claim 전) → 무시. 왜 오류가 아닌가?
    // 질문:
    // - cancel()은 Job task를 즉시 멈추나? (아니다. 토큰에 표시하고 cancelled()를 기다리는 쪽을 깨울 뿐.
    //   Job task가 다음에 poll될 때 select!가 그 분기를 고른다 — 협력적 취소)
    // - JoinSet의 abort()와 무엇이 다른가? abort하면 Job task는 finish_stopped를 부를 기회가 있나?
    fn cancel_running(&self, job_id: JobId, source: &str) {
        if let Some(token) = self.tokens.get(&job_id) && !token.is_cancelled() {
            token.cancel();
            info!(job_id = %job_id.to_external(), source, "cancel job");
        }
    }

    /// 7주차: DB에서 cancelling인 Job을 읽어 토큰을 취소한다 (통지 누락 대비).
    // TODO(7주차-2): 구현하세요.
    // - repository::list_cancelling(&self.pool, &self.config.owner_id).await
    //   Ok(ids) → 각각 self.cancel_running(id, "tick") / Err(e) → 로그, 다음 tick에 다시
    // - 실행 중인 Job이 없으면(self.tokens가 비었으면) DB를 읽지 않아도 된다. 왜?
    // 질문:
    // - 이 tick은 poll_interval(1초)마다 온다. 통지가 누락됐을 때 멈추기까지 최악의 지연은?
    // TODO(8주차-3): list_cancelling도 timeout(self.config.db_op_timeout, ...)으로 감싼다.
    // - Err(Elapsed) → warn!("list cancelling jobs timed out, retry on next tick")
    // - 읽기라서 timeout 뒤에 남는 것이 없다. claim과 무엇이 다른가?
    async fn recheck_cancelling(&mut self) {
        if self.tokens.is_empty() {
            return;
        }
        match tokio::time::timeout(
                self.config.db_op_timeout, 
                repository::list_cancelling(&self.pool, &self.config.owner_id)
        ).await {
            Ok(Ok(ids)) => {
                for job_id in ids {
                    self.cancel_running(job_id, "tick");
                }
            }
            Ok(Err(e)) => {
                warn!(error = %e, "list cancelling jobs failed, retry on next tick");
            }
            Err(_elapsed) => {
                warn!(timeout = ?self.config.db_op_timeout, "list cancelling jobs timed out, retry on next tick");
            }
        };
        // match repository::list_cancelling(&self.pool, &self.config.owner_id).await {
        //     Ok(ids) => {
        //         for job_id in ids {
        //             self.cancel_running(job_id, "tick");
        //         }
        //     }
        //     Err(e) => {
        //         warn!(error = %e, "list cancelling jobs failed, retry on next tick");
        //     }
        // }
    }
}

/// Job 하나가 어떻게 끝났나. run_job이 이것을 보고 최종 상태를 저장한다 (7주차).
#[derive(Debug)]
enum JobOutcome {
    /// 끝까지 분석했다 → finish_succeeded
    Succeeded(Stats),
    /// 파일 오류 등 → finish_failed(error_code)
    Failed(AnalyzeFileError),
    /// 토큰이 취소돼 멈췄다. 멈추기 직전 마지막 진행량 → finish_stopped(cancelled)
    Cancelled(Stats),
    /// 실행 예산(timeout_ms)을 넘겨 멈췄다. 마지막 진행량 → finish_stopped(timed_out)
    TimedOut(Stats),
    /// 10주차: 정상 종료의 유예 시간이 끝나 멈췄다. 마지막 진행량 → finish_shutdown (failed + 'shutdown')
    Shutdown(Stats),
}

/// 분석 Future의 결과(`Result`)를 JobOutcome으로. select!의 분석 완료 분기에서 `result.into()`로 쓴다.
impl From<Result<Stats, AnalyzeFileError>> for JobOutcome {
    fn from(result: Result<Stats, AnalyzeFileError>) -> Self {
        match result {
            Ok(stats) => JobOutcome::Succeeded(stats),
            Err(e) => JobOutcome::Failed(e),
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
// - 7주차: token은 Manager가 같은 토큰의 clone을 들고 있다. 취소는 Manager가, 확인과 정리는 이 task가 한다.
async fn run_job(job: ClaimedJob, ctx: JobContext, token: CancellationToken) {
    if ctx.debug_panic_pattern.as_deref() == Some(job.contains.as_str()) {
        panic!("debug panic for {}", job.id.to_external());
    }

    let outcome = match analyzer::resolve_input_path(&ctx.input_dir, &job.input_key) {
        Ok(path) => analyze_with_checkpoints(&path, &job, &ctx, &token).await,
        Err(e) => JobOutcome::Failed(e),
    };

    // 8주차: 최종 저장은 save_with_retry로 감싼다. 시도마다 새 쿼리 Future가 필요하므로 클로저(|| ...)를 넘긴다.
    // - now도 시도마다 다시 잰다 (재시도한 시각이 finished_at이 된다).
    let budget = ctx.finish_retry;
    let (saved, what) = match outcome {
        JobOutcome::Succeeded(stats) => (
            save_with_retry(budget, || {
                repository::finish_succeeded(&ctx.pool, &job, stats, clock::now_kst())
            })
            .await,
            format!("succeeded: {stats:?}"),
        ),
        JobOutcome::Failed(e) => (
            save_with_retry(budget, || {
                repository::finish_failed(&ctx.pool, job.id, job.version, e.code(), clock::now_kst())
            })
            .await,
            format!("failed: {}", e.code()),
        ),
        JobOutcome::Cancelled(stats) => (
            save_with_retry(budget, || {
                repository::finish_stopped(
                    &ctx.pool, job.id, job.version, JobStatus::Cancelled, stats, clock::now_kst(),
                )
            })
            .await,
            format!("cancelled: {stats:?}"),
        ),
        JobOutcome::TimedOut(stats) => (
            save_with_retry(budget, || {
                repository::finish_stopped(
                    &ctx.pool, job.id, job.version, JobStatus::TimedOut, stats, clock::now_kst(),
                )
            })
            .await,
            format!("timed_out: {stats:?}"),
        ),
        JobOutcome::Shutdown(stats) => (
            save_with_retry(budget, || {
                repository::finish_shutdown(&ctx.pool, job.id, job.version, stats, clock::now_kst())
            })
            .await,
            format!("shutdown: {stats:?}"),
        ),
    };

    match saved {
        // job_id는 job span이 붙인다.
        Ok(true) => info!(outcome = %what, "final state saved"),
        // 8주차: 재시도 중 앞선 시도의 commit이 실제로는 됐을 수도 있다 (응답만 잃음). 그때도 여기로 온다.
        Ok(false) => warn!(outcome = %what, "final state NOT saved, already finalized (by another path, or by our earlier attempt)"),
        Err(e) => error!(outcome = %what, error = %e, "final save gave up, result lost, left running"),
    }
}

/// 8주차: 최종 저장을 budget 안에서 재시도한다.
// - Ok(true|false)는 DB가 답한 것이다. 그대로 돌려준다 (재시도하지 않는다).
// - Err는 DB에 닿지 못했거나 응답을 잃은 것이다. budget이 남았으면 잠깐 쉬고 다시 시도한다.
// - 재시도해도 안전한 이유: finish_*는 "status IN (running, cancelling) AND version = ?" 조건으로 version+1 한다.
//   앞 시도가 실제로는 commit됐다면 다음 시도는 조건이 안 맞아 Ok(false) — 두 번 확정되지 않는다 (fencing).
// TODO(8주차-1): 구현하세요. 지금은 한 번만 시도한다 (7주차와 같음).
// 1. let deadline = tokio::time::Instant::now() + budget;
//    let mut delay = Duration::from_millis(200);
//    let mut n = 1;   // 시도 번호 (로그용)
//    ※ std::time::Instant가 아니라 tokio::time::Instant. 테스트의 가상 시간(start_paused)이 이것만 움직인다.
// 2. loop {
//      match attempt().await {
//          Ok(saved) => return Ok(saved),
//          Err(e) => {
//              - 지금 + delay가 deadline을 넘으면 → return Err(e)   (예산 소진: 마지막 오류를 올린다)
//              - 아니면 warn!(attempt = n, ?delay, error = %e, "final save failed, retrying")
//                tokio::time::sleep(delay).await;
//                delay = (delay * 2).min(Duration::from_secs(2));   // 200ms, 400ms, 800ms, 1.6s, 2s, 2s ...
//                n += 1;
//          }
//      }
//    }
// 질문:
// - 왜 Future 하나(fut)를 받아 여러 번 .await하지 않고, Future를 만드는 클로저(FnMut() -> Fut)를 받나?
//   (완료된 Future를 다시 poll하면? 쿼리를 다시 보내려면 무엇이 새로 있어야 하나)
// - Ok(false)는 왜 재시도하지 않나? Err와 무엇이 다른가?
// - 재시도하는 동안 이 Job은 Manager의 JoinSet에 남아 있다. 실행 자리(N)는? 취소 요청이 오면?
// - delay를 늘리는 이유는? (DB가 회복 중일 때 N개 Job이 동시에 두드리면)
async fn save_with_retry<F, Fut>(budget: Duration, mut attempt: F) -> Result<bool, sqlx::Error>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<bool, sqlx::Error>>,
{
    let deadline = tokio::time::Instant::now() + budget;
    let mut delay = Duration::from_millis(200);
    let mut n = 1;

    loop {
        match attempt().await {
            Ok(saved) => return Ok(saved),
            Err(e) => {
                if tokio::time::Instant::now() + delay > deadline {
                    return Err(e);
                } else {
                    warn!(attempt = n, ?delay, error = %e, "final save failed, retrying");
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(Duration::from_secs(2));  //-- 200ms, 400ms, 800ms, 1.6s, 2s, ...
                    n += 1;
                }
            }
        }
    }
}

/// 분석하면서 checkpoint_interval마다 마지막 진행량을 DB에 저장한다 (6주차).
// - 같은 task 안에서 기다리는 함수라 빌려도 된다(&Path, &ClaimedJob, &JobContext). spawn하지 않기 때문이다.
//   run_job이 'static이어야 했던 것(4주차)과 비교해 보자.
// - checkpoint 저장이 실패해도 분석은 계속한다. 진행량은 확정 결과가 아니라 "마지막으로 본 값"이다.
//   대신 로그를 남긴다 (조용히 버리지 않는다).
// TODO(6주차-2): 구현하세요. 지금은 checkpoint 없이 분석만 한다 (Job은 정상 동작).
// 1. let (tx, rx) = watch::channel(Stats::default());
//    let analysis = analyzer::analyze_file(path, &job.contains, ctx.analyze_options, Some(&tx));
//    tokio::pin!(analysis);
// 2. let mut tick = tokio::time::interval(ctx.checkpoint_interval);
// 3. loop + tokio::select!
//    - result = &mut analysis => return result
//    - _ = tick.tick() => repository::save_progress(&ctx.pool, job.id, job.version, *rx.borrow(), clock::now_kst())
//      결과: Ok(true) 저장, Ok(false) 상태가 바뀜(running이 아님), Err(e) 로그
// 질문:
// - analysis를 select!에 그냥 넣지 않고 pin!한 뒤 &mut analysis로 넘기는 이유는?
//   (넣을 때마다 새로 만들면? 진 분기의 Future는 drop된다 — 5주차 run()의 select!와 무엇이 다른가)
// - tick 분기에서 save_progress를 .await하는 동안 분석은 진행되나? (같은 task, poll하는 쪽이 하나)
//   그래도 괜찮은 이유와, 괜찮지 않게 되는 조건은?
// - interval의 첫 tick은 언제 오나? 시작 직후 0 진행량을 저장하는 것이 필요한가?
// - 값이 바뀌지 않았으면(rx.has_changed()) 저장을 건너뛸까? N개 Job × 초당 1회가 P에 주는 부담 (5주차)
// - *rx.borrow()로 값을 복사해 두고 .await한다. borrow()가 돌려주는 Ref를 .await 너머로 들고 있으면? (Send, lock)
// 7주차: 멈추는 길 두 개를 select!에 더한다. 반환형이 JobOutcome으로 바뀌었다.
// TODO(7주차-3): 구현하세요.
// 1. timeout: loop 전에
//      let deadline = tokio::time::sleep(Duration::from_millis(job.timeout_ms.into()));
//      tokio::pin!(deadline);
// 2. select!에 분기 두 개 추가:
//      _ = token.cancelled() => return JobOutcome::Cancelled(*rx.borrow()),
//      _ = &mut deadline     => return JobOutcome::TimedOut(*rx.borrow()),
//    (return하면 이 함수가 끝나며 pin된 analysis가 drop된다 — 그것이 "분석을 멈춘다"의 실체다)
// 질문:
// - deadline을 loop 안에서 매번 sleep(...)으로 만들면? (analysis를 매번 만들면 안 되는 것과 같은 이유)
// - analysis가 drop되면 진행 중이던 file.read(spawn_blocking)는 어떻게 되나? 파일 핸들은?
//   (Future는 다음 .await 지점에서만 멈춘다. blocking pool에 넘어간 read 한 번은 끝까지 돈다)
// - 분석 완료와 취소가 같은 순간 준비되면 select!는 무엇을 고르나? (무작위. biased;를 쓰면?) 어느 쪽이든 틀리지 않은 이유는?
// - token.cancelled()는 cancel-safe한가? 매 반복 새로 만들어도 되나? (deadline과 무엇이 다른가)
// - timeout은 어디서부터 재나? 접수 시각? claim 시각? 이 함수 시작? (대기 시간이 예산에 들어가야 하나)
async fn analyze_with_checkpoints(
    path: &Path,
    job: &ClaimedJob,
    ctx: &JobContext,
    token: &CancellationToken,
) -> JobOutcome {
    // let _ = token;
    let (tx, rx) = watch::channel(Stats::default());
    let analysis = analyzer::analyze_file(
            path, &job.contains, ctx.analyze_options, Some(&tx)
        );
    tokio::pin!(analysis);

    let mut tick = tokio::time::interval(ctx.checkpoint_interval);
    // 8주차: 저장이 늦어 tick을 놓쳐도 몰아서 저장하지 않는다 (실험 C: 3초 멈춘 뒤 tick이 연달아 왔다).
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let deadline = tokio::time::sleep(Duration::from_millis(job.timeout_ms.into()));
    tokio::pin!(deadline);

    loop {
        tokio::select! {
            result = &mut analysis => {
                return result.into();
            },
            // TODO(8주차-2): save_progress를 tokio::time::timeout(ctx.checkpoint_timeout, ...)으로 감싼다.
            // - 실험 C(pause): 이 분기의 .await가 3초(acquire_timeout) 동안 분석을 멈췄다 (file.read total_ms=3007).
            //   같은 task라서 이 분기가 기다리는 동안 analysis는 poll되지 않는다.
            // - Ok(Ok(true)) / Ok(Ok(false)) / Ok(Err(e)) → 지금과 같다
            // - Err(_elapsed) → warn!(?stats, timeout = ?ctx.checkpoint_timeout, "checkpoint timed out, skipped")
            // 질문:
            // - timeout으로 drop된 save_progress가 DB에서는 나중에 실행될 수 있나? 그래도 괜찮은 이유는? (덮어쓰기, version)
            // - checkpoint_timeout이 checkpoint_interval보다 길면?
            _ = tick.tick() => {
                let stats: Stats = *rx.borrow();
                match tokio::time::timeout(
                    ctx.checkpoint_timeout, 
                    repository::save_progress(&ctx.pool, job.id, job.version, stats, clock::now_kst())
                )
                .await {
                    Ok(Ok(true)) => {},
                    Ok(Ok(false)) => {
                        warn!(?stats, "checkpoint NOT saved (state changed)");
                    },
                    Ok(Err(e)) => {
                        warn!(?stats, error = %e, "checkpoint save failed");
                    },
                    Err(_elapsed) => {
                        warn!(?stats, timeout = ?ctx.checkpoint_timeout, "checkpoint timed out, skipped");
                    }
                };
            },
            _ = token.cancelled() => {
                return JobOutcome::Cancelled(*rx.borrow());
            },
            // TODO(10주차-3): 유예 끝 팔을 더한다. 지금은 grace_over가 켜져도 Job이 멈추지 않는다.
            //   _ = ctx.grace_over.cancelled() => return JobOutcome::Shutdown(*rx.borrow()),
            //   → run_job이 finish_shutdown(failed + 'shutdown', 진행량)으로 저장한다 (준비됨).
            // 질문: 사용자 취소(token)와 유예 끝(grace_over)을 token 하나로 합치면 무엇을 잃나?
            _ = &mut deadline => {
                return JobOutcome::TimedOut(*rx.borrow());
            },
            _ = ctx.grace_over.cancelled() => {
                return JobOutcome::Shutdown(*rx.borrow());
            }
        }
    }
}

// 8주차-1 테스트. start_paused: 가상 시간이라 sleep이 실제로 기다리지 않는다 (tokio test-util).
#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    fn db_down() -> sqlx::Error {
        sqlx::Error::PoolTimedOut
    }

    /// 두 번 실패한 뒤 DB가 돌아오면 세 번째 시도에서 저장된다.
    #[tokio::test(start_paused = true)]
    async fn retries_until_db_answers() {
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();
        let result = save_with_retry(Duration::from_secs(10), || {
            let c = c.clone();
            async move {
                let n = c.fetch_add(1, Ordering::SeqCst) + 1;
                if n < 3 { Err(db_down()) } else { Ok(true) }
            }
        })
        .await;
        assert!(matches!(result, Ok(true)));
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    /// DB가 "조건이 안 맞아 저장 안 함"(Ok(false))이라고 답하면 다시 시도하지 않는다.
    #[tokio::test(start_paused = true)]
    async fn does_not_retry_when_db_says_not_saved() {
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();
        let result = save_with_retry(Duration::from_secs(10), || {
            let c = c.clone();
            async move {
                c.fetch_add(1, Ordering::SeqCst);
                Ok(false)
            }
        })
        .await;
        assert!(matches!(result, Ok(false)));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    /// DB가 계속 안 되면 예산 안에서 여러 번 시도하고, 예산을 넘기지 않고 포기한다.
    #[tokio::test(start_paused = true)]
    async fn gives_up_within_budget() {
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();
        let start = tokio::time::Instant::now();
        let result = save_with_retry(Duration::from_secs(10), || {
            let c = c.clone();
            async move {
                c.fetch_add(1, Ordering::SeqCst);
                Err(db_down())
            }
        })
        .await;
        assert!(result.is_err());
        assert!(calls.load(Ordering::SeqCst) > 1, "should retry at least once");
        assert!(start.elapsed() <= Duration::from_secs(10), "must not exceed budget");
    }
}
