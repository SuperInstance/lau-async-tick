use lau_async_tick::*;

struct Fixed(TickAction);
impl TickHandler for Fixed {
    fn task_type(&self) -> TickTaskType {
        TickTaskType::EnsignTick
    }
    fn handle(&self, _: &TickTask, _: &TickContext) -> Result<TickAction, TickError> {
        Ok(self.0.clone())
    }
}

fn engine(action: TickAction) -> TickEngine {
    let mut e = TickEngine::new(1);
    e.register_handler(TickTaskType::EnsignTick, Box::new(Fixed(action)));
    e.enqueue(TickTask::new(TickTaskType::EnsignTick));
    e
}

#[test]
fn a_deferred_task_comes_back_after_its_delay() {
    let mut e = engine(TickAction::Deferred(3));
    for tick in 1..=9 {
        let r = e.tick();
        assert_eq!(r.tasks_deferred, u32::from(tick % 3 == 1), "tick {tick}");
        assert_eq!(e.queue_len(), 1);
    }
}

#[test]
fn endless_delegation_and_deferral_return() {
    let again = TickAction::Delegated {
        to: "me".into(),
        task: Box::new(TickTask::new(TickTaskType::EnsignTick)),
    };
    let mut e = engine(again);
    assert!(e.tick().actions.len() <= 2000);
    assert_eq!(e.queue_len(), 1);
    let mut e = engine(TickAction::Deferred(u64::MAX));
    assert!(e.drain().len() <= 1000);
    assert_eq!(e.queue_len(), 1);
}

#[test]
fn a_failure_is_not_counted_as_processed() {
    let mut e = TickEngine::new(1);
    e.enqueue(TickTask::new(TickTaskType::Escalation));
    let r = e.tick();
    assert_eq!(r.tasks_processed, 0);
    assert!(r.actions[0].1.describe().contains("Escalation"), "{r:?}");
}

#[test]
fn unreadable_readings_are_errors_not_ok() {
    let mut ctx = TickContext {
        conservation_remaining: f64::NAN,
        ..Default::default()
    };
    ctx.rooms.insert(
        "r".into(),
        RoomState {
            gravity: f64::NAN,
            ..Default::default()
        },
    );
    let task = TickTask::new(TickTaskType::DeadbandCheck).with_data("room_id", "r");
    assert!(DeadbandCheckHandler::new(1.0).handle(&task, &ctx).is_err());
    assert!(ConservationCheckHandler::new(1.0)
        .handle(&task, &ctx)
        .is_err());
    let task = task.with_data("gravity", "lots");
    assert!(GravityDecayHandler::new(0.9).handle(&task, &ctx).is_err());
}

#[test]
fn highest_priority_first_then_first_in() {
    let mut e = TickEngine::new(1);
    let mut want = Vec::new();
    let priorities = [TickPriority::Normal, TickPriority::Critical(u32::MAX)];
    for i in 0..40 {
        let p = priorities[i % 2].clone();
        let task = TickTask::new(TickTaskType::EnsignTick).with_priority(p);
        want.push((i % 2 == 0, i, task.id.clone()));
        e.enqueue(task);
    }
    want.sort();
    struct Echo;
    impl TickHandler for Echo {
        fn task_type(&self) -> TickTaskType {
            TickTaskType::EnsignTick
        }
        fn handle(&self, t: &TickTask, _: &TickContext) -> Result<TickAction, TickError> {
            Ok(TickAction::Processed(t.id.clone()))
        }
    }
    e.register_handler(TickTaskType::EnsignTick, Box::new(Echo));
    let got: Vec<String> = e.tick().actions.iter().map(|a| a.1.describe()).collect();
    let want: Vec<String> = want.iter().map(|w| format!("Processed: {}", w.2)).collect();
    assert_eq!(got, want);
}
