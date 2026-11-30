use crate::async_functions::PollOnce;
use std::sync::{Arc, Mutex};
use wasmtime::*;

fn empty_func<T: 'static>(data: T) -> Result<(Store<T>, TypedFunc<(), ()>)> {
    let engine = Engine::new(Config::new().consume_fuel(true))?;
    let module = Module::new(&engine, r#"(module (func (export "run")))"#)?;
    let mut store = Store::new(&engine, data);
    store.set_fuel(100)?;
    let instance = Instance::new(&mut store, &module, &[])?;
    let run = instance.get_typed_func(&mut store, "run")?;
    store.fuel_async_yield_interval(Some(1))?;
    Ok((store, run))
}

#[tokio::test]
#[cfg_attr(miri, ignore)]
async fn refill_order_and_cancellation() -> Result<()> {
    let events = Arc::new(Mutex::new(Vec::new()));
    let (mut store, run) = empty_func(events.clone())?;
    store.call_hook(|store, event| {
        let name = match event {
            CallHook::CallingWasm => "call wasm",
            CallHook::CallingHost => "call host",
            CallHook::ReturningFromHost => "return from host",
            CallHook::ReturningFromWasm => "return from wasm",
        };
        store.data().lock().unwrap().push(name);
        Ok(())
    });
    store.fuel_refill_hook_async(|mut store| {
        Box::pin(async move {
            assert_eq!(store.get_fuel()?, 99);
            let events = Arc::clone(store.data());
            events.lock().unwrap().push("refill");
            tokio::task::yield_now().await;
            store.set_fuel(50)?;
            events.lock().unwrap().push("replaced");
            Ok(())
        })
    });

    // Drop one call during the engine yield and one during the callback.
    // A fresh call with an explicitly installed grant must still notify.
    for polls in 1..=3 {
        store.set_fuel(100)?;
        events.lock().unwrap().clear();
        let mut call = Box::pin(run.call_async(&mut store, ()));
        assert!(PollOnce::new(&mut call).await.is_err());
        assert_eq!(*events.lock().unwrap(), ["call wasm", "call host"]);
        if polls >= 2 {
            assert!(PollOnce::new(&mut call).await.is_err());
            assert_eq!(
                *events.lock().unwrap(),
                ["call wasm", "call host", "refill"]
            );
        }
        if polls < 3 {
            drop(call);
            // Only this test and the Store retain the trace after cancellation.
            assert_eq!(Arc::strong_count(&events), 2);
            let events = events.lock().unwrap();
            assert_eq!(events.iter().filter(|&&e| e == "refill").count(), polls - 1);
            assert!(!events.contains(&"replaced"));
        } else {
            call.await?;
            assert_eq!(
                *events.lock().unwrap(),
                [
                    "call wasm",
                    "call host",
                    "refill",
                    "replaced",
                    "return from host",
                    "return from wasm",
                ]
            );
            assert_eq!(store.get_fuel()?, 50);
        }
    }
    Ok(())
}

#[tokio::test]
#[cfg_attr(miri, ignore)]
async fn disabled_exhausted_and_failed_refill() -> Result<()> {
    let (mut store, run) = empty_func(0)?;
    let mut call = Box::pin(run.call_async(&mut store, ()));
    assert!(PollOnce::new(&mut call).await.is_err());
    call.await?;
    assert_eq!(store.get_fuel()?, 99);

    store.fuel_refill_hook_async(|mut store| {
        Box::pin(async move {
            *store.data_mut() += 1;
            Err(Error::msg("replacement unavailable"))
        })
    });
    store.set_fuel(1)?;
    let err = run.call_async(&mut store, ()).await.unwrap_err();
    assert_eq!(err.downcast_ref::<Trap>(), Some(&Trap::OutOfFuel));
    assert_eq!(*store.data(), 0);

    store.set_fuel(100)?;
    let err = run.call_async(&mut store, ()).await.unwrap_err();
    assert_eq!(err.root_cause().to_string(), "replacement unavailable");
    assert_eq!(*store.data(), 1);
    Ok(())
}

#[tokio::test]
#[cfg_attr(miri, ignore)]
async fn suspended_sibling_resumes_with_replacement() -> Result<()> {
    use futures::channel::oneshot;
    use wasmtime::component::{Accessor, Component, Linker};

    struct State {
        started: Option<oneshot::Sender<()>>,
        resume: Option<oneshot::Sender<()>>,
        resumed: Option<oneshot::Receiver<()>>,
        marks: Vec<(u32, u64)>,
    }

    let engine = Engine::new(
        Config::new()
            .wasm_component_model_async(true)
            .fuel_checkpoint_interval(Some(256))
            .consume_fuel(true),
    )?;
    let component = Component::new(
        &engine,
        r#"
        (component
          (import "wait" (func $wait async))
          (import "mark" (func $mark (param "n" u32)))
          (core func $wait (canon lower (func $wait)))
          (core func $mark (canon lower (func $mark)))
          (core module $m
            (import "" "wait" (func $wait))
            (import "" "mark" (func $mark (param i32)))
            (func $check)
            (func (export "a")
              call $wait
              i32.const 6 i32.const 7 i32.mul call $mark)
            (func (export "b")
              i32.const 11 call $mark
              call $check
              i32.const 4 i32.const 5 i32.mul call $mark))
          (core instance $m (instantiate $m (with "" (instance
            (export "wait" (func $wait)) (export "mark" (func $mark))))))
          (func (export "a") async (canon lift (core func $m "a")))
          (func (export "b") async (canon lift (core func $m "b"))))
    "#,
    )?;
    let (started, waiting) = oneshot::channel();
    let (resume, resumed) = oneshot::channel();
    let mut store = Store::new(
        &engine,
        State {
            started: Some(started),
            resume: Some(resume),
            resumed: Some(resumed),
            marks: Vec::new(),
        },
    );
    store.set_fuel(1000)?;
    store.fuel_refill_hook_async(|mut store| {
        Box::pin(async move {
            // A is ready while B's refill hook is pending. B retains the
            // Store across the await and installs the grant before A resumes.
            store.data_mut().resume.take().unwrap().send(()).unwrap();
            tokio::task::yield_now().await;
            assert_eq!(store.data().marks, [(11, 995)]);
            store.fuel_async_yield_interval(None)?;
            store.set_fuel(250)
        })
    });
    let mut linker = Linker::new(&engine);
    linker
        .root()
        .func_wrap_concurrent("wait", |cx: &Accessor<State>, (): ()| {
            Box::pin(async move {
                let resumed = cx.with(|mut store| {
                    let state = store.data_mut();
                    state.started.take().unwrap().send(()).unwrap();
                    state.resumed.take().unwrap()
                });
                resumed.await.unwrap();
                Ok(())
            })
        })?;
    linker
        .root()
        .func_wrap("mark", |mut store: StoreContextMut<State>, (n,): (u32,)| {
            let fuel = store.get_fuel()?;
            store.data_mut().marks.push((n, fuel));
            if n == 11 {
                // Force B's next function entry to cross the active interval.
                store.fuel_async_yield_interval(Some(1))?;
            }
            Ok(())
        })?;
    let a = linker
        .instantiate_async(&mut store, &component)
        .await?
        .get_typed_func::<(), ()>(&mut store, "a")?;
    let b = linker
        .instantiate_async(&mut store, &component)
        .await?
        .get_typed_func::<(), ()>(&mut store, "b")?;
    store.set_fuel(1000)?;
    store
        .run_concurrent(async |cx| {
            tokio::try_join!(a.call_concurrent(cx, ()), async {
                waiting.await.unwrap();
                b.call_concurrent(cx, ()).await?;
                assert!(cx.with(|mut store| store.data_mut().resume.is_none()));
                Ok(())
            })
        })
        .await??;
    // B and then A each charge two constants, a multiply, and a call
    // against the replacement installed inside B's refill callback.
    assert_eq!(store.data().marks, [(11, 995), (20, 246), (42, 242)]);
    assert_eq!(store.get_fuel()?, 242);
    Ok(())
}
