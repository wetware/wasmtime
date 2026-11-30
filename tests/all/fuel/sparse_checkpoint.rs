use crate::async_functions::CountPending;
use wasmtime::{component::Component, *};

fn config(interval: Option<u32>) -> Config {
    let mut config = Config::new();
    config.consume_fuel(true).fuel_checkpoint_interval(interval);
    config
}

#[tokio::test]
#[cfg_attr(miri, ignore)]
async fn bounded_refills_resume_the_call() -> Result<()> {
    const ADDS: u32 = 599;
    const INTERVAL: u64 = 13;
    const INITIAL: u64 = 10_000;

    let additions = "i32.const 1 i32.add ".repeat(ADDS as usize);
    let wat = format!(
        r#"(module
          (func (export "add") (param i32) (result i32)
            local.get 0 {additions})
          (func (export "select") (param i32) (result i32)
            local.get 0
            if (result i32)
              i32.const 2
            else
              i32.const 1 {additions}
            end
            i32.const 10 i32.add)
          (func $sum (export "sum") (param i32) (result i32)
            local.get 0 i32.eqz
            if (result i32)
              i32.const 0
            else
              local.get 0 local.get 0 i32.const 1 i32.sub call $sum i32.add
            end))"#
    );
    // Charge includes each function entry. The condition, selected constant
    // and common addition in "select" cost six units including entry. The
    // recursive sum costs five for its base case and ten per recursive frame.
    let cases = [
        ("add", 7, ADDS + 7, 2 + 2 * ADDS),
        ("select", 1, 12, 6),
        ("select", 0, ADDS + 11, 6 + 2 * ADDS),
        ("sum", 32, 528, 5 + 10 * 32),
    ];
    for k in [8, 256, 1024] {
        let engine = Engine::new(&config(Some(k)))?;
        let module = Module::new(&engine, &wat)?;
        let mut store = Store::new(&engine, Vec::<u64>::new());
        store.set_fuel(INITIAL)?;
        let instance = Instance::new(&mut store, &module, &[])?;

        // These functions use only core calls, branches and arithmetic. Their
        // only host transitions are fuel refills. Keep physical fuel positive
        // so each observation includes all charges up to that refill.
        store.fuel_async_yield_interval(Some(INTERVAL))?;
        store.call_hook(|mut store, transition| {
            if matches!(transition, CallHook::ReturningFromHost) {
                let remaining = store.get_fuel()?;
                store.data_mut().push(remaining);
            }
            Ok(())
        });

        for (name, argument, expected, cost) in cases {
            let f = instance.get_typed_func::<u32, u32>(&mut store, name)?;
            store.set_fuel(INITIAL)?;
            store.data_mut().clear();
            let (value, pending) =
                CountPending::new(Box::pin(f.call_async(&mut store, argument))).await;
            assert_eq!(value?, expected, "{name}");
            assert_eq!(pending, store.data().len());
            let end = store.get_fuel()?;
            assert_eq!(INITIAL - end, u64::from(cost), "{name}");
            let mut previous = INITIAL;
            for &remaining in store.data() {
                let charged = previous - remaining;
                assert!(charged >= INTERVAL);
                assert!(charged - INTERVAL < u64::from(k), "{name} at K={k}");
                previous = remaining;
            }
            assert!(previous - end < INTERVAL + u64::from(k), "{name} at K={k}");
        }
    }
    Ok(())
}

#[tokio::test]
#[cfg_attr(miri, ignore)]
async fn module_startup() -> Result<()> {
    // Each initializer depends on an imported value. The synthetic module
    // startup function must evaluate all three operators at instantiation.
    const GLOBALS: usize = 360;
    let wat = format!(
        "(module (import \"env\" \"bias\" (global $bias i32)) {}
          (export \"last\" (global {GLOBALS}))
          (memory (export \"mem\") 1) (data (i32.const 0) \"Q\"))",
        "(global i32 (i32.add (global.get $bias) (i32.const 1))) ".repeat(GLOBALS),
    );
    for k in [256, 1024] {
        for cow in [false, true] {
            let engine = Engine::new(config(Some(k)).memory_init_cow(cow))?;
            let mut store = Store::new(&engine, ());
            let bias = Global::new(
                &mut store,
                GlobalType::new(ValType::I32, Mutability::Const),
                Val::I32(41),
            )?;
            let module = Module::new(&engine, &wat)?;
            let imports = [bias.into()];
            let initial = 10_000;
            store.set_fuel(initial)?;
            store.fuel_async_yield_interval(Some(20))?;
            let future = Instance::new_async(&mut store, &module, &imports);
            let (instance, pending) = CountPending::new(Box::pin(future)).await;
            let instance = instance?;
            assert!(pending > 0);
            let last = instance.get_global(&mut store, "last").unwrap();
            assert_eq!(last.get(&mut store).i32(), Some(42));
            let mem = instance.get_memory(&mut store, "mem").unwrap();
            assert_eq!(mem.data(&store)[0], b'Q');
            // Without CoW precomputation the translator evaluates the offset.
            let charge = 1 + 3 * GLOBALS as u64 + u64::from(!cow);
            assert_eq!(initial - store.get_fuel()?, charge);
        }
    }
    Ok(())
}

#[test]
#[cfg_attr(miri, ignore)]
fn artifact_compatibility() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let mut cache_config = CacheConfig::new();
    cache_config.with_directory(directory.path());
    let cache = Cache::new(cache_config)?;
    let mut artifacts = Vec::new();
    for (index, k) in [None, Some(256), Some(1024)].into_iter().enumerate() {
        let engine = Engine::new(config(k).cache(Some(cache.clone())))?;
        let module = Module::new(&engine, "(module (func))")?.serialize()?;
        let component = Component::new(&engine, "(component (core module (func)))")?.serialize()?;
        assert_eq!(cache.cache_misses(), 2 * (index + 1));
        assert_eq!(cache.cache_hits(), 2 * index);
        Module::new(&engine, "(module (func))")?;
        Component::new(&engine, "(component (core module (func)))")?;
        assert_eq!(cache.cache_hits(), 2 * (index + 1));
        artifacts.push((k, module, component));
    }
    for reader in [None, Some(256), Some(1024)] {
        let engine = Engine::new(config(reader).enable_compiler(false))?;
        for (writer, module, component) in &artifacts {
            // SAFETY: all artifacts were serialized by this process.
            unsafe {
                assert_eq!(
                    Module::deserialize(&engine, module).is_ok(),
                    *writer == reader
                );
                assert_eq!(
                    Component::deserialize(&engine, component).is_ok(),
                    *writer == reader
                );
            }
        }
    }
    Ok(())
}

#[test]
#[cfg_attr(miri, ignore)]
fn incompatible_configuration() {
    for invalid in [0, 1] {
        assert!(Engine::new(&config(Some(invalid))).is_err());
    }
    assert!(Engine::new(Config::new().fuel_checkpoint_interval(Some(256))).is_err());
    assert!(Engine::new(config(Some(256)).strategy(Strategy::Winch)).is_err());
    assert!(
        Engine::new(config(Some(256)).operator_cost(OperatorCost {
            Call: 0,
            ..Default::default()
        }))
        .is_err()
    );
}

#[test]
#[cfg_attr(miri, ignore)]
fn call_charges() -> Result<()> {
    let wat = r#"
        (module
          (type $unary (func (param i32) (result i32)))
          (table 1 funcref)
          (elem (i32.const 0) $double)
          (func $double (type $unary) local.get 0 i32.const 2 i32.mul)
          (func (export "direct") (result i32)
            i32.const 3 call $double i32.const 1 i32.add)
          (func (export "indirect") (result i32)
            i32.const 3 i32.const 0 call_indirect (type $unary) i32.const 1 i32.add)
          (func (export "typed") (result i32)
            i32.const 3 ref.func $double call_ref $unary i32.const 1 i32.add)
          (func (export "tail") (result i32)
            i32.const 3 return_call $double)
          (func (export "tail-indirect") (result i32)
            i32.const 3 i32.const 0 return_call_indirect (type $unary))
          (func (export "tail-typed") (result i32)
            i32.const 3 ref.func $double return_call_ref $unary))
    "#;
    // The callee costs four units. Each caller pays for entry, its arguments,
    // its call and (for a non-tail call) the two operators after the call.
    for k in [2, 256, 1024] {
        let engine = Engine::new(
            config(Some(k))
                .wasm_function_references(true)
                .wasm_tail_call(true),
        )?;
        let module = Module::new(&engine, wat)?;
        let mut store = Store::new(&engine, ());
        store.set_fuel(1000)?;
        let instance = Instance::new(&mut store, &module, &[])?;
        for (name, result, charge) in [
            ("direct", 7, 9),
            ("indirect", 7, 10),
            ("typed", 7, 10),
            ("tail", 6, 7),
            ("tail-indirect", 6, 8),
            ("tail-typed", 6, 8),
        ] {
            let f = instance.get_typed_func::<(), u32>(&mut store, name)?;
            let initial = store.get_fuel()?;
            assert_eq!(f.call(&mut store, ())?, result);
            assert_eq!(initial - store.get_fuel()?, charge, "{name} at K={k}");
        }
    }
    Ok(())
}

#[test]
#[cfg_attr(miri, ignore)]
fn caught_exception_charge() -> Result<()> {
    let wat = r#"
        (module
          (tag $value (param i32))
          (func $raise (param i32) local.get 0 throw $value)
          (func (export "run") (result i32)
            (block $caught (result i32)
              (try_table (result i32) (catch $value $caught)
                i32.const 41 call $raise unreachable))
            i32.const 1 i32.add))
    "#;
    for k in [2, 256, 1024] {
        let engine = Engine::new(config(Some(k)).wasm_exceptions(true))?;
        let module = Module::new(&engine, wat)?;
        let mut store = Store::new(&engine, ());
        store.set_fuel(1000)?;
        let instance = Instance::new(&mut store, &module, &[])?;
        let run = instance.get_typed_func::<(), u32>(&mut store, "run")?;
        let initial = store.get_fuel()?;
        assert_eq!(run.call(&mut store, ())?, 42);
        // Four units through the call, three in the throwing frame, and two
        // after the landing pad transfers control to the catch target.
        assert_eq!(initial - store.get_fuel()?, 9);
    }
    Ok(())
}
