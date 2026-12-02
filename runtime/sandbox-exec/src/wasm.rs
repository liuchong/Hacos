use wasmtime::{Config, Engine, Instance, Module, Store, StoreLimitsBuilder};

pub struct WasmPluginSandbox {
    engine: Engine,
    memory_limit: usize,
    fuel: u64,
}

impl WasmPluginSandbox {
    pub fn new(memory_limit: usize, fuel: u64) -> wasmtime::Result<Self> {
        let engine = Engine::new(Config::new().consume_fuel(true))?;
        Ok(Self {
            engine,
            memory_limit,
            fuel,
        })
    }

    /// Runs a pure plugin export without filesystem, environment, or network imports.
    pub fn invoke(&self, module: &[u8], export: &str, value: i32) -> wasmtime::Result<i32> {
        let module = Module::new(&self.engine, module)?;
        let mut store = Store::new(
            &self.engine,
            StoreLimitsBuilder::new()
                .memory_size(self.memory_limit)
                .memories(1)
                .instances(1)
                .build(),
        );
        store.limiter(|limits| limits);
        store.set_fuel(self.fuel)?;
        let instance = Instance::new(&mut store, &module, &[])?;
        instance
            .get_typed_func::<i32, i32>(&mut store, export)?
            .call(&mut store, value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pure_export_executes_and_host_import_is_denied() -> wasmtime::Result<()> {
        let sandbox = WasmPluginSandbox::new(64 * 1024, 100)?;
        // One (i32) -> i32 function exported as "f".
        let identity = b"\0asm\x01\0\0\0\x01\x06\x01\x60\x01\x7f\x01\x7f\x03\x02\x01\0\x07\x05\x01\x01f\0\0\x0a\x06\x01\x04\0\x20\0\x0b";
        // The same function signature is imported from module "host" as "net".
        let import = b"\0asm\x01\0\0\0\x01\x06\x01\x60\x01\x7f\x01\x7f\x02\x0c\x01\x04host\x03net\0\0\x07\x05\x01\x01f\0\0";
        assert_eq!(sandbox.invoke(identity, "f", 37)?, 37);
        assert!(sandbox.invoke(import, "f", 37).is_err());
        Ok(())
    }
}
