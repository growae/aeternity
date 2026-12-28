// Instructions share their chain snapshot with the rollback state until
// a host callback needs mutable access. This includes reads that populate
// caches. A retained protected caller must continue to see the old roots.
use super::*;
use crate::store::Backend;

impl<E, H: StoreAccess<E>> StoreAccess<E> for Arc<H> {
    fn store_loaded(
        &mut self,
        contract: [u8; 32],
        limits: Limits,
    ) -> Result<Limits, HostFailure<E>> {
        Arc::make_mut(self).store_loaded(contract, limits)
    }
}

impl<E, H: Host<E>> Host<E> for Arc<H> {
    fn is_on_chain(&self) -> bool {
        self.as_ref().is_on_chain()
    }
    fn dry_run(&self) -> bool {
        self.as_ref().dry_run()
    }
    fn deploy(
        &mut self,
        creator: [u8; 32],
        source: &Value,
        amount: &Value,
        vm: VmVersion,
        protocol: u32,
        limits: Limits,
    ) -> Result<[u8; 32], HostFailure<E>> {
        Arc::make_mut(self).deploy(creator, source, amount, vm, protocol, limits)
    }
    fn remove_deployment(
        &mut self,
        contract: [u8; 32],
        current: [u8; 32],
        amount: &Value,
        limits: Limits,
    ) -> Result<(), HostFailure<E>> {
        Arc::make_mut(self).remove_deployment(contract, current, amount, limits)
    }
    fn auth_transaction(
        &mut self,
        vm: VmVersion,
        limits: Limits,
    ) -> Result<(BigInt, Value), HostFailure<E>> {
        Arc::make_mut(self).auth_transaction(vm, limits)
    }
    fn code(
        &mut self,
        contract: &[u8],
        limits: Limits,
    ) -> Result<Option<LoadedCode>, HostFailure<E>> {
        Arc::make_mut(self).code(contract, limits)
    }
    fn transfer(
        &mut self,
        from: [u8; 32],
        to: [u8; 32],
        value: &BigInt,
    ) -> Result<(), HostFailure<E>> {
        Arc::make_mut(self).transfer(from, to, value)
    }
    fn height(&self) -> u64 {
        self.as_ref().height()
    }
    fn spend(&mut self, from: [u8; 32], to: &[u8], value: &BigInt) -> Result<(), HostFailure<E>> {
        Arc::make_mut(self).spend(from, to, value)
    }
    fn oracle_read(
        &mut self,
        request: hosts::OracleRead<'_>,
        limits: Limits,
    ) -> Result<Value, HostFailure<E>> {
        Arc::make_mut(self).oracle_read(request, limits)
    }
    fn oracle_write(
        &mut self,
        request: &oracle_write::Request,
        protocol: u32,
        limits: Limits,
    ) -> Result<oracle_write::ResultValue, HostFailure<E>> {
        Arc::make_mut(self).oracle_write(request, protocol, limits)
    }
    fn name_hash(
        &mut self,
        operation: &'static str,
        name: &[u8],
        limits: Limits,
    ) -> Result<[u8; 32], HostFailure<E>> {
        Arc::make_mut(self).name_hash(operation, name, limits)
    }
    fn name_read(
        &mut self,
        name: &[u8],
        pointer: Option<&[u8]>,
        limits: Limits,
    ) -> Result<Option<names::Read>, HostFailure<E>> {
        Arc::make_mut(self).name_read(name, pointer, limits)
    }
    fn name_write(
        &mut self,
        request: &names::Request,
        protocol: u32,
        vm: VmVersion,
        limits: Limits,
    ) -> Result<BigInt, HostFailure<E>> {
        Arc::make_mut(self).name_write(request, protocol, vm, limits)
    }
    fn verify_delegation(
        &mut self,
        signer: &[u8],
        message: &[u8],
        signature: &[u8; 64],
        vm: VmVersion,
    ) -> Result<bool, HostFailure<E>> {
        Arc::make_mut(self).verify_delegation(signer, message, signature, vm)
    }
    fn environment(&self) -> &Environment {
        self.as_ref().environment()
    }
    fn balance(&mut self, key: &[u8]) -> Result<Option<BigInt>, HostFailure<E>> {
        Arc::make_mut(self).balance(key)
    }
    fn creator(&mut self, key: [u8; 32]) -> Result<[u8; 32], HostFailure<E>> {
        Arc::make_mut(self).creator(key)
    }
    fn address_test(&mut self, what: AddressTest, key: &[u8]) -> Result<bool, HostFailure<E>> {
        Arc::make_mut(self).address_test(what, key)
    }
    fn block_hash(
        &mut self,
        height: u64,
        vm: VmVersion,
        limits: Limits,
    ) -> Result<[u8; 32], HostFailure<E>> {
        Arc::make_mut(self).block_hash(height, vm, limits)
    }
}

impl<S: Backend, H: finalize::StoreHost<S>> finalize::StoreHost<S> for Arc<H> {
    fn set_contract_store(
        &mut self,
        contract: [u8; 32],
        store: S,
        limits: Limits,
    ) -> Result<Limits, HostFailure<S::Error>> {
        Arc::make_mut(self).set_contract_store(contract, store, limits)
    }
}
