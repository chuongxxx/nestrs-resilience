use crate::ResilienceService;
use nest_core::{
    injector::instance_wrapper::InjectionToken,
    interfaces::module_definition_interface::{ModuleDefinition, ModuleMetadata, NativeProvider},
};
use std::sync::Arc;

#[derive(Default)]
pub struct ResilienceModule;

impl ResilienceModule {
    pub fn register(service: ResilienceService) -> ModuleDefinition {
        let mut metadata = ModuleMetadata::new::<Self>("ResilienceModule");
        let token = InjectionToken::of::<ResilienceService>();
        metadata.providers.push(NativeProvider::value(
            token.clone(),
            "ResilienceService",
            Arc::new(service),
        ));
        metadata.exports.push(token);
        ModuleDefinition::dynamic_module(metadata)
    }
}
