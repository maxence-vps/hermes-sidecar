//! Helpers shared by the integration tests.

#![allow(dead_code)]

use std::sync::Mutex;

use hermes_sidecar::push::{Device, Notification, PushSender, SendFuture, SendOutcome};

/// Records what it is asked to send, and answers with `outcomes` per token (`Delivered` else).
#[derive(Default)]
pub struct FakeSender {
    pub sent: Mutex<Vec<(Device, Notification)>>,
    pub outcomes: Mutex<Vec<(String, SendOutcome)>>,
}

impl FakeSender {
    pub fn sent(&self) -> Vec<(Device, Notification)> {
        self.sent.lock().unwrap().clone()
    }
}

impl PushSender for FakeSender {
    fn send<'a>(&'a self, device: &'a Device, notification: &'a Notification) -> SendFuture<'a> {
        self.sent
            .lock()
            .unwrap()
            .push((device.clone(), notification.clone()));
        let outcome = self
            .outcomes
            .lock()
            .unwrap()
            .iter()
            .find(|(token, _)| *token == device.token)
            .map(|(_, outcome)| outcome.clone())
            .unwrap_or(SendOutcome::Delivered);
        Box::pin(async move { outcome })
    }
}
